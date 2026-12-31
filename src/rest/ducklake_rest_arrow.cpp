#include "rest/ducklake_rest_arrow.hpp"

#include "rest/ducklake_rest_arrow_ipc.hpp"

#include "common/ducklake_util.hpp"
#include "duckdb/common/arrow/arrow_converter.hpp"
#include "duckdb/common/arrow/arrow_wrapper.hpp"
#include "duckdb/common/arrow/schema_metadata.hpp"
#include "duckdb/common/type_visitor.hpp"
#include "duckdb/common/vector_operations/vector_operations.hpp"
#include "duckdb/execution/column_binding_resolver.hpp"
#include "duckdb/execution/expression_executor.hpp"
#include "duckdb/function/table/arrow.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/parser/parser.hpp"
#include "duckdb/planner/binder.hpp"
#include "duckdb/planner/expression_binder/relation_binder.hpp"
#include "duckdb/planner/logical_operator.hpp"

namespace duckdb {

namespace {

//! Returns the type of a field, with the types that the function returns for the field and its children
template <class FUN>
LogicalType VisitField(ArrowSchema &field, const LogicalType &field_type, FUN &&visit) {
	const LogicalType type = visit(field, field_type);
	switch (type.id()) {
	case LogicalTypeId::STRUCT: {
		auto children = StructType::GetChildTypes(type);
		for (idx_t i = 0; i < children.size(); i++) {
			children[i].second = VisitField(*field.children[i], children[i].second, visit);
		}
		return LogicalType::STRUCT(std::move(children));
	}
	case LogicalTypeId::LIST:
		return LogicalType::LIST(VisitField(*field.children[0], ListType::GetChildType(type), visit));
	case LogicalTypeId::MAP:
		return LogicalType::MAP(VisitField(*field.children[0], ListType::GetChildType(type), visit));
	case LogicalTypeId::ARRAY:
		return LogicalType::ARRAY(VisitField(*field.children[0], ArrayType::GetChildType(type), visit),
		                          ArrayType::GetSize(type));
	default:
		return type;
	}
}

//! Converts chunks between VARIANT columns and the variant bytes that they are sent as
class VariantBytesConverter {
public:
	VariantBytesConverter(ClientContext &context, const vector<LogicalType> &input_types,
	                      const vector<LogicalType> &result_types, bool encode) {
		vector<Identifier> names;
		vector<string> columns;
		for (idx_t i = 0; i < input_types.size(); i++) {
			auto column = "column" + to_string(i);
			names.emplace_back(column);
			if (input_types[i] != result_types[i]) {
				auto &variant_type = encode ? input_types[i] : result_types[i];
				column = DuckLakeUtil::InlinedVariantExpression(column, variant_type, encode);
			}
			columns.push_back(std::move(column));
		}
		auto parsed = Parser::GetBuiltinParser().ParseExpressionList(StringUtil::Join(columns, ", "));
		auto bind = [&]() {
			TableIndex table_index(0);
			auto binder = Binder::CreateBinder(context);
			binder->bind_context.AddGenericBinding(table_index, "rows", names, input_types);
			RelationBinder expression_binder(*binder, context, "the rows of a request");
			ColumnBindingResolver resolver(LogicalOperator::GenerateColumnBindings(table_index, input_types.size()),
			                               input_types);
			for (auto &expression : parsed) {
				expressions.push_back(expression_binder.Bind(*expression));
				resolver.VisitExpression(&expressions.back());
			}
		};
		// the context of a client has no transaction, any other context can be locked by the query that reads the rows
		if (context.transaction.HasActiveTransaction()) {
			bind();
		} else {
			context.RunFunctionInTransaction(bind);
		}
		executor = make_uniq<ExpressionExecutor>(context, expressions);
		result.Initialize(Allocator::DefaultAllocator(), result_types);
	}

	DataChunk &Convert(DataChunk &chunk) {
		result.Reset();
		executor->Execute(chunk, result);
		return result;
	}

private:
	vector<unique_ptr<Expression>> expressions;
	unique_ptr<ExpressionExecutor> executor;
	DataChunk result;
};

} // namespace

string RESTArrow::Write(ClientContext &context, const vector<string> &names, const ColumnDataCollection &rows,
                        bool variant_bytes) {
	auto &types = rows.Types();
	auto arrow_types = types;
	if (variant_bytes) {
		for (auto &type : arrow_types) {
			type = TypeVisitor::VisitReplace(type, [](const LogicalType &child) {
				return child.id() == LogicalTypeId::VARIANT ? LogicalType::BLOB : child;
			});
		}
	}
	// types that Arrow does not have are sent as extension types
	ClientProperties options("UTC", ArrowOffsetSize::REGULAR, false, false, true, ArrowFormatVersion::V1_0, &context);
	ArrowSchemaWrapper schema;
	ArrowConverter::ToArrowSchema(&schema.arrow_schema, arrow_types, names, options);
	// the name of the extension tells variant bytes from a BLOB
	auto extension = ArrowSchemaMetadata::ArrowCanonicalType(REST_VARIANT_EXTENSION).SerializeMetadata();
	unique_ptr<VariantBytesConverter> encoder;
	if (arrow_types != types) {
		encoder = make_uniq<VariantBytesConverter>(context, types, arrow_types, true);
		for (idx_t col_idx = 0; col_idx < types.size(); col_idx++) {
			VisitField(*schema.arrow_schema.children[col_idx], types[col_idx],
			           [&](ArrowSchema &field, const LogicalType &type) {
				           if (type.id() == LogicalTypeId::VARIANT) {
					           field.metadata = extension.get();
				           }
				           return type;
			           });
		}
	}
	vector<ArrowArrayWrapper> wrappers;
	vector<ArrowArray> batches;
	auto extensions = ArrowTypeExtensionData::GetExtensionTypes(context, arrow_types);
	for (auto &chunk : rows.Chunks()) {
		wrappers.emplace_back();
		ArrowConverter::ToArrowArray(encoder ? encoder->Convert(chunk) : chunk, &wrappers.back().arrow_array, options,
		                             extensions);
		batches.push_back(wrappers.back().arrow_array);
	}
	return RESTArrowIPC::Write(schema.arrow_schema, batches);
}

unique_ptr<ColumnDataCollection> RESTArrow::Read(ClientContext &context, shared_ptr<const string> data, idx_t offset,
                                                 idx_t size, const vector<LogicalType> &types, vector<string> &names) {
	auto stream = RESTArrowIPC::Read(std::move(data), offset, size);
	ArrowTableSchema arrow_table;
	ArrowTableFunction::PopulateArrowTableSchema(context, arrow_table, stream->schema);
	vector<LogicalType> arrow_types;
	// the types of the stream, with a VARIANT where it holds variant bytes
	vector<LogicalType> stream_types;
	names.clear();
	for (idx_t col_idx = 0; col_idx < NumericCast<idx_t>(stream->schema.n_children); col_idx++) {
		auto &column = *stream->schema.children[col_idx];
		arrow_types.push_back(arrow_table.GetColumns().at(col_idx)->GetDuckType());
		stream_types.push_back(
		    VisitField(column, arrow_types.back(), [](ArrowSchema &field, const LogicalType &type) -> LogicalType {
			    ArrowSchemaMetadata metadata(field.metadata);
			    if (metadata.GetOption(ArrowSchemaMetadata::ARROW_EXTENSION_NAME) != REST_VARIANT_EXTENSION) {
				    return type;
			    }
			    if (type.id() != LogicalTypeId::BLOB) {
				    throw InvalidInputException("The Arrow field \"%s\" of the type %s is not binary", field.name,
				                                REST_VARIANT_EXTENSION);
			    }
			    return LogicalType::VARIANT();
		    }));
		if (stream_types.back() != arrow_types.back() &&
		    TypeVisitor::Contains(arrow_types.back(), LogicalTypeId::VARIANT)) {
			// LCOV_EXCL_START
			// DuckLake writes all VARIANT fields of a column in one encoding
			throw InvalidInputException("The Arrow column \"%s\" has VARIANT fields with and without the type %s",
			                            column.name, REST_VARIANT_EXTENSION);
			// LCOV_EXCL_STOP
		}
		names.push_back(column.name);
	}
	if (!types.empty() && types.size() != arrow_types.size()) {
		throw InvalidInputException("The Arrow stream has %llu columns instead of %llu", arrow_types.size(),
		                            types.size());
	}
	auto &result_types = types.empty() ? stream_types : types;
	auto result = make_uniq<ColumnDataCollection>(Allocator::DefaultAllocator(), result_types);
	DataChunk scanned;
	scanned.Initialize(Allocator::DefaultAllocator(), arrow_types);
	unique_ptr<VariantBytesConverter> decoder;
	if (stream_types != arrow_types) {
		decoder = make_uniq<VariantBytesConverter>(context, arrow_types, stream_types, false);
	}
	DataChunk converted;
	if (!types.empty()) {
		converted.Initialize(Allocator::DefaultAllocator(), types);
	}
	for (auto &batch : stream->batches) {
		auto wrapper = make_uniq<ArrowArrayWrapper>();
		wrapper->arrow_array = batch;
		batch.release = nullptr;
		ArrowScanLocalState state(std::move(wrapper), context);
		auto length = NumericCast<idx_t>(state.chunk->arrow_array.length);
		while (state.chunk_offset < length) {
			auto count = MinValue<idx_t>(STANDARD_VECTOR_SIZE, length - state.chunk_offset);
			scanned.Reset();
			scanned.SetChildCardinality(count);
			ArrowTableFunction::ArrowToDuckDB(state, arrow_table.GetColumns(), scanned);
			state.chunk_offset += count;
			auto &rows = decoder ? decoder->Convert(scanned) : scanned;
			if (types.empty()) {
				result->Append(rows);
				continue;
			}
			converted.Reset();
			for (idx_t col_idx = 0; col_idx < types.size(); col_idx++) {
				if (rows.data[col_idx].GetType() == types[col_idx]) {
					converted.data[col_idx].Reference(rows.data[col_idx]);
				} else {
					// LCOV_EXCL_START
					// the DuckLake server writes the types of the API
					VectorOperations::Cast(context, rows.data[col_idx], converted.data[col_idx], count);
					// LCOV_EXCL_STOP
				}
			}
			converted.SetChildCardinality(count);
			result->Append(converted);
		}
	}
	return result;
}

} // namespace duckdb
