#include "rest/ducklake_rest_arrow.hpp"

#include "rest/ducklake_rest_arrow_ipc.hpp"

#include "duckdb/common/arrow/arrow_converter.hpp"
#include "duckdb/common/arrow/arrow_wrapper.hpp"
#include "duckdb/common/arrow/schema_metadata.hpp"
#include "duckdb/common/type_visitor.hpp"
#include "duckdb/common/types/interval.hpp"
#include "duckdb/common/vector/vector_iterator.hpp"
#include "duckdb/common/vector/vector_writer.hpp"
#include "duckdb/common/vector_operations/vector_operations.hpp"
#include "duckdb/function/cast/cast_function_set.hpp"
#include "duckdb/function/table/arrow.hpp"
#include "duckdb/main/client_context.hpp"

namespace duckdb {

namespace {

//! Marks the structs that hold the parts of intervals whose time part does not fit in Arrow
constexpr const char *INTERVAL_PARTS_EXTENSION = "ducklake.interval";

LogicalType IntervalPartsType() {
	return LogicalType::STRUCT(
	    {{"months", LogicalType::INTEGER}, {"days", LogicalType::INTEGER}, {"micros", LogicalType::BIGINT}});
}

struct IntervalToPartsData : public BoundCastData {
	explicit IntervalToPartsData(bool &exceeds_arrow_p) : exceeds_arrow(exceeds_arrow_p) {
	}
	unique_ptr<BoundCastData> Copy() const override {
		return make_uniq<IntervalToPartsData>(exceeds_arrow);
	}

	//! Set by the cast if a time part does not fit in Arrow
	bool &exceeds_arrow;
};

bool IntervalToParts(Vector &source, Vector &result, idx_t count, CastParameters &parameters) {
	static constexpr int64_t MAX_ARROW_MICROS = NumericLimits<int64_t>::Maximum() / Interval::NANOS_PER_MICRO;
	auto &exceeds_arrow = parameters.cast_data->Cast<IntervalToPartsData>().exceeds_arrow;
	auto intervals = source.Values<interval_t>();
	auto writer = FlatVector::Writer<VectorStructType<int32_t, int32_t, int64_t>>(result, count);
	for (auto entry : intervals) {
		if (!entry.IsValid()) {
			writer.WriteNull();
			continue;
		}
		auto interval = entry.GetValue();
		if (interval.micros > MAX_ARROW_MICROS || interval.micros < -MAX_ARROW_MICROS) {
			exceeds_arrow = true;
		}
		writer.WriteValue([&](auto &months_writer, auto &days_writer, auto &micros_writer) {
			months_writer.WriteValue(interval.months);
			days_writer.WriteValue(interval.days);
			micros_writer.WriteValue(interval.micros);
		});
	}
	return true;
}

bool PartsToInterval(Vector &source, Vector &result, idx_t count, CastParameters &parameters) {
	auto parts = source.Values<VectorStructType<int32_t, int32_t, int64_t>>();
	auto writer = FlatVector::Writer<interval_t>(result, count);
	for (auto entry : parts) {
		auto months = entry.GetChildValue<0>();
		auto days = entry.GetChildValue<1>();
		auto micros = entry.GetChildValue<2>();
		if (!entry.IsValid() || !months.IsValid() || !days.IsValid() || !micros.IsValid()) {
			writer.WriteNull();
			continue;
		}
		interval_t interval;
		interval.months = months.GetValue();
		interval.days = days.GetValue();
		interval.micros = micros.GetValue();
		writer.WriteValue(interval);
	}
	return true;
}

template <class CAST>
void CastColumns(DataChunk &source, DataChunk &result, CAST cast) {
	result.Reset();
	for (idx_t col_idx = 0; col_idx < source.ColumnCount(); col_idx++) {
		if (source.data[col_idx].GetType() == result.data[col_idx].GetType()) {
			result.data[col_idx].Reference(source.data[col_idx]);
		} else {
			cast(source.data[col_idx], result.data[col_idx]);
		}
	}
	result.SetChildCardinality(source.size());
}

//! Casts between the intervals of a type and their parts, also inside of nested types
class IntervalPartsCasts {
public:
	IntervalPartsCasts() {
		casts.RegisterCastFunction(LogicalType::INTERVAL, IntervalPartsType(),
		                           BoundCastInfo(IntervalToParts, make_uniq<IntervalToPartsData>(exceeds_arrow)));
		casts.RegisterCastFunction(IntervalPartsType(), LogicalType::INTERVAL, BoundCastInfo(PartsToInterval));
	}

	static LogicalType PartsType(const LogicalType &type) {
		return TypeVisitor::VisitReplace(type, [](const LogicalType &child) {
			return child.id() == LogicalTypeId::INTERVAL ? IntervalPartsType() : child;
		});
	}

	void Cast(ClientContext &context, Vector &source, Vector &result, idx_t count) {
		GetCastFunctionInput input(context);
		VectorOperations::TryCast(casts, input, source, result, count, nullptr, false);
	}

	void Cast(ClientContext &context, DataChunk &source, DataChunk &result) {
		CastColumns(source, result, [&](Vector &source_column, Vector &result_column) {
			Cast(context, source_column, result_column, source.size());
		});
	}

	bool ExceedsArrow(ClientContext &context, const ColumnDataCollection &rows, idx_t column_idx) {
		auto &type = rows.Types()[column_idx];
		if (!TypeVisitor::Contains(type, LogicalTypeId::INTERVAL)) {
			return false;
		}
		exceeds_arrow = false;
		auto parts_type = PartsType(type);
		for (auto &chunk : rows.Chunks({column_idx})) {
			Vector parts(parts_type);
			Cast(context, chunk.data[0], parts, chunk.size());
			if (exceeds_arrow) {
				return true;
			}
		}
		return false;
	}

private:
	CastFunctionSet casts;
	bool exceeds_arrow = false;
};

void MarkIntervalParts(ArrowSchema &schema, const LogicalType &type, const char *extension) {
	switch (type.id()) {
	case LogicalTypeId::INTERVAL:
		schema.metadata = extension;
		break;
	case LogicalTypeId::STRUCT:
		for (idx_t child_idx = 0; child_idx < StructType::GetChildCount(type); child_idx++) {
			MarkIntervalParts(*schema.children[child_idx], StructType::GetChildType(type, child_idx), extension);
		}
		break;
	case LogicalTypeId::LIST:
		MarkIntervalParts(*schema.children[0], ListType::GetChildType(type), extension);
		break;
	case LogicalTypeId::MAP: {
		auto &entries = *schema.children[0];
		MarkIntervalParts(*entries.children[0], MapType::KeyType(type), extension);
		MarkIntervalParts(*entries.children[1], MapType::ValueType(type), extension);
		break;
	}
	default:
		break;
	}
}

LogicalType RestoreIntervalParts(const ArrowSchema &schema, const LogicalType &type) {
	switch (type.id()) {
	case LogicalTypeId::STRUCT: {
		if (type == IntervalPartsType() &&
		    ArrowSchemaMetadata(schema.metadata).GetOption(ArrowSchemaMetadata::ARROW_EXTENSION_NAME) ==
		        INTERVAL_PARTS_EXTENSION) {
			return LogicalType::INTERVAL;
		}
		child_list_t<LogicalType> children;
		for (idx_t child_idx = 0; child_idx < StructType::GetChildCount(type); child_idx++) {
			children.emplace_back(
			    StructType::GetChildName(type, child_idx),
			    RestoreIntervalParts(*schema.children[child_idx], StructType::GetChildType(type, child_idx)));
		}
		return LogicalType::STRUCT(std::move(children));
	}
	case LogicalTypeId::LIST:
		return LogicalType::LIST(RestoreIntervalParts(*schema.children[0], ListType::GetChildType(type)));
	case LogicalTypeId::MAP: {
		auto &entries = *schema.children[0];
		return LogicalType::MAP(RestoreIntervalParts(*entries.children[0], MapType::KeyType(type)),
		                        RestoreIntervalParts(*entries.children[1], MapType::ValueType(type)));
	}
	default:
		return type;
	}
}

} // namespace

string RESTArrow::Write(ClientContext &context, const vector<string> &names, const ColumnDataCollection &rows) {
	auto &types = rows.Types();
	auto arrow_types = types;
	IntervalPartsCasts interval_casts;
	vector<idx_t> parts_columns;
	for (idx_t col_idx = 0; col_idx < types.size(); col_idx++) {
		if (interval_casts.ExceedsArrow(context, rows, col_idx)) {
			arrow_types[col_idx] = IntervalPartsCasts::PartsType(types[col_idx]);
			parts_columns.push_back(col_idx);
		}
	}
	// types that Arrow does not have are sent as extension types
	ClientProperties options("UTC", ArrowOffsetSize::REGULAR, false, false, true, ArrowFormatVersion::V1_0, &context);
	ArrowSchemaWrapper schema;
	ArrowConverter::ToArrowSchema(&schema.arrow_schema, arrow_types, names, options);
	auto parts_extension = ArrowSchemaMetadata::ArrowCanonicalType(INTERVAL_PARTS_EXTENSION).SerializeMetadata();
	for (auto col_idx : parts_columns) {
		MarkIntervalParts(*schema.arrow_schema.children[col_idx], types[col_idx], parts_extension.get());
	}
	vector<ArrowArrayWrapper> wrappers;
	vector<ArrowArray> batches;
	auto extensions = ArrowTypeExtensionData::GetExtensionTypes(context, arrow_types);
	DataChunk parts_chunk;
	if (!parts_columns.empty()) {
		parts_chunk.Initialize(Allocator::DefaultAllocator(), arrow_types);
	}
	for (auto &chunk : rows.Chunks()) {
		wrappers.emplace_back();
		if (parts_columns.empty()) {
			ArrowConverter::ToArrowArray(chunk, &wrappers.back().arrow_array, options, extensions);
		} else {
			interval_casts.Cast(context, chunk, parts_chunk);
			ArrowConverter::ToArrowArray(parts_chunk, &wrappers.back().arrow_array, options, extensions);
		}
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
	// the types of the rows, which have intervals where the stream holds their parts
	vector<LogicalType> row_types;
	names.clear();
	for (idx_t col_idx = 0; col_idx < NumericCast<idx_t>(stream->schema.n_children); col_idx++) {
		arrow_types.push_back(arrow_table.GetColumns().at(col_idx)->GetDuckType());
		row_types.push_back(RestoreIntervalParts(*stream->schema.children[col_idx], arrow_types.back()));
		names.push_back(stream->schema.children[col_idx]->name);
	}
	const bool has_parts = row_types != arrow_types;
	IntervalPartsCasts interval_casts;
	if (!types.empty() && types.size() != arrow_types.size()) {
		throw InvalidInputException("The Arrow stream has %llu columns instead of %llu", arrow_types.size(),
		                            types.size());
	}
	auto &result_types = types.empty() ? row_types : types;
	auto result = make_uniq<ColumnDataCollection>(Allocator::DefaultAllocator(), result_types);
	DataChunk scanned;
	scanned.Initialize(Allocator::DefaultAllocator(), arrow_types);
	DataChunk rows;
	if (has_parts) {
		rows.Initialize(Allocator::DefaultAllocator(), row_types);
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
			if (has_parts) {
				interval_casts.Cast(context, scanned, rows);
			}
			auto &row_chunk = has_parts ? rows : scanned;
			if (types.empty()) {
				result->Append(row_chunk);
				continue;
			}
			CastColumns(row_chunk, converted, [&](Vector &source_column, Vector &result_column) {
				// LCOV_EXCL_START
				// the DuckLake server writes the types of the API
				VectorOperations::Cast(context, source_column, result_column, count);
				// LCOV_EXCL_STOP
			});
			result->Append(converted);
		}
	}
	return result;
}

} // namespace duckdb
