#include "storage/ducklake_inlined_data_reader.hpp"
#include "storage/ducklake_multi_file_reader.hpp"
#include "storage/ducklake_transaction.hpp"
#include "duckdb/storage/buffer_manager.hpp"
#include "storage/ducklake_table_entry.hpp"
#include "storage/ducklake_catalog.hpp"
#include "storage/ducklake_metadata_manager.hpp"
#include "duckdb/storage/table/column_segment.hpp"
#include "duckdb/planner/table_filter_state.hpp"
#include "storage/ducklake_delete_filter.hpp"
#include "duckdb/common/vector_operations/vector_operations.hpp"
#include "duckdb/common/sql_identifier.hpp"

namespace duckdb {

DuckLakeInlinedDataReader::DuckLakeInlinedDataReader(DuckLakeFunctionInfo &read_info, const OpenFileInfo &info,
                                                     Identifier table_name_p)
    : BaseFileReader(info), read_info(read_info), table_name(std::move(table_name_p)) {
}

DuckLakeInlinedDataReader::DuckLakeInlinedDataReader(DuckLakeFunctionInfo &read_info, const OpenFileInfo &info,
                                                     shared_ptr<DuckLakeInlinedData> data_p,
                                                     vector<MultiFileColumnDefinition> columns_p)
    : BaseFileReader(info), read_info(read_info), data(std::move(data_p)) {
	columns = std::move(columns_p);
}

void DuckLakeInlinedDataReader::SetCommittedRows(shared_ptr<DuckLakeCommittedInlinedRows> rows) {
	committed_rows = std::move(rows);
}

void DuckLakeInlinedDataReader::GetColumnToRead(const DuckLakeFunctionInfo &read_info,
                                                DuckLakeMetadataManager &metadata_manager,
                                                const DuckLakeInlinedColNames &col_names,
                                                const MultiFileColumnDefinition &col, string &column,
                                                LogicalType &type) {
	if (!col.identifier.IsNull() && col.identifier.type().id() == LogicalTypeId::INTEGER) {
		Identifier virtual_column;
		switch (IntegerValue::Get(col.identifier)) {
		case MultiFileReader::ORDINAL_FIELD_ID:
		case MultiFileReader::ROW_ID_FIELD_ID:
			virtual_column = col_names.row_id;
			break;
		case MultiFileReader::LAST_UPDATED_SEQUENCE_NUMBER_ID:
			if (read_info.scan_type == DuckLakeScanType::SCAN_DELETIONS) {
				// when scanning deletions end_snapshot is the snapshot marker
				virtual_column = col_names.end_snapshot;
			} else {
				virtual_column = col_names.begin_snapshot;
			}
			break;
		default:
			break;
		}
		if (!virtual_column.empty()) {
			column = SQLIdentifier::ToString(virtual_column);
			type = LogicalType::BIGINT;
			return;
		}
	}
	column = SQLIdentifier::ToString(col.name);
	if (read_info.scan_type != DuckLakeScanType::SCAN_FOR_FLUSH) {
		// the flush source already casts its columns
		column = metadata_manager.CastColumnToTarget(column, col.type);
	}
	type = col.type;
}

shared_ptr<DuckLakeCommittedInlinedRows>
DuckLakeInlinedDataReader::ReadCommittedRows(DuckLakeFunctionInfo &read_info, const Identifier &table_name,
                                             const vector<MultiFileColumnDefinition> &columns,
                                             optional_idx &next_file_id) {
	auto transaction = read_info.GetTransaction();
	auto &metadata_manager = transaction->GetMetadataManager();
	auto col_names = metadata_manager.InlinedColNames();
	auto result = make_shared_ptr<DuckLakeCommittedInlinedRows>();
	vector<LogicalType> types;
	for (auto &col : columns) {
		string column;
		LogicalType type;
		GetColumnToRead(read_info, metadata_manager, col_names, col, column, type);
		result->columns.push_back(std::move(column));
		types.push_back(std::move(type));
	}
	auto &catalog = transaction->GetCatalog();
	if (catalog.OnBranch()) {
		// a branch reads the id counter row, a file any lineage writes since the read takes its id at or above it
		result->columns.push_back("(SELECT next_file_id FROM {METADATA_CATALOG}.ducklake_id_counter)");
	} else if (catalog.SupportsBranching()) {
		// a flush of main since the read takes its file id from the id counter row, at or above this counter
		result->columns.push_back(
		    "(SELECT MAX(next_file_id) FROM {METADATA_CATALOG}.ducklake_snapshot WHERE branch_id = 0)");
	} else {
		result->columns.push_back("(SELECT MAX(next_file_id) FROM {METADATA_CATALOG}.ducklake_snapshot)");
	}
	types.push_back(LogicalType::BIGINT);
	auto query_result =
	    metadata_manager.ReadInlinedData(read_info.snapshot, table_name, result->columns, DuckLakeInlinedDataPage());
	result->rows = metadata_manager.TransformInlinedData(*query_result, types, table_name);
	auto &rows = *result->rows->data;
	if (rows.Count() > 0) {
		auto file_counter = rows.GetValue(types.size() - 1, 0);
		if (file_counter.IsNull() && catalog.OnBranch()) {
			// an id counter table without a row or without a file counter answers a branch NULL
			DuckLakeMetadataManager::ThrowCorruptIdCounter();
		}
		auto file_id = file_counter.GetValue<idx_t>();
		if (!next_file_id.IsValid() || file_id < next_file_id.GetIndex()) {
			next_file_id = file_id;
		}
	}
	return result;
}

//! Select the columns from rows read before, or return nullptr when one of them was not read
static shared_ptr<DuckLakeInlinedData> ProjectCommittedRows(ClientContext &context,
                                                            const DuckLakeCommittedInlinedRows &committed_rows,
                                                            const vector<string> &columns_to_read) {
	auto &source = *committed_rows.rows->data;
	vector<column_t> column_ids;
	vector<LogicalType> types;
	for (auto &column : columns_to_read) {
		auto entry = std::find(committed_rows.columns.begin(), committed_rows.columns.end(), column);
		if (entry == committed_rows.columns.end()) {
			return nullptr;
		}
		column_ids.push_back(NumericCast<column_t>(entry - committed_rows.columns.begin()));
		types.push_back(source.Types()[column_ids.back()]);
	}
	auto result = make_shared_ptr<DuckLakeInlinedData>();
	result->data = make_uniq<ColumnDataCollection>(context, types);
	ColumnDataScanState scan_state;
	source.InitializeScan(scan_state, column_ids);
	DataChunk chunk;
	chunk.Initialize(context, types);
	while (source.Scan(scan_state, chunk)) {
		result->data->Append(chunk);
	}
	return result;
}

bool DuckLakeInlinedDataReader::TryInitializeScan(ClientContext &context, GlobalTableFunctionState &gstate,
                                                  LocalTableFunctionState &lstate) {
	// check if we are the reader responsible for scanning
	lock_guard<mutex> guard(lock);
	if (initialized_scan) {
		return false;
	}
	initialized_scan = true;
	return true;
}

void DuckLakeInlinedDataReader::PrepareScan(ClientContext &context, GlobalTableFunctionState &gstate,
                                            LocalTableFunctionState &lstate) {
	if (!data) {
		// scanning data from a table - read it from the metadata catalog
		auto transaction = read_info.GetTransaction();
		auto &metadata_manager = transaction->GetMetadataManager();
		auto col_names = metadata_manager.InlinedColNames();
		// push the projections directly into the read
		for (auto &column_id : column_indexes) {
			string column;
			LogicalType type;
			GetColumnToRead(read_info, metadata_manager, col_names, columns[column_id.GetPrimaryIndex()], column, type);
			columns_to_read.push_back(std::move(column));
			expected_types.push_back(std::move(type));
			source_columns.push_back(columns[column_id.GetPrimaryIndex()].name);
		}
		// every projected column is copied from the page, the row id and begin snapshot that order the pages follow
		for (idx_t i = 0; i < columns_to_read.size(); i++) {
			scan_column_ids.push_back(i);
			virtual_columns.push_back(InlinedVirtualColumn::NONE);
		}
		for (auto &key_column : {col_names.row_id, col_names.begin_snapshot}) {
			columns_to_read.push_back(SQLIdentifier::ToString(key_column));
			expected_types.push_back(LogicalType::BIGINT);
			virtual_columns.emplace_back(InlinedVirtualColumn::COLUMN_EMPTY);
		}
		if (deletion_filter) {
			// the deletions are on row ids, the pages map them to ordinals as they are read
			auto &filter = static_cast<DuckLakeDeleteFilter &>(*deletion_filter);
			deleted_row_ids = std::move(filter.delete_data->deleted_rows);
			filter.delete_data->deleted_rows.clear();
		}
		scan_chunk.Initialize(context, expected_types);
		if (committed_rows) {
			data = ProjectCommittedRows(context, *committed_rows, columns_to_read);
		}
		if (data) {
			// the rows were read before the file list of the scan, they are its only page
			read_all_pages = true;
			data->data->InitializeScan(state);
			MapDeletedRows();
		} else {
			if (read_info.flush_row_ends) {
				// an expiry between the two reads deletes dead rows with their ends, so the ends are read first
				auto &row_ends = *read_info.flush_row_ends;
				row_ends.deleted_rows = metadata_manager.GetDeletedInlinedRowVersions(
				    read_info.table, table_name, read_info.snapshot, row_ends.rehomed_rows);
			}
			LoadNextPage(context);
		}
	} else {
		// scanning from transaction-local data - we already have the data
		// push the projections into the scan
		vector<LogicalType> scan_types;
		auto &types = data->data->Types();
		for (idx_t i = 0; i < column_indexes.size(); ++i) {
			auto &column_id = column_indexes[i];
			auto col_id = column_id.GetPrimaryIndex();
			if (col_id >= types.size()) {
				auto &identifier = columns[col_id].identifier;
				auto is_row_id =
				    !identifier.IsNull() && IntegerValue::Get(identifier) == MultiFileReader::ROW_ID_FIELD_ID;
				virtual_columns.emplace_back(is_row_id ? InlinedVirtualColumn::COLUMN_ROW_ID
				                                       : InlinedVirtualColumn::COLUMN_FILE_ROW_NUMBER);
				continue;
			}
			scan_types.push_back(types[col_id]);
			scan_column_ids.push_back(col_id);
			virtual_columns.emplace_back(InlinedVirtualColumn::NONE);
		}
		if (!scan_types.empty() || !virtual_columns.empty()) {
			// add an extra column to scan to determine the cardinality
			// this is needed even when all columns are virtual (e.g., only rowid)
			scan_types.push_back(types[0]);
			scan_column_ids.push_back(0);
		}
		scan_chunk.Initialize(context, scan_types);
		data->data->InitializeScan(state, scan_column_ids);
	}
	for (auto &entry : expression_map) {
		auto &column_index = column_indexes[entry.first];
		auto column_id = column_index.GetPrimaryIndex();
		auto &expression_data = entry.second;
		auto &expression = *expression_data.expression;
		expression_executors[column_id] = make_uniq<ExpressionExecutor>(context, expression);
	}
}

bool DuckLakeInlinedDataReader::TryEvaluateExpression(ClientContext &context, idx_t virtual_col_idx,
                                                      Vector &input_vector, const LogicalType &input_type,
                                                      Vector &output_vector) {
	if (expression_map.empty() || virtual_col_idx >= column_ids.size()) {
		return false;
	}
	auto local_id = column_ids[MultiFileLocalIndex(virtual_col_idx)];
	auto expr_it = expression_executors.find(local_id);
	if (expr_it == expression_executors.end()) {
		return false;
	}
	DataChunk expr_input;
	expr_input.Initialize(Allocator::Get(context), {input_type});
	expr_input.Reset();
	expr_input.data[0].Reference(input_vector);
	expr_input.SetChildCardinality(scan_chunk.size());
	expr_it->second->ExecuteExpression(expr_input, output_vector);
	return true;
}

shared_ptr<DuckLakeInlinedData> DuckLakeInlinedDataReader::ReadPage(const DuckLakeInlinedDataPage &query_page,
                                                                    const vector<LogicalType> &types) {
	auto transaction = read_info.GetTransaction();
	auto &metadata_manager = transaction->GetMetadataManager();
	unique_ptr<QueryResult> result;
	switch (read_info.scan_type) {
	case DuckLakeScanType::SCAN_TABLE:
		result = metadata_manager.ReadInlinedData(read_info.snapshot, table_name, columns_to_read, query_page);
		break;
	case DuckLakeScanType::SCAN_INSERTIONS:
		result = metadata_manager.ReadInlinedDataInsertions(*read_info.start_snapshot, read_info.snapshot, table_name,
		                                                    columns_to_read, query_page);
		break;
	case DuckLakeScanType::SCAN_DELETIONS:
		result = metadata_manager.ReadInlinedDataDeletions(*read_info.start_snapshot, read_info.snapshot, table_name,
		                                                   columns_to_read, query_page);
		break;
	case DuckLakeScanType::SCAN_FOR_FLUSH:
		result = metadata_manager.ReadAllInlinedDataForFlush(read_info.snapshot, table_name, read_info.table,
		                                                     columns_to_read, query_page);
		break;
	default:
		throw InternalException("Unknown DuckLake scan type");
	}
	return metadata_manager.TransformInlinedData(*result, types, table_name);
}

void DuckLakeInlinedDataReader::ReadNextRows() {
	page.type = DuckLakeInlinedPageType::NEXT_ROWS;
	auto row_id_column = expected_types.size() - 2;
	for (auto query_page = page;; query_page.limit *= 2) {
		data = ReadPage(query_page, expected_types);
		read_all_pages = query_page.limit == 0 || data->data->Count() < query_page.limit;
		if (read_all_pages) {
			return;
		}
		// a full page can end between the versions of its last row, the next page starts with all of them
		int64_t previous_row_id = 0;
		int64_t last_row_id = 0;
		idx_t rows_before_last = 0;
		idx_t row_number = 0;
		for (auto &chunk : data->data->Chunks({row_id_column})) {
			auto row_ids = FlatVector::GetData<int64_t>(chunk.data[0]);
			for (idx_t r = 0; r < chunk.size(); r++, row_number++) {
				if (row_ids[r] != last_row_id) {
					previous_row_id = last_row_id;
					last_row_id = row_ids[r];
					rows_before_last = row_number;
				}
			}
		}
		if (rows_before_last > 0) {
			data->data->Truncate(rows_before_last);
			page.after_row_id = NumericCast<idx_t>(previous_row_id);
			return;
		}
	}
}

void DuckLakeInlinedDataReader::KeyRange::Append(const KeyRange &next) {
	min_key.second = MinValue(min_key.second, next.min_key.second);
	max_key.first = next.max_key.first;
	max_key.second = MaxValue(max_key.second, next.max_key.second);
	row_count += next.row_count;
	row_bytes += next.row_bytes;
	read_bytes += next.read_bytes;
}

bool DuckLakeInlinedDataReader::FitsPage(idx_t row_bytes, idx_t read_bytes) const {
	static constexpr idx_t MAX_PAGES_READ = 4;
	return row_bytes <= page_bytes.GetIndex() && read_bytes <= MAX_PAGES_READ * page_bytes.GetIndex();
}

void DuckLakeInlinedDataReader::AddRow(vector<KeyRange> &versions) {
	key_page.after_row_id = versions.back().max_key.first;
	auto row = versions.front();
	for (idx_t i = 1; i < versions.size(); i++) {
		row.Append(versions[i]);
	}
	// a page holds every version of its rows, or some versions of one row that does not fit a page
	bool fits_page = FitsPage(row.row_bytes, row.read_bytes);
	if (fits_page) {
		versions.assign(1, row);
	}
	starts_page = starts_page || !fits_page;
	for (auto &keys : versions) {
		if (keys.row_count == 0) {
			dropped_bytes += keys.read_bytes;
			continue;
		}
		if (starts_page || !FitsPage(key_ranges.back().row_bytes + keys.row_bytes,
		                             key_ranges.back().read_bytes + dropped_bytes + keys.read_bytes)) {
			key_ranges.push_back(keys);
		} else {
			key_ranges.back().Append(keys);
			key_ranges.back().read_bytes += dropped_bytes;
		}
		starts_page = false;
		dropped_bytes = 0;
	}
	starts_page = starts_page || !fits_page;
}

bool DuckLakeInlinedDataReader::ReadNextKeys() {
	static constexpr idx_t KEYS_PER_QUERY = 1ULL << 20ULL;
	key_ranges.clear();
	next_key_range = 0;
	starts_page = true;
	key_page.type = DuckLakeInlinedPageType::NEXT_KEYS;
	key_page.limit = KEYS_PER_QUERY;
	bool has_bytes = !key_page.source.empty();
	vector<LogicalType> key_types(has_bytes ? 4 : 2, LogicalType::BIGINT);
	while (key_ranges.empty() && !read_all_keys) {
		auto key_data = ReadPage(key_page, key_types);
		read_all_keys = key_data->data->Count() < key_page.limit;
		auto previous_row_id = key_page.after_row_id;
		vector<KeyRange> versions;
		for (auto &chunk : key_data->data->Chunks()) {
			auto row_ids = FlatVector::GetData<int64_t>(chunk.data[0]);
			auto begin_snapshots = FlatVector::GetData<int64_t>(chunk.data[1]);
			for (idx_t r = 0; r < chunk.size(); r++) {
				auto key = make_pair(NumericCast<idx_t>(row_ids[r]), NumericCast<idx_t>(begin_snapshots[r]));
				if (!versions.empty() && versions.back().max_key.first != key.first) {
					AddRow(versions);
					versions.clear();
				}
				// more rows can share a key
				if (versions.empty() || versions.back().max_key != key) {
					versions.emplace_back();
					versions.back().min_key = key;
					versions.back().max_key = key;
				}
				idx_t bytes = max_row_bytes;
				bool is_read = true;
				if (has_bytes) {
					bytes = NumericCast<idx_t>(FlatVector::GetData<int64_t>(chunk.data[2])[r]);
					is_read = FlatVector::GetData<int64_t>(chunk.data[3])[r] != 0;
				}
				auto &version = versions.back();
				version.read_bytes += bytes;
				if (is_read) {
					version.row_count++;
					version.row_bytes += bytes;
				}
			}
		}
		if (read_all_keys && !versions.empty()) {
			AddRow(versions);
		} else if (key_page.after_row_id == previous_row_id) {
			// the statement ended between the versions of its first row
			key_page.limit *= 2;
		}
	}
	return !key_ranges.empty();
}

void DuckLakeInlinedDataReader::ReadNextKeyRange() {
	auto &range = key_ranges[next_key_range++];
	DuckLakeInlinedDataPage rows_page;
	rows_page.min_key = range.min_key;
	rows_page.max_key = range.max_key;
	if (rows_page.min_key == rows_page.max_key) {
		rows_page.type = DuckLakeInlinedPageType::SINGLE_KEY;
	} else {
		rows_page.type = DuckLakeInlinedPageType::KEY_RANGE;
		rows_page.source = row_source;
	}
	data = ReadPage(rows_page, expected_types);
	if (data->data->Count() != range.row_count) {
		throw TransactionException("Failed to read inlined data from DuckLake table %s: another transaction moved its "
		                           "rows while this statement read them, the statement can be repeated",
		                           table_name);
	}
}

void DuckLakeInlinedDataReader::PlanPages(ClientContext &context) {
	// a page holds a sixteenth of the memory
	static constexpr idx_t MIN_PAGE_BYTES = 1ULL << 20ULL;
	page_bytes = MaxValue<idx_t>(MIN_PAGE_BYTES, BufferManager::GetBufferManager(context).GetMaxMemory() / 16);
	auto &metadata_manager = read_info.GetTransaction()->GetMetadataManager();
	// the feeds of an attach at a branch are one query
	bool pages_scan = read_info.scan_type == DuckLakeScanType::SCAN_TABLE ||
	                  read_info.scan_type == DuckLakeScanType::SCAN_FOR_FLUSH ||
	                  !read_info.GetTransaction()->GetCatalog().OnBranch();
	if (!pages_scan || !metadata_manager.ReadsInlinedDataInPages()) {
		return;
	}
	bool constant_size = true;
	for (auto &type : expected_types) {
		constant_size = constant_size && TypeIsConstantSize(type.InternalType());
		max_row_bytes += constant_size ? GetTypeIdSize(type.InternalType()) : 0;
	}
	if (constant_size) {
		page.limit = MaxValue<idx_t>(1, page_bytes.GetIndex() / max_row_bytes);
		return;
	}
	vector<LogicalType> source_types(expected_types.begin(),
	                                 expected_types.begin() + NumericCast<int64_t>(source_columns.size()));
	auto size = metadata_manager.GetInlinedDataSize(table_name, source_columns, source_types, page_bytes.GetIndex());
	read_by_keys = !size.fits;
	max_row_bytes = size.max_row_bytes;
	key_page.source = size.key_source;
	row_source = size.row_source;
	// a scan of the inlined table itself holds a vector of rows before it drops some of them
	key_page.with_dropped_rows = !size.key_source.empty() && size.row_source.empty();
}

bool DuckLakeInlinedDataReader::LoadNextPage(ClientContext &context) {
	if (read_all_pages) {
		return false;
	}
	if (!page_bytes.IsValid()) {
		PlanPages(context);
	}
	if (read_by_keys && next_key_range == key_ranges.size() && !ReadNextKeys()) {
		read_all_pages = true;
		data = make_shared_ptr<DuckLakeInlinedData>();
		data->data = make_uniq<ColumnDataCollection>(context, expected_types);
		data->data->InitializeScan(state);
		return false;
	}
	if (read_by_keys) {
		ReadNextKeyRange();
	} else {
		ReadNextRows();
	}
	auto row_count = data->data->Count();
	data->data->InitializeScan(state);
	if (!read_by_keys && !read_all_pages &&
	    read_info.GetTransaction()->GetMetadataManager().ReadsInlinedPagesByKeys()) {
		// the scan applies the bounds of a range of keys, a page behind a row would transfer every later row
		read_by_keys = true;
		key_page.after_row_id = page.after_row_id;
	}
	MapDeletedRows();
	page.offset += row_count;
	return row_count > 0;
}

void DuckLakeInlinedDataReader::MapDeletedRows() {
	if (!deletion_filter) {
		return;
	}
	auto &filter = static_cast<DuckLakeDeleteFilter &>(*deletion_filter);
	auto &deleted_ordinals = filter.delete_data->deleted_rows;
	auto row_id_column = expected_types.size() - 2;
	auto ordinal = page.offset;
	// the rows of a page need not follow the row id, e.g. a REST server appends the rows of each schema version
	for (auto &chunk : data->data->Chunks()) {
		auto row_id_data = FlatVector::GetData<int64_t>(chunk.data[row_id_column]);
		for (idx_t r = 0; r < chunk.size(); r++, ordinal++) {
			auto row_id = NumericCast<idx_t>(row_id_data[r]);
			if (std::binary_search(deleted_row_ids.begin(), deleted_row_ids.end(), row_id)) {
				deleted_ordinals.push_back(ordinal);
			}
		}
	}
}

AsyncResult DuckLakeInlinedDataReader::Scan(ClientContext &context, GlobalTableFunctionState &global_state,
                                            LocalTableFunctionState &local_state, DataChunk &chunk) {
	if (!virtual_columns.empty()) {
		scan_chunk.Reset();
		data->data->Scan(state, scan_chunk);
		while (scan_chunk.size() == 0 && !table_name.empty() && LoadNextPage(context)) {
			scan_chunk.Reset();
			data->data->Scan(state, scan_chunk);
		}
		idx_t source_idx = 0;
		for (idx_t c = 0; c < virtual_columns.size(); c++) {
			switch (virtual_columns[c]) {
			case InlinedVirtualColumn::NONE: {
				auto column_id = source_idx++;
				if (TryEvaluateExpression(context, c, scan_chunk.data[column_id], scan_chunk.data[column_id].GetType(),
				                          chunk.data[c])) {
					break;
				}
				if (chunk.data[c].GetType() != scan_chunk.data[column_id].GetType()) {
					// type was changed, we gotta cast the data
					VectorOperations::Cast(context, scan_chunk.data[column_id], chunk.data[c], scan_chunk.size());
				} else {
					chunk.data[c].Reference(scan_chunk.data[column_id]);
				}
				break;
			}
			case InlinedVirtualColumn::COLUMN_ROW_ID:
			case InlinedVirtualColumn::COLUMN_FILE_ROW_NUMBER: {
				Vector ordinal_vector(LogicalType::BIGINT);
				if (virtual_columns[c] == InlinedVirtualColumn::COLUMN_ROW_ID) {
					// use preserved row_ids from update inlining
					auto ordinal_data = FlatVector::GetDataMutable<int64_t>(ordinal_vector);
					for (idx_t r = 0; r < scan_chunk.size(); r++) {
						ordinal_data[r] = data->row_ids[file_row_number + r];
					}
					FlatVector::SetSize(ordinal_vector, scan_chunk.size());
				} else {
					VectorOperations::GenerateSequence(ordinal_vector, scan_chunk.size(), file_row_number);
				}
				if (TryEvaluateExpression(context, c, ordinal_vector, LogicalType::BIGINT, chunk.data[c])) {
					continue;
				}
				VectorOperations::Copy(ordinal_vector, chunk.data[c], scan_chunk.size(), 0, 0);
				continue;
			}
			case InlinedVirtualColumn::COLUMN_EMPTY:
				break;
			}
		}
		chunk.SetChildCardinality(scan_chunk.size());
	} else {
		data->data->Scan(state, chunk);
	}
	idx_t scan_count = chunk.size();
	if (scan_count == 0) {
		return AsyncResult(SourceResultType::FINISHED);
	}
	if (filters || deletion_filter) {
		SelectionVector sel;
		idx_t approved_tuple_count = scan_count;
		if (deletion_filter) {
			approved_tuple_count = deletion_filter->Filter(file_row_number, approved_tuple_count, sel);
		}
		if (filters) {
			for (auto &entry : filters->ColumnFilters()) {
				auto &filter = entry.Filter();
				if (ExpressionFilter::IsRootOptionalFilter(filter)) {
					continue;
				}
				auto column_id = entry.GetIndex().GetIndex();
				auto filter_state = TableFilterState::Initialize(context, filter);
				approved_tuple_count = ColumnSegment::FilterSelection(sel, chunk.data[column_id], *filter_state,
				                                                      chunk.size(), approved_tuple_count);
			}
		}
		if (approved_tuple_count != chunk.size()) {
			chunk.Slice(sel, approved_tuple_count);
		}
	}
	file_row_number += NumericCast<int64_t>(scan_count);
	return AsyncResult(SourceResultType::HAVE_MORE_OUTPUT);
}

void DuckLakeInlinedDataReader::AddVirtualColumn(column_t virtual_column_id) {
	if (virtual_column_id == MultiFileReader::COLUMN_IDENTIFIER_FILE_ROW_NUMBER) {
		columns.back().identifier = Value::INTEGER(MultiFileReader::ORDINAL_FIELD_ID);
	} else {
		throw InternalException("Unsupported virtual column id %d for inlined data reader", virtual_column_id);
	}
}

// only reached by pdet/ducklake_internal#112
// LCOV_EXCL_START
string DuckLakeInlinedDataReader::GetReaderType() const {
	return "DuckLake Inlined Data";
}
// LCOV_EXCL_STOP

} // namespace duckdb
