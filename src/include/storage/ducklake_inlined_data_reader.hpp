//===----------------------------------------------------------------------===//
//                         DuckDB
//
// storage/ducklake_inlined_data_reader.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/common/multi_file/base_file_reader.hpp"
#include "storage/ducklake_inlined_data.hpp"
#include "common/ducklake_snapshot.hpp"
#include "duckdb/execution/expression_executor.hpp"
#include "storage/ducklake_metadata_manager.hpp"

namespace duckdb {
class DuckLakeFieldData;
class DuckLakeMetadataManager;
struct DuckLakeFunctionInfo;
struct DuckLakeInlinedColNames;

enum class InlinedVirtualColumn { NONE, COLUMN_ROW_ID, COLUMN_FILE_ROW_NUMBER, COLUMN_EMPTY };

class DuckLakeInlinedDataReader : public BaseFileReader {
public:
	//! Initialize an inlined data reader over a set of data stored within a table in the metadata catalog, without its
	//! columns
	DuckLakeInlinedDataReader(DuckLakeFunctionInfo &read_info, const OpenFileInfo &info, Identifier table_name);
	//! Initialize an inlined data reader over a set of data
	DuckLakeInlinedDataReader(DuckLakeFunctionInfo &read_info, const OpenFileInfo &info,
	                          shared_ptr<DuckLakeInlinedData> data, vector<MultiFileColumnDefinition> columns);

public:
	bool TryInitializeScan(ClientContext &context, GlobalTableFunctionState &gstate,
	                       LocalTableFunctionState &lstate) override;
	//! Runs the metadata query without the lock of the scan, which the open tasks on the async pool also take
	void PrepareScan(ClientContext &context, GlobalTableFunctionState &gstate,
	                 LocalTableFunctionState &lstate) override;
	AsyncResult Scan(ClientContext &context, GlobalTableFunctionState &global_state,
	                 LocalTableFunctionState &local_state, DataChunk &chunk) override;

	string GetReaderType() const override;

	void AddVirtualColumn(column_t virtual_column_id) override;

	//! Scan rows read before instead of querying the inlined table
	void SetCommittedRows(shared_ptr<DuckLakeCommittedInlinedRows> rows);

	//! Read the columns of a committed inlined table, with its rows the file counter the attach checks files against
	static shared_ptr<DuckLakeCommittedInlinedRows> ReadCommittedRows(DuckLakeFunctionInfo &read_info,
	                                                                  const Identifier &table_name,
	                                                                  const vector<MultiFileColumnDefinition> &columns,
	                                                                  optional_idx &next_file_id);

private:
	static void GetColumnToRead(const DuckLakeFunctionInfo &read_info, DuckLakeMetadataManager &metadata_manager,
	                            const DuckLakeInlinedColNames &col_names, const MultiFileColumnDefinition &col,
	                            string &column, LogicalType &type);
	bool TryEvaluateExpression(ClientContext &context, idx_t virtual_col_idx, Vector &input_vector,
	                           const LogicalType &input_type, Vector &output_vector);
	//! Reads the next page of rows from the metadata catalog, false when every row was read
	bool LoadNextPage(ClientContext &context);
	//! Maps the deleted row ids of the rows of the page to their ordinals
	void MapDeletedRows();
	shared_ptr<DuckLakeInlinedData> ReadPage(const DuckLakeInlinedDataPage &query_page,
	                                         const vector<LogicalType> &types);
	//! Reads the next rows behind the previous page, with every row of their last key
	void ReadNextRows();
	//! Reads the keys of the next rows, false when there are none
	bool ReadNextKeys();
	//! Reads the rows of the next keys, with every row of the last one
	void ReadListedRows(idx_t limit);

	mutex lock;
	DuckLakeFunctionInfo &read_info;
	Identifier table_name;
	shared_ptr<DuckLakeInlinedData> data;
	shared_ptr<DuckLakeCommittedInlinedRows> committed_rows;
	bool initialized_scan = false;
	vector<InlinedVirtualColumn> virtual_columns;
	int64_t file_row_number = 0;
	vector<column_t> scan_column_ids;
	ColumnDataScanState state;
	DataChunk scan_chunk;
	//! Expression executors for expression_map entries, keyed by column_t (from column_ids)
	unordered_map<column_t, unique_ptr<ExpressionExecutor>> expression_executors;

	//! The rows of a table in the metadata catalog are read one page at a time, so memory holds one page
	vector<string> columns_to_read;
	vector<LogicalType> expected_types;
	DuckLakeInlinedDataPage page;
	bool read_all_pages = false;
	//! The estimated size of the next rows, from the rows read so far
	idx_t row_bytes = 0;
	//! Largest observed average row size
	idx_t largest_row_bytes = 0;
	//! The size of the rows of the previous pages
	idx_t read_bytes = 0;
	//! Whether the rows are read by their keys, read ahead of their values, since a row can be large
	bool read_by_keys = false;
	bool fits_one_page = false;
	vector<Identifier> source_columns;
	bool page_type_set = false;
	DuckLakeInlinedDataPage key_page;
	//! The row id and begin snapshot of each row, more rows can share one and then stay in one page
	vector<pair<idx_t, idx_t>> keys;
	idx_t key_position = 0;
	bool read_all_keys = false;
	//! The deleted row ids, ascending
	vector<idx_t> deleted_row_ids;
};

} // namespace duckdb
