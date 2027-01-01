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
	struct KeyRange {
		//! The least and the greatest row id and begin snapshot, more rows can share a key
		pair<idx_t, idx_t> min_key;
		pair<idx_t, idx_t> max_key;
		//! The rows of the scan and their bytes
		idx_t row_count = 0;
		idx_t row_bytes = 0;
		//! The bytes with those of the rows that the scan drops
		idx_t read_bytes = 0;

		void Append(const KeyRange &next);
	};

	static void GetColumnToRead(const DuckLakeFunctionInfo &read_info, DuckLakeMetadataManager &metadata_manager,
	                            const DuckLakeInlinedColNames &col_names, const MultiFileColumnDefinition &col,
	                            string &column, LogicalType &type);
	bool TryEvaluateExpression(ClientContext &context, idx_t virtual_col_idx, Vector &input_vector,
	                           const LogicalType &input_type, Vector &output_vector);
	//! Finds out how the rows are divided into pages
	void PlanPages(ClientContext &context);
	//! Reads the next page of rows from the metadata catalog, false when every row was read
	bool LoadNextPage(ClientContext &context);
	//! Maps the deleted row ids of the rows of the page to their ordinals
	void MapDeletedRows();
	shared_ptr<DuckLakeInlinedData> ReadPage(const DuckLakeInlinedDataPage &query_page,
	                                         const vector<LogicalType> &types);
	//! Reads the next rows behind the previous page, with every version of the last row
	void ReadNextRows();
	//! Reads the next keys and divides them into pages, false when no row is left
	bool ReadNextKeys();
	//! Whether a page can read the rows, some of which the scan drops
	bool FitsPage(idx_t row_bytes, idx_t read_bytes) const;
	//! Adds the versions of a row to the last page or starts the next ones
	void AddRow(vector<KeyRange> &versions);
	//! Reads the rows of the next page of keys
	void ReadNextKeyRange();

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
	//! The bytes of a page, none before the first one
	optional_idx page_bytes;
	//! The bytes that a row counts when the bytes of each row are not read
	idx_t max_row_bytes = 0;
	//! Whether the rows are read by their keys, read ahead of their values, since a row can be large
	bool read_by_keys = false;
	vector<Identifier> source_columns;
	DuckLakeInlinedDataPage key_page;
	//! SQL for the rows of a page of more than one key, the inlined table when empty
	string row_source;
	//! The pages of the keys read so far
	vector<KeyRange> key_ranges;
	idx_t next_key_range = 0;
	//! Whether the next row starts a page
	bool starts_page = true;
	//! The bytes of the rows behind the last page that the scan drops
	idx_t dropped_bytes = 0;
	bool read_all_keys = false;
	//! The deleted row ids, ascending
	vector<idx_t> deleted_row_ids;
};

} // namespace duckdb
