//===----------------------------------------------------------------------===//
//                         DuckDB
//
// storage/ducklake_delete_filter.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/common/multi_file/multi_file_reader.hpp"
#include "duckdb/common/once_flag.hpp"
#include "storage/ducklake_metadata_info.hpp"

namespace duckdb {

struct DuckLakeDeleteData {
	vector<idx_t> deleted_rows;
	vector<idx_t> snapshot_ids;
	//! The snapshot that deleted the row at each file position, used in deletion scans
	unordered_map<idx_t, idx_t> scan_snapshot_map;

	idx_t Filter(row_t start_row_index, idx_t count, SelectionVector &result_sel,
	             optional_idx snapshot_filter = optional_idx()) const;

	//! Whether the row at a position is deleted, at a snapshot if the deletes have snapshots
	bool IsDeleted(idx_t position, optional_idx snapshot_filter = optional_idx()) const;

	bool HasEmbeddedSnapshots() const;
	//! Drops the deletes dated past the snapshot
	void TrimToSnapshot(idx_t snapshot_id);

	optional_idx GetSnapshotForPosition(idx_t position) const;
};

struct DeleteFileScanResult {
	vector<idx_t> deleted_rows;
	vector<idx_t> snapshot_ids;
	//! Whether the delete file has embedded snapshot_id column
	bool has_embedded_snapshots = false;
};

class DuckLakeEndedFiles;

class DuckLakeDeleteFilter : public DeleteFilter {
public:
	DuckLakeDeleteFilter();

	shared_ptr<DuckLakeDeleteData> delete_data;

	optional_idx snapshot_filter;
	//! The files that end after the snapshot, an older one of them can hold a row of this file as well
	shared_ptr<DuckLakeEndedFiles> ended_files;
	DataFileIndex data_file_id;
	//! The columns of the scanned chunk that hold the row id and the snapshot of each row
	idx_t row_id_column = 0;
	idx_t snapshot_column = 0;

	idx_t Filter(row_t start_row_index, idx_t count, SelectionVector &result_sel) override;
	//! Removes the rows from the output that an older ended file holds
	void SkipEndedFileRows(ClientContext &context, DataChunk &scan_chunk, DataChunk &output_chunk) const;
	void Initialize(ClientContext &context, const DuckLakeFileData &delete_file);
	void Initialize(const DuckLakeInlinedDataDeletes &inlined_deletes);
	//! Adds deleted positions that are not in a delete file
	void Initialize(const set<idx_t> &deleted_rows);
	void Initialize(ClientContext &context, const DuckLakeDeleteScanEntry &delete_scan);
	void SetSnapshotFilter(idx_t snapshot_filter);

	static DeleteFileScanResult ScanDeleteFile(ClientContext &context, const DuckLakeFileData &delete_file,
	                                           optional_idx snapshot_filter_min = optional_idx(),
	                                           optional_idx snapshot_filter_max = optional_idx());
	//! Scan a puffin deletion vector file and return the deleted row positions
	static DeleteFileScanResult ScanDeletionVectorFile(ClientContext &context, const DuckLakeFileData &delete_file,
	                                                   optional_idx snapshot_filter_min = optional_idx(),
	                                                   optional_idx snapshot_filter_max = optional_idx());
};

//! The rows of the files of a scan that end after its snapshot
class DuckLakeEndedFiles {
public:
	DuckLakeEndedFiles(vector<DuckLakeEndedFileRows> rows, idx_t snapshot_id);

	bool Empty() const {
		return rows.empty();
	}
	//! Names the deletes that a file has at the snapshot, before any row is looked up
	void AddDeletes(const DuckLakeFileListEntry &file);
	//! Whether a file older than the given one holds the row at the snapshot
	bool HoldsRow(ClientContext &context, DataFileIndex file_id, idx_t row_id, idx_t row_snapshot);

private:
	struct FileDeletes {
		DuckLakeFileData delete_file;
		set<idx_t> inlined_deletions;
		OnceFlag read;
		DuckLakeDeleteFilter filter;
	};

	idx_t SetMaxRowIdEnds(idx_t begin, idx_t end);
	//! Without a snapshot the row is looked up by its row id alone
	bool HoldsRow(ClientContext &context, idx_t begin, idx_t end, DataFileIndex file_id, idx_t row_id,
	              optional_idx row_snapshot);
	bool IsDeleted(ClientContext &context, const DuckLakeEndedFileRows &range, idx_t row_id);

	//! Ordered by their first row id
	vector<DuckLakeEndedFileRows> rows;
	//! For each range the largest row_id_end of the ranges that a binary search can reach from it
	vector<idx_t> max_row_id_ends;
	//! The newest snapshot of the rows
	idx_t max_row_snapshot = 0;
	idx_t snapshot_id;
	//! The deletes of the files that have any at the snapshot, read when a row of the file is looked up
	unordered_map<idx_t, FileDeletes> deletes;
};

} // namespace duckdb
