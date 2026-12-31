#include "storage/ducklake_delete_filter.hpp"
#include "duckdb/common/file_system.hpp"
#include "duckdb/common/file_open_flags.hpp"
#include "duckdb/common/allocator.hpp"
#include "storage/ducklake_deletion_vector.hpp"
#include "storage/ducklake_puffin.hpp"
#include "common/parquet_file_scanner.hpp"
#include "duckdb/common/algorithm.hpp"
#include "duckdb/common/map.hpp"
#include "duckdb/planner/filter/constant_filter.hpp"
#include "duckdb/planner/table_filter.hpp"
#include "duckdb/common/string_util.hpp"
#include "duckdb/planner/filter/expression_filter.hpp"

namespace duckdb {

DuckLakeDeleteFilter::DuckLakeDeleteFilter() : delete_data(make_shared_ptr<DuckLakeDeleteData>()) {
}

idx_t DuckLakeDeleteData::Filter(row_t start_row_index, idx_t count, SelectionVector &result_sel,
                                 optional_idx snapshot_filter) const {
	auto entry = std::lower_bound(deleted_rows.begin(), deleted_rows.end(), start_row_index);
	if (entry == deleted_rows.end()) {
		// no filter found for this entry
		return count;
	}
	idx_t end_pos = start_row_index + count;
	auto delete_idx = NumericCast<idx_t>(entry - deleted_rows.begin());
	if (deleted_rows[delete_idx] > end_pos) {
		// nothing in this range is deleted - skip
		return count;
	}
	// we have deletes in this range
	result_sel.Initialize(STANDARD_VECTOR_SIZE);
	idx_t result_count = 0;
	bool check_snapshots = snapshot_filter.IsValid() && !snapshot_ids.empty();
	for (idx_t i = 0; i < count; i++) {
		if (delete_idx < deleted_rows.size() && start_row_index + i == deleted_rows[delete_idx]) {
			bool is_deleted = true;
			if (check_snapshots) {
				// only consider deletions where snapshot_id <= snapshot_filter
				is_deleted = snapshot_ids[delete_idx] <= snapshot_filter.GetIndex();
			}
			delete_idx++;
			if (is_deleted) {
				continue;
			}
		}
		result_sel.set_index(result_count++, i);
	}
	return result_count;
}

bool DuckLakeDeleteData::IsDeleted(idx_t position, optional_idx snapshot_filter) const {
	auto entry = std::lower_bound(deleted_rows.begin(), deleted_rows.end(), position);
	if (entry == deleted_rows.end() || *entry != position) {
		return false;
	}
	if (!snapshot_filter.IsValid() || snapshot_ids.empty()) {
		return true;
	}
	return snapshot_ids[NumericCast<idx_t>(entry - deleted_rows.begin())] <= snapshot_filter.GetIndex();
}

bool DuckLakeDeleteData::HasEmbeddedSnapshots() const {
	return !snapshot_ids.empty();
}

void DuckLakeDeleteData::TrimToSnapshot(idx_t snapshot_id) {
	idx_t kept_count = 0;
	for (idx_t i = 0; i < deleted_rows.size(); i++) {
		if (snapshot_ids[i] > snapshot_id) {
			continue;
		}
		deleted_rows[kept_count] = deleted_rows[i];
		snapshot_ids[kept_count] = snapshot_ids[i];
		kept_count++;
	}
	deleted_rows.resize(kept_count);
	snapshot_ids.resize(kept_count);
}

optional_idx DuckLakeDeleteData::GetSnapshotForPosition(idx_t position) const {
	auto it = scan_snapshot_map.find(position);
	if (it != scan_snapshot_map.end()) {
		return it->second;
	}
	return optional_idx();
}

idx_t DuckLakeDeleteFilter::Filter(row_t start_row_index, idx_t count, SelectionVector &result_sel) {
	return delete_data->Filter(start_row_index, count, result_sel, snapshot_filter);
}

DeleteFileScanResult DuckLakeDeleteFilter::ScanDeletionVectorFile(ClientContext &context,
                                                                  const DuckLakeFileData &delete_file,
                                                                  optional_idx snapshot_filter_min,
                                                                  optional_idx snapshot_filter_max) {
	auto &fs = FileSystem::GetFileSystem(context);
	auto file_handle = fs.OpenFile(delete_file.path, FileOpenFlags::FILE_FLAGS_READ);
	auto file_size = NumericCast<idx_t>(file_handle->GetFileSize());

	// a puffin file can be several times its deletion vector, so count it against memory_limit
	auto buffer = BufferAllocator::Get(context).Allocate(MaxValue<idx_t>(file_size, 1));
	file_handle->Read(buffer.get(), file_size);

	DuckLakePuffinReader reader(buffer.get(), file_size, delete_file.path);
	auto &blobs = reader.Blobs();
	if (blobs.empty()) {
		throw InvalidInputException("Deletion vector file \"%s\" does not contain any deletion vectors",
		                            delete_file.path);
	}
	idx_t snapshot_blob_count = 0;
	for (auto &blob : blobs) {
		if (blob.snapshot_id.IsValid()) {
			snapshot_blob_count++;
		}
	}

	DeleteFileScanResult result;
	if (snapshot_blob_count == 0) {
		result.has_embedded_snapshots = false;
		roaring::Roaring64Map deleted;
		for (auto &blob : blobs) {
			deleted |= reader.DecodeBlob(blob)->bitmap;
		}
		result.deleted_rows.resize(deleted.cardinality());
		deleted.toUint64Array(result.deleted_rows.data());
		return result;
	}
	if (snapshot_blob_count != blobs.size()) {
		throw InvalidInputException(
		    "Deletion vector file \"%s\" is corrupt - it mixes deletion vectors with and without a snapshot",
		    delete_file.path);
	}

	// sort the blob metadata by ascending snapshot
	auto sorted_blobs = blobs;
	std::sort(sorted_blobs.begin(), sorted_blobs.end(), [](const DuckLakePuffinBlob &a, const DuckLakePuffinBlob &b) {
		return a.snapshot_id.GetIndex() < b.snapshot_id.GetIndex();
	});

	map<idx_t, idx_t> position_to_snapshot;
	for (auto &blob : sorted_blobs) {
		auto snapshot_id = blob.snapshot_id.GetIndex();
		if (snapshot_filter_max.IsValid() && snapshot_id > snapshot_filter_max.GetIndex()) {
			break;
		}
		auto deletion_vector = reader.DecodeBlob(blob);
		for (auto position : deletion_vector->bitmap) {
			position_to_snapshot.emplace(position, snapshot_id);
		}
	}

	result.has_embedded_snapshots = true;
	for (auto &entry : position_to_snapshot) {
		if (snapshot_filter_min.IsValid() && entry.second < snapshot_filter_min.GetIndex()) {
			continue;
		}
		result.deleted_rows.push_back(entry.first);
		result.snapshot_ids.push_back(entry.second);
	}
	return result;
}

DeleteFileScanResult DuckLakeDeleteFilter::ScanDeleteFile(ClientContext &context, const DuckLakeFileData &delete_file,
                                                          optional_idx snapshot_filter_min,
                                                          optional_idx snapshot_filter_max) {
	// Check if this is a puffin deletion vector file
	if (delete_file.format == DeleteFileFormat::PUFFIN) {
		return ScanDeletionVectorFile(context, delete_file, snapshot_filter_min, snapshot_filter_max);
	}

	ParquetFileScanner scanner(context, delete_file, true);

	auto &return_types = scanner.GetTypes();
	auto &return_names = scanner.GetNames();

	// Check for valid schema, there are three possibilities:
	// 1. 2 columns: file_path (VARCHAR), pos (BIGINT) -> standard delete file
	// 2. 3 columns: file_path (VARCHAR), pos (BIGINT), _ducklake_internal_snapshot_id (BIGINT) -> delete file with
	// snapshots
	// 3. 3 columns: file_path (VARCHAR), pos (BIGINT), row (?) -> iceberg format (third column ignored)
	bool valid_two_col = return_types.size() == 2 && return_types[0].id() == LogicalTypeId::VARCHAR &&
	                     return_types[1].id() == LogicalTypeId::BIGINT;
	bool valid_three_col = return_types.size() == 3 && return_types[0].id() == LogicalTypeId::VARCHAR &&
	                       return_types[1].id() == LogicalTypeId::BIGINT;

	if (!valid_two_col && !valid_three_col) {
		throw InvalidInputException(
		    "Invalid schema contained in the delete file %s - expected file_name/position/[snapshot_id or row]",
		    delete_file.path);
	}

	// is this from ducklake?
	bool has_snapshot_id = false;
	if (return_types.size() == 3 && return_types[2].id() == LogicalTypeId::BIGINT) {
		// check if the name matches _ducklake_internal_snapshot_id
		if (return_names.size() > 2 && return_names[2] == "_ducklake_internal_snapshot_id") {
			has_snapshot_id = true;
		}
	}

	// Create snapshot filters if we have a snapshot column and filter range is specified
	if (has_snapshot_id && (snapshot_filter_min.IsValid() || snapshot_filter_max.IsValid())) {
		auto filters = make_uniq<TableFilterSet>();
		ProjectionIndex snapshot_col_idx(2); // snapshot_id is column 2

		if (snapshot_filter_min.IsValid()) {
			auto min_constant = Value::BIGINT(NumericCast<int64_t>(snapshot_filter_min.GetIndex()));
			filters->PushFilter(snapshot_col_idx,
			                    ExpressionFilter::CreateComparisonFilter(ExpressionType::COMPARE_GREATERTHANOREQUALTO,
			                                                             std::move(min_constant)));
		}
		if (snapshot_filter_max.IsValid()) {
			auto max_constant = Value::BIGINT(NumericCast<int64_t>(snapshot_filter_max.GetIndex()));
			filters->PushFilter(snapshot_col_idx,
			                    ExpressionFilter::CreateComparisonFilter(ExpressionType::COMPARE_LESSTHANOREQUALTO,
			                                                             std::move(max_constant)));
		}
		scanner.SetFilters(std::move(filters));
	}

	DataChunk scan_chunk;
	scan_chunk.Initialize(context, return_types);

	DeleteFileScanResult result;
	result.has_embedded_snapshots = has_snapshot_id;
	int64_t last_delete = -1;

	while (scanner.Scan(scan_chunk)) {
		auto positions = scan_chunk.data[1].Values<int64_t>();
		for (idx_t i = 0; i < scan_chunk.size(); i++) {
			auto position = positions[i];
			if (!position.IsValid()) {
				throw InvalidInputException("Invalid delete data - delete data cannot have NULL values");
			}
			auto row_id = position.GetValue();
			if (row_id <= last_delete) {
				throw InvalidInputException(
				    "Invalid delete data - row ids must be sorted and strictly increasing - but found %d after %d",
				    row_id, last_delete);
			}

			result.deleted_rows.push_back(row_id);
			last_delete = row_id;
		}
		if (!has_snapshot_id) {
			continue;
		}
		auto snapshot_ids = scan_chunk.data[2].Values<int64_t>();
		for (idx_t i = 0; i < scan_chunk.size(); i++) {
			auto snapshot_id = snapshot_ids[i];
			if (!snapshot_id.IsValid()) {
				throw InvalidInputException("Invalid delete data - snapshot_id cannot be NULL");
			}
			result.snapshot_ids.push_back(NumericCast<idx_t>(snapshot_id.GetValue()));
		}
	}
	return result;
}

void DuckLakeDeleteFilter::Initialize(ClientContext &context, const DuckLakeFileData &delete_file) {
	auto scan_result = ScanDeleteFile(context, delete_file, optional_idx(), optional_idx());
	delete_data->deleted_rows = std::move(scan_result.deleted_rows);
	delete_data->snapshot_ids = std::move(scan_result.snapshot_ids);
}

void DuckLakeDeleteFilter::Initialize(const DuckLakeInlinedDataDeletes &inlined_deletes) {
	Initialize(inlined_deletes.rows);
}

void DuckLakeDeleteFilter::Initialize(const set<idx_t> &deleted_rows) {
	D_ASSERT(std::is_sorted(delete_data->deleted_rows.begin(), delete_data->deleted_rows.end()));

	// Fast path: existing delete data has no per-row snapshot tracking.
	if (delete_data->snapshot_ids.empty()) {
		auto mid_idx = delete_data->deleted_rows.size();
		delete_data->deleted_rows.insert(delete_data->deleted_rows.end(), deleted_rows.begin(), deleted_rows.end());
		std::inplace_merge(delete_data->deleted_rows.begin(), delete_data->deleted_rows.begin() + mid_idx,
		                   delete_data->deleted_rows.end());
		// a row can be deleted in both stores
		delete_data->deleted_rows.erase(std::unique(delete_data->deleted_rows.begin(), delete_data->deleted_rows.end()),
		                                delete_data->deleted_rows.end());
		return;
	}

	// Merge existing deletes with inlined deletes.
	const idx_t merged_size = delete_data->deleted_rows.size() + deleted_rows.size();
	vector<idx_t> merged_rows;
	vector<idx_t> merged_snapshot_ids;
	merged_rows.reserve(merged_size);
	merged_snapshot_ids.reserve(merged_size);

	auto lhs_row_it = delete_data->deleted_rows.begin();
	auto lhs_snapshot_it = delete_data->snapshot_ids.begin();
	auto rhs_row_it = deleted_rows.begin();
	while (lhs_row_it != delete_data->deleted_rows.end() || rhs_row_it != deleted_rows.end()) {
		if (rhs_row_it == deleted_rows.end() ||
		    (lhs_row_it != delete_data->deleted_rows.end() && *lhs_row_it < *rhs_row_it)) {
			merged_rows.push_back(*lhs_row_it);
			merged_snapshot_ids.push_back(*lhs_snapshot_it);
			lhs_row_it++;
			lhs_snapshot_it++;
		} else {
			if (lhs_row_it != delete_data->deleted_rows.end() && *lhs_row_it == *rhs_row_it) {
				// the inlined delete is visible, so it replaces the delete of the same row
				lhs_row_it++;
				lhs_snapshot_it++;
			}
			merged_rows.push_back(*rhs_row_it);
			merged_snapshot_ids.push_back(0);
			rhs_row_it++;
		}
	}

	delete_data->deleted_rows = std::move(merged_rows);
	delete_data->snapshot_ids = std::move(merged_snapshot_ids);
}

//! The rows a delete file copied from the earlier files keep their dates, the range then applies to every row
static void DateCopiedDeletes(ClientContext &context, const DuckLakeDeleteScanEntry &delete_scan,
                              const DeleteFileScanResult &current_deletes, unsafe_unique_array<bool> &rows_to_scan,
                              unordered_map<idx_t, idx_t> &position_to_snapshot) {
	auto start_snapshot = delete_scan.start_snapshot.GetIndex();
	for (auto &earlier : delete_scan.earlier_delete_files) {
		bool read_before = earlier.file.path == delete_scan.previous_delete_file.path;
		auto earlier_deletes =
		    DuckLakeDeleteFilter::ScanDeleteFile(context, earlier.file, optional_idx(), earlier.snapshot_max);
		for (idx_t i = 0; i < earlier_deletes.deleted_rows.size(); i++) {
			auto delete_idx = earlier_deletes.deleted_rows[i];
			if (delete_idx >= delete_scan.row_count) {
				throw InvalidInputException(
				    "Invalid delete data - delete index read from file %s is out of range for data file %s",
				    earlier.file.path, delete_scan.file.path);
			}
			if (!rows_to_scan[delete_idx]) {
				continue;
			}
			auto snapshot =
			    earlier_deletes.has_embedded_snapshots ? earlier_deletes.snapshot_ids[i] : earlier.begin_snapshot;
			if (read_before && snapshot < start_snapshot) {
				// the view lacked the row ahead of the range
				rows_to_scan[delete_idx] = false;
				continue;
			}
			auto dated = position_to_snapshot.find(delete_idx);
			if (dated == position_to_snapshot.end()) {
				position_to_snapshot[delete_idx] = snapshot;
			} else {
				dated->second = MinValue(dated->second, snapshot);
			}
		}
	}
	for (auto delete_idx : current_deletes.deleted_rows) {
		auto dated = position_to_snapshot.find(delete_idx);
		auto snapshot = dated == position_to_snapshot.end() ? delete_scan.snapshot_id.GetIndex() : dated->second;
		if (rows_to_scan[delete_idx] && snapshot < start_snapshot) {
			throw InvalidInputException("Row %d of data file %s was deleted and became visible again before snapshot "
			                            "%d, ask for the snapshots one at a time",
			                            delete_idx, delete_scan.file.path, start_snapshot);
		}
		bool in_range = snapshot >= start_snapshot && snapshot <= delete_scan.end_snapshot.GetIndex();
		if (!in_range ||
		    (delete_scan.insert_snapshot.IsValid() && snapshot == delete_scan.insert_snapshot.GetIndex())) {
			rows_to_scan[delete_idx] = false;
		}
	}
}

void DuckLakeDeleteFilter::Initialize(ClientContext &context, const DuckLakeDeleteScanEntry &delete_scan) {
	// Scanning deletes - we need to scan the opposite (i.e. only the rows that were deleted)
	// rows_to_scan[i] = true means row i was deleted and should be returned
	auto rows_to_scan = make_unsafe_uniq_array<bool>(delete_scan.row_count);
	bool has_embedded_snapshots = false;

	auto &position_to_snapshot = delete_data->scan_snapshot_map;

	// Handle the primary deletion source (delete file OR full file delete)
	if (!delete_scan.delete_file.path.empty()) {
		// Partial delete, read deletions from the delete file
		auto current_deletes =
		    ScanDeleteFile(context, delete_scan.delete_file, delete_scan.start_snapshot, delete_scan.end_snapshot);
		// a dated file can hold the rows it copied from an undated one under one date, the files before it date them
		has_embedded_snapshots = current_deletes.has_embedded_snapshots && !delete_scan.dated_by_earlier_files;

		memset(rows_to_scan.get(), 0, sizeof(bool) * delete_scan.row_count);
		for (idx_t i = 0; i < current_deletes.deleted_rows.size(); i++) {
			auto delete_idx = current_deletes.deleted_rows[i];
			if (delete_idx >= delete_scan.row_count) {
				throw InvalidInputException(
				    "Invalid delete data - delete index read from file %s is out of range for data file %s",
				    delete_scan.delete_file.path, delete_scan.file.path);
			}
			bool has_snapshot = i < current_deletes.snapshot_ids.size();
			auto delete_snapshot = has_snapshot ? current_deletes.snapshot_ids[i] : delete_scan.snapshot_id.GetIndex();
			if (delete_scan.insert_snapshot.IsValid() && delete_snapshot == delete_scan.insert_snapshot.GetIndex()) {
				// a row deleted in the snapshot that inserted it was never visible
				continue;
			}
			rows_to_scan[delete_idx] = true;
			if (has_snapshot) {
				position_to_snapshot[delete_idx] = delete_snapshot;
			}
		}
		if (!has_embedded_snapshots && !delete_scan.earlier_delete_files.empty()) {
			DateCopiedDeletes(context, delete_scan, current_deletes, rows_to_scan, position_to_snapshot);
		}
	} else if (delete_scan.file_deleted) {
		// Full file delete, all rows are being scanned
		memset(rows_to_scan.get(), 1, sizeof(bool) * delete_scan.row_count);
		auto snapshot_id = delete_scan.snapshot_id.GetIndex();
		for (idx_t i = 0; i < delete_scan.row_count; i++) {
			position_to_snapshot[i] = snapshot_id;
		}
	} else {
		// No delete file and no full file delete
		memset(rows_to_scan.get(), 0, sizeof(bool) * delete_scan.row_count);
	}

	// Add inlined file deletions to the combined map
	if (!delete_scan.inlined_file_deletions.empty()) {
		for (auto &inlined_delete : delete_scan.inlined_file_deletions) {
			if (inlined_delete.second < delete_scan.start_snapshot.GetIndex()) {
				rows_to_scan[inlined_delete.first] = false;
				continue;
			}
			rows_to_scan[inlined_delete.first] = true;
			// Add to combined map (inlined deletions may override or add to existing)
			position_to_snapshot[inlined_delete.first] = inlined_delete.second;
		}
	}

	// a dated file and the earlier files of the view name the rows deleted before the range themselves
	bool rows_dated = has_embedded_snapshots || !delete_scan.earlier_delete_files.empty();
	if (!delete_scan.previous_delete_file.path.empty() && !rows_dated) {
		// the previous file names rows deleted before the range, its dates past its writer's cap never applied here
		auto previous_deletes = ScanDeleteFile(context, delete_scan.previous_delete_file, optional_idx(),
		                                       delete_scan.previous_delete_snapshot_max);
		// these deletes are not new - we should not scan them
		for (auto delete_idx : previous_deletes.deleted_rows) {
			if (delete_idx >= delete_scan.row_count) {
				throw InvalidInputException(
				    "Invalid delete data - delete index read from file %s is out of range for data file %s",
				    delete_scan.previous_delete_file.path, delete_scan.file.path);
			}
			rows_to_scan[delete_idx] = false;
		}
	}

	// now construct the delete filter based on the rows we want to scan
	auto &deleted = delete_data->deleted_rows;
	for (idx_t i = 0; i < delete_scan.row_count; i++) {
		if (!rows_to_scan[i]) {
			deleted.push_back(i);
		}
	}
}

void DuckLakeDeleteFilter::SetSnapshotFilter(idx_t snapshot_filter_p) {
	snapshot_filter = snapshot_filter_p;
}

void DuckLakeDeleteFilter::SkipEndedFileRows(ClientContext &context, DataChunk &scan_chunk,
                                             DataChunk &output_chunk) const {
	if (!ended_files) {
		return;
	}
	auto row_ids = scan_chunk.data[row_id_column].Values<int64_t>();
	auto snapshot_ids = scan_chunk.data[snapshot_column].Values<int64_t>();
	SelectionVector kept_rows(scan_chunk.size());
	idx_t kept_count = 0;
	for (idx_t i = 0; i < scan_chunk.size(); i++) {
		auto row_id = NumericCast<idx_t>(row_ids[i].GetValue());
		auto snapshot_id = NumericCast<idx_t>(snapshot_ids[i].GetValue());
		if (!ended_files->HoldsRow(context, data_file_id, row_id, snapshot_id)) {
			kept_rows.set_index(kept_count++, i);
		}
	}
	if (kept_count < scan_chunk.size()) {
		output_chunk.Slice(kept_rows, kept_count);
	}
}

DuckLakeEndedFiles::DuckLakeEndedFiles(vector<DuckLakeEndedFileRows> rows_p, idx_t snapshot_id)
    : rows(std::move(rows_p)), max_row_id_ends(rows.size()), snapshot_id(snapshot_id) {
	std::sort(rows.begin(), rows.end(), [](const DuckLakeEndedFileRows &left, const DuckLakeEndedFileRows &right) {
		return left.row_id_start < right.row_id_start;
	});
	SetMaxRowIdEnds(0, rows.size());
	for (auto &range : rows) {
		max_row_snapshot = MaxValue(max_row_snapshot, range.snapshot_id);
	}
}

idx_t DuckLakeEndedFiles::SetMaxRowIdEnds(idx_t begin, idx_t end) {
	if (begin >= end) {
		return 0;
	}
	auto middle = begin + (end - begin) / 2;
	auto max_row_id_end = MaxValue(SetMaxRowIdEnds(begin, middle), SetMaxRowIdEnds(middle + 1, end));
	max_row_id_ends[middle] = MaxValue(max_row_id_end, rows[middle].row_id_end);
	return max_row_id_ends[middle];
}

void DuckLakeEndedFiles::AddDeletes(const DuckLakeFileListEntry &file) {
	if (file.delete_file.path.empty() && file.inlined_file_deletions.empty()) {
		return;
	}
	auto &file_deletes = deletes[file.file_id.index];
	file_deletes.delete_file = file.delete_file;
	file_deletes.inlined_deletions = file.inlined_file_deletions;
}

bool DuckLakeEndedFiles::IsDeleted(ClientContext &context, const DuckLakeEndedFileRows &range, idx_t row_id) {
	auto entry = deletes.find(range.file_id.index);
	if (entry == deletes.end()) {
		return false;
	}
	auto &file_deletes = entry->second;
	CallOnce(file_deletes.read, [&]() {
		if (!file_deletes.delete_file.path.empty()) {
			file_deletes.filter.Initialize(context, file_deletes.delete_file);
		}
		file_deletes.filter.Initialize(file_deletes.inlined_deletions);
	});
	auto position = range.position_start + (row_id - range.row_id_start);
	return file_deletes.filter.delete_data->IsDeleted(position, snapshot_id);
}

bool DuckLakeEndedFiles::HoldsRow(ClientContext &context, idx_t begin, idx_t end, DataFileIndex file_id, idx_t row_id,
                                  optional_idx row_snapshot) {
	if (begin >= end) {
		return false;
	}
	auto middle = begin + (end - begin) / 2;
	if (max_row_id_ends[middle] <= row_id) {
		return false;
	}
	if (HoldsRow(context, begin, middle, file_id, row_id, row_snapshot)) {
		return true;
	}
	auto &range = rows[middle];
	if (range.row_id_start > row_id) {
		return false;
	}
	// DuckDB 1.4.0 to 1.4.3 gave the rows of a rewritten file the row ids of other rows, the snapshot tells them apart
	bool same_snapshot = !row_snapshot.IsValid() || row_snapshot.GetIndex() == range.snapshot_id;
	bool same_row = row_id < range.row_id_end && same_snapshot;
	// the older file is the one that the row is read from, unless the file has deleted it
	if (same_row && range.file_id.index < file_id.index && !IsDeleted(context, range, row_id)) {
		return true;
	}
	return HoldsRow(context, middle + 1, end, file_id, row_id, row_snapshot);
}

bool DuckLakeEndedFiles::HoldsRow(ClientContext &context, DataFileIndex file_id, idx_t row_id, idx_t row_snapshot) {
	if (row_snapshot > snapshot_id) {
		// a later snapshot changed the row, the version has it as the older file holds it
		return HoldsRow(context, 0, rows.size(), file_id, row_id, optional_idx());
	}
	if (DuckLakeConstants::IsTransactionLocalRowId(NumericCast<int64_t>(row_id))) {
		// rows of several transactions can have the same transaction local row id
		return false;
	}
	// none of the files holds a row that is newer than all of their rows
	return row_snapshot <= max_row_snapshot && HoldsRow(context, 0, rows.size(), file_id, row_id, row_snapshot);
}

} // namespace duckdb
