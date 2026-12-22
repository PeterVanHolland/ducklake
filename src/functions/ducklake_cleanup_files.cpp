#include "functions/ducklake_table_functions.hpp"
#include "duckdb/catalog/catalog.hpp"
#include "duckdb/common/file_system.hpp"

#include "duckdb/common/string.hpp"
#include "duckdb/common/types/timestamp.hpp"
#include "storage/ducklake_catalog.hpp"
#include "storage/ducklake_pending_files.hpp"
#include "storage/ducklake_transaction.hpp"

namespace duckdb {

struct CleanupBindData : public MetadataBindData {
	explicit CleanupBindData(DuckLakeCatalog &catalog, CleanupType type) : catalog(catalog), type(type) {
	}

	string GetFunctionName() const {
		switch (type) {
		case CleanupType::OLD_FILES:
			return "ducklake_cleanup_old_files";
		case CleanupType::ORPHANED_FILES:
			return "ducklake_delete_orphaned_files";
		default:
			throw InternalException("Unknown Cleanup type for GetFunctionName()");
		}
	}

	DuckLakeCatalog &catalog;
	//! The old files to remove
	vector<DuckLakeFileForCleanup> files;
	//! Whether the call looks for orphaned files, which it does when it runs
	bool find_orphans = false;
	//! If we are going to delete the files for real or not
	bool dry_run = false;

	CleanupType type;
	string timestamp_filter;
};

static unique_ptr<FunctionData> CleanupBind(ClientContext &context, TableFunctionBindInput &input,
                                            vector<LogicalType> &return_types, vector<Identifier> &names,
                                            CleanupType type) {
	auto &ducklake_catalog = DuckLakeBaseMetadataFunction::GetCatalog(context, input);
	auto result = make_uniq<CleanupBindData>(ducklake_catalog, type);

	const auto older_than_default = ducklake_catalog.GetConfigOption<string>("delete_older_than", {}, "2 days");

	result->dry_run = DuckLakeTableFunctionUtil::GetBooleanOption(input, "dry_run", false);
	if (!result->dry_run) {
		DuckLakeTableFunctionUtil::VerifyMaintenanceWrite(context, ducklake_catalog);
	}
	bool cleanup_all = DuckLakeTableFunctionUtil::GetBooleanOption(input, "cleanup_all", false);
	Value older_than;
	bool has_timestamp = DuckLakeTableFunctionUtil::TryGetTimestampOption(input, "older_than", older_than);
	if ((cleanup_all == has_timestamp && cleanup_all == true) ||
	    (cleanup_all == has_timestamp && cleanup_all == false && older_than_default.empty())) {
		throw InvalidInputException(
		    "%s: either cleanup_all OR older_than must be specified.\nYou can also set a default value for file "
		    "deletion via e.g., CALL ducklake.set_option('delete_older_than', '1 week');",
		    result->GetFunctionName());
	}

	if (has_timestamp) {
		auto from_timestamp = older_than.GetValue<timestamp_tz_t>();
		result->timestamp_filter = DuckLakeTableFunctionUtil::FormatTimestampISO8601(timestamp_t(from_timestamp.value));
	} else if (!cleanup_all && !older_than_default.empty()) {
		result->timestamp_filter =
		    DuckLakeTableFunctionUtil::FormatTimestampOlderThan("delete_older_than", older_than_default);
	}

	// orphans belong to no table, so only the global auto_compact option can turn their cleanup off
	bool skip_cleanup = type == CleanupType::ORPHANED_FILES && !ducklake_catalog.AutoCompactEnabled();
	if (!skip_cleanup) {
		auto &transaction = DuckLakeTransaction::Get(context, ducklake_catalog);
		if (type == CleanupType::OLD_FILES && !result->dry_run && transaction.ExpiredSnapshotsInMetadataTransaction()) {
			throw InvalidInputException("%s cannot delete files in a transaction that expired snapshots, since a "
			                            "rollback of the expiry would keep the snapshots without their files. Commit "
			                            "the expiry first",
			                            result->GetFunctionName());
		}
		if (type == CleanupType::ORPHANED_FILES && transaction.MigratedCatalog()) {
			throw InvalidInputException("%s cannot run in the transaction that migrated the DuckLake, since it "
			                            "reads the committed catalog for the files of other transactions. Commit "
			                            "the migration first",
			                            result->GetFunctionName());
		}
		if (type == CleanupType::ORPHANED_FILES) {
			result->find_orphans = true;
		} else {
			result->files = transaction.GetMetadataManager().GetOldFilesForCleanup(context, result->timestamp_filter);
			for (auto &file : result->files) {
				result->rows.push_back({Value(file.path)});
			}
		}
	}

	return_types.emplace_back(LogicalType::VARCHAR);
	names.emplace_back("path");

	return std::move(result);
}
static unique_ptr<FunctionData> DuckLakeCleanupOldFilesBind(ClientContext &context, TableFunctionBindInput &input,
                                                            vector<LogicalType> &return_types,
                                                            vector<Identifier> &names) {
	return CleanupBind(context, input, return_types, names, CleanupType::OLD_FILES);
}

static unique_ptr<FunctionData> DuckLakeCleanupOrphanedFilesBind(ClientContext &context, TableFunctionBindInput &input,
                                                                 vector<LogicalType> &return_types,
                                                                 vector<Identifier> &names) {
	return CleanupBind(context, input, return_types, names, CleanupType::ORPHANED_FILES);
}

static void RemoveFiles(ClientContext &context, const vector<DuckLakeFileForCleanup> &files) {
	auto &fs = FileSystem::GetFileSystem(context);
	vector<string> paths;
	paths.reserve(files.size());
	for (const auto &file : files) {
		paths.push_back(file.path);
	}
	fs.RemoveFiles(paths);
}

void DuckLakeCleanupExecute(ClientContext &context, TableFunctionInput &data_p, DataChunk &output) {
	auto &data = data_p.bind_data->Cast<CleanupBindData>();
	auto &state = data_p.global_state->Cast<DuckLakeRunOnceState>();
	if (data.type == CleanupType::ORPHANED_FILES) {
		if (!state.executed && data.find_orphans) {
			// orphans are chosen and removed in one step, a file that a statement adds in between would be lost
			unique_lock<mutex> removal_lock;
			auto &metadata_manager = DuckLakeTransaction::Get(context, data.catalog).GetMetadataManager();
			auto files = metadata_manager.GetOrphanFilesForCleanup(data.timestamp_filter, removal_lock);
			if (!data.dry_run) {
				// a client that wrote one of the files cannot commit it from here on
				vector<string> canonical_paths;
				canonical_paths.reserve(files.size());
				for (auto &file : files) {
					canonical_paths.push_back(file.canonical_path);
				}
				DuckLakePendingFiles::MarkRemoved(context, canonical_paths);
				RemoveFiles(context, files);
			}
			for (auto &file : files) {
				state.rows.push_back({Value(file.path)});
			}
		}
		state.executed = true;
		DuckLakeBaseMetadataFunction::ScanRows(state.rows, state.offset, output);
		return;
	}
	if (state.offset >= data.files.size()) {
		return;
	}
	if (!state.executed && !data.dry_run) {
		RemoveFiles(context, data.files);
		if (data.type == CleanupType::OLD_FILES) {
			// If we are removing old files, we need to remove them from the catalog
			DuckLakeTransaction::Get(context, data.catalog).RemoveFilesScheduledForCleanup(data.files);
		}
		state.executed = true;
	}
	DuckLakeBaseMetadataFunction::ScanRows(data.rows, state.offset, output);
}

static FunctionSignature CleanupSignature() {
	auto signature = FunctionSignature().AddPositionalOnly("catalog", LogicalType::VARCHAR);
	signature.WithTypedKwargs("options", [](TypedKwargs &options) {
		options.Add("older_than", LogicalType::TIMESTAMP_TZ)
		    .Add("cleanup_all", LogicalType::BOOLEAN)
		    .Add("dry_run", LogicalType::BOOLEAN);
	});
	return signature;
}

DuckLakeCleanupOldFilesFunction::DuckLakeCleanupOldFilesFunction()
    : TableFunction("ducklake_cleanup_old_files", CleanupSignature(), DuckLakeCleanupExecute,
                    DuckLakeCleanupOldFilesBind, DuckLakeRunOnceState::Init) {
}

DuckLakeCleanupOrphanedFilesFunction::DuckLakeCleanupOrphanedFilesFunction()
    : TableFunction("ducklake_delete_orphaned_files", CleanupSignature(), DuckLakeCleanupExecute,
                    DuckLakeCleanupOrphanedFilesBind, DuckLakeRunOnceState::Init) {
}

} // namespace duckdb
