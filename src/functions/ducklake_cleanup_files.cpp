#include "functions/ducklake_table_functions.hpp"
#include "duckdb/catalog/catalog.hpp"

#include "duckdb/common/string.hpp"
#include "duckdb/common/types/timestamp.hpp"
#include "storage/ducklake_catalog.hpp"
#include "storage/ducklake_file_cleanup.hpp"
#include "storage/ducklake_transaction.hpp"

namespace duckdb {

struct CleanupBindData : public TableFunctionData {
	explicit CleanupBindData(DuckLakeCatalog &catalog, CleanupType type) : catalog(catalog), cleanup(type) {
	}

	DuckLakeCatalog &catalog;
	DuckLakeFileCleanup cleanup;
	//! If we are going to delete the files for real or not
	bool dry_run = false;
};

static unique_ptr<FunctionData> CleanupBind(ClientContext &context, TableFunctionBindInput &input,
                                            vector<LogicalType> &return_types, vector<Identifier> &names,
                                            CleanupType type) {
	auto &ducklake_catalog = DuckLakeBaseMetadataFunction::GetCatalog(context, input);
	auto result = make_uniq<CleanupBindData>(ducklake_catalog, type);
	auto &cleanup = result->cleanup;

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
		    cleanup.FunctionName());
	}

	if (has_timestamp) {
		auto from_timestamp = older_than.GetValue<timestamp_tz_t>();
		cleanup.older_than = DuckLakeTableFunctionUtil::FormatTimestampISO8601(timestamp_t(from_timestamp.value));
	} else if (!cleanup_all && !older_than_default.empty()) {
		cleanup.older_than =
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
			                            cleanup.FunctionName());
		}
		if (type == CleanupType::ORPHANED_FILES && transaction.MigratedCatalog()) {
			throw InvalidInputException("%s cannot run in the transaction that migrated the DuckLake, since it "
			                            "reads the committed catalog for the files of other transactions. Commit "
			                            "the migration first",
			                            cleanup.FunctionName());
		}
		transaction.GetMetadataManager().GetFilesForCleanup(context, cleanup);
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

void DuckLakeCleanupExecute(ClientContext &context, TableFunctionInput &data_p, DataChunk &output) {
	auto &data = data_p.bind_data->Cast<CleanupBindData>();
	auto &state = data_p.global_state->Cast<DuckLakeRunOnceState>();
	if (!state.executed) {
		auto cleanup = data.cleanup;
		if (!data.dry_run && !cleanup.files.empty()) {
			DuckLakeTransaction::Get(context, data.catalog).CleanUpFiles(context, cleanup);
		}
		for (auto &file : cleanup.files) {
			state.rows.push_back({Value(file.path)});
		}
		state.executed = true;
	}
	DuckLakeBaseMetadataFunction::ScanRows(state.rows, state.offset, output);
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
