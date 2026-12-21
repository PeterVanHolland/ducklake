#include "ducklake_extension.hpp"
#include "duckdb/main/attached_database.hpp"
#include "duckdb/main/connection.hpp"
#include "duckdb/main/settings.hpp"
#include "functions/ducklake_table_functions.hpp"
#include "storage/ducklake_transaction_manager.hpp"
#include "storage/ducklake_catalog.hpp"
#include "storage/ducklake_schema_entry.hpp"
#include "storage/ducklake_table_entry.hpp"
#include "duckdb/main/database.hpp"
#include "duckdb/common/sql_identifier.hpp"
#include "common/ducklake_util.hpp"

namespace duckdb {

void DuckLakeTransactionManager::Checkpoint(ClientContext &context, bool force) {
	// The maintenance connection does not inherit the caller's transaction.
	DuckLakeTableFunctionUtil::VerifyTransactionWritable(context, ducklake_catalog);
	auto conn = make_uniq<Connection>(ducklake_catalog.GetDatabase());
	// the steps name the catalog, and its name can come to stand for another attach while they run
	conn->context->registered_state->GetOrCreate<DuckLakeCheckpointState>(DuckLakeCheckpointState::KEY,
	                                                                      ducklake_catalog);
	DuckLakeUtil::CopyExtensionSettings(context, *conn->context);
	// the errors of the steps become part of the CHECKPOINT error, which a global SET errors_as_json would nest
	Settings::Set<ErrorsAsJSONSetting>(*conn->context, SetScope::SESSION, Value::BOOLEAN(false));
	// 1. We first delete orphaned files, since the snapshots of the last writes tell which files can be orphans of
	//    this catalog, and the steps below add snapshots and expire these. An error of this step waits for the others.
	// 2. We flush inlined data, since these can generate many files, which would be important for compaction
	// 3. We expire snapshots since these can create more compaction opportunities.
	// 4. We call the compaction functions, merge_adjacent and rewrite, unclear what is the best order here.
	// 5. We clean up old files last, since these mostly result from compaction or expired snapshots.
	vector<string> checkpoint_queries;
	if (!ducklake_catalog.OnBranch() || ducklake_catalog.GetAttached().IsReadOnly()) {
		// a writable branch attach has no flush yet
		checkpoint_queries.push_back("CALL ducklake_flush_inlined_data({CATALOG})");
	}
	// the server of a REST catalog performs the maintenance that expires snapshots and deletes files
	bool expire_and_cleanup = !ducklake_catalog.IsREST();
	if (expire_and_cleanup) {
		checkpoint_queries.push_back("CALL ducklake_expire_snapshots({CATALOG})");
	}
	checkpoint_queries.push_back("CALL ducklake_merge_adjacent_files({CATALOG})");
	checkpoint_queries.push_back("CALL ducklake_rewrite_data_files({CATALOG})");
	if (expire_and_cleanup) {
		checkpoint_queries.push_back("CALL ducklake_cleanup_old_files({CATALOG})");
	}

	auto run_step = [&](const string &query) {
		auto checkpoint_query = StringUtil::Replace(
		    query, "{CATALOG}", SQLString::ToString(ducklake_catalog.GetName().GetIdentifierName()));
		return conn->Query(checkpoint_query);
	};
	unique_ptr<QueryResult> orphan_result;
	if (expire_and_cleanup) {
		orphan_result = run_step("CALL ducklake_delete_orphaned_files({CATALOG})");
	}
	for (const auto &query : checkpoint_queries) {
		run_step(query)->ThrowIfError("Failed to perform CHECKPOINT; in DuckLake:  ");
	}
	if (orphan_result) {
		orphan_result->ThrowIfError("Failed to perform CHECKPOINT; in DuckLake:  ");
	}
}

} // namespace duckdb
