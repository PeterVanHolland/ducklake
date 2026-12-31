#include "metadata_manager/quack_metadata_manager.hpp"
#include "common/ducklake_row_helpers.hpp"
#include "common/ducklake_util.hpp"
#include "duckdb/catalog/catalog.hpp"
#include "duckdb/main/connection.hpp"
#include "duckdb/main/settings.hpp"
#include "rest/ducklake_rest_server.hpp"
#include "storage/ducklake_catalog.hpp"
#include "storage/ducklake_staged_commit.hpp"
#include "storage/ducklake_stats.hpp"
#include "storage/ducklake_transaction.hpp"
#include "storage/ducklake_transaction_changes.hpp"
#include "storage/ducklake_transaction_state.hpp"

namespace duckdb {

QuackMetadataManager::QuackMetadataManager(DuckLakeTransaction &transaction) : DuckLakeMetadataManager(transaction) {
}

unique_ptr<QueryResult> QuackMetadataManager::Query(string &query) {
	auto &ducklake_catalog = transaction.GetCatalog();
	lock_guard<std::recursive_mutex> guard(ducklake_catalog.GetMetadataQueryLock());
	auto schema_identifier = SQLQuotedIdentifier::ToString(ducklake_catalog.MetadataSchemaName());
	SubstituteCatalogPlaceholders(query, schema_identifier);

	auto metadata_catalog_name_literal =
	    SQLString::ToString(ducklake_catalog.MetadataDatabaseName().GetIdentifierName());
	auto wrapper = StringUtil::Format("CALL system.main.quack_query_by_name(%s, %s)", metadata_catalog_name_literal,
	                                  SQLString(query));
	return QueryClient(std::move(wrapper));
}

unique_ptr<QueryResult> QuackMetadataManager::QueryClient(string query) {
	lock_guard<std::recursive_mutex> guard(transaction.GetCatalog().GetMetadataQueryLock());
	auto result = transaction.ExecuteRaw(std::move(query));
	if (result->HasError()) {
		RestartClientTransaction();
	}
	return result;
}

void QuackMetadataManager::RestartClientTransaction() {
	string reset = "ROLLBACK; BEGIN TRANSACTION;";
	transaction.ExecuteRaw(reset);
}

unique_ptr<QueryResult> QuackMetadataManager::AttachMetadata(const string &attach_query) {
	auto query = attach_query;
	SubstituteCatalogPlaceholders(query);
	Connection fresh_conn(transaction.GetCatalog().GetDatabase());
	// the attach error becomes part of the error of the DuckLake attach, which a global SET errors_as_json would nest
	Settings::Set<ErrorsAsJSONSetting>(*fresh_conn.context, SetScope::SESSION, Value::BOOLEAN(false));
	auto result = fresh_conn.Query(query);

	for (idx_t attempt = 0; attempt < 5 && result->HasError(); attempt++) {
		auto raw_message = result->GetErrorObject().RawMessage();
		const bool retryable = StringUtil::Contains(raw_message, "Invalid connection id") ||
		                       StringUtil::Contains(raw_message, "Couldn't connect to server") ||
		                       StringUtil::Contains(raw_message, "Failed to send message");
		if (!retryable) {
			break;
		}
		result = fresh_conn.Query(query);
	}
	return std::move(result);
}

unique_ptr<QueryResult> QuackMetadataManager::Execute(DuckLakeSnapshot snapshot, string &query) {
	// the server commits each statement on its own, so the statements run in a server transaction
	SubstituteTransactionPlaceholders(snapshot, query);
	return ExecuteInTransaction(query);
}

unique_ptr<QueryResult> QuackMetadataManager::ExecuteInTransaction(string &query) {
	// hold the lock through the rollback
	lock_guard<std::recursive_mutex> guard(transaction.GetCatalog().GetMetadataQueryLock());
	return DuckLakeMetadataManager::ExecuteInTransaction(query);
}

string QuackMetadataManager::MetadataExistsQuery() const {
	// another database can hold another DuckLake, and the listing of an attached DuckLake waits for the metadata
	return "SELECT COUNT(*) FROM information_schema.tables WHERE table_catalog = current_database() "
	       "AND table_name = 'ducklake_metadata' AND table_schema = {METADATA_SCHEMA_NAME_LITERAL}";
}

string QuackMetadataManager::CastStatsToTarget(const string &stats, const LogicalType &type, StatsCastType cast_type) {
	if (RequiresValueComparison(type)) {
		return DuckLakeMetadataManager::CastStatsToTarget(stats, type, cast_type);
	}
	// the server compares text under its own default collation, the bounds are in byte order
	return DuckLakeUtil::WithBinaryCollation(stats);
}

unordered_set<string> QuackMetadataManager::ListMetadataTables(const string &prefix) {
	// duckdb_tables() builds a row for every table on the server
	string query = "SELECT table_name FROM duckdb_tables() WHERE database_name = current_database() "
	               "AND schema_name = {METADATA_SCHEMA_NAME_LITERAL} AND starts_with(table_name, '" +
	               prefix + "')";
	return ReadTableNames(*Query(query));
}

bool QuackMetadataManager::HasMetadataTable(const string &table_name) {
	// the metadata catalog lists no schema or table that was created since it was loaded
	if (FindMetadataSchema() && DuckLakeMetadataManager::HasMetadataTable(table_name)) {
		return true;
	}
	if (ServerRunsInProcess()) {
		// without the optimizer the listing would ask this DuckLake as well, which waits for it
		return false;
	}
	string query = "SELECT table_name FROM information_schema.tables WHERE table_catalog = current_database() "
	               "AND lower(table_schema) = lower({METADATA_SCHEMA_NAME_LITERAL})";
	return ReadTableNames(*Query(query)).count(table_name) > 0;
}

optional_ptr<SchemaCatalogEntry> QuackMetadataManager::FindMetadataSchema() {
	auto &catalog = transaction.GetCatalog();
	return Catalog::GetSchema(*transaction.GetConnection().context, catalog.MetadataDatabaseName(),
	                          catalog.MetadataSchemaName(), OnEntryNotFound::RETURN_NULL);
}

bool QuackMetadataManager::ServerRunsInProcess() {
	// quack_connection_id sets its value in one row only
	string session = "SELECT NULL FROM system.main.quack_active_connections() WHERE connection_id = "
	                 "(SELECT system.main.quack_connection_id({METADATA_CATALOG_NAME_LITERAL}))";
	SubstituteCatalogPlaceholders(session);
	return QueryClient(std::move(session))->RowCount() > 0;
}

bool QuackMetadataManager::ServerCanWaitForProcess() {
	string clients = "SELECT NULL FROM system.main.quack_active_connections() LIMIT 1";
	if (!DuckLakeRESTServerRegistry::Get().HasServers() && QueryClient(std::move(clients))->RowCount() == 0) {
		return false;
	}
	// a database that is attached in the server's process can be a client of a server in this one
	string databases = "SELECT 1 FROM duckdb_databases() WHERE type IN ('ducklake', 'quack')";
	auto result = Query(databases);
	return result->HasError() || result->RowCount() > 0;
}

void QuackMetadataManager::ClearCache() {
	auto &catalog = transaction.GetCatalog();
	if ((catalog.IsInitialized() || catalog.SharesMetadataCatalog()) && ServerCanWaitForProcess()) {
		// the server would list the DuckLakes attached here, which send queries over the connection that waits
		return;
	}
	lock_guard<std::recursive_mutex> guard(catalog.GetMetadataQueryLock());
	// quack_clear_cache would also wait for the servers of all other attached Quack catalogs
	string refresh = "CALL system.main.quack_query_by_name({METADATA_CATALOG_NAME_LITERAL}, 'SELECT 1', "
	                 "refresh_catalog := true)";
	SubstituteCatalogPlaceholders(refresh);
	QueryClient(std::move(refresh));
	try {
		transaction.GetConnection().context->RunFunctionInTransaction([&]() { FindMetadataSchema(); });
	} catch (...) { // NOLINT
		// the next lookup loads the catalog
		RestartClientTransaction();
	}
}

bool QuackMetadataManager::ProbeMetadataColumns() {
	// duckdb_columns() lists every column of the server's metadata schema, so one statement serves every probe
	return ProbeMetadataColumnsFromListing(
	    "SELECT table_name, column_name FROM duckdb_columns() WHERE database_name = current_database() "
	    "AND schema_name = {METADATA_SCHEMA_NAME_LITERAL} ORDER BY table_name, column_index");
}

bool QuackMetadataManager::IsRetryableCommitError(const string &message) const {
	// a reset or a drop of the attached branch takes the inlined tables of the batch, the next attempt finds it gone
	if (transaction.GetCatalog().OnBranch() && StringUtil::Contains(message, "ducklake_inlined_data_") &&
	    (StringUtil::Contains(message, "does not exist") ||
	     StringUtil::Contains(message, "Attempting to modify table"))) {
		return true;
	}
	return DuckLakeMetadataManager::IsRetryableCommitError(message);
}

void QuackMetadataManager::CheckInlinedDataReadError(QueryResult &result, const Identifier &inlined_table_name) {
	auto &catalog = transaction.GetCatalog();
	if (catalog.OnBranch() && result.HasError() && StringUtil::Contains(result.GetError(), "does not exist")) {
		// a reset or a drop of the attached branch takes its inlined tables between two reads of a statement
		vector<DuckLakeBranchInfo> branches;
		auto executor = [&](string query) {
			return Query(query);
		};
		if (DuckLakeTransactionState::TryListBranches(executor, branches) &&
		    !DuckLakeBranchChain::FindBranch(branches, catalog.AttachedBranchId())) {
			catalog.VerifyAttachedBranch(branches);
		}
	}
	DuckLakeMetadataManager::CheckInlinedDataReadError(result, inlined_table_name);
}

void QuackMetadataManager::ProbeServerCapabilities() {
	auto &catalog = transaction.GetCatalog();
	auto other = catalog.GetMetadataCatalogUser();
	if (other && ServerCanWaitForProcess()) {
		// a listing of the functions asks every DuckLake there, and the other one here has asked the same server
		catalog.SetRetrialsServerSide(other->GetCatalog().Cast<DuckLakeCatalog>().RetrialsServerSide());
		return;
	}
	// Check whether the quack server has the ducklake_commit function loaded (i.e. the ducklake
	// extension is available server-side).
	string probe = "SELECT 1 FROM duckdb_functions() WHERE function_name = 'ducklake_commit' LIMIT 1";
	auto result = Query(probe);
	if (!result || result->HasError()) {
		// LCOV_EXCL_START
		return;
		// LCOV_EXCL_STOP
	}
	if (result->RowCount() > 0) {
		catalog.SetRetrialsServerSide(true);
	}
}

//! Whether the commit has to take the client-side path
static bool RequiresClientSideCommit(DuckLakeTransaction &transaction) {
	// the server-side commit cannot create inlined-data tables, delete flushed inlined data, rewrite delete files,
	// expire snapshots or read the snapshots of a cherry pick or a revert, and it commits on main
	return transaction.GetRequiresNewInlinedTable() || !transaction.GetFlushedInlinedTables().empty() ||
	       !transaction.GetFlushedInlinedFileDeletions().empty() ||
	       transaction.GetLocalChanges().HasDatedNewDeletes() || transaction.ExpiresSnapshotsOnCommit() ||
	       transaction.HasPickedCommits() || transaction.GetCatalog().OnBranch();
}

//! Whether the commit writes inlined file deletions, which create the deletion table of a table on first use
static bool HasNewInlinedFileDeletes(DuckLakeTransaction &transaction) {
	for (auto &entry : transaction.GetLocalChanges().Changes()) {
		if (entry.second.new_inlined_file_deletes) {
			return true;
		}
	}
	return false;
}

bool QuackMetadataManager::CanSkipSnapshotFetch(const TransactionChangeInformation &changes) const {
	if (RequiresClientSideCommit(transaction)) {
		return false;
	}
	return ExecuteRetrialsServerSide() && changes.IsDataOnly();
}

void QuackMetadataManager::FlushChangesServerSide(ClientContext &context, DuckLakeTransaction &flush_transaction,
                                                  DuckLakeSnapshot transaction_snapshot,
                                                  const TransactionChangeInformation &transaction_changes,
                                                  const DuckLakeRetryConfig &retry_config) {
	if (!transaction_changes.IsDataOnly() || RequiresClientSideCommit(flush_transaction)) {
		flush_transaction.RunCommitLoop(context, transaction_snapshot, transaction_changes, retry_config);
		return;
	}
	string batch;
	try {
		transaction.GetCatalog().EnsureCommitInfoProvided(flush_transaction.GetCommitInfo());
		DuckLakeStagedCommit staged;
		batch = staged.Build(context, flush_transaction, transaction_snapshot, retry_config);
	} catch (std::exception &) {
		// the server never sees this commit, so its files are only removed here
		try {
			flush_transaction.CleanupFiles();
		} catch (std::exception &) { // NOLINT
		}
		throw;
	}
	unique_ptr<QueryResult> result;
	{
		annotated_shared_lock<StorageLock> attempt_guard(transaction.GetCatalog().GetCommitAttemptLock(),
		                                                 std::defer_lock);
		// a commit without retries does not wait, it can need the snapshot id that the expiry takes
		if (retry_config.max_retry_count > 0) {
			// the attempts of the server share the lock as well, no transaction is open there that the wait could block
			attempt_guard.lock();
		}
		result = Query(batch);
	}
	if (!result) {
		throw IOException("Failed to invoke server-side ducklake_commit: empty result");
	}
	if (result->HasError()) {
		auto &error = result->GetErrorObject();
		if (DuckLakeTransactionState::CommitMayHaveBeenPublished(error)) {
			// the server did not answer, or its checkpoint failed after it committed
			flush_transaction.ReportCommitOutcome(DuckLakeCommitOutcome::PUBLICATION_UNKNOWN);
		} else if (!DuckLakeTransactionState::IsCommitRejection(error)) {
			// a commit that was sent and that the commit function did not reject may have been published
			flush_transaction.ReportCommitOutcome(DuckLakeCommitOutcome::PUBLICATION_UNKNOWN);
			// an internal error keeps its type and its text
			if (error.Type() != ExceptionType::INTERNAL) {
				result->SetError(ErrorOfCommitOutcome(DuckLakeCommitOutcome::PUBLICATION_UNKNOWN, error));
			}
		}
	}
	result->ThrowIfError("Failed to invoke server-side ducklake_commit: ");
	// the server answered: the commit is published, also if applying its answer fails
	flush_transaction.ReportCommitOutcome(DuckLakeCommitOutcome::PUBLISHED);
	auto row = result->begin();
	if (row == result->end()) {
		throw IOException("Server-side ducklake_commit returned no rows");
	}
	flush_transaction.GetCatalog().SetCommittedSnapshotId(AsIdx(*row, 0));
	flush_transaction.ApplyServerSideCommit(AsIdx(*row, 1));
	if (OptBoolFalse(*row, 2)) {
		// With quack we need to clear up superseded inlines tables on the client side to avoid dangling caching
		// references
		// LCOV_EXCL_START
		flush_transaction.DropEmptySupersededInlinedTablesClientSide();
		// LCOV_EXCL_STOP
	}
	// reloading the remote catalog costs a scan of every table on the server, so only after a table can be new
	if (HasNewInlinedFileDeletes(flush_transaction)) {
		ClearCache();
	}
}

bool QuackMetadataManager::MetadataExists() {
	auto query = MetadataExistsQuery();
	auto result = Query(query);
	result->ThrowIfError("Failed to probe DuckLake metadata: ");
	auto chunk = result->Fetch();
	if (!chunk || chunk->size() == 0) {
		// LCOV_EXCL_START
		return false;
		// LCOV_EXCL_STOP
	}
	return chunk->GetValue(0, 0).GetValue<int64_t>() > 0;
}

} // namespace duckdb
