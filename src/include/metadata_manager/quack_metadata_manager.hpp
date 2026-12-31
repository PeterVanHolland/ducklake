//===----------------------------------------------------------------------===//
//                         DuckDB
//
// metadata_manager/quack_metadata_manager.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/storage/object_cache.hpp"
#include "storage/ducklake_metadata_manager.hpp"

namespace duckdb {

//! The server session of a Quack metadata catalog, shared by the DuckLakes of the instance that use the catalog
struct DuckLakeQuackSession : public ObjectCacheEntry {
	//! Serializes the statements of these DuckLakes on the session
	std::recursive_mutex lock;
	//! Whether a failed rollback left the session in a transaction
	bool in_transaction = false;

	static string ObjectType() {
		return "ducklake_quack_session";
	}
	string GetObjectType() override {
		return ObjectType();
	}
	optional_idx GetEstimatedCacheMemory() const override {
		return optional_idx();
	}
};

class QuackMetadataManager : public DuckLakeMetadataManager {
public:
	explicit QuackMetadataManager(DuckLakeTransaction &transaction);

	static unique_ptr<DuckLakeMetadataManager> Create(DuckLakeTransaction &transaction) {
		return make_uniq<QuackMetadataManager>(transaction);
	}

	bool SupportsAppender() const override {
		return false;
	}
	bool DroppedTablesStayReadable() const override {
		return false;
	}
	bool CommitsEachStatement() const override {
		return true;
	}
	void ProbeServerCapabilities() override;
	bool ProbeMetadataColumns() override;
	bool IsRetryableCommitError(const string &message) const override;
	void CheckInlinedDataReadError(QueryResult &result, const Identifier &inlined_table_name) override;
	bool CanSkipSnapshotFetch(const TransactionChangeInformation &changes) const override;
	void FlushChangesServerSide(ClientContext &context, DuckLakeTransaction &transaction,
	                            DuckLakeSnapshot transaction_snapshot,
	                            const TransactionChangeInformation &transaction_changes,
	                            const DuckLakeRetryConfig &retry_config) override;
	using DuckLakeMetadataManager::Query;
	unique_ptr<QueryResult> Execute(DuckLakeSnapshot snapshot, string &query) override;
	unique_ptr<QueryResult> ExecuteInTransaction(string &query) override;
	unique_ptr<QueryResult> Query(string &query) override;
	unique_ptr<QueryResult> AttachMetadata(const string &attach_query) override;
	void ClearCache() override;

	bool MetadataExists() override;
	bool ListsInlinedDeletionTables() const override {
		return true;
	}
	unordered_set<string> ListMetadataTables(const string &prefix) override;

protected:
	string MetadataExistsQuery() const override;
	string CastStatsToTarget(const string &stats, const LogicalType &type, StatsCastType cast_type) override;
	string SnapshotTimeSql() const override {
		// the server's clock, the commit batch runs in a new server transaction
		return "NOW()";
	}

	static constexpr idx_t ROLLBACK_ATTEMPTS = 3;

	void RollbackFailedTransaction() override;
	unique_ptr<QueryResult> QueryServer(const string &query);
	//! Rolls the session of the metadata server back, returns the failure when it stays in its transaction
	unique_ptr<QueryResult> RollbackServerTransaction();
	DuckLakeQuackSession &SessionState();
	shared_ptr<DuckLakeQuackSession> session_state;
};

} // namespace duckdb
