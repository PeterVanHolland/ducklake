//===----------------------------------------------------------------------===//
//                         DuckDB
//
// metadata_manager/quack_metadata_manager.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "storage/ducklake_metadata_manager.hpp"

namespace duckdb {
class SchemaCatalogEntry;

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
	bool HasMetadataTable(const string &table_name) override;

protected:
	string MetadataExistsQuery() const override;
	string CastStatsToTarget(const string &stats, const LogicalType &type, StatsCastType cast_type) override;
	string SnapshotTimeSql() const override {
		// the server's clock, the commit batch runs in a new server transaction
		return "NOW()";
	}

private:
	//! Runs a statement of this process, an error restarts the transaction that the connection is in
	unique_ptr<QueryResult> QueryClient(string query);
	void RestartClientTransaction();
	//! The metadata schema in the metadata catalog, null when it was created since the catalog was loaded
	optional_ptr<SchemaCatalogEntry> FindMetadataSchema();
	//! Whether the metadata server runs in this process and lists the DuckLakes attached here
	bool ServerRunsInProcess();
	//! Whether the metadata server can wait for the DuckLakes attached here while it lists its databases
	bool ServerCanWaitForProcess();
};

} // namespace duckdb
