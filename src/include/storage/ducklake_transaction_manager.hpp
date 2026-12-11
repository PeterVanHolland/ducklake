//===----------------------------------------------------------------------===//
//                         DuckDB
//
// storageducklake_transaction_manager.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/transaction/transaction_manager.hpp"
#include "duckdb/main/attached_database.hpp"
#include "storage/ducklake_transaction.hpp"
#include "storage/ducklake_catalog.hpp"

namespace duckdb {

class DuckLakeTransactionManager;

//! The transaction managers of the DuckLakes of a database instance, a detached DuckLake stays while it is in use
struct DuckLakeTransactionManagers : public ObjectCacheEntry {
	mutex lock;
	vector<reference<DuckLakeTransactionManager>> managers;

	static string ObjectType() {
		return "ducklake_transaction_managers";
	}
	string GetObjectType() override {
		return ObjectType();
	}
	optional_idx GetEstimatedCacheMemory() const override {
		return optional_idx();
	}
};

class DuckLakeTransactionManager : public TransactionManager {
public:
	DuckLakeTransactionManager(AttachedDatabase &db_p, DuckLakeCatalog &ducklake_catalog);
	~DuckLakeTransactionManager() override;

	Transaction &StartTransaction(ClientContext &context) override;
	ErrorData CommitTransaction(ClientContext &context, Transaction &transaction) override;
	void RollbackTransaction(Transaction &transaction) override;

	void Checkpoint(ClientContext &context, bool force = false) override;
	//! The files written by the open transactions of every DuckLake of the database instance
	void GetWrittenFiles(vector<string> &result);

private:
	//! The open transactions of this attachment, and the attached database when it has any
	void GetOpenTransactions(vector<shared_ptr<AttachedDatabase>> &databases,
	                         vector<shared_ptr<DuckLakeTransaction>> &result);
	//! Takes the transaction out, it is destroyed after the lock as its metadata connection can end one of ours
	shared_ptr<DuckLakeTransaction> RemoveTransaction(Transaction &transaction);

	DuckLakeCatalog &ducklake_catalog;
	shared_ptr<DuckLakeTransactionManagers> managers;
	mutex transaction_lock;
	reference_map_t<Transaction, shared_ptr<DuckLakeTransaction>> transactions;
	bool get_snapshot = true;
};

} // namespace duckdb
