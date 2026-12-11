#include "storage/ducklake_transaction_manager.hpp"
#include "duckdb/main/attached_database.hpp"

#include "duckdb/main/settings.hpp"

namespace duckdb {

DuckLakeTransactionManager::DuckLakeTransactionManager(AttachedDatabase &db_p, DuckLakeCatalog &ducklake_catalog)
    : TransactionManager(db_p), ducklake_catalog(ducklake_catalog) {
	managers = db_p.GetDatabase().GetObjectCache().GetOrCreate<DuckLakeTransactionManagers>(
	    DuckLakeTransactionManagers::ObjectType());
	lock_guard<mutex> guard(managers->lock);
	managers->managers.push_back(*this);
}

DuckLakeTransactionManager::~DuckLakeTransactionManager() {
	lock_guard<mutex> guard(managers->lock);
	auto &list = managers->managers;
	for (idx_t i = 0; i < list.size(); i++) {
		if (&list[i].get() == this) {
			list.erase_at(i);
			break;
		}
	}
}

Transaction &DuckLakeTransactionManager::StartTransaction(ClientContext &context) {
	auto transaction = make_shared_ptr<DuckLakeTransaction>(ducklake_catalog, *this, context);
	transaction->Start();
	if (Settings::Get<ImmediateTransactionModeSetting>(context) && get_snapshot && ducklake_catalog.IsInitialized() &&
	    !context.registered_state->Get<DuckLakeInternalConnectionState>(DuckLakeInternalConnectionState::KEY)) {
		get_snapshot = false;
		// no snapshot loaded yet for this transaction - load it
		transaction->GetSnapshot();
		get_snapshot = true;
	}
	auto &result = *transaction;
	lock_guard<mutex> l(transaction_lock);
	transactions[result] = std::move(transaction);
	return result;
}

shared_ptr<DuckLakeTransaction> DuckLakeTransactionManager::RemoveTransaction(Transaction &transaction) {
	lock_guard<mutex> l(transaction_lock);
	auto entry = transactions.find(transaction);
	if (entry == transactions.end()) {
		return nullptr;
	}
	auto result = std::move(entry->second);
	transactions.erase(entry);
	return result;
}

ErrorData DuckLakeTransactionManager::CommitTransaction(ClientContext &context, Transaction &transaction) {
	auto &ducklake_transaction = transaction.Cast<DuckLakeTransaction>();
	ErrorData error;
	try {
		ducklake_transaction.Commit();
	} catch (std::exception &ex) {
		error = ErrorData(ex);
	} catch (...) {
		RemoveTransaction(transaction);
		throw;
	}
	// the caller does not roll back a failed commit, so it is released here without removing its files
	RemoveTransaction(transaction);
	return error;
}

void DuckLakeTransactionManager::GetOpenTransactions(vector<shared_ptr<AttachedDatabase>> &databases,
                                                     vector<shared_ptr<DuckLakeTransaction>> &result) {
	lock_guard<mutex> l(transaction_lock);
	if (transactions.empty()) {
		return;
	}
	// a database with a transaction is constructed, and the transaction keeps it from being destroyed
	try {
		databases.push_back(db.shared_from_this());
	} catch (std::bad_weak_ptr &) {
		// a failure left a transaction behind and the database is being destroyed
		return;
	}
	for (auto &entry : transactions) {
		result.push_back(entry.second);
	}
}

void DuckLakeTransactionManager::GetWrittenFiles(vector<string> &result) {
	// the databases outlive the transactions collected from them
	vector<shared_ptr<AttachedDatabase>> databases;
	vector<shared_ptr<DuckLakeTransaction>> open_transactions;
	{
		// another attachment of the same lake has its own transaction manager
		lock_guard<mutex> guard(managers->lock);
		// no allocation between taking the pointer of a database and storing it
		databases.reserve(managers->managers.size());
		for (auto &manager : managers->managers) {
			manager.get().GetOpenTransactions(databases, open_transactions);
		}
	}
	// a transaction can hold the lock of its files across a metadata query, they are read without the locks above
	for (auto &transaction : open_transactions) {
		transaction->GetWrittenFiles(result);
	}
}

void DuckLakeTransactionManager::RollbackTransaction(Transaction &transaction) {
	auto &ducklake_transaction = transaction.Cast<DuckLakeTransaction>();
	try {
		ducklake_transaction.Rollback();
	} catch (...) {
		// the caller counts it as rolled back either way
		RemoveTransaction(transaction);
		throw;
	}
	RemoveTransaction(transaction);
}

} // namespace duckdb
