//===----------------------------------------------------------------------===//
//                         DuckDB
//
// storage/ducklake_pending_files.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/common/mutex.hpp"
#include "duckdb/common/unordered_set.hpp"
#include "duckdb/function/copy_function.hpp"
#include "duckdb/main/client_context_state.hpp"

namespace duckdb {
class DatabaseInstance;
class FileSystem;

//! The files that the statements of a context created and that their transaction has not taken
class DuckLakePendingFiles : public ClientContextState {
public:
	static constexpr const char *KEY = "ducklake_pending_files";

	//! Makes a copy register every file that it creates
	static void Track(CopyFunction &function);
	//! Keeps a file that is about to be created out of the orphan cleanup, a rollback does not remove it
	static void Keep(ClientContext &context, const string &file_path);
	//! Keeps files that exist already, after an orphan cleanup that is removing files is done with them
	static void KeepExisting(ClientContext &context, const vector<string> &file_paths);
	//! Keeps files that a client wrote until its transaction ends, a file that an orphan cleanup removed throws
	static void KeepWritten(ClientContext &context, const vector<string> &file_paths);
	//! Remembers the canonical paths of the files that an orphan cleanup is about to remove, under its removal lock
	static void MarkRemoved(ClientContext &context, const vector<string> &canonical_paths);
	//! Makes KeepExisting wait while the orphan cleanup chooses and removes its files
	static unique_lock<mutex> LockRemoval(DatabaseInstance &db);
	//! Stops tracking files that a transaction holds
	static void Release(ClientContext &context, const vector<string> &file_names);
	//! The path that the orphan cleanup compares, differently spelled paths to the same file match
	//! An exact name keeps its case, its backslashes and its query string
	static string CanonicalPath(FileSystem &fs, const string &file_path, bool exact_name = false);
	//! Adds the files that the statements of the database are writing
	static void GetPendingFiles(DatabaseInstance &db, vector<string> &result);

	//! A rollback removes the files of copies, a rollback and a commit forget the kept files
	void TransactionRollback(MetaTransaction &transaction, ClientContext &context,
	                         optional_ptr<ErrorData> error) override;
	void TransactionCommit(MetaTransaction &transaction, ClientContext &context) override;

private:
	//! The state of the context, which the database lists for the orphan cleanup
	static shared_ptr<DuckLakePendingFiles> GetState(ClientContext &context);
	static unique_ptr<GlobalFunctionData> InitializeFile(ClientContext &context, const FunctionData &bind_data,
	                                                     const string &file_path);

private:
	mutex lock;
	//! The files of copies, which a rollback removes
	unordered_set<string> files;
	//! The other files that statements are writing
	unordered_set<string> kept_files;
	//! Whether the database lists the state
	bool listed = false;
};

} // namespace duckdb
