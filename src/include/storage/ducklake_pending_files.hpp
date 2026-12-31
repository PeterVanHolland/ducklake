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

//! The files that copies created and that their transaction has not taken
class DuckLakePendingFiles : public ClientContextState {
public:
	static constexpr const char *KEY = "ducklake_pending_files";

	//! Makes a copy register every file that it creates
	static void Track(CopyFunction &function);
	//! Stops tracking files that a transaction holds
	static void Release(ClientContext &context, const vector<string> &file_names);

	//! A rollback removes the pending files, and a commit forgets them
	void TransactionRollback(MetaTransaction &transaction, ClientContext &context,
	                         optional_ptr<ErrorData> error) override;
	void TransactionCommit(MetaTransaction &transaction, ClientContext &context) override;

private:
	static unique_ptr<GlobalFunctionData> InitializeFile(ClientContext &context, const FunctionData &bind_data,
	                                                     const string &file_path);

private:
	mutex lock;
	unordered_set<string> files;
};

} // namespace duckdb
