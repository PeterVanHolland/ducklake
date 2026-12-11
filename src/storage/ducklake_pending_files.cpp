#include "storage/ducklake_pending_files.hpp"

#include "duckdb/catalog/catalog_entry/copy_function_catalog_entry.hpp"
#include "duckdb/common/file_system.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/main/database.hpp"
#include "storage/ducklake_scan.hpp"

namespace duckdb {

void DuckLakePendingFiles::Track(CopyFunction &function) {
	function.copy_to_initialize_global = InitializeFile;
}

unique_ptr<GlobalFunctionData> DuckLakePendingFiles::InitializeFile(ClientContext &context, FunctionData &bind_data,
                                                                    const string &file_path) {
	auto state = context.registered_state->GetOrCreate<DuckLakePendingFiles>(KEY);
	{
		lock_guard<mutex> guard(state->lock);
		state->files.insert(file_path);
	}
	auto &copy_fun = DuckLakeFunctions::GetCopyFunction(context, "parquet");
	return copy_fun.function.copy_to_initialize_global(context, bind_data, file_path);
}

void DuckLakePendingFiles::Release(ClientContext &context, const vector<string> &file_names) {
	auto state = context.registered_state->Get<DuckLakePendingFiles>(KEY);
	if (!state) {
		return;
	}
	lock_guard<mutex> guard(state->lock);
	for (auto &file_name : file_names) {
		state->files.erase(file_name);
	}
}

void DuckLakePendingFiles::TransactionRollback(MetaTransaction &transaction, ClientContext &context,
                                               optional_ptr<ErrorData> error) {
	vector<string> pending_files;
	{
		lock_guard<mutex> guard(lock);
		pending_files.assign(files.begin(), files.end());
		files.clear();
	}
	if (pending_files.empty()) {
		return;
	}
	// the file system of the database, which also removes the files that the transaction holds
	auto &fs = FileSystem::GetFileSystem(DatabaseInstance::GetDatabase(context));
	try {
		fs.RemoveFiles(pending_files);
	} catch (...) { // NOLINT
		// a file that cannot be removed must not keep the others
		for (auto &file : pending_files) {
			try {
				fs.TryRemoveFile(file);
			} catch (...) { // NOLINT
			}
		}
	}
}

void DuckLakePendingFiles::TransactionCommit(MetaTransaction &transaction, ClientContext &context) {
	lock_guard<mutex> guard(lock);
	files.clear();
}

} // namespace duckdb
