#include "storage/ducklake_pending_files.hpp"

#include "duckdb/catalog/catalog_entry/copy_function_catalog_entry.hpp"
#include "duckdb/common/file_system.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/main/database.hpp"
#include "duckdb/storage/object_cache.hpp"
#include "storage/ducklake_scan.hpp"

namespace duckdb {

//! The pending file states of the contexts of a database, a state outlives the connection of a running query
class DuckLakePendingFileStates : public ObjectCacheEntry {
public:
	static constexpr const char *KEY = "ducklake_pending_file_states";

	static string ObjectType() {
		return KEY;
	}
	string GetObjectType() override {
		return ObjectType();
	}
	optional_idx GetEstimatedCacheMemory() const override {
		// never evicted
		return optional_idx();
	}

	void Add(const shared_ptr<DuckLakePendingFiles> &state) {
		lock_guard<mutex> guard(lock);
		if (states.size() >= prune_size) {
			// the states of closed contexts leave the list
			states.erase(std::remove_if(states.begin(), states.end(),
			                            [](const weak_ptr<DuckLakePendingFiles> &entry) { return entry.expired(); }),
			             states.end());
			prune_size = MaxValue<idx_t>(2 * states.size(), MINIMUM_PRUNE_SIZE);
		}
		states.push_back(state);
	}

	vector<shared_ptr<DuckLakePendingFiles>> GetStates() {
		lock_guard<mutex> guard(lock);
		vector<shared_ptr<DuckLakePendingFiles>> result;
		for (auto &entry : states) {
			auto state = entry.lock();
			if (state) {
				result.push_back(std::move(state));
			}
		}
		return result;
	}

	//! Held by an orphan cleanup from its last look at the pending files until its files are removed
	mutex removal_lock;

private:
	static constexpr idx_t MINIMUM_PRUNE_SIZE = 16;

	mutex lock;
	vector<weak_ptr<DuckLakePendingFiles>> states;
	//! The size of the list at which the expired states are taken out
	idx_t prune_size = MINIMUM_PRUNE_SIZE;
};

void DuckLakePendingFiles::Track(CopyFunction &function) {
	function.copy_to_initialize_global = InitializeFile;
}

shared_ptr<DuckLakePendingFiles> DuckLakePendingFiles::GetState(ClientContext &context) {
	auto state = context.registered_state->GetOrCreate<DuckLakePendingFiles>(KEY);
	lock_guard<mutex> guard(state->lock);
	if (!state->listed) {
		auto &cache = DatabaseInstance::GetDatabase(context).GetObjectCache();
		cache.GetOrCreate<DuckLakePendingFileStates>(DuckLakePendingFileStates::KEY)->Add(state);
		state->listed = true;
	}
	return state;
}

void DuckLakePendingFiles::Keep(ClientContext &context, const string &file_path) {
	auto state = GetState(context);
	lock_guard<mutex> guard(state->lock);
	state->kept_files.insert(file_path);
}

void DuckLakePendingFiles::KeepExisting(ClientContext &context, const vector<string> &file_paths) {
	auto state = GetState(context);
	auto removal_lock = LockRemoval(DatabaseInstance::GetDatabase(context));
	lock_guard<mutex> guard(state->lock);
	state->kept_files.insert(file_paths.begin(), file_paths.end());
}

unique_lock<mutex> DuckLakePendingFiles::LockRemoval(DatabaseInstance &db) {
	auto states = db.GetObjectCache().GetOrCreate<DuckLakePendingFileStates>(DuckLakePendingFileStates::KEY);
	return unique_lock<mutex>(states->removal_lock);
}

void DuckLakePendingFiles::GetPendingFiles(DatabaseInstance &db, vector<string> &result) {
	auto states = db.GetObjectCache().Get<DuckLakePendingFileStates>(DuckLakePendingFileStates::KEY);
	if (!states) {
		return;
	}
	for (auto &state : states->GetStates()) {
		lock_guard<mutex> guard(state->lock);
		result.insert(result.end(), state->files.begin(), state->files.end());
		result.insert(result.end(), state->kept_files.begin(), state->kept_files.end());
	}
}

unique_ptr<GlobalFunctionData> DuckLakePendingFiles::InitializeFile(ClientContext &context, FunctionData &bind_data,
                                                                    const string &file_path) {
	auto state = GetState(context);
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
		state->kept_files.erase(file_name);
	}
}

void DuckLakePendingFiles::TransactionRollback(MetaTransaction &transaction, ClientContext &context,
                                               optional_ptr<ErrorData> error) {
	vector<string> pending_files;
	{
		lock_guard<mutex> guard(lock);
		pending_files.assign(files.begin(), files.end());
		files.clear();
		kept_files.clear();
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
	kept_files.clear();
}

} // namespace duckdb
