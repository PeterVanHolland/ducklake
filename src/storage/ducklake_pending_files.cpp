#include "storage/ducklake_pending_files.hpp"

#include "duckdb/catalog/catalog_entry/copy_function_catalog_entry.hpp"
#include "duckdb/common/exception/transaction_exception.hpp"
#include "duckdb/common/file_system.hpp"
#include "duckdb/common/path.hpp"
#include "duckdb/common/string_util.hpp"
#include "duckdb/common/types/hash.hpp"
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

	void AddRemovedFiles(const vector<hash_t> &files) {
		lock_guard<mutex> guard(lock);
		removed_files.insert(files.begin(), files.end());
	}

	bool HasRemovedFiles() {
		lock_guard<mutex> guard(lock);
		return !removed_files.empty();
	}

	bool IsRemovedFile(hash_t file) {
		lock_guard<mutex> guard(lock);
		return removed_files.count(file) > 0;
	}

	//! Held by an orphan cleanup from its last look at the pending files until its files are removed
	mutex removal_lock;

private:
	static constexpr idx_t MINIMUM_PRUNE_SIZE = 16;

	mutex lock;
	vector<weak_ptr<DuckLakePendingFiles>> states;
	//! The hashes of the paths that the orphan cleanups of the database removed
	unordered_set<hash_t> removed_files;
	//! The size of the list at which the expired states are taken out
	idx_t prune_size = MINIMUM_PRUNE_SIZE;
};

void DuckLakePendingFiles::Track(CopyFunction &function) {
	function.copy_to_initialize_global = InitializeFile;
}

shared_ptr<DuckLakePendingFiles> DuckLakePendingFiles::GetState(ClientContext &context) {
	auto state = context.GetContext().GetRegisteredState().GetOrCreate<DuckLakePendingFiles>(KEY);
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

string DuckLakePendingFiles::CanonicalPath(FileSystem &fs, const string &file_path, bool exact_name) {
	auto normalized = exact_name ? file_path : StringUtil::Replace(file_path, "\\", "/");
	auto parsed = Path::FromString(normalized);
	if (parsed.IsLocal()) {
		return fs.CanonicalizePath(normalized);
	}
	// key remote paths by authority and path so scheme aliases and query strings match
	auto path_start = parsed.GetScheme().size();
	auto query_start = exact_name ? string::npos : normalized.find('?', path_start);
	auto path_end = query_start == string::npos ? normalized.size() : query_start;
	return normalized.substr(path_start, path_end - path_start);
}

static hash_t HashCanonicalPath(const string &canonical_path) {
	return Hash(canonical_path.c_str(), canonical_path.size());
}

void DuckLakePendingFiles::KeepWritten(ClientContext &context, const vector<string> &file_paths) {
	// a cleanup that is removing files is done with them, a later one keeps them
	KeepExisting(context, file_paths);
	auto &db = DatabaseInstance::GetDatabase(context);
	auto states = db.GetObjectCache().GetOrCreate<DuckLakePendingFileStates>(DuckLakePendingFileStates::KEY);
	if (!states->HasRemovedFiles()) {
		return;
	}
	// the cleanup compares paths with the file system of the database
	auto &database_fs = FileSystem::GetFileSystem(db);
	auto &fs = FileSystem::GetFileSystem(context);
	for (auto &file_path : file_paths) {
		auto removed = states->IsRemovedFile(HashCanonicalPath(CanonicalPath(database_fs, file_path)));
		// the hash of another path can match, and a removed file can have been written again
		if (removed && !fs.FileExists(file_path)) {
			throw TransactionException("File \"%s\" cannot be committed, an orphan cleanup removed it before the "
			                           "commit",
			                           file_path);
		}
	}
}

void DuckLakePendingFiles::MarkRemoved(ClientContext &context, const vector<string> &canonical_paths) {
	auto &db = DatabaseInstance::GetDatabase(context);
	vector<hash_t> removed_files;
	removed_files.reserve(canonical_paths.size());
	for (auto &canonical_path : canonical_paths) {
		removed_files.push_back(HashCanonicalPath(canonical_path));
	}
	auto states = db.GetObjectCache().GetOrCreate<DuckLakePendingFileStates>(DuckLakePendingFileStates::KEY);
	states->AddRemovedFiles(removed_files);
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

unique_ptr<GlobalFunctionData>
DuckLakePendingFiles::InitializeFile(ClientContext &context, const FunctionData &bind_data, const string &file_path) {
	auto state = GetState(context);
	{
		lock_guard<mutex> guard(state->lock);
		state->files.insert(file_path);
	}
	auto &copy_fun = DuckLakeFunctions::GetCopyFunction(context, "parquet");
	return copy_fun.function.copy_to_initialize_global(context, bind_data, file_path);
}

void DuckLakePendingFiles::Release(ClientContext &context, const vector<string> &file_names) {
	auto state = context.GetContext().GetRegisteredState().Get<DuckLakePendingFiles>(KEY);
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
