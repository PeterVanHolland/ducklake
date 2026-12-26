#pragma once

#include "storage/ducklake_metadata_info.hpp"

namespace duckdb {
class AttachedDatabase;
class ClientContext;
class DuckLakeTransaction;

//! Removes files that the DuckLake does not refer to, beside transactions of other processes that can hold one of them
struct DuckLakeFileCleanup {
	explicit DuckLakeFileCleanup(CleanupType type) : type(type) {
	}

	CleanupType type;
	//! The ISO 8601 timestamp that the files are older than, empty when files of any age are removed
	string older_than;
	vector<DuckLakeFileForCleanup> files;
	//! The next file id when the files that are in use were listed, 0 when the list can miss a commit
	idx_t known_file_id = 0;
	//! The metadata database that lists the files, another one can have its name by the time they are removed
	weak_ptr<AttachedDatabase> metadata_database;

	const char *FunctionName() const;
	//! Removes the files, those that a commit refers to by now leave the list instead
	void Run(ClientContext &context, DuckLakeTransaction &transaction);
};

} // namespace duckdb
