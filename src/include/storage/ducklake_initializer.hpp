//===----------------------------------------------------------------------===//
//                         DuckDB
//
// storage/ducklake_initializer.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "storage/ducklake_catalog.hpp"
#include "common/ducklake_version.hpp"
#include "duckdb/common/types/data_chunk.hpp"
#include "duckdb/main/connection.hpp"

namespace duckdb {
class DuckLakeTransaction;
class DuckLakeMetadataManager;
struct DuckLakeRetryConfig;

class DuckLakeInitializer {
public:
	DuckLakeInitializer(ClientContext &context, DuckLakeCatalog &catalog, DuckLakeOptions &options);
	//! Detaches a metadata database that is left under a temporary name
	~DuckLakeInitializer();

public:
	void Initialize();

private:
	void InitializeNewDuckLake(DuckLakeTransaction &transaction, bool has_explicit_schema);
	void LoadExistingDuckLake(DuckLakeTransaction &transaction);
	//! Loads an existing DuckLake, retrying when another attach migrates it at the same time
	void LoadExistingDuckLakeWithRetries(DuckLakeTransaction &transaction);
	//! Waits before the next attempt, returns false once the attempts or the time are used up
	bool WaitForRetry(const DuckLakeRetryConfig &retry_config, idx_t attempt, idx_t &waited_ms);
	void AttachMetadata(DuckLakeTransaction &transaction);
	//! Fails when the database that has the name of the metadata catalog cannot be the metadata database
	void CheckMetadataCatalogName(DuckLakeTransaction &transaction);
	//! Whether this database, which has the name of the metadata catalog, can be the metadata database
	bool IsMetadataDatabase(DuckLakeTransaction &transaction, AttachedDatabase &database);
	void RestartMetadataTransaction(DuckLakeTransaction &transaction);
	bool DuckLakeIsInitialized(DuckLakeTransaction &transaction);
	bool ReplacesMetadataDatabase();
	void TakeOverMetadataName(DuckLakeTransaction &transaction, bool has_explicit_schema);
	void InitializeDataPath();
	//! Throws unless the attach may create or migrate the DuckLake, which an attach at a branch never does
	void VerifyCanChangeLayout() const;
	string GetAttachOptions();
	DuckLakeVersion ResolveTargetVersion(DuckLakeVersion catalog_version, const string &catalog_version_str);
	//! Sets the chain of the catalog when the attach names a branch other than main
	void ResolveAttachedChain(DuckLakeMetadataManager &metadata_manager);

private:
	ClientContext &context;
	DuckLakeCatalog &catalog;
	DuckLakeOptions &options;
	bool migrating = false;
	//! Whether creation, migration, or catalog reuse requires clearing the metadata cache.
	bool metadata_cache_stale = false;
	//! Whether the replaced DuckLake has another metadata database under the same name
	bool replacement = false;
};

} // namespace duckdb
