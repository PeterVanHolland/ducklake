//===----------------------------------------------------------------------===//
//                         DuckDB
//
// common/ducklake_snapshot.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/common/common.hpp"
#include "duckdb/common/optional_idx.hpp"

namespace duckdb {

class Serializer;
class Deserializer;

struct DuckLakeSnapshot {
	DuckLakeSnapshot(idx_t snapshot_id, idx_t schema_version, idx_t next_catalog_id, idx_t next_file_id)
	    : snapshot_id(snapshot_id), schema_version(schema_version), next_catalog_id(next_catalog_id),
	      next_file_id(next_file_id) {
	}

	DuckLakeSnapshot()
	    : snapshot_id(DConstants::INVALID_INDEX), schema_version(DConstants::INVALID_INDEX),
	      next_catalog_id(DConstants::INVALID_INDEX), next_file_id(DConstants::INVALID_INDEX) {
	}

	idx_t snapshot_id;
	idx_t schema_version;
	idx_t next_catalog_id;
	idx_t next_file_id;
	//! The branch that owns snapshot_id, ids are numbered per branch
	idx_t branch_id = 0;
	//! The cleanup version of the catalog, 0 before the first cleanup of files, only read with the head
	optional_idx cleanup_version;

	//! The version is odd while the removal of a file on the schedule has begun
	static bool HasOpenRemovals(idx_t cleanup_version) {
		return cleanup_version % 2 == 1;
	}

	void Serialize(Serializer &serializer) const;
	static DuckLakeSnapshot Deserialize(Deserializer &deserializer);
};

} // namespace duckdb
