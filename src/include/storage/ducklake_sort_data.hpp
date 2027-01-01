//===----------------------------------------------------------------------===//
//                         DuckDB
//
// storage/ducklake_sort_data.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/common/common.hpp"
#include "storage/ducklake_metadata_info.hpp"

namespace duckdb {

class DuckLakeTableEntry;
class ClientContext;
struct BoundOrderByNode;
struct OrderByNode;

struct DuckLakeSort {
	idx_t sort_id = 0;
	vector<DuckLakeSortFieldInfo> fields;

	//! Map bound sort orders to the columns of an inlined table
	static vector<OrderByNode> MapToInlinedTable(ClientContext &context, const vector<BoundOrderByNode> &orders,
	                                             const DuckLakeTableEntry &current_table,
	                                             const DuckLakeTableEntry &inlined_table);
};

} // namespace duckdb
