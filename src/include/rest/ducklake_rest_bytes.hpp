//===----------------------------------------------------------------------===//
//                         DuckDB
//
// rest/ducklake_rest_bytes.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/common/allocator.hpp"
#include "duckdb/common/stl_allocator.hpp"
#include "duckdb/common/string.hpp"

namespace duckdb {

//! The bytes of a message, allocated through the allocator of DuckDB
class RESTBytes : public std::basic_string<char, std::char_traits<char>, stl_allocator<char>> {
public:
	RESTBytes() : basic_string(stl_allocator<char>(Allocator::DefaultAllocator())) {
	}
};

} // namespace duckdb
