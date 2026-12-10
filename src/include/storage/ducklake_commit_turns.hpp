//===----------------------------------------------------------------------===//
//                         DuckDB
//
// storage/ducklake_commit_turns.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/common/common.hpp"
#include "duckdb/common/mutex.hpp"

#include <condition_variable>

namespace duckdb {

class DuckLakeCommitTurns;

//! The turn of one commit attempt, given back when it is destroyed
class DuckLakeCommitTurn {
public:
	DuckLakeCommitTurn(DuckLakeCommitTurns &turns, bool alone);
	~DuckLakeCommitTurn();

private:
	DuckLakeCommitTurns &turns;
	bool alone;
};

//! Orders the commit attempts of the connections of one attachment
class DuckLakeCommitTurns {
public:
	//! An attempt that asks to run alone waits for the attempts in flight and holds back new ones
	unique_ptr<DuckLakeCommitTurn> Take(bool alone);

private:
	friend class DuckLakeCommitTurn;
	void GiveBack(bool alone);

	//! The bound of a wait, behind it the attempt runs beside the others, so no wait closes a cycle of locks
	static constexpr const idx_t MAX_WAIT_MS = 1000;

	mutex lock;
	std::condition_variable turn_given_back;
	idx_t attempts = 0;
	idx_t waiting_alone = 0;
	bool alone_active = false;
};

} // namespace duckdb
