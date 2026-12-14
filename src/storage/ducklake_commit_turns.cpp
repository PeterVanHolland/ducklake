#include "storage/ducklake_commit_turns.hpp"

#include <chrono>

namespace duckdb {

DuckLakeCommitTurn::DuckLakeCommitTurn(DuckLakeCommitTurns &turns, bool alone) : turns(turns), alone(alone) {
	// counted here, under the lock of the turns, so a turn that cannot be allocated counts nothing
	if (alone) {
		turns.alone_active = true;
	} else {
		turns.attempts++;
	}
}

DuckLakeCommitTurn::~DuckLakeCommitTurn() {
	turns.GiveBack(alone);
}

unique_ptr<DuckLakeCommitTurn> DuckLakeCommitTurns::Take(bool alone) {
	unique_lock<mutex> guard(lock);
	auto max_wait = std::chrono::milliseconds(MAX_WAIT_MS);
	if (alone) {
		waiting_alone++;
		bool runs_alone = turn_given_back.wait_for(guard, max_wait, [&]() { return attempts == 0 && !alone_active; });
		waiting_alone--;
		// wakes the attempts that were held back
		turn_given_back.notify_all();
		if (runs_alone) {
			return make_uniq<DuckLakeCommitTurn>(*this, true);
		}
	} else {
		// each of the two waits has its own bound
		turn_given_back.wait_for(guard, max_wait, [&]() { return waiting_alone == 0; });
		turn_given_back.wait_for(guard, max_wait, [&]() { return !alone_active; });
	}
	return make_uniq<DuckLakeCommitTurn>(*this, false);
}

void DuckLakeCommitTurns::GiveBack(bool alone) {
	{
		lock_guard<mutex> guard(lock);
		if (alone) {
			alone_active = false;
		} else {
			attempts--;
		}
	}
	turn_given_back.notify_all();
}

} // namespace duckdb
