//===----------------------------------------------------------------------===//
//                         DuckDB
//
// storage/ducklake_commit_answers.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/common/common.hpp"
#include "duckdb/common/error_data.hpp"
#include "duckdb/common/list.hpp"
#include "duckdb/common/map.hpp"
#include "duckdb/common/mutex.hpp"
#include "duckdb/main/client_context.hpp"
#include "storage/ducklake_transaction_state.hpp"

#include <chrono>
#include <condition_variable>

namespace duckdb {

//! How long a finished commit keeps its answer, and the limits on the number and the bytes of the kept answers
constexpr int64_t COMMIT_ANSWER_SECONDS = 600;
constexpr idx_t MAX_COMMIT_ANSWERS = 65536;
constexpr idx_t MAX_COMMIT_ANSWER_BYTES = 64ULL * 1024ULL * 1024ULL;

//! The answers to commits that have an id, so that a request that arrives twice runs once
template <class KEY, class RESULT>
class DuckLakeCommitAnswers {
public:
	//! Returns false when the caller has to run the commit and to set its answer, otherwise waits for that answer
	//! Without a context the wait cannot be interrupted
	bool GetAnswer(optional_ptr<ClientContext> context, const KEY &key, RESULT &result) {
		unique_lock<mutex> guard(lock);
		EvictAnswers();
		auto entry = answers.find(key);
		if (entry == answers.end()) {
			auto answer = make_shared_ptr<Answer>();
			running.push_back(key);
			answer->position = std::prev(running.end());
			answers.emplace(key, std::move(answer));
			return false;
		}
		// the answer stays with this request while it waits
		auto answer = entry->second;
		while (answer->running) {
			finished.wait_for(guard, std::chrono::milliseconds(100));
			if (!context) {
				continue;
			}
			try {
				context->BlockingInterruptCheck();
			} catch (std::exception &ex) {
				// the request that runs the commit goes on
				ErrorOfCommitOutcome(DuckLakeCommitOutcome::PUBLICATION_UNKNOWN, ErrorData(ex)).Throw();
			}
		}
		// a copy that cannot get the answer must not take the commit for rejected
		if (answer->lost) {
			ErrorData lost(ExceptionType::OUT_OF_MEMORY, "the answer was not kept");
			ErrorOfCommitOutcome(DuckLakeCommitOutcome::PUBLICATION_UNKNOWN, lost).Throw();
		}
		if (answer->error.HasError()) {
			answer->error.Throw();
		}
		try {
			result = answer->result;
		} catch (std::exception &ex) {
			ErrorOfCommitOutcome(DuckLakeCommitOutcome::PUBLICATION_UNKNOWN, ErrorData(ex)).Throw();
		}
		return true;
	}
	//! The size counts towards the bytes that are kept
	void SetAnswer(const KEY &key, const RESULT &result, idx_t size = 0) {
		Finish(key, &result, nullptr, size);
	}
	void SetError(const KEY &key, const ErrorData &error) {
		Finish(key, nullptr, &error, 0);
	}
	//! For a commit that ended without an answer. Allocates nothing
	void SetLost(const KEY &key) {
		Finish(key, nullptr, nullptr, 0);
	}

private:
	struct Answer {
		bool running = true;
		//! Whether the commit has no answer for the other copies of its request
		bool lost = false;
		std::chrono::steady_clock::time_point finished_at;
		RESULT result;
		ErrorData error;
		idx_t size = 0;
		//! The place of the commit among the running or the finished ones
		typename list<KEY>::iterator position;
	};

	//! Does not fail, as the commit is over. An answer that cannot be kept is lost
	void Finish(const KEY &key, optional_ptr<const RESULT> result, optional_ptr<const ErrorData> error, idx_t size) {
		lock_guard<mutex> guard(lock);
		auto &answer = *answers.find(key)->second;
		answer.lost = !result && !error;
		try {
			// a copy that fails leaves nothing behind
			auto kept_result = result ? *result : RESULT();
			auto kept_error = error ? *error : ErrorData();
			answer.result = std::move(kept_result);
			answer.error = std::move(kept_error);
			answer.size = size;
		} catch (...) {
			answer.lost = true;
		}
		answer.running = false;
		answer.finished_at = std::chrono::steady_clock::now();
		answer_bytes += answer.size;
		finished_commits.splice(finished_commits.end(), running, answer.position);
		EvictAnswers();
		finished.notify_all();
	}
	//! Forgets the oldest answers that are past their time or over a limit, the last answer stays within its time
	void EvictAnswers() {
		auto now = std::chrono::steady_clock::now();
		while (!finished_commits.empty()) {
			auto &answer = *answers[finished_commits.front()];
			bool expired = now - answer.finished_at > std::chrono::seconds(COMMIT_ANSWER_SECONDS);
			bool over_limit = finished_commits.size() > MAX_COMMIT_ANSWERS ||
			                  (answer_bytes > MAX_COMMIT_ANSWER_BYTES && finished_commits.size() > 1);
			if (!expired && !over_limit) {
				break;
			}
			answer_bytes -= answer.size;
			answers.erase(finished_commits.front());
			finished_commits.pop_front();
		}
	}

	mutex lock;
	std::condition_variable finished;
	map<KEY, shared_ptr<Answer>> answers;
	list<KEY> running;
	//! The finished commits, oldest first
	list<KEY> finished_commits;
	idx_t answer_bytes = 0;
};

} // namespace duckdb
