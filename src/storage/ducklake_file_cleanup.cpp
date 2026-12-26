#include "storage/ducklake_file_cleanup.hpp"

#include "common/ducklake_util.hpp"
#include "duckdb/common/file_system.hpp"
#include "duckdb/common/thread.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/main/database_manager.hpp"
#include "storage/ducklake_catalog.hpp"
#include "storage/ducklake_transaction.hpp"

namespace duckdb {

const char *DuckLakeFileCleanup::FunctionName() const {
	return type == CleanupType::OLD_FILES ? "ducklake_cleanup_old_files" : "ducklake_delete_orphaned_files";
}

static void RemoveFiles(ClientContext &context, const vector<DuckLakeFileForCleanup> &files) {
	auto &fs = FileSystem::GetFileSystem(context);
	vector<string> remote_files;
	for (auto &file : files) {
		if (DuckLakeUtil::IsRemotePath(file.path)) {
			remote_files.push_back(file.path);
		} else {
			DuckLakeUtil::RemoveFileIfExists(fs, file.path);
		}
	}
	fs.RemoveFiles(remote_files);
}

//! Fails when the name of the metadata database no longer leads to the one that lists the files
static void VerifyMetadataDatabase(ClientContext &context, const DuckLakeFileCleanup &cleanup, const Identifier &name) {
	auto metadata_database = cleanup.metadata_database.lock();
	if (!metadata_database || DatabaseManager::Get(context).GetDatabase(name) != metadata_database) {
		throw TransactionException("The metadata database %s was detached or replaced after the files were listed",
		                           name);
	}
}

//! Runs a step in a transaction of its own, whose commit other processes see before the next step
static void RunStep(ClientContext &context, DuckLakeTransaction &transaction, const DuckLakeFileCleanup &cleanup,
                    const std::function<void(DuckLakeMetadataManager &metadata_manager)> &step) {
	auto &catalog = transaction.GetCatalog();
	auto retry_config = DuckLakeRetryConfig::FromContext(context);
	bool lock_snapshots = false;
	bool lock_timed_out = false;
	for (idx_t attempt = 0;; attempt++) {
		ErrorData error;
		try {
			// a retry runs alone as that of an expiry does, small commits would send it back again
			CommitAttemptGuard attempt_guard;
			if (attempt > 0) {
				attempt_guard.alone = annotated_unique_lock<StorageLock>(catalog.GetCommitAttemptLock());
			} else {
				attempt_guard.shared = annotated_shared_lock<StorageLock>(catalog.GetCommitAttemptLock());
			}
			DuckLakeUtil::RunInOwnTransaction(context, [&](ClientContext &step_context) {
				VerifyMetadataDatabase(context, cleanup, catalog.MetadataDatabaseName());
				auto &metadata_manager = DuckLakeTransaction::Get(step_context, catalog).GetMetadataManager();
				auto lock = lock_snapshots ? metadata_manager.LockSnapshots(lock_timed_out) : nullptr;
				if (lock) {
					lock->ThrowIfError("Failed to lock the snapshots: ");
				} else if (attempt > 0 && metadata_manager.SupportsAppender()) {
					// SQLite refuses the first write of a transaction that read before another process wrote
					metadata_manager.WriteAheadOfReads();
				}
				step(metadata_manager);
			});
			return;
		} catch (std::exception &ex) {
			error = ErrorData(ex);
		}
		auto &metadata_manager = transaction.GetMetadataManager();
		auto &message = error.RawMessage();
		bool lock_timeout = metadata_manager.IsLockTimeout(error);
		bool retryable = lock_timeout || DuckLakeTransaction::RetryOnError(message) ||
		                 metadata_manager.IsRetryableCommitError(message);
		if (!retryable || error.Type() == ExceptionType::INTERNAL || attempt >= retry_config.max_retry_count) {
			// the failed cast of the guarded counter quotes its conflict text
			auto counter_conflict = DuckLakeMetadataManager::EmbeddedCounterConflict(message);
			if (!counter_conflict.empty()) {
				throw TransactionException(counter_conflict);
			}
			error.Throw();
		}
		// the attempt behind a lock that was not free in time goes without it
		lock_snapshots = !lock_timeout;
		lock_timed_out = lock_timed_out || lock_timeout;
#ifndef DUCKDB_NO_THREADS
		ThreadUtil::SleepMs(retry_config.WaitMs(attempt, NumericLimits<idx_t>::Maximum()), context.GetContext());
#endif
	}
}

void DuckLakeFileCleanup::Run(ClientContext &context, DuckLakeTransaction &transaction) {
	// a commit that finds the removal of its file begun fails
	auto listed_files = files;
	RunStep(context, transaction, *this, [&](DuckLakeMetadataManager &metadata_manager) {
		// an attempt that failed left its ids in the list
		files = listed_files;
		metadata_manager.BeginCleanup(*this);
	});
	if (files.empty()) {
		return;
	}
	ErrorData removal_error;
	try {
		if (context.transaction.HasActiveTransaction()) {
			RemoveFiles(context, files);
		} else {
			// the client has no transaction during its commit, and the file systems read their secrets in one
			DuckLakeUtil::RunInOwnTransaction(context,
			                                  [&](ClientContext &own_context) { RemoveFiles(own_context, files); });
		}
	} catch (std::exception &ex) {
		removal_error = ErrorData(ex);
	}
	try {
		RunStep(context, transaction, *this, [&](DuckLakeMetadataManager &metadata_manager) {
			metadata_manager.EndCleanup(*this, !removal_error.HasError());
		});
	} catch (std::exception &ex) {
		// the files stay on the schedule, where the next cleanup finds them
		transaction.ReportPostCommitError(ErrorData(ex).Message());
	}
	if (removal_error.HasError()) {
		removal_error.Throw();
	}
}

} // namespace duckdb
