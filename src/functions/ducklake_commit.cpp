#include "functions/ducklake_table_functions.hpp"

#include "storage/ducklake_server_side_commit.hpp"
#include "duckdb/common/error_data.hpp"
#include "duckdb/common/string_util.hpp"

namespace duckdb {

struct DuckLakeCommitBindData : public TableFunctionData {
	Identifier metadata_schema_name;
	int64_t schema_version = 0;
	DuckLakeRetryConfig retry_config;
	bool files_owned_by_client = false;
	//! The id of the commit, empty when the client gave none
	string commit_id;
};

static unique_ptr<FunctionData> DuckLakeCommitBind(ClientContext &, TableFunctionBindInput &input,
                                                   vector<LogicalType> &return_types, vector<Identifier> &names) {
	for (idx_t i = 0; i < 2; i++) {
		if (input.inputs[i].IsNull()) {
			throw BinderException("ducklake_commit arguments cannot be NULL");
		}
	}
	auto result = make_uniq<DuckLakeCommitBindData>();
	result->metadata_schema_name = input.inputs[0].GetValue<Identifier>();
	result->schema_version = input.inputs[1].GetValue<int64_t>();
	for (auto &entry : input.named_parameters) {
		if (entry.second.IsNull()) {
			continue;
		}
		if (entry.first == "max_retry_count") {
			result->retry_config.max_retry_count = entry.second.GetValue<uint64_t>();
		} else if (entry.first == "retry_wait_ms") {
			result->retry_config.retry_wait_ms = entry.second.GetValue<uint64_t>();
		} else if (entry.first == "retry_backoff") {
			result->retry_config.retry_backoff = entry.second.GetValue<double>();
		} else if (entry.first == "files_owned_by_client") {
			result->files_owned_by_client = entry.second.GetValue<bool>();
		} else if (entry.first == "commit_id") {
			result->commit_id = entry.second.GetValue<string>();
		}
	}
	names.emplace_back("committed_snapshot_id");
	return_types.emplace_back(LogicalType::BIGINT);
	names.emplace_back("committed_schema_version");
	return_types.emplace_back(LogicalType::BIGINT);
	names.emplace_back("had_flushes");
	return_types.emplace_back(LogicalType::BOOLEAN);
	return std::move(result);
}

static DuckLakeServerSideCommitResult RunCommit(ClientContext &context, const DuckLakeCommitBindData &data,
                                                optional_ptr<DuckLakeCommitRegistry> registry,
                                                const DuckLakeCommitRegistry::commit_key_t &key) {
	unique_ptr<DuckLakeServerSideCommit> commit;
	DuckLakeServerSideCommitResult result;
	try {
		commit = make_uniq<DuckLakeServerSideCommit>(context, data.metadata_schema_name, data.schema_version);
		commit->SetRetryConfigOverride(data.retry_config);
		commit->SetFilesOwnedByClient(data.files_owned_by_client);
		result = commit->Run();
	} catch (std::exception &ex) {
		ErrorData error(ex);
		auto outcome = commit ? commit->GetCommitOutcome() : DuckLakeCommitOutcome::NOT_PUBLISHED;
		// a commit that is or can be published fails with an IO error, which a client does not take for a rejection
		if (outcome != DuckLakeCommitOutcome::NOT_PUBLISHED) {
			error = ErrorOfCommitOutcome(outcome, error);
		} else if (error.Type() == ExceptionType::INTERNAL) {
			// an internal error would invalidate the server database, which hosts the catalogs of other clients too
			auto message = "Server-side ducklake_commit failed with an internal error: " + error.RawMessage();
			error = ErrorData(Exception(error.ExtraInfo(), ExceptionType::TRANSACTION, message));
		} else if (!DuckLakeTransactionState::IsCommitRejection(error)) {
			// a client takes an error without the start of a rejection for a commit of unknown publication
			auto message = "Server-side ducklake_commit failed: " + error.RawMessage();
			error = ErrorData(Exception(error.ExtraInfo(), error.Type(), message));
		}
		if (registry) {
			registry->SetError(key, error);
		}
		error.Throw();
	}
	if (registry) {
		registry->SetAnswer(key, result);
	}
	return result;
}

static void DuckLakeCommitExecute(ClientContext &context, TableFunctionInput &data_p, DataChunk &output) {
	auto &state = data_p.global_state->Cast<DuckLakeRunOnceState>();
	auto &data = data_p.bind_data->Cast<DuckLakeCommitBindData>();
	if (state.executed) {
		output.SetChildCardinality(0);
		return;
	}
	state.executed = true;

	DuckLakeServerSideCommitResult result;
	DuckLakeCommitRegistry::commit_key_t key(StringUtil::Lower(data.metadata_schema_name.GetIdentifierName()),
	                                         data.commit_id);
	if (data.commit_id.empty()) {
		result = RunCommit(context, data, nullptr, key);
	} else {
		// a request that reaches the server twice runs once, the second copy gets the answer of the first
		auto registry = DuckLakeCommitRegistry::Get(context);
		if (!registry->GetAnswer(&context, key, result)) {
			result = RunCommit(context, data, registry.get(), key);
		}
	}

	output.data[0].Append(Value::BIGINT(result.committed_snapshot_id));
	output.data[1].Append(Value::BIGINT(result.committed_schema_version));
	output.data[2].Append(Value::BOOLEAN(result.had_flushes));
	output.SetChildCardinality(1);
}

DuckLakeCommitFunction::DuckLakeCommitFunction()
    : TableFunction("ducklake_commit",
                    FunctionSignature()
                        .AddPositionalOnly("metadata_schema", LogicalType::VARCHAR)
                        .AddPositionalOnly("schema_version", LogicalType::BIGINT),
                    DuckLakeCommitExecute, DuckLakeCommitBind, DuckLakeRunOnceState::Init) {
	GetSignature().WithTypedKwargs("options", [&](TypedKwargs &options) {
		options.Add("max_retry_count", LogicalType::UBIGINT)
		    .Add("retry_wait_ms", LogicalType::UBIGINT)
		    .Add("retry_backoff", LogicalType::DOUBLE)
		    .Add("files_owned_by_client", LogicalType::BOOLEAN)
		    .Add("commit_id", LogicalType::VARCHAR);
	});
}

} // namespace duckdb
