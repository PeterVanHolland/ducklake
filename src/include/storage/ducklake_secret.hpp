//===----------------------------------------------------------------------===//
//                         DuckDB
//
// storage/ducklake_secret.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/main/secret/secret.hpp"
#include "duckdb/main/secret/secret_manager.hpp"

namespace duckdb {

class DuckLakeSecret {
public:
	static constexpr const char *DEFAULT_SECRET = "__default_ducklake";

public:
	static unique_ptr<BaseSecret> CreateDuckLakeSecretFunction(ClientContext &context, CreateSecretInput &input);
	static unique_ptr<SecretEntry> GetSecret(ClientContext &context, const string &secret_name);
	//! The secret that an ATTACH takes: the one with the path as its name, or the default secret without a path
	static unique_ptr<SecretEntry> GetAttachSecret(ClientContext &context, const string &path);
	//! Whether two secrets that an ATTACH found under one name give it the same values, or both are missing
	static bool SameSecret(optional_ptr<const SecretEntry> left, optional_ptr<const SecretEntry> right);

	static bool PathIsSecret(const string &path);

	static SecretType GetSecretType();
	static CreateSecretFunction GetFunction();
};

} // namespace duckdb
