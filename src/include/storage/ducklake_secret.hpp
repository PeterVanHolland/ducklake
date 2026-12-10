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
class DuckLakeCatalog;
struct DuckLakeOptions;

class DuckLakeSecret {
public:
	static constexpr const char *DEFAULT_SECRET = "__default_ducklake";

public:
	static unique_ptr<BaseSecret> CreateDuckLakeSecretFunction(ClientContext &context, CreateSecretInput &input);
	static unique_ptr<SecretEntry> GetSecret(ClientContext &context, const string &secret_name);

	static bool PathIsSecret(const string &path);
	//! Returns the message without the metadata path and parameters of a lake that is attached through a secret
	static string MaskValues(const DuckLakeOptions &options, const string &message);

	static SecretType GetSecretType();
	static CreateSecretFunction GetFunction();
};

//! Lets the ATTACH of the metadata database read the values of a secret from variables of its connection
class DuckLakeSecretVariables {
public:
	DuckLakeSecretVariables(ClientContext &context, const DuckLakeCatalog &catalog, string &attach_query);
	~DuckLakeSecretVariables();

	//! The SQL of a metadata parameter in the statement
	static string ParameterSQL(const DuckLakeCatalog &catalog, const string &name, const Value &value);

private:
	void Set(const string &name, const Value &value);

private:
	ClientContext &context;
	vector<string> names;
};

} // namespace duckdb
