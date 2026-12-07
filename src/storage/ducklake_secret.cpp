#include "storage/ducklake_secret.hpp"
#include "common/ducklake_util.hpp"
#include "duckdb/common/sql_identifier.hpp"
#include "duckdb/main/client_config.hpp"
#include "duckdb/main/database_path_and_type.hpp"
#include "storage/ducklake_catalog.hpp"

namespace duckdb {

unique_ptr<BaseSecret> DuckLakeSecret::CreateDuckLakeSecretFunction(ClientContext &context, CreateSecretInput &input) {
	// apply any overridden settings
	vector<string> prefix_paths;
	auto result = make_uniq<KeyValueSecret>(prefix_paths, "ducklake", "config", input.name);
	if (input.options.find("metadata_path") == input.options.end()) {
		throw InvalidInputException("metadata_path must be defined when creating a DuckLake secret");
	}
	for (const auto &named_param : input.options) {
		result->secret_map[Identifier(named_param.first)] = named_param.second;
	}
	// the metadata path can be a connection string with a password, the metadata parameters can hold a key
	result->redact_keys.insert(Identifier("metadata_path"));
	result->redact_keys.insert(Identifier("metadata_parameters"));
	return std::move(result);
}

bool DuckLakeSecret::PathIsSecret(const string &path) {
	// secret names can be alphanumeric and have underscores
	for (auto c : path) {
		if (StringUtil::CharacterIsAlphaNumeric(c)) {
			continue;
		}
		if (c == '_') {
			continue;
		}
		return false;
	}
	return true;
}

string DuckLakeSecret::MaskValues(const DuckLakeOptions &options, const string &message) {
	if (options.secret_name.empty()) {
		return message;
	}
	const string secret = " of secret " + options.secret_name + ">";
	auto result = message;
	// the extension of the metadata database shows the path without the prefix that names the extension
	string path = options.metadata_path;
	string type;
	DBPathAndType::ExtractExtensionPrefix(path, type);
	if (!path.empty()) {
		result = StringUtil::Replace(result, path, "<METADATA_PATH" + secret);
	}
	// a message can show a URL without what follows its host, and a password of a URL comes before the host
	auto scheme_end = path.find("://");
	auto host_end = scheme_end == string::npos ? string::npos : path.find('/', scheme_end + 3);
	if (host_end != string::npos) {
		result = StringUtil::Replace(result, path.substr(0, host_end), "<METADATA_PATH" + secret);
	}
	// a parameter can be a word that the message uses itself, so it is only replaced where the message quotes it
	for (auto &parameter : options.metadata_parameters) {
		auto value = parameter.second.IsNull() ? string() : parameter.second.ToString();
		if (value.empty()) {
			continue;
		}
		for (const string quote : {"\"", "'"}) {
			result = StringUtil::Replace(result, quote + value + quote, quote + "<" + parameter.first + secret + quote);
		}
	}
	return result;
}

static constexpr const char *METADATA_PATH_VARIABLE = "ducklake_metadata_path";

static string MetadataParameterVariable(const string &name) {
	return "ducklake_metadata_parameter_" + name;
}

static string ReadVariableSQL(const string &name) {
	// the search path of the connection is the metadata catalog, which the statement may only be attaching
	return "system.main.getvariable(" + SQLString::ToString(name) + ")";
}

DuckLakeSecretVariables::DuckLakeSecretVariables(ClientContext &context, const DuckLakeCatalog &catalog,
                                                 string &attach_query)
    : context(context) {
	if (catalog.SecretName().empty()) {
		return;
	}
	Set(METADATA_PATH_VARIABLE, Value(catalog.MetadataPath()));
	for (auto &parameter : catalog.MetadataParameters()) {
		Set(MetadataParameterVariable(parameter.first), parameter.second);
	}
	attach_query =
	    DuckLakeUtil::ReplacePlaceholders(attach_query, {{"{METADATA_PATH}", ReadVariableSQL(METADATA_PATH_VARIABLE)}});
}

DuckLakeSecretVariables::~DuckLakeSecretVariables() {
	for (auto &name : names) {
		ClientConfig::GetConfig(context).ResetUserVariable(name);
	}
}

void DuckLakeSecretVariables::Set(const string &name, const Value &value) {
	ClientConfig::GetConfig(context).SetUserVariable(name, value);
	names.push_back(name);
}

string DuckLakeSecretVariables::ParameterSQL(const DuckLakeCatalog &catalog, const string &name, const Value &value) {
	if (catalog.SecretName().empty()) {
		return value.ToSQLString();
	}
	return ReadVariableSQL(MetadataParameterVariable(name));
}

SecretType DuckLakeSecret::GetSecretType() {
	SecretType secret_type;
	secret_type.name = "ducklake";
	secret_type.deserializer = KeyValueSecret::Deserialize<KeyValueSecret>;
	secret_type.default_provider = "config";
	return secret_type;
}

CreateSecretFunction DuckLakeSecret::GetFunction() {
	CreateSecretFunction function = {"ducklake", "config", CreateDuckLakeSecretFunction};
	function.named_parameters["data_path"] = LogicalType::VARCHAR;
	function.named_parameters["metadata_schema"] = LogicalType::VARCHAR;
	function.named_parameters["metadata_catalog"] = LogicalType::VARCHAR;
	function.named_parameters["metadata_path"] = LogicalType::VARCHAR;
	function.named_parameters["metadata_parameters"] = LogicalType::MAP(LogicalType::VARCHAR, LogicalType::VARCHAR);
	function.named_parameters["encrypted"] = LogicalType::BOOLEAN;
	function.named_parameters["ducklake_version"] = LogicalType::VARCHAR;
	return function;
}

unique_ptr<SecretEntry> DuckLakeSecret::GetSecret(ClientContext &context, const string &secret_name) {
	auto &secret_manager = SecretManager::Get(context);
	auto transaction = CatalogTransaction::GetSystemCatalogTransaction(context);
	// omitting the storage searches all registered secret storages, including extension-registered ones
	auto secret_entry = secret_manager.GetSecretByName(transaction, secret_name);
	if (secret_entry && secret_entry->secret->GetType() == "ducklake") {
		return secret_entry;
	}
	return nullptr;
}
} // namespace duckdb
