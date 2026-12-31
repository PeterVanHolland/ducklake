#include "storage/ducklake_secret.hpp"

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

unique_ptr<SecretEntry> DuckLakeSecret::GetAttachSecret(ClientContext &context, const string &path) {
	return GetSecret(context, path.empty() ? DEFAULT_SECRET : path);
}

bool DuckLakeSecret::SameSecret(optional_ptr<const SecretEntry> left, optional_ptr<const SecretEntry> right) {
	if (!left || !right) {
		return !left && !right;
	}
	auto &left_values = left->secret->Cast<KeyValueSecret>().secret_map;
	auto &right_values = right->secret->Cast<KeyValueSecret>().secret_map;
	if (left_values.size() != right_values.size()) {
		return false;
	}
	for (auto &entry : left_values) {
		auto other = right_values.find(entry.first);
		if (other == right_values.end()) {
			return false;
		}
		// values that are equal can still be written differently, and the options are read from what is written
		auto &value = entry.second;
		auto &other_value = other->second;
		if (value.type() != other_value.type() || value.ToString() != other_value.ToString() ||
		    value.ToSQLString() != other_value.ToSQLString()) {
			return false;
		}
	}
	return true;
}

} // namespace duckdb
