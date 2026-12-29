#include "storage/ducklake_metadata_profile.hpp"

#include "duckdb/common/enum_util.hpp"
#include "duckdb/common/error_data.hpp"
#include "duckdb/common/exception.hpp"
#include "duckdb/function/cast_rules.hpp"
#include "duckdb/common/json_document.hpp"
#include "duckdb/main/config.hpp"
#include "duckdb/main/database.hpp"
#include "duckdb/storage/storage_extension.hpp"
#include "re2/re2.h"
#include "storage/ducklake_metadata_manager.hpp"
#include "storage/ducklake_storage.hpp"

namespace duckdb {

optional_ptr<const DuckLakeCommitErrorRule> DuckLakeMetadataProfile::FindCommitErrorRule(const string &message) const {
	for (auto &rule : commit_errors) {
		if (duckdb_re2::RE2::PartialMatch(message, *rule.pattern)) {
			return &rule;
		}
	}
	return nullptr;
}

const DuckLakeMetadataProfile &DuckLakeMetadataProfile::Default() {
	static const DuckLakeMetadataProfile DEFAULT_PROFILE;
	return DEFAULT_PROFILE;
}

//! Whether a profile entry is for a nested type
static bool IsNestedTypeId(LogicalTypeId type) {
	switch (type) {
	case LogicalTypeId::STRUCT:
	case LogicalTypeId::LIST:
	case LogicalTypeId::MAP:
	case LogicalTypeId::ARRAY:
	case LogicalTypeId::UNION:
		return true;
	default:
		return false;
	}
}

//! Whether the type has parameters, which the type id of a profile entry does not name
static bool HasTypeParameters(const LogicalType &type) {
	auto info_type = type.GetTypeInfo().type;
	return info_type != LogicalTypeInfoType::INVALID_TYPE_INFO && info_type != LogicalTypeInfoType::GENERIC_TYPE_INFO;
}

//! The number of decimal digits that hold every value of an integer type or of BOOLEAN, 0 for other types and above
//! 38 digits
static idx_t IntegerDigits(LogicalTypeId type) {
	switch (type) {
	case LogicalTypeId::BOOLEAN:
		return 1;
	case LogicalTypeId::TINYINT:
	case LogicalTypeId::UTINYINT:
		return 3;
	case LogicalTypeId::SMALLINT:
	case LogicalTypeId::USMALLINT:
		return 5;
	case LogicalTypeId::INTEGER:
	case LogicalTypeId::UINTEGER:
		return 10;
	case LogicalTypeId::BIGINT:
		return 19;
	case LogicalTypeId::UBIGINT:
		return 20;
	default:
		return 0;
	}
}

//! Whether a column of the type gives back every value of the type of a profile entry after a cast there and back
static bool ColumnTypeHoldsEveryValue(LogicalTypeId type, const LogicalType &column_type) {
	auto digits = IntegerDigits(type);
	switch (column_type.id()) {
	case LogicalTypeId::VARCHAR:
		// a text has no types of the values of a VARIANT, and a time zone offset only in minutes
		return type != LogicalTypeId::VARIANT && type != LogicalTypeId::TIMESTAMP_TZ &&
		       type != LogicalTypeId::TIMESTAMP_TZ_NS;
	case LogicalTypeId::DECIMAL:
		return digits && DecimalType::GetWidth(column_type) - DecimalType::GetScale(column_type) >= digits;
	case LogicalTypeId::DOUBLE:
		// 53 bits hold an integer exactly
		return type == LogicalTypeId::DOUBLE || type == LogicalTypeId::FLOAT || (digits && digits <= 10);
	case LogicalTypeId::FLOAT:
		// 24 bits hold an integer exactly
		return type == LogicalTypeId::FLOAT || (digits && digits <= 5);
	case LogicalTypeId::BIGNUM:
		// a BIGNUM is used for integers of up to 64 bits only
		return type == LogicalTypeId::BIGNUM || digits >= 3;
	default:
		break;
	}
	if (column_type.id() == type) {
		return type == LogicalTypeId::VARIANT || !HasTypeParameters(column_type);
	}
	if (!column_type.IsIntegral()) {
		return false;
	}
	if (type == LogicalTypeId::BOOLEAN) {
		return true;
	}
	bool is_integer = digits >= 3 || type == LogicalTypeId::HUGEINT || type == LogicalTypeId::UHUGEINT;
	// between integer types DuckDB casts implicitly where every value fits, the alias of a column type does not count
	return is_integer && CastRules::ImplicitCast(LogicalType(type), LogicalType(column_type.id())) >= 0;
}

//! The name of the resolved type without an alias, which can be given to another type later. Empty for a type with
//! parameters other than those of a DECIMAL
static string ResolvedTypeName(const LogicalType &column_type) {
	if (column_type.id() == LogicalTypeId::DECIMAL) {
		return LogicalType::DECIMAL(DecimalType::GetWidth(column_type), DecimalType::GetScale(column_type)).ToString();
	}
	bool has_fixed_parameters =
	    column_type.id() == LogicalTypeId::VARIANT || column_type.id() == LogicalTypeId::VARCHAR;
	if (has_fixed_parameters || !HasTypeParameters(column_type)) {
		return LogicalType(column_type.id()).ToString();
	}
	return string();
}

shared_ptr<const DuckLakeMetadataProfile>
DuckLakeMetadataProfile::Resolve(shared_ptr<const DuckLakeMetadataProfile> profile, ClientContext &metadata_context) {
	if (!profile || profile->column_type_overrides.empty()) {
		return profile;
	}
	auto resolved = make_shared_ptr<DuckLakeMetadataProfile>(*profile);
	for (auto &entry : profile->column_type_overrides) {
		auto type = entry.first;
		bool is_text_type = type == LogicalTypeId::VARCHAR;
		auto column_type_name = "\"" + entry.second + "\"";
		if (IsNestedTypeId(type)) {
			if (!profile->natively_unsupported_types.count(type)) {
				resolved->unfit_column_types[type] =
				    column_type_name + ", but a nested type has no column type of its own";
			}
			continue;
		}
		LogicalType column_type;
		try {
			column_type = TransformStringToLogicalType(entry.second, metadata_context);
		} catch (std::exception &ex) {
			// the column type is no type of the metadata database
			ErrorData error(ex);
			if (is_text_type) {
				throw InvalidInputException("The metadata profile creates VARCHAR columns as \"%s\", which is no type "
				                            "of the metadata database: %s",
				                            entry.second, error.RawMessage());
			}
			resolved->unfit_column_types[type] = column_type_name + ", which is no type of the metadata database";
			continue;
		}
		if (type == LogicalTypeId::SQLNULL) {
			// every type holds NULL, also one that gets its name from the profile again
			auto type_name = ResolvedTypeName(column_type);
			if (!type_name.empty()) {
				resolved->column_type_overrides[type] = type_name;
			}
			continue;
		}
		bool is_binary = is_text_type && column_type.id() == LogicalTypeId::BLOB;
		if (is_text_type && profile->natively_unsupported_types.count(type)) {
			// strings are written as bytes, which a VARIANT keeps too
			if (!is_binary && column_type.id() != LogicalTypeId::VARIANT) {
				throw InvalidInputException("The metadata profile creates VARCHAR columns as \"%s\", which is %s in "
				                            "the metadata database: \"types.column_type_overrides\" must name a "
				                            "binary column type for VARCHAR",
				                            entry.second, column_type.ToString());
			}
			continue;
		}
		if (is_text_type && !is_binary && column_type.id() != LogicalTypeId::VARCHAR) {
			throw InvalidInputException("The metadata profile creates VARCHAR columns as \"%s\", which is %s in the "
			                            "metadata database: \"types.column_type_overrides\" must name a text or a "
			                            "binary column type for VARCHAR",
			                            entry.second, column_type.ToString());
		}
		if (!is_text_type && !ColumnTypeHoldsEveryValue(type, column_type)) {
			resolved->unfit_column_types[type] =
			    column_type_name + ", a column type that does not hold every " + EnumUtil::ToString(type) + " value";
			continue;
		}
		// the columns get the type that was looked at
		resolved->column_type_overrides[type] = ResolvedTypeName(column_type);
		if (is_binary) {
			// a cast to a binary column and back changes strings
			resolved->natively_unsupported_types.insert(type);
		}
	}
	return std::move(resolved);
}

namespace {

//! Reads the fields of a profile from its JSON
class DuckLakeProfileParser {
public:
	explicit DuckLakeProfileParser(DuckLakeMetadataProfile &profile) : profile(profile) {
	}

	void ParseProfile(JSONValue root) {
		root.IterateObject([&](const string &key, JSONValue value) {
			if (key == "base") {
				// resolved before the other fields
				return;
			}
			if (key == "types") {
				ParseTypes(value);
			} else if (key == "max_column_count") {
				profile.max_column_count = GetCount(key, value);
			} else if (key == "system_column_names") {
				profile.system_column_names.clear();
				IterateStrings(key, value, [&](const string &name) { profile.system_column_names.push_back(name); });
			} else if (key == "dropped_tables_stay_readable") {
				profile.dropped_tables_stay_readable = GetBoolean(key, value);
			} else if (key == "rename_inlined_columns_by_copy") {
				profile.rename_inlined_columns_by_copy = GetBoolean(key, value);
			} else if (key == "commit_errors") {
				ParseCommitErrors(value);
			} else if (key == "reset_settings") {
				profile.reset_settings.clear();
				IterateStrings(key, value, [&](const string &name) { profile.reset_settings.push_back(name); });
			} else if (key == "reported_catalog_type") {
				profile.reported_catalog_type = GetString(key, value);
			} else {
				throw InvalidInputException("unknown field \"%s\"", key);
			}
		});
		if (profile.natively_unsupported_types.count(LogicalTypeId::VARCHAR) &&
		    !profile.column_type_overrides.count(LogicalTypeId::VARCHAR)) {
			// strings are written as bytes then, a column of a string type would keep their escaped text
			throw InvalidInputException("\"types.natively_unsupported\" lists VARCHAR, strings are then stored as "
			                            "bytes and \"types.column_type_overrides\" must name a binary column type "
			                            "for VARCHAR");
		}
	}

private:
	void ParseTypes(JSONValue types) {
		ExpectObject("types", types);
		types.IterateObject([&](const string &key, JSONValue value) {
			if (key == "natively_unsupported") {
				profile.natively_unsupported_types.clear();
				IterateStrings(key, value,
				               [&](const string &name) { profile.natively_unsupported_types.insert(GetTypeId(name)); });
			} else if (key == "column_type_overrides") {
				ExpectObject(key, value);
				profile.column_type_overrides.clear();
				value.IterateObject([&](const string &name, JSONValue column_type) {
					profile.column_type_overrides[GetTypeId(name)] = GetString(name, column_type);
				});
			} else {
				throw InvalidInputException("unknown field \"types.%s\"", key);
			}
		});
	}

	void ParseCommitErrors(JSONValue rules) {
		if (!rules.IsArray()) {
			throw InvalidInputException("\"commit_errors\" must be an array");
		}
		profile.commit_errors.clear();
		rules.IterateArray([&](JSONValue rule_value) {
			ExpectObject("commit_errors", rule_value);
			DuckLakeCommitErrorRule rule;
			rule_value.IterateObject([&](const string &key, JSONValue value) {
				if (key == "pattern") {
					rule.pattern = CompilePattern(GetString(key, value));
				} else if (key == "retryable") {
					rule.retryable = GetBoolean(key, value);
				} else if (key == "hint") {
					rule.hint = GetString(key, value);
				} else if (key == "hint_unless_parameter") {
					ExpectObject(key, value);
					value.IterateObject([&](const string &parameter, JSONValue parameter_value) {
						rule.hint_unless_parameters[parameter] = GetString(parameter, parameter_value);
					});
				} else {
					throw InvalidInputException("unknown field \"commit_errors.%s\"", key);
				}
			});
			if (!rule.pattern) {
				throw InvalidInputException("a rule of \"commit_errors\" has no \"pattern\"");
			}
			profile.commit_errors.push_back(std::move(rule));
		});
	}

	static shared_ptr<duckdb_re2::RE2> CompilePattern(const string &pattern) {
		duckdb_re2::RE2::Options options;
		options.set_case_sensitive(false);
		options.set_log_errors(false);
		auto result = make_shared_ptr<duckdb_re2::RE2>(pattern, options);
		if (!result->ok()) {
			throw InvalidInputException("invalid pattern \"%s\": %s", pattern, result->error());
		}
		return result;
	}

	static LogicalTypeId GetTypeId(const string &name) {
		try {
			return EnumUtil::FromString<LogicalTypeId>(name);
		} catch (std::exception &ex) {
			ErrorData error(ex);
			throw InvalidInputException("unknown type \"%s\": %s", name, error.RawMessage());
		}
	}

	static void ExpectObject(const string &key, JSONValue value) {
		if (!value.IsObject()) {
			throw InvalidInputException("\"%s\" must be an object", key);
		}
	}

	static string GetString(const string &key, JSONValue value) {
		if (!value.IsString()) {
			throw InvalidInputException("\"%s\" must be a string", key);
		}
		return value.GetString();
	}

	static bool GetBoolean(const string &key, JSONValue value) {
		if (value.GetType() != JSONValueType::BOOLEAN) {
			throw InvalidInputException("\"%s\" must be a boolean", key);
		}
		return value.GetBoolean();
	}

	static idx_t GetCount(const string &key, JSONValue value) {
		if (value.GetType() != JSONValueType::UNSIGNED_INTEGER) {
			throw InvalidInputException("\"%s\" must be a non-negative integer", key);
		}
		return value.GetUnsignedInteger();
	}

	static void IterateStrings(const string &key, JSONValue value,
	                           const std::function<void(const string &)> &callback) {
		if (!value.IsArray()) {
			throw InvalidInputException("\"%s\" must be an array of strings", key);
		}
		value.IterateArray([&](JSONValue element) { callback(GetString(key, element)); });
	}

private:
	DuckLakeMetadataProfile &profile;
};

} // namespace

DuckLakeMetadataProfiles &DuckLakeMetadataProfiles::Get(DatabaseInstance &db) {
	auto extension = StorageExtension::Find(DBConfig::GetConfig(db), "ducklake");
	if (!extension) {
		// LCOV_EXCL_START
		throw InternalException("DuckLake storage extension is not registered");
		// LCOV_EXCL_STOP
	}
	return static_cast<DuckLakeStorageExtension &>(*extension).metadata_profiles;
}

void DuckLakeMetadataProfiles::Register(const string &name, const string &json, bool replace) {
	try {
		if (DuckLakeMetadataManager::HasBuiltInManager(name)) {
			throw InvalidInputException("DuckLake has a built-in metadata manager of this name");
		}
		JSONParseError parse_error;
		auto document = JSONDocument::TryParse(json.c_str(), json.size(), parse_error);
		if (!document) {
			throw InvalidInputException("invalid JSON at position %d: %s", parse_error.position, parse_error.message);
		}
		auto root = document->GetRoot();
		if (!root.IsObject()) {
			throw InvalidInputException("the profile must be a JSON object");
		}
		auto profile = make_shared_ptr<DuckLakeMetadataProfile>();
		auto base = root.GetMember("base");
		if (base.IsValid()) {
			if (!base.IsString()) {
				throw InvalidInputException("\"base\" must be a string");
			}
			auto base_profile = Find(base.GetString());
			if (!base_profile) {
				throw InvalidInputException("base \"%s\" is not a registered metadata profile", base.GetString());
			}
			*profile = *base_profile;
		}
		DuckLakeProfileParser(*profile).ParseProfile(root);
		lock_guard<mutex> guard(lock);
		auto &entry = profiles[name];
		if (entry && !replace) {
			return;
		}
		entry = std::move(profile);
	} catch (std::exception &ex) {
		ErrorData error(ex);
		if (error.Type() != ExceptionType::INVALID_INPUT) {
			throw;
		}
		throw InvalidInputException("Failed to register DuckLake metadata profile \"%s\": %s", name,
		                            error.RawMessage());
	}
}

shared_ptr<const DuckLakeMetadataProfile> DuckLakeMetadataProfiles::Find(const string &name) {
	lock_guard<mutex> guard(lock);
	auto entry = profiles.find(name);
	if (entry == profiles.end()) {
		return nullptr;
	}
	return entry->second;
}

} // namespace duckdb
