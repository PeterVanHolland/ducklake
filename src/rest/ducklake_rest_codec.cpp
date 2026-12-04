#include "rest/ducklake_rest_codec.hpp"

#include "duckdb/common/path.hpp"
#include "duckdb/common/types/blob.hpp"
#include "duckdb/common/types/column/column_data_collection.hpp"

namespace duckdb {

void RESTThrowInvalidEnum(const string &name, const char *type_name, const vector<string> &names) {
	throw InvalidInputException("DuckLake REST: \"%s\" is not a valid %s (expected one of %s)", name, type_name,
	                            StringUtil::Join(names, ", "));
}

void RESTExpectObject(RESTJsonIn in, const char *type_name) {
	if (!in.IsNull() && !in.IsObject()) {
		throw InvalidInputException("DuckLake REST: expected a JSON object for %s", type_name);
	}
}

RESTRows::RESTRows() {
}

RESTRows::RESTRows(ColumnDataCollection &rows_p) : rows(rows_p) {
}

RESTRows::RESTRows(unique_ptr<ColumnDataCollection> rows_p) : owned_rows(std::move(rows_p)), rows(owned_rows.get()) {
}

RESTRows::RESTRows(RESTRows &&other) noexcept : owned_rows(std::move(other.owned_rows)), rows(other.rows) {
	other.rows = nullptr;
}

RESTRows &RESTRows::operator=(RESTRows &&other) noexcept {
	owned_rows = std::move(other.owned_rows);
	rows = other.rows;
	other.rows = nullptr;
	return *this;
}

RESTRows::~RESTRows() {
}

//===--------------------------------------------------------------------===//
// Paths
//===--------------------------------------------------------------------===//
static string WithTrailingSeparator(string path) {
	// local paths on Windows end in a backslash
	if (!path.empty() && path.back() != '/' && path.back() != '\\') {
		path += '/'; // LCOV_EXCL_LINE: the data paths of the catalog end in a separator
	}
	return path;
}

RESTPathMapper::RESTPathMapper(string client_path_p, string server_path_p)
    : client_path(WithTrailingSeparator(std::move(client_path_p))),
      server_path(WithTrailingSeparator(std::move(server_path_p))) {
}

string RESTPathMapper::Map(const string &path, const string &from, const string &to) {
	if (from.empty() || to.empty()) {
		return path; // LCOV_EXCL_LINE: a mapper is only set with both data paths
	}
	// the data path without its trailing separator, a path can continue it with either separator (e.g. on Windows)
	auto prefix = from.substr(0, from.size() - 1);
	if (!StringUtil::StartsWith(path, prefix)) {
		return path;
	}
	if (path.size() == prefix.size()) {
		return to.substr(0, to.size() - 1); // LCOV_EXCL_LINE: the paths of the API are below the data path
	}
	if (path[prefix.size()] == '/' || path[prefix.size()] == '\\') {
		return to + path.substr(prefix.size() + 1);
	}
	return path; // LCOV_EXCL_LINE: a path that merely starts with the name of the data path
}

//! Whether the path is the directory, which ends in a separator, or below it
static bool IsWithin(const string &path, const string &directory) {
	return StringUtil::StartsWith(path, directory) ||
	       (!path.empty() && path.size() + 1 == directory.size() && StringUtil::StartsWith(directory, path));
}

//! The path with the directory that it is within replaced by another one
static string ReplaceDirectory(const string &path, const string &directory, const string &replacement) {
	if (path.size() < directory.size()) {
		// the directory itself without its separator, the replacement keeps its own
		return replacement;
	}
	string result;
	result.reserve(replacement.size() + path.size() - directory.size());
	result.append(replacement).append(path, directory.size(), string::npos);
	return result;
}

bool RESTPathMapper::TryParsePath(const string &path, Path &result) {
	try {
		result = Path::FromString(path);
		return true;
	} catch (InvalidInputException &) {
		// e.g. a file URI with a host
		return false;
	}
}

bool RESTPathMapper::IsRelativePath(const string &path, bool if_refused) {
	Path parsed;
	if (!TryParsePath(path, parsed)) {
		return if_refused;
	}
	// a path with a drive and no root is relative to another directory
	return !parsed.IsAbsolute() && !parsed.HasDrive();
}

string RESTPathMapper::NormalizeDirectory(const string &directory) {
	auto normalized = Path::FromString(directory).ToString();
	// a directory without a segment is the working directory
	return normalized == "." ? "./" : normalized;
}

bool RESTPathMapper::IsSameDirectory(const string &directory, const string &normalized) {
	// a backslash separates too in a lake that ends its paths with one
	bool backslash = directory.back() == '\\';
	// nothing but "." segments and doubled separators may be gone
	string kept;
	for (auto &segment : StringUtil::Split(backslash ? StringUtil::Replace(directory, "\\", "/") : directory, '/')) {
		if (!segment.empty() && segment != ".") {
			kept += segment + "/";
		}
	}
	if ((kept.empty() ? "./" : kept) != (backslash ? StringUtil::Replace(normalized, "\\", "/") : normalized)) {
		return false;
	}
	// and no "~", scheme or drive may have come to the front
	return (normalized[0] != '~' || directory[0] == '~') && IsRelativePath(normalized, false);
}

RESTPathMapper::RESTPathMapper(const RESTServedDataPath &served_path)
    : RESTPathMapper(served_path.normalized_path, served_path.absolute_path) {
	working_directory = WithTrailingSeparator(served_path.working_directory);
	catalog_path = WithTrailingSeparator(served_path.data_path);
	catalog_path_is_alias = served_path.same_directory;
}

bool RESTPathMapper::IsDirectory(const string &path) const {
	// the paths of schemas and tables end in the separator of the lake
	return !path.empty() && path.back() == catalog_path.back();
}

string RESTPathMapper::ToServer(const string &path) const {
	if (working_directory.empty()) {
		return Map(path, client_path, server_path);
	}
	string normalized;
	if (IsDirectory(path) && IsRelativePath(path, false)) {
		// writers normalize the directory that they write to, so that is where its files are
		normalized = NormalizeDirectory(path);
	}
	auto &spelled = normalized.empty() ? path : normalized;
	if (IsWithin(spelled, client_path)) {
		return ReplaceDirectory(spelled, client_path, server_path);
	}
	if (catalog_path_is_alias && IsWithin(spelled, catalog_path)) {
		return ReplaceDirectory(spelled, catalog_path, server_path);
	}
	if (spelled.empty() || spelled[0] == '~' || !IsRelativePath(spelled, true)) {
		return spelled;
	}
	// a relative path outside of the data path, or a file in a spelling of it that is another place: what the server
	// opens
	return working_directory + spelled;
}

string RESTPathMapper::ToClient(const string &path) const {
	if (working_directory.empty()) {
		return Map(path, server_path, client_path);
	}
	if (!IsWithin(path, server_path)) {
		return path;
	}
	// a file comes back in the spelling of the files that the server writes if the catalog spells another directory
	return ReplaceDirectory(path, server_path, catalog_path_is_alias || IsDirectory(path) ? catalog_path : client_path);
}

static thread_local optional_ptr<const RESTPathMapper> current_path_mapper;

RESTPathScope::RESTPathScope(optional_ptr<const RESTPathMapper> mapper) : previous(current_path_mapper) {
	current_path_mapper = mapper;
}

RESTPathScope::~RESTPathScope() {
	current_path_mapper = previous;
}

optional_ptr<const RESTPathMapper> RESTPathScope::Current() {
	return current_path_mapper;
}

JSONMutableValue RESTPathCodec::Write(JSONWriter &writer, const string &value) {
	auto mapper = RESTPathScope::Current();
	return writer.CreateString(mapper ? mapper->ToServer(value) : value);
}

void RESTPathCodec::Read(RESTJsonIn in, string &result) {
	auto mapper = RESTPathScope::Current();
	result = in.Str();
	if (mapper) {
		result = mapper->ToClient(result);
	}
}

JSONMutableValue RESTBase64Codec::Write(JSONWriter &writer, const string &value) {
	return writer.CreateString(Blob::ToBase64(string_t(value)));
}

void RESTBase64Codec::Read(RESTJsonIn in, string &result) {
	result = Blob::FromBase64(string_t(in.Str()));
}

JSONMutableValue RESTTimestampCodec::Write(JSONWriter &writer, timestamp_tz_t value) {
	return writer.CreateString(Value::TIMESTAMPTZ(value).ToString());
}

JSONMutableValue RESTTimestampCodec::Write(JSONWriter &writer, const string &value) {
	return writer.CreateString(value);
}

void RESTTimestampCodec::Read(RESTJsonIn in, timestamp_tz_t &result) {
	result = Value(in.Str()).DefaultCastAs(LogicalType::TIMESTAMP_TZ).GetValue<timestamp_tz_t>();
}

void RESTTimestampCodec::Read(RESTJsonIn in, string &result) {
	// timestamps that are kept as strings end up in metadata queries
	result = in.Str();
	Value(result).DefaultCastAs(LogicalType::TIMESTAMP_TZ);
}

} // namespace duckdb
