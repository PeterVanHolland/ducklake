//===----------------------------------------------------------------------===//
//                         DuckDB
//
// rest/ducklake_rest_multipart.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/common/common.hpp"
#include "duckdb/common/optional_ptr.hpp"
#include "duckdb/common/string.hpp"

namespace duckdb {

//! The type of the content of the parts that hold tables
extern const char *const REST_ARROW_STREAM;

//! A part of a multipart/mixed message: a region of the body
struct RESTMultipartPart {
	string name;
	string content_type;
	idx_t offset;
	idx_t size;
};

struct RESTMultipart {
	//! Whether a content type is the one of a multipart message
	static bool IsMultipart(const string &content_type);
	//! The parts of a message
	static vector<RESTMultipartPart> Parse(const string &body, const string &content_type);
	static optional_ptr<const RESTMultipartPart> TryFind(const vector<RESTMultipartPart> &parts, const string &name);
	static const RESTMultipartPart &Find(const vector<RESTMultipartPart> &parts, const string &name);
	static string CreateBoundary();
};

//! Writes a multipart/mixed message in memory, into a string or into bytes. The content of each part starts at a
//! multiple of 8 bytes of the message, as Arrow arrays have to be aligned
template <class BODY>
class RESTMultipartWriter {
public:
	RESTMultipartWriter() : boundary(RESTMultipart::CreateBoundary()) {
	}

	template <class CONTENT>
	void AddPart(const string &name, const string &content_type, const CONTENT &content) {
		string head = "--" + boundary + "\r\nContent-Type: " + content_type +
		              "\r\nContent-Disposition: form-data; name=\"" + name + "\"\r\n";
		auto data_offset = body.size() + head.size() + 2;
		auto padding = (8 - data_offset % 8) % 8;
		if (padding > 0) {
			// the padding is a header of its own, which needs 5 bytes
			padding += padding < 5 ? 8 : 0;
			head += "X:" + string(padding - 4, ' ') + "\r\n";
		}
		head += "\r\n";
		// room for the part and the closing boundary
		body.reserve(body.size() + head.size() + content.size() + boundary.size() + 8);
		body.append(head.data(), head.size());
		body.append(content.data(), content.size());
		body.append("\r\n", 2);
	}
	//! The message, and its content type
	BODY Finish(string &content_type) {
		string end = "--" + boundary + "--\r\n";
		body.append(end.data(), end.size());
		content_type = "multipart/mixed; boundary=" + boundary;
		return std::move(body);
	}

private:
	string boundary;
	BODY body;
};

} // namespace duckdb
