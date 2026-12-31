#include "duckdb/common/error_data.hpp"
#include "duckdb/common/types/variant/variant_binary_decoder.hpp"
#include "duckdb/function/scalar_function.hpp"
#include "common/ducklake_util.hpp"

namespace duckdb {

//! Where an object or array of an encoded VARIANT has the offsets of its values and the values
struct EncodedNestedValue {
	idx_t offsets;
	idx_t offset_size;
	idx_t values;
	idx_t count;
	idx_t next;
};

static idx_t ReadLittleEndian(const string_t &bytes, idx_t offset, idx_t width) {
	if (offset + width > bytes.GetSize()) {
		throw InvalidInputException("The bytes end inside an encoded VARIANT");
	}
	auto data = const_data_ptr_cast(bytes.GetData()) + offset;
	idx_t result = 0;
	for (idx_t i = 0; i < width; i++) {
		result |= idx_t(data[i]) << (8 * i);
	}
	return result;
}

//! The size without the header byte
static idx_t EncodedPrimitiveSize(const string_t &bytes, idx_t offset, VariantPrimitiveType type) {
	switch (type) {
	case VariantPrimitiveType::INT8:
		return sizeof(int8_t);
	case VariantPrimitiveType::INT16:
		return sizeof(int16_t);
	case VariantPrimitiveType::INT32:
	case VariantPrimitiveType::DATE:
	case VariantPrimitiveType::FLOAT:
		return sizeof(int32_t);
	case VariantPrimitiveType::INT64:
	case VariantPrimitiveType::DOUBLE:
	case VariantPrimitiveType::TIMESTAMP_MICROS:
	case VariantPrimitiveType::TIMESTAMP_NTZ_MICROS:
	case VariantPrimitiveType::TIME_NTZ_MICROS:
	case VariantPrimitiveType::TIMESTAMP_NANOS:
	case VariantPrimitiveType::TIMESTAMP_NTZ_NANOS:
		return sizeof(int64_t);
	// the scale of a DECIMAL takes a byte
	case VariantPrimitiveType::DECIMAL4:
		return 1 + sizeof(int32_t);
	case VariantPrimitiveType::DECIMAL8:
		return 1 + sizeof(int64_t);
	case VariantPrimitiveType::DECIMAL16:
		return 1 + sizeof(hugeint_t);
	case VariantPrimitiveType::UUID:
		return sizeof(hugeint_t);
	case VariantPrimitiveType::BINARY:
	case VariantPrimitiveType::STRING:
		return sizeof(uint32_t) + ReadLittleEndian(bytes, offset, sizeof(uint32_t));
	default:
		// a NULL or a BOOLEAN is only a header byte
		return 0;
	}
}

//! Finds the end of the value at the offset, without a gap between the values of an object or array
static idx_t EncodedValueEnd(const string_t &bytes, idx_t offset, idx_t &decimals) {
	// a stack leaves the nesting depth unbounded
	vector<EncodedNestedValue> parents;
	do {
		auto header =
		    VariantValueMetadata::FromHeaderByte(UnsafeNumericCast<uint8_t>(ReadLittleEndian(bytes, offset, 1)));
		offset++;
		if (header.basic_type == VariantBasicType::PRIMITIVE) {
			offset += EncodedPrimitiveSize(bytes, offset, header.primitive_type);
			decimals += header.primitive_type == VariantPrimitiveType::DECIMAL4 ||
			            header.primitive_type == VariantPrimitiveType::DECIMAL8 ||
			            header.primitive_type == VariantPrimitiveType::DECIMAL16;
		} else if (header.basic_type == VariantBasicType::SHORT_STRING) {
			offset += header.string_size;
		} else {
			idx_t count_size = header.is_large ? sizeof(uint32_t) : sizeof(uint8_t);
			auto count = ReadLittleEndian(bytes, offset, count_size);
			idx_t field_id_size = header.basic_type == VariantBasicType::OBJECT ? header.field_id_size : 0;
			auto offsets = offset + count_size + count * field_id_size;
			offset = offsets + (count + 1) * header.field_offset_size;
			parents.push_back({offsets, header.field_offset_size, offset, count, 0});
		}
		while (!parents.empty()) {
			auto &parent = parents.back();
			auto next_offset = parent.offsets + parent.next * parent.offset_size;
			if (parent.values + ReadLittleEndian(bytes, next_offset, parent.offset_size) != offset) {
				throw InvalidInputException("The values of an encoded VARIANT do not follow each other");
			}
			if (parent.next++ < parent.count) {
				break;
			}
			parents.pop_back();
		}
	} while (!parents.empty());
	return offset;
}

static bool IsEncodedVariant(const string_t &bytes) {
	VariantMetadata metadata(bytes);
	auto offset_size = metadata.header.offset_size;
	// the first key follows the offsets of the keys
	if (ReadLittleEndian(bytes, 1 + offset_size, offset_size) != 0) {
		return false;
	}
	idx_t decimals = 0;
	const auto end = EncodedValueEnd(bytes, metadata.total_size, decimals);
	// older versions store no widths behind the value
	return end == bytes.GetSize() || end + decimals == bytes.GetSize();
}

static void VariantFromBytesFunction(DataChunk &args, ExpressionState &state, Vector &result) {
	auto &input = args.data[0];
	try {
		for (auto &entry : input.ValidValues<string_t>()) {
			if (!IsEncodedVariant(entry.GetValue())) {
				throw InvalidInputException("The bytes are not one encoded VARIANT");
			}
		}
		DuckLakeUtil::DecodeInlinedVariants(input, args.size(), result);
	} catch (std::exception &ex) {
		ErrorData error(ex);
		// TRY only catches errors of the input
		if (error.Type() == ExceptionType::NOT_IMPLEMENTED || error.Type() == ExceptionType::IO) {
			throw InvalidInputException(error.RawMessage());
		}
		throw;
	}
}

//! Decodes bytes that are exactly one encoded VARIANT, TRY catches the error of any others
ScalarFunction DuckLakeVariantFromBytesFunction() {
	ScalarFunction function("ducklake_variant_from_bytes", {LogicalType::BLOB}, LogicalType::VARIANT(),
	                        VariantFromBytesFunction);
	function.SetNullHandling(FunctionNullHandling::SPECIAL_HANDLING);
	function.SetFallible();
	return function;
}

} // namespace duckdb
