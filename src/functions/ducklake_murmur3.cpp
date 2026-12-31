#include "common/ducklake_murmur3.hpp"
#include "common/ducklake_util.hpp"
#include "duckdb/common/bswap.hpp"
#include "duckdb/common/types/uuid.hpp"
#include "duckdb/common/vector_operations/unary_executor.hpp"
#include "duckdb/function/scalar_function.hpp"

namespace duckdb {

static int32_t HashDouble(double value) {
	return DuckLakeMurmur3::HashValue(value == 0.0 ? 0.0 : value);
}

static int32_t HashString(string_t value) {
	return DuckLakeMurmur3::Hash(const_data_ptr_cast(value.GetData()), value.GetSize());
}

//! The unscaled value as Iceberg hashes it, in the fewest big-endian two's complement bytes that hold it
static int32_t HashDecimal(hugeint_t unscaled) {
	data_t bytes[sizeof(hugeint_t)];
	Store<uint64_t>(BSwapIfLE(static_cast<uint64_t>(unscaled.upper)), bytes);
	Store<uint64_t>(BSwapIfLE(unscaled.lower), bytes + sizeof(uint64_t));
	idx_t start = 0;
	// a leading byte goes when it only repeats the sign bit of the byte behind it
	while (start + 1 < sizeof(hugeint_t) &&
	       ((bytes[start] == 0x00 && bytes[start + 1] < 0x80) || (bytes[start] == 0xFF && bytes[start + 1] >= 0x80))) {
		start++;
	}
	return DuckLakeMurmur3::Hash(bytes + start, sizeof(hugeint_t) - start);
}

template <class T>
static int32_t HashUnscaled(T unscaled) {
	return HashDecimal(hugeint_t(unscaled));
}

static int32_t HashUUID(hugeint_t value) {
	data_t bytes[sizeof(hugeint_t)];
	BaseUUID::ToBlob(value, bytes);
	return DuckLakeMurmur3::Hash(bytes, sizeof(hugeint_t));
}

//! Iceberg hashes a nanosecond timestamp as its microseconds, rounded down
static int32_t HashNanoseconds(int64_t nanos) {
	return DuckLakeMurmur3::HashValue(DuckLakeUtil::FloorNanosToMicros(nanos));
}

//! Hashes by the physical type, which is the hash of every release up to the 1.1 catalog format
static void Murmur3LegacyFunction(DataChunk &args, ExpressionState &state, Vector &result) {
	auto &input = args.data[0];
	auto count = args.size();
	switch (input.GetType().InternalType()) {
	case PhysicalType::BOOL:
		UnaryExecutor::Execute<bool, int32_t>(input, result, count, DuckLakeMurmur3::HashValue<int64_t>);
		break;
	case PhysicalType::INT8:
		UnaryExecutor::Execute<int8_t, int32_t>(input, result, count, DuckLakeMurmur3::HashValue<int64_t>);
		break;
	case PhysicalType::INT16:
		UnaryExecutor::Execute<int16_t, int32_t>(input, result, count, DuckLakeMurmur3::HashValue<int64_t>);
		break;
	case PhysicalType::INT32:
		UnaryExecutor::Execute<int32_t, int32_t>(input, result, count, DuckLakeMurmur3::HashValue<int64_t>);
		break;
	case PhysicalType::INT64:
		UnaryExecutor::Execute<int64_t, int32_t>(input, result, count, DuckLakeMurmur3::HashValue<int64_t>);
		break;
	case PhysicalType::FLOAT:
		UnaryExecutor::Execute<float, int32_t>(input, result, count, HashDouble);
		break;
	case PhysicalType::DOUBLE:
		UnaryExecutor::Execute<double, int32_t>(input, result, count, HashDouble);
		break;
	case PhysicalType::VARCHAR:
		UnaryExecutor::Execute<string_t, int32_t>(input, result, count, HashString);
		break;
	default: {
		Vector varchar_input(LogicalType::VARCHAR);
		VectorOperations::DefaultCast(input, varchar_input, count);
		UnaryExecutor::Execute<string_t, int32_t>(varchar_input, result, count, HashString);
		if (args.AllConstant()) {
			result.SetVectorType(VectorType::CONSTANT_VECTOR);
		}
		break;
	}
	}
}

static void Murmur3ScalarFunction(DataChunk &args, ExpressionState &state, Vector &result) {
	auto &input = args.data[0];
	auto count = args.size();
	switch (input.GetType().id()) {
	case LogicalTypeId::DECIMAL:
		switch (input.GetType().InternalType()) {
		case PhysicalType::INT16:
			UnaryExecutor::Execute<int16_t, int32_t>(input, result, count, HashUnscaled<int16_t>);
			break;
		case PhysicalType::INT32:
			UnaryExecutor::Execute<int32_t, int32_t>(input, result, count, HashUnscaled<int32_t>);
			break;
		case PhysicalType::INT64:
			UnaryExecutor::Execute<int64_t, int32_t>(input, result, count, HashUnscaled<int64_t>);
			break;
		case PhysicalType::INT128:
			UnaryExecutor::Execute<hugeint_t, int32_t>(input, result, count, HashDecimal);
			break;
		default:
			// Iceberg has no DECIMAL of more than 38 digits
			Murmur3LegacyFunction(args, state, result);
			break;
		}
		break;
	case LogicalTypeId::UUID:
		UnaryExecutor::Execute<hugeint_t, int32_t>(input, result, count, HashUUID);
		break;
	case LogicalTypeId::TIMESTAMP_NS:
	case LogicalTypeId::TIMESTAMP_TZ_NS:
		UnaryExecutor::Execute<int64_t, int32_t>(input, result, count, HashNanoseconds);
		break;
	default:
		Murmur3LegacyFunction(args, state, result);
		break;
	}
}

ScalarFunction DuckLakeMurmur3Function(bool legacy) {
	auto func = ScalarFunction("murmur3_32", {LogicalType::ANY}, LogicalType::INTEGER,
	                           legacy ? Murmur3LegacyFunction : Murmur3ScalarFunction);
	func.SetNullHandling(FunctionNullHandling::SPECIAL_HANDLING);
	return func;
}

} // namespace duckdb
