//===----------------------------------------------------------------------===//
//                         DuckDB
//
// functions/ducklake_stored_arrow.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/parser/expression/function_expression.hpp"

namespace duckdb {
class ScalarFunction;

//! A stored a -> (b ->> c), which is an arrow chain if DuckDB 2.0.0 wrote it. A function decides when it knows b.
class StoredArrowExpression : public FunctionExpression {
public:
	//! The operands are a, b and the paths of the ->> operators from the inside out
	explicit StoredArrowExpression(vector<unique_ptr<ParsedExpression>> operands);

	static ScalarFunction GetFunction();
	//! The arrow of the stored text for operands in the order of the constructor
	static unique_ptr<ParsedExpression> GetArrow(vector<unique_ptr<ParsedExpression>> operands);

	//! The text and the serialized form are those of the stored arrow
	string ToString() const override;
	void Serialize(Serializer &serializer) const override;
	unique_ptr<ParsedExpression> Copy() const override;

private:
	unique_ptr<ParsedExpression> GetArrow() const;
};

} // namespace duckdb
