#include "functions/ducklake_stored_arrow.hpp"

#include "duckdb/common/vector_operations/unary_executor.hpp"
#include "duckdb/execution/expression_executor.hpp"
#include "duckdb/function/function_binder.hpp"
#include "duckdb/function/scalar_function.hpp"
#include "duckdb/parser/expression/lambda_expression.hpp"
#include "duckdb/planner/expression/bound_case_expression.hpp"
#include "duckdb/planner/expression/bound_cast_expression.hpp"
#include "duckdb/planner/expression/bound_constant_expression.hpp"
#include "duckdb/planner/expression/bound_function_expression.hpp"
#include "duckdb/planner/expression/bound_reference_expression.hpp"

namespace duckdb {

static constexpr const char *FUNCTION_NAME = "ducklake_stored_arrow";

StoredArrowExpression::StoredArrowExpression(vector<unique_ptr<ParsedExpression>> operands)
    : FunctionExpression(QualifiedName(Identifier::SystemCatalog(), Identifier::DefaultSchema(), FUNCTION_NAME),
                         std::move(operands)) {
	for (auto &argument : GetArgumentsMutable()) {
		auto &operand = argument.GetExpressionMutable();
		if (operand->GetExpressionClass() != ExpressionClass::LAMBDA) {
			continue;
		}
		// in a call the arrow could be a lambda, and a macro does not replace its parameter there
		auto &arrow = operand->Cast<LambdaExpression>();
		vector<unique_ptr<ParsedExpression>> arrow_operands;
		arrow_operands.push_back(std::move(arrow.LeftMutable()));
		arrow_operands.push_back(std::move(arrow.RightMutable()));
		operand = make_uniq<StoredArrowExpression>(std::move(arrow_operands));
	}
}

unique_ptr<ParsedExpression> StoredArrowExpression::GetArrow(vector<unique_ptr<ParsedExpression>> operands) {
	auto right = std::move(operands[1]);
	for (idx_t i = 2; i < operands.size(); i++) {
		vector<unique_ptr<ParsedExpression>> children;
		children.push_back(std::move(right));
		children.push_back(std::move(operands[i]));
		right = make_uniq<FunctionExpression>("->>", std::move(children), nullptr, nullptr, false, true);
	}
	return make_uniq<LambdaExpression>(std::move(operands[0]), std::move(right));
}

unique_ptr<ParsedExpression> StoredArrowExpression::GetArrow() const {
	vector<unique_ptr<ParsedExpression>> operands;
	for (auto &argument : GetArguments()) {
		operands.push_back(argument.GetExpression().Copy());
	}
	auto arrow = GetArrow(std::move(operands));
	arrow->SetAlias(GetAlias());
	return arrow;
}

string StoredArrowExpression::ToString() const {
	return GetArrow()->ToString();
}

void StoredArrowExpression::Serialize(Serializer &serializer) const {
	GetArrow()->Serialize(serializer);
}

unique_ptr<ParsedExpression> StoredArrowExpression::Copy() const {
	vector<unique_ptr<ParsedExpression>> operands;
	for (auto &argument : GetArguments()) {
		operands.push_back(argument.GetExpression().Copy());
	}
	auto copy = make_uniq<StoredArrowExpression>(std::move(operands));
	copy->CopyBase(*this);
	return std::move(copy);
}

struct StoredArrowData : public FunctionData {
	explicit StoredArrowData(bool is_chain, unique_ptr<Expression> arrow = nullptr)
	    : is_chain(is_chain), arrow(std::move(arrow)) {
	}

	unique_ptr<FunctionData> Copy() const override {
		return make_uniq<StoredArrowData>(is_chain, arrow ? arrow->Copy() : nullptr);
	}
	bool Equals(const FunctionData &other_p) const override {
		auto &other = other_p.Cast<StoredArrowData>();
		return is_chain == other.is_chain && Expression::Equals(arrow, other.arrow);
	}

	//! Whether the chain replaces the call, or else the arrow as stored
	bool is_chain;
	//! The arrow over references to the arguments of a call that stays because each value decides
	unique_ptr<Expression> arrow;
};

struct StoredArrowState : public FunctionLocalState {
	StoredArrowState(Context &context, const Expression &arrow) : executor(context, arrow) {
	}

	ExpressionExecutor executor;
};

static unique_ptr<FunctionLocalState> StoredArrowInit(ExpressionState &state, const BoundFunctionExpression &,
                                                      optional_ptr<const FunctionData> bind_data) {
	return make_uniq<StoredArrowState>(state.GetContext(), *bind_data->Cast<StoredArrowData>().arrow);
}

static void StoredArrowFunction(DataChunk &args, ExpressionState &state, Vector &result) {
	auto &local_state = ExecuteFunctionState::GetFunctionState(state)->Cast<StoredArrowState>();
	local_state.executor.ExecuteExpression(args, result);
}

//! Whether text is a JSON object, array or string, another scalar has nothing to extract
static bool IsDocument(string_t text) {
	auto data = text.GetData();
	idx_t start = 0;
	while (start < text.GetSize() && StringUtil::CharacterIsSpace(data[start])) {
		start++;
	}
	if (start == text.GetSize() || (data[start] != '{' && data[start] != '[' && data[start] != '"')) {
		return false;
	}
	return StringUtil::ValidateJSON(data, text.GetSize()).empty();
}

static void IsDocumentFunction(DataChunk &args, ExpressionState &, Vector &result) {
	UnaryExecutor::Execute<string_t, bool>(args.data[0], result, args.size(), IsDocument);
}

static void StoredArrowResolveTypes(ResolveScalarFunctionTypesInput &input) {
	auto &types = input.GetBoundFunction().GetArguments();
	types = input.GetArgumentTypes();
	switch (types[1].id()) {
	case LogicalTypeId::SQLNULL:
	case LogicalTypeId::ENUM:
	case LogicalTypeId::VARIANT:
		types[1] = LogicalType::VARCHAR;
		break;
	default:
		break;
	}
}

static bool IsText(const LogicalType &type) {
	return type.id() == LogicalTypeId::VARCHAR && !type.IsJSONType();
}

//! Binds the chain or the arrow as stored within the query of binder, if any
static unique_ptr<Expression> BindArrow(ClientContext &context, optional_ptr<Binder> binder,
                                        vector<unique_ptr<Expression>> operands, bool is_chain) {
	auto function_binder = binder ? FunctionBinder(*binder) : FunctionBinder(context);
	auto extract = [&](const char *function, unique_ptr<Expression> document, unique_ptr<Expression> path) {
		vector<unique_ptr<Expression>> children;
		children.push_back(std::move(document));
		children.push_back(std::move(path));
		return function_binder.BindScalarFunction(Identifier::DefaultSchema(), function, std::move(children), true,
		                                          binder);
	};
	auto arrow = std::move(operands[1]);
	if (is_chain) {
		arrow = extract("json_extract", std::move(operands[0]), std::move(arrow));
	}
	for (idx_t i = 2; i < operands.size(); i++) {
		arrow = extract("->>", std::move(arrow), std::move(operands[i]));
	}
	return is_chain ? std::move(arrow) : extract("json_extract", std::move(operands[0]), std::move(arrow));
}

static bool IsIndex(const LogicalType &type) {
	return type.IsIntegral() && type.id() != LogicalTypeId::UBIGINT && type.id() != LogicalTypeId::HUGEINT &&
	       type.id() != LogicalTypeId::UHUGEINT;
}

static unique_ptr<FunctionData> StoredArrowBind(BindScalarFunctionInput &input) {
	auto &type = input.GetArguments()[1]->GetReturnType();
	auto key = input.TryGetConstant(1);
	if (key && IsText(type)) {
		return make_uniq<StoredArrowData>(key->IsNull() || !IsDocument(string_t(StringValue::Get(*key))));
	}
	if (key || type.id() != LogicalTypeId::VARCHAR) {
		return make_uniq<StoredArrowData>(IsIndex(type));
	}
	auto &context = input.GetClientContext();
	auto binder = input.HasBinder() ? optional_ptr<Binder>(input.GetBinder()) : nullptr;
	auto references = [&]() {
		vector<unique_ptr<Expression>> operands;
		for (idx_t i = 0; i < input.GetArguments().size(); i++) {
			auto constant = input.TryGetConstant(i);
			if (constant) {
				operands.push_back(make_uniq<BoundConstantExpression>(*constant));
			} else {
				operands.push_back(make_uniq<BoundReferenceExpression>(input.GetArguments()[i]->GetReturnType(), i));
			}
		}
		return operands;
	};
	auto operands = references();
	if (!IsText(type)) {
		// only the paths matter, a NULL document would hide their type
		operands[0] = make_uniq<BoundReferenceExpression>(LogicalType::JSON(), 0U);
	}
	auto chain = BindArrow(context, binder, std::move(operands), true);
	auto chain_type = chain->GetReturnType();
	if (chain_type.id() == LogicalTypeId::LIST) {
		// -> takes a list of paths from a constant only
		return make_uniq<StoredArrowData>(true);
	}
	if (!IsText(type)) {
		return make_uniq<StoredArrowData>(false);
	}
	if (chain->GetExpressionClass() == ExpressionClass::BOUND_CONSTANT) {
		// a NULL document or path gives NULL for every key
		return make_uniq<StoredArrowData>(true);
	}
	ScalarFunction function("is_json_document", {LogicalType::VARCHAR}, LogicalType::BOOLEAN, IsDocumentFunction);
	vector<unique_ptr<Expression>> children;
	children.push_back(make_uniq<BoundReferenceExpression>(type, 1U));
	auto stored = BindArrow(context, binder, references(), false);
	stored = BoundCastExpression::AddCastToType(context, std::move(stored), chain_type);
	auto arrow =
	    make_uniq<BoundCaseExpression>(input.NestedFunctionBinder().BindScalarFunction(function, std::move(children)),
	                                   std::move(stored), std::move(chain));
	input.GetBoundFunction().SetReturnType(chain_type);
	if (arrow->RequiresRebind()) {
		input.GetBoundFunction().SetStability(FunctionStability::CONSISTENT_WITHIN_QUERY);
	}
	return make_uniq<StoredArrowData>(true, std::move(arrow));
}

//! Replaces a call that no value has to decide
static unique_ptr<Expression> StoredArrowBindExpression(FunctionBindExpressionInput &input) {
	auto &bind_data = input.bind_data->Cast<StoredArrowData>();
	if (bind_data.arrow) {
		return nullptr;
	}
	return BindArrow(input.context, input.binder, std::move(input.children), bind_data.is_chain);
}

ScalarFunction StoredArrowExpression::GetFunction() {
	ScalarFunction function(FUNCTION_NAME, {LogicalType::ANY, LogicalType::ANY}, LogicalType::ANY, StoredArrowFunction,
	                        StoredArrowBind);
	function.GetSignature().AddArgs("paths", LogicalType::ANY);
	function.SetResolveTypesCallback(StoredArrowResolveTypes);
	function.SetBindExpressionCallback(StoredArrowBindExpression);
	function.SetInitStateCallback(StoredArrowInit);
	// the binder would replace a call with a NULL before its type is known
	function.SetNullHandling(FunctionNullHandling::SPECIAL_HANDLING);
	function.SetCollationHandling(FunctionCollationHandling::IGNORE_COLLATIONS);
	function.SetFallible();
	return function;
}

} // namespace duckdb
