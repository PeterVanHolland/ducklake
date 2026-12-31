#include "storage/ducklake_view_entry.hpp"
#include "storage/ducklake_transaction.hpp"
#include "storage/ducklake_catalog.hpp"
#include "duckdb/catalog/catalog.hpp"
#include "duckdb/catalog/catalog_entry/schema_catalog_entry.hpp"
#include "duckdb/parser/parsed_data/create_view_info.hpp"
#include "duckdb/parser/parsed_data/comment_on_column_info.hpp"
#include "duckdb/parser/parsed_data/alter_info.hpp"
#include "duckdb/parser/parsed_data/alter_table_info.hpp"
#include "duckdb/parser/keyword_helper.hpp"
#include "duckdb/parser/parser.hpp"
#include "duckdb/parser/parsed_expression_iterator.hpp"
#include "duckdb/parser/query_node/select_node.hpp"
#include "duckdb/parser/tableref/basetableref.hpp"
#include "duckdb/parser/tableref/joinref.hpp"
#include "duckdb/parser/tableref/subqueryref.hpp"
#include "duckdb/parser/query_node/set_operation_node.hpp"
#include "duckdb/parser/query_node/recursive_cte_node.hpp"
#include "duckdb/parser/expression/columnref_expression.hpp"
#include "duckdb/parser/expression/star_expression.hpp"
#include "duckdb/parser/expression/subquery_expression.hpp"
#include "duckdb/common/string_util.hpp"
#include "duckdb/common/sql_identifier.hpp"
#include "common/ducklake_util.hpp"

namespace duckdb {

DuckLakeViewEntry::DuckLakeViewEntry(Catalog &catalog, SchemaCatalogEntry &schema, CreateViewInfo &info,
                                     TableIndex view_id, string view_uuid_p, string query_sql_p,
                                     LocalChange local_change)
    : ViewCatalogEntry(catalog, schema, info), view_id(view_id), view_uuid(std::move(view_uuid_p)),
      query_sql(std::move(query_sql_p)), local_change(local_change),
      has_column_comments(!info.column_comments_map.empty()) {
}

DuckLakeViewEntry::DuckLakeViewEntry(const DuckLakeViewEntry &parent, CreateViewInfo &info, LocalChange local_change)
    : DuckLakeViewEntry(parent.catalog, parent.schema, info, parent.GetViewId(), parent.GetViewUUID(), parent.query_sql,
                        local_change) {
	oid = parent.oid;
	dialect = parent.dialect;
}

unique_ptr<CatalogEntry> DuckLakeViewEntry::AlterEntry(ClientContext &context, AlterInfo &info) {
	switch (info.type) {
	case AlterType::SET_COMMENT: {
		auto &alter = info.Cast<SetCommentInfo>();
		auto info = GetInfo();
		info->comment = alter.comment_value;
		auto &view_info = info->Cast<CreateViewInfo>();
		return make_uniq<DuckLakeViewEntry>(*this, view_info, LocalChangeType::SET_COMMENT);
	}
	case AlterType::ALTER_VIEW: {
		auto &alter_view = info.Cast<AlterViewInfo>();
		switch (alter_view.alter_view_type) {
		case AlterViewType::RENAME_VIEW: {
			auto &rename_view = alter_view.Cast<RenameViewInfo>();
			auto create_info = GetInfo();
			auto &view_info = create_info->Cast<CreateViewInfo>();
			view_info.SetViewName(rename_view.new_view_name);
			// create a complete copy of this view with only the name changed
			return make_uniq<DuckLakeViewEntry>(*this, view_info, LocalChangeType::RENAMED);
		}
		default:
			throw NotImplementedException("Unsupported ALTER VIEW type in DuckLake");
		}
	}
	default:
		throw NotImplementedException("Unsupported ALTER type for VIEW");
	}
}

unique_ptr<CatalogEntry> DuckLakeViewEntry::Alter(ClientContext &context, DuckLakeTransaction &transaction,
                                                  AlterInfo &info) {
	if (info.type == AlterType::SET_COLUMN_COMMENT) {
		return Alter(context, transaction, info.Cast<SetColumnCommentInfo>());
	}
	return AlterEntry(context, info);
}

unique_ptr<CatalogEntry> DuckLakeViewEntry::Alter(ClientContext &context, DuckLakeTransaction &transaction,
                                                  SetColumnCommentInfo &info) {
	if (!transaction.GetCatalog().SupportsV1_1Metadata()) {
		throw InvalidInputException("DuckLake 1.0 does not support COMMENT ON COLUMN for views");
	}

	BindView(context);
	auto column_name = ResolveColumnName(info.column_name);
	auto create_info = GetInfo();
	auto &view_info = create_info->Cast<CreateViewInfo>();
	view_info.column_comments_map[column_name] = info.comment_value;
	return make_uniq<DuckLakeViewEntry>(*this, view_info, LocalChange::SetViewColumnComment(column_name));
}

unique_ptr<DuckLakeViewEntry> DuckLakeViewEntry::CopyUnbound() const {
	unique_ptr<CreateInfo> info;
	{
		// the base info does not parse the query, and the lock keeps GetQuery from setting it meanwhile
		lock_guard<mutex> l(lock);
		info = ViewCatalogEntry::GetInfo();
	}
	auto &view_info = info->Cast<CreateViewInfo>();
	view_info.types.clear();
	view_info.names.clear();
	return make_uniq<DuckLakeViewEntry>(*this, view_info, local_change);
}

unique_ptr<CreateInfo> DuckLakeViewEntry::GetInfo() const {
	auto info = ViewCatalogEntry::GetInfo();
	auto &view_info = info->Cast<CreateViewInfo>();
	if (!view_info.query) {
		view_info.query = ParseSelectStatement();
	}
	return info;
}

static constexpr const char *CATALOG_PLACEHOLDER = "{DUCKLAKE_CATALOG}.";

//! A stored placeholder and the part of a longer name in front of it, if any
struct CatalogPlaceholder {
	idx_t position;
	string prefix;
};

static bool IsNameCharacter(char c) {
	return StringUtil::CharacterIsAlphaNumeric(c) || c == '_' || c == '$' || (c & 0x80);
}

static bool IsNamePart(const string &text) {
	for (auto c : text) {
		if (!IsNameCharacter(c)) {
			return false;
		}
	}
	return true;
}

static vector<CatalogPlaceholder> FindCatalogPlaceholders(const string &sql) {
	vector<CatalogPlaceholder> placeholders;
	for (auto position : DuckLakeUtil::FindOutsideQuotes(sql, CATALOG_PLACEHOLDER)) {
		idx_t name_start = position;
		while (name_start > 0 && IsNameCharacter(sql[name_start - 1])) {
			name_start--;
		}
		placeholders.push_back({position, sql.substr(name_start, position - name_start)});
	}
	return placeholders;
}

//! Fills in the placeholders, those inside a longer name only with a given ending
static string FillCatalogPlaceholders(const string &sql, const vector<CatalogPlaceholder> &placeholders,
                                      const string &catalog_name, optional_ptr<const string> name_ending) {
	string result;
	idx_t copied = 0;
	for (auto &placeholder : placeholders) {
		bool inside_name = !placeholder.prefix.empty();
		if (inside_name && !name_ending) {
			continue;
		}
		result.append(sql, copied, placeholder.position - copied);
		result += inside_name ? *name_ending : catalog_name;
		result += ".";
		copied = placeholder.position + strlen(CATALOG_PLACEHOLDER);
	}
	result.append(sql, copied, string::npos);
	return result;
}

//! Finds a placeholder that fits two relations in reach, one of them through the attach name
struct PlaceholderRelationCheck {
	PlaceholderRelationCheck(const string &stored_sql, const vector<CatalogPlaceholder> &placeholders,
	                         const string &attach_name)
	    : stored_sql(stored_sql), placeholders(placeholders), attach_name(attach_name) {
	}

	const string &stored_sql;
	const vector<CatalogPlaceholder> &placeholders;
	const string &attach_name;
	//! The relations that the visited clause can name, an alias hides the name of its table
	vector<string> visible;
	bool found = false;

	bool IsVisible(const string &name) const {
		for (auto &relation : visible) {
			if (StringUtil::CIEquals(relation, name)) {
				return true;
			}
		}
		return false;
	}

	void CheckQualifier(const string &qualifier) {
		for (auto &placeholder : placeholders) {
			auto &prefix = placeholder.prefix;
			if (prefix.empty() || !StringUtil::CIEquals(qualifier, prefix + attach_name) || !IsVisible(qualifier)) {
				continue;
			}
			for (auto &relation : visible) {
				if (relation.size() <= prefix.size() || StringUtil::CIEquals(relation, qualifier) ||
				    !StringUtil::CIEquals(relation.substr(0, prefix.size()), prefix)) {
					continue;
				}
				found = found || CouldBeWriterName(relation.substr(prefix.size()));
			}
		}
	}

	//! Whether the stored query fits a writer of this name as it fits the attach name
	bool CouldBeWriterName(const string &name) const {
		// the writer replaced its name in front of every dot
		if (!IsNamePart(name) || !DuckLakeUtil::FindOutsideQuotes(stored_sql, name + ".").empty()) {
			return false;
		}
		for (auto &placeholder : placeholders) {
			auto &prefix = placeholder.prefix;
			if (!prefix.empty() && IsVisible(prefix + attach_name) && !IsVisible(prefix + name)) {
				return false;
			}
		}
		return true;
	}

	void Visit(ParsedExpression &root) {
		vector<reference<ParsedExpression>> work;
		work.push_back(root);
		while (!work.empty()) {
			auto &expr = work.back().get();
			work.pop_back();
			if (expr.GetExpressionClass() == ExpressionClass::COLUMN_REF) {
				// a catalog and a schema stand in front of a relation, a column and its fields behind it
				auto &names = expr.Cast<ColumnRefExpression>().ColumnNames();
				for (idx_t i = 0; i + 1 < names.size(); i++) {
					auto &name = names[i].GetIdentifierName();
					CheckQualifier(name);
					if (IsVisible(name)) {
						break;
					}
				}
			} else if (expr.GetExpressionClass() == ExpressionClass::STAR) {
				auto &star = expr.Cast<StarExpression>();
				CheckQualifier(star.RelationName().AsSet().GetIdentifierName());
				for (auto &column : star.ExcludeList()) {
					CheckQualifier(column.table.AsSet().GetIdentifierName());
				}
				for (auto &entry : star.RenameList()) {
					CheckQualifier(entry.first.table.AsSet().GetIdentifierName());
				}
			} else if (expr.GetExpressionClass() == ExpressionClass::SUBQUERY) {
				Visit(*expr.Cast<SubqueryExpression>().SubqueryMutable()->node);
			}
			ParsedExpressionIterator::EnumerateChildren(expr, [&](ParsedExpression &child) { work.push_back(child); });
		}
	}

	void Visit(TableRef &ref) {
		if (ref.type == TableReferenceType::JOIN) {
			auto &join = ref.Cast<JoinRef>();
			Visit(*join.left);
			auto left_count = visible.size();
			Visit(*join.right);
			if (join.condition) {
				Visit(*join.condition);
			}
			if (join.type == JoinType::SEMI || join.type == JoinType::ANTI) {
				// the query around a semi or anti join cannot name its right side
				visible.resize(left_count);
			}
			return;
		}
		if (ref.type == TableReferenceType::SUBQUERY) {
			// a subquery can name the relations in front of it
			Visit(*ref.Cast<SubqueryRef>().subquery->node);
		} else {
			ParsedExpressionIterator::EnumerateTableRefChildren(
			    ref, [&](unique_ptr<ParsedExpression> &expr) { Visit(*expr); });
		}
		if (!ref.alias.empty()) {
			visible.push_back(ref.alias.GetIdentifierName());
		} else if (ref.type == TableReferenceType::BASE_TABLE) {
			visible.push_back(ref.Cast<BaseTableRef>().Table().GetIdentifierName());
		}
	}

	void Visit(QueryNode &node) {
		// a CTE cannot name the relations of the FROM clause that follows it
		for (auto &cte : node.cte_map.map) {
			if (cte.second->query_node) {
				Visit(*cte.second->query_node);
			}
		}
		auto outer_count = visible.size();
		if (node.type == QueryNodeType::SELECT_NODE) {
			auto &select = node.Cast<SelectNode>();
			if (select.from_table) {
				Visit(*select.from_table);
			}
			for (auto &expr : select.select_list) {
				Visit(*expr);
			}
			for (auto &expr : select.groups.group_expressions) {
				Visit(*expr);
			}
			for (auto clause : {&select.where_clause, &select.having, &select.qualify}) {
				if (*clause) {
					Visit(**clause);
				}
			}
		} else if (node.type == QueryNodeType::SET_OPERATION_NODE) {
			for (auto &child : node.Cast<SetOperationNode>().children) {
				Visit(*child);
			}
		} else if (node.type == QueryNodeType::RECURSIVE_CTE_NODE) {
			auto &recursive_cte = node.Cast<RecursiveCTENode>();
			Visit(*recursive_cte.left);
			Visit(*recursive_cte.right);
		}
		ParsedExpressionIterator::EnumerateQueryNodeModifiers(
		    node, [&](unique_ptr<ParsedExpression> &expr) { Visit(*expr); });
		visible.resize(outer_count);
	}
};

bool DuckLakeViewEntry::TryResolveQuery(string &result) const {
	auto placeholders = FindCatalogPlaceholders(query_sql);
	auto &attach_name = catalog.GetName().GetIdentifierName();
	auto quoted_name = SQLIdentifier::ToString(catalog.GetName());
	result = FillCatalogPlaceholders(query_sql, placeholders, quoted_name, &attach_name);
	bool inside_name = false;
	for (auto &placeholder : placeholders) {
		inside_name = inside_name || !placeholder.prefix.empty();
	}
	if (!inside_name) {
		return true;
	}
	// inside a longer name the writer replaced its own name, which only that name restores
	bool restored = IsNamePart(attach_name);
	if (restored) {
		unique_ptr<SelectStatement> statement;
		try {
			auto parser = Parser::GetBuiltinParser();
			statement = CreateViewInfo::ParseSelect(parser, result);
		} catch (const std::exception &) { // NOLINT
			// the caller reports a query that does not parse
			return true;
		}
		PlaceholderRelationCheck check(query_sql, placeholders, attach_name);
		check.Visit(*statement->node);
		restored = !check.found;
	}
	if (!restored) {
		result = FillCatalogPlaceholders(query_sql, placeholders, quoted_name, nullptr);
	}
	return restored;
}

string DuckLakeViewEntry::ToSQL() const {
	auto qualified_name = schema.GetQualifiedName(name);
	qualified_name.StripCatalog();
	string result = "CREATE VIEW ";
	result += qualified_name.ToString(QualifiedNameToStringMode::HIDE_DEFAULT_SCHEMA);
	if (!aliases.empty()) {
		result += " (";
		result += StringUtil::Join(aliases, aliases.size(), ", ",
		                           [](const Identifier &alias) { return SQLIdentifier::ToString(alias); });
		result += ")";
	}
	result += " AS ";
	// switcharoo of generic {DUCKLAKE_CATALOG}. with actual catalog name
	string resolved_sql;
	TryResolveQuery(resolved_sql);
	result += resolved_sql;
	result += ";";
	return result;
}

// LCOV_EXCL_START
unique_ptr<CatalogEntry> DuckLakeViewEntry::Copy(ClientContext &context) const {
	D_ASSERT(!internal);
	auto create_info = GetInfo();

	return make_uniq<DuckLakeViewEntry>(*this, create_info->Cast<CreateViewInfo>(), local_change);
}
// LCOV_EXCL_STOP

unique_ptr<SelectStatement> DuckLakeViewEntry::ParseSelectStatement() const {
	if (!IsDuckDBDialect(dialect)) {
		throw BinderException("View %s has no definition that DuckDB can run, the catalog has one of the dialect %s",
		                      SQLIdentifier::ToString(name.GetIdentifierName()), dialect);
	}
	auto parser = Parser::GetBuiltinParser();
	// switcharoo of generic {DUCKLAKE_CATALOG}. with actual catalog name
	string resolved_sql;
	if (!TryResolveQuery(resolved_sql)) {
		throw BinderException("View %s was stored by DuckLake 1.0 with a {DUCKLAKE_CATALOG} placeholder inside a "
		                      "name, and the name that the placeholder stood for cannot be told under this attach "
		                      "name. Create the view again",
		                      SQLIdentifier::ToString(name.GetIdentifierName()));
	}
	return CreateViewInfo::ParseSelect(parser, resolved_sql);
}

const SelectStatement &DuckLakeViewEntry::GetQuery() {
	lock_guard<mutex> l(lock);
	if (!query) {
		// parse the query
		query = ParseSelectStatement();
	}
	return *query;
}

string DuckLakeViewEntry::GetQuerySQL() const {
	return query_sql;
}

void DuckLakeViewEntry::BindView(ClientContext &context, BindViewAction action) {
	try {
		ViewCatalogEntry::BindView(context, action);
	} catch (const std::exception &ex) {
		if (DuckLakeTransaction::IsRefusedBesidePick(ex)) {
			// the scan or call is refused beside a cherry pick or a revert alone, the view keeps its columns
			throw;
		}
		// If binding fails, we reset the view
		UpdateBinding({}, {});
	}
}

} // namespace duckdb
