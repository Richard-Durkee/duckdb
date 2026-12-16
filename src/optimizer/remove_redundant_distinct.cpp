#include "duckdb/optimizer/remove_redundant_distinct.hpp"

#include "duckdb/function/aggregate/distributive_functions.hpp"
#include "duckdb/planner/expression/bound_aggregate_expression.hpp"
#include "duckdb/planner/expression/bound_columnref_expression.hpp"
#include "duckdb/planner/operator/logical_aggregate.hpp"
#include "duckdb/planner/operator/logical_projection.hpp"

namespace duckdb {

namespace {

//! An aggregate whose output rows are exactly its groups: no aggregate functions, no GROUPING functions and a single
//! grouping set that contains all groups
bool IsDuplicateElimination(LogicalOperator &op) {
	if (op.type != LogicalOperatorType::LOGICAL_AGGREGATE_AND_GROUP_BY) {
		return false;
	}
	auto &aggr = op.Cast<LogicalAggregate>();
	if (!aggr.expressions.empty() || aggr.groups.empty() || !aggr.grouping_functions.empty() ||
	    aggr.grouping_sets.size() > 1) {
		return false;
	}
	return aggr.grouping_sets.empty() || aggr.grouping_sets[0].size() == aggr.groups.size();
}

//! An aggregate that only combines exported aggregate states, one per row: the upper half of an aggregate that was
//! split around a join. Combining the states of a group of one row yields that state
bool IsSingleStateCombine(LogicalOperator &op) {
	if (op.type != LogicalOperatorType::LOGICAL_AGGREGATE_AND_GROUP_BY) {
		return false;
	}
	auto &aggr = op.Cast<LogicalAggregate>();
	if (aggr.expressions.empty() || aggr.groups.empty() || !aggr.grouping_functions.empty() ||
	    aggr.grouping_sets.size() > 1 ||
	    (!aggr.grouping_sets.empty() && aggr.grouping_sets[0].size() != aggr.groups.size())) {
		return false;
	}
	for (auto &expr : aggr.expressions) {
		if (expr->GetExpressionClass() != ExpressionClass::BOUND_AGGREGATE) {
			return false;
		}
		auto &aggregate = expr->Cast<BoundAggregateExpression>();
		if (aggregate.Function().GetName() != CombineAggrFun::Name || aggregate.IsDistinct() || aggregate.GetFilter() ||
		    aggregate.GetOrderBys() || aggregate.GetChildren().size() != 1 ||
		    aggregate.StateExportMode() != AggregateStateExportMode::NONE ||
		    aggregate.GetChildren()[0]->GetExpressionClass() != ExpressionClass::BOUND_COLUMN_REF ||
		    aggregate.GetChildren()[0]->GetReturnType() != aggregate.GetReturnType()) {
			return false;
		}
	}
	return true;
}

//! Replaces a duplicate elimination by a projection of its groups. The projection takes over the group index, so
//! all references to the groups stay valid
void ReplaceByProjection(unique_ptr<LogicalOperator> &op) {
	auto &aggr = op->Cast<LogicalAggregate>();
	auto projection = make_uniq<LogicalProjection>(aggr.group_index, std::move(aggr.groups));
	if (aggr.has_estimated_cardinality) {
		projection->SetEstimatedCardinality(aggr.estimated_cardinality);
	}
	projection->children.push_back(std::move(aggr.children[0]));
	projection->ResolveOperatorTypes();
	op = std::move(projection);
}

} // namespace

void RemoveRedundantDistinct::VisitOperator(unique_ptr<LogicalOperator> &op) {
	// bottom-up, so that the properties of an input is derived from its already reduced children
	for (auto &child : op->children) {
		VisitOperator(child);
	}
	const bool duplicate_elimination = IsDuplicateElimination(*op);
	if (!duplicate_elimination && !IsSingleStateCombine(*op)) {
		return;
	}
	auto &aggr = op->Cast<LogicalAggregate>();
	column_binding_set_t keys;
	for (auto &group : aggr.groups) {
		if (group->GetExpressionType() != ExpressionType::BOUND_COLUMN_REF) {
			return;
		}
		keys.insert(group->Cast<BoundColumnRefExpression>().Binding());
	}
	if (!properties.IsDistinctOn(*aggr.children[0], keys)) {
		return;
	}
	if (duplicate_elimination) {
		ReplaceByProjection(op);
		return;
	}
	// every group has one row: the aggregates are the states of that row, passed on as the columns after the groups
	const auto group_count = aggr.groups.size();
	auto group_index = aggr.group_index;
	auto aggregate_index = aggr.aggregate_index;
	vector<unique_ptr<Expression>> expressions = std::move(aggr.groups);
	for (idx_t i = 0; i < aggr.expressions.size(); i++) {
		auto &aggregate = aggr.expressions[i]->Cast<BoundAggregateExpression>();
		expressions.push_back(std::move(aggregate.GetChildrenMutable()[0]));
		replacements.emplace_back(ColumnBinding(aggregate_index, ProjectionIndex(i)),
		                          ColumnBinding(group_index, ProjectionIndex(group_count + i)));
	}
	auto projection = make_uniq<LogicalProjection>(group_index, std::move(expressions));
	if (aggr.has_estimated_cardinality) {
		projection->SetEstimatedCardinality(aggr.estimated_cardinality);
	}
	projection->children.push_back(std::move(aggr.children[0]));
	projection->ResolveOperatorTypes();
	op = std::move(projection);
}

void RemoveRedundantDistinct::Optimize(unique_ptr<LogicalOperator> &plan) {
	VisitOperator(plan);
	if (replacements.empty()) {
		return;
	}
	// the references to the aggregates of a removed aggregate now point into the projection that replaced it
	ColumnBindingReplacer replacer;
	replacer.replacement_bindings = std::move(replacements);
	replacements.clear();
	replacer.VisitOperator(*plan);
}

} // namespace duckdb
