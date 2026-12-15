#include "duckdb/optimizer/outer_join_key_transfer.hpp"

#include "duckdb/catalog/catalog.hpp"
#include "duckdb/catalog/catalog_entry/table_catalog_entry.hpp"
#include "duckdb/common/enums/join_type.hpp"
#include "duckdb/optimizer/cte_join_filter_pusher.hpp"
#include "duckdb/optimizer/optimizer.hpp"
#include "duckdb/optimizer/relation_statistics/relation_statistics_extractor.hpp"
#include "duckdb/optimizer/relation_statistics/relation_statistics_helper.hpp"
#include "duckdb/planner/binder.hpp"
#include "duckdb/planner/expression/bound_columnref_expression.hpp"
#include "duckdb/planner/logical_operator_deep_copy.hpp"
#include "duckdb/planner/logical_operator_repeatability.hpp"
#include "duckdb/planner/logical_operator_visitor.hpp"
#include "duckdb/planner/operator/logical_comparison_join.hpp"
#include "duckdb/planner/operator/logical_filter.hpp"
#include "duckdb/planner/operator/logical_get.hpp"
#include "duckdb/planner/operator/logical_prepare.hpp"
#include "duckdb/planner/operator/logical_projection.hpp"

namespace duckdb {

//! The hash build of the semi join must be small relative to the input it restricts, and it has to remove a
//! substantial part of it, otherwise the extra join only costs
static constexpr double MAX_SOURCE_RATIO = 0.25;
static constexpr double MAX_KEPT_RATIO = 0.5;
//! A smaller input is cheap to join as it is
static constexpr double MIN_TARGET_ROWS = 50000;
//! The restricted input has to be the smaller build side of the outer join by a margin: that is the point of the
//! rewrite, an input that stays the probe side already receives the filters of the build side
static constexpr double MAX_BUILD_RATIO = 0.75;

OuterJoinKeyTransfer::OuterJoinKeyTransfer(Optimizer &optimizer) : optimizer(optimizer) {
}

//! A chain of filters and projections over a single scan that can be copied: the copy reads the scan a second time,
//! so the subtree must be repeatable (no volatile functions, dynamic filters or unrepeatable samples). Tables of
//! attached catalogs are refused as well, as a second read of those is a second remote read
static bool IsCopyableSource(LogicalOperator &op) {
	if (!LogicalSubtreeIsRepeatable(op)) {
		return false;
	}
	switch (op.type) {
	case LogicalOperatorType::LOGICAL_FILTER:
		return op.children.size() == 1 && op.Cast<LogicalFilter>().projection_map.empty() &&
		       IsCopyableSource(*op.children[0]);
	case LogicalOperatorType::LOGICAL_PROJECTION:
		return op.children.size() == 1 && IsCopyableSource(*op.children[0]);
	case LogicalOperatorType::LOGICAL_GET: {
		auto &get = op.Cast<LogicalGet>();
		auto table = get.GetTable();
		return op.children.empty() && get.projected_input.empty() && !get.function.in_out_function &&
		       (!table || table->ParentCatalog().IsDuckCatalog());
	}
	default:
		return false;
	}
}

static bool ContainsBinding(LogicalOperator &op, ColumnBinding binding) {
	for (auto &candidate : op.GetColumnBindings()) {
		if (candidate == binding) {
			return true;
		}
	}
	return false;
}

//! The column a binding of the output of `op` is a plain reference to, one level down
static bool ResolveBinding(LogicalOperator &op, ColumnBinding &binding) {
	if (op.type != LogicalOperatorType::LOGICAL_PROJECTION) {
		return true;
	}
	auto &projection = op.Cast<LogicalProjection>();
	if (binding.table_index != projection.table_index) {
		return false;
	}
	auto &expr = *projection.expressions[binding.column_index];
	if (expr.GetExpressionType() != ExpressionType::BOUND_COLUMN_REF) {
		return false;
	}
	binding = expr.Cast<BoundColumnRefExpression>().Binding();
	return true;
}

void OuterJoinKeyTransfer::FindKeySources(LogicalOperator &op, ColumnBinding binding, vector<KeySource> &sources) {
	switch (op.type) {
	case LogicalOperatorType::LOGICAL_FILTER:
		FindKeySources(*op.children[0], binding, sources);
		return;
	case LogicalOperatorType::LOGICAL_PROJECTION:
		if (ResolveBinding(op, binding)) {
			FindKeySources(*op.children[0], binding, sources);
		}
		return;
	case LogicalOperatorType::LOGICAL_COMPARISON_JOIN:
		break;
	default:
		return;
	}
	auto &join = op.Cast<LogicalComparisonJoin>();
	idx_t binding_side;
	switch (join.join_type) {
	case JoinType::INNER:
		// every output row has a match on every equality condition
		for (auto &cond : join.conditions) {
			if (!cond.IsComparison() || cond.GetComparisonType() != ExpressionType::COMPARE_EQUAL ||
			    cond.GetLHS().GetExpressionType() != ExpressionType::BOUND_COLUMN_REF ||
			    cond.GetRHS().GetExpressionType() != ExpressionType::BOUND_COLUMN_REF) {
				continue;
			}
			auto &lhs = cond.GetLHS().Cast<BoundColumnRefExpression>();
			auto &rhs = cond.GetRHS().Cast<BoundColumnRefExpression>();
			// the left side of a condition belongs to the left child of the join
			if (lhs.Binding() == binding && ContainsBinding(*join.children[0], lhs.Binding()) &&
			    ContainsBinding(*join.children[1], rhs.Binding())) {
				sources.push_back({join.children[1], rhs.Binding()});
			} else if (rhs.Binding() == binding && ContainsBinding(*join.children[1], rhs.Binding()) &&
			           ContainsBinding(*join.children[0], lhs.Binding())) {
				sources.push_back({join.children[0], lhs.Binding()});
			}
		}
		binding_side = ContainsBinding(*join.children[0], binding) ? 0 : 1;
		break;
	case JoinType::SEMI:
	case JoinType::LEFT:
		// the left side is the one that is preserved; its rows are not changed by the right side
		binding_side = 0;
		break;
	case JoinType::RIGHT:
		binding_side = 1;
		break;
	default:
		return;
	}
	if (ContainsBinding(*join.children[binding_side], binding)) {
		FindKeySources(*join.children[binding_side], binding, sources);
	}
}

void OuterJoinKeyTransfer::TransferKeys(LogicalComparisonJoin &join, idx_t preserved_idx,
                                        RelationStatsExtractor &extractor) {
	auto &preserved = *join.children[preserved_idx];
	auto &nullable_child = join.children[1 - preserved_idx];
	// a key of the nullable input that is equal to a key of a subtree that restricts the preserved input
	struct Candidate {
		ColumnBinding nullable_key;
		LogicalType type;
		KeySource source;
	};
	vector<Candidate> candidates;
	for (auto &cond : join.conditions) {
		if (!cond.IsComparison() || cond.GetComparisonType() != ExpressionType::COMPARE_EQUAL ||
		    cond.GetLHS().GetExpressionType() != ExpressionType::BOUND_COLUMN_REF ||
		    cond.GetRHS().GetExpressionType() != ExpressionType::BOUND_COLUMN_REF) {
			continue;
		}
		// the left side of a condition belongs to the left child of the join
		auto &left_key = cond.GetLHS().Cast<BoundColumnRefExpression>();
		auto &right_key = cond.GetRHS().Cast<BoundColumnRefExpression>();
		auto &key_on_preserved = preserved_idx == 0 ? left_key : right_key;
		auto &key_on_nullable = preserved_idx == 0 ? right_key : left_key;
		// the conditions of a join are ordered like its children; do not rely on it for a rewrite
		if (!ContainsBinding(preserved, key_on_preserved.Binding()) ||
		    !ContainsBinding(*nullable_child, key_on_nullable.Binding())) {
			continue;
		}
		vector<KeySource> sources;
		FindKeySources(preserved, key_on_preserved.Binding(), sources);
		for (auto &source : sources) {
			candidates.push_back({key_on_nullable.Binding(), key_on_nullable.GetReturnType(), source});
		}
	}
	if (candidates.empty()) {
		return;
	}
	auto preserved_stats = extractor.Extract(preserved);
	auto target_stats = extractor.Extract(*nullable_child);
	if (!preserved_stats || !target_stats) {
		return;
	}
	auto preserved_rows = preserved_stats->GetCardinality().GetDouble();
	auto target_cardinality = target_stats->GetCardinality();
	if (target_cardinality.GetDouble() < MIN_TARGET_ROWS) {
		return;
	}
	nullable_child->ResolveOperatorTypes();
	optional_idx best_idx;
	// the semi join has to keep few rows of the nullable side, and fewer than the preserved side has
	double best_rows = MinValue(target_cardinality.GetDouble() * MAX_KEPT_RATIO, preserved_rows * MAX_BUILD_RATIO);
	for (idx_t i = 0; i < candidates.size(); i++) {
		auto &candidate = candidates[i];
		auto &source = *candidate.source.subtree;
		if (!IsCopyableSource(source) || !CanAffordJoinFilterSource(optimizer.context, source, target_cardinality)) {
			continue;
		}
		auto source_stats = extractor.Extract(source);
		if (!source_stats) {
			continue;
		}
		auto source_rows = source_stats->GetCardinality().GetDouble();
		auto scan_rows = GetJoinFilterSourceScanRows(optimizer.context, source);
		// the source has to be restricted: a whole table keeps all of its keys. The estimate of the semi join below
		// falls back to a default selectivity when it has no evidence about the keys
		if (source_rows > target_cardinality.GetDouble() * MAX_SOURCE_RATIO || !scan_rows ||
		    source_rows > double(*scan_rows) * MAX_KEPT_RATIO) {
			continue;
		}
		source.ResolveOperatorTypes();
		auto source_bindings = source.GetColumnBindings();
		idx_t source_col = 0;
		while (source_col < source_bindings.size() && !(source_bindings[source_col] == candidate.source.key)) {
			source_col++;
		}
		if (source_col == source_bindings.size() || source.types[source_col] != candidate.type) {
			continue;
		}
		// estimate how many rows the semi join keeps, with a probe join over the original subtrees
		LogicalComparisonJoin probe(JoinType::SEMI);
		probe.conditions.emplace_back(make_uniq<BoundColumnRefExpression>(candidate.type, candidate.nullable_key),
		                              make_uniq<BoundColumnRefExpression>(candidate.type, candidate.source.key),
		                              ExpressionType::COMPARE_EQUAL);
		auto estimate = RelationStatisticsHelper::EstimateSemiAntiJoinCardinality(probe, *target_stats, *source_stats);
		// the estimate may be the default selectivity (no domain evidence). We still use it: the ratio gates
		// below bound the cost, and requiring evidence would disable the rule on Parquet scans without distinct stats
		auto rows = estimate.cardinality.GetDouble();
		if (rows <= best_rows) {
			best_rows = rows;
			best_idx = i;
		}
	}
	if (!best_idx.IsValid()) {
		return;
	}
	auto &best = candidates[best_idx.GetIndex()];
	auto source_rows = extractor.Extract(*best.source.subtree)->GetCardinality().GetDouble();
	// the copy gets new table indexes, so the key is found again by its position in the output
	unique_ptr<LogicalOperator> source_copy;
	LogicalOperatorDeepCopy deep_copy(optimizer.binder, parameter_data);
	try {
		source_copy = deep_copy.DeepCopy(best.source.subtree);
	} catch (NotImplementedException &) {
		return;
	}
	source_copy->ResolveOperatorTypes();
	auto original_bindings = best.source.subtree->GetColumnBindings();
	idx_t source_col = 0;
	while (!(original_bindings[source_col] == best.source.key)) {
		source_col++;
	}
	auto copy_bindings = source_copy->GetColumnBindings();
	auto semi = make_uniq<LogicalComparisonJoin>(JoinType::SEMI);
	semi->conditions.emplace_back(make_uniq<BoundColumnRefExpression>(best.type, best.nullable_key),
	                              make_uniq<BoundColumnRefExpression>(best.type, copy_bindings[source_col]),
	                              ExpressionType::COMPARE_EQUAL);
	// the copy is a chain over one scan: its operators estimate like the original, the scan like its table
	auto copy_scan_rows = GetJoinFilterSourceScanRows(optimizer.context, *source_copy);
	for (auto copy_op = source_copy.get(); copy_op;
	     copy_op = copy_op->children.empty() ? nullptr : copy_op->children[0].get()) {
		auto is_scan = copy_op->type == LogicalOperatorType::LOGICAL_GET && copy_scan_rows;
		copy_op->SetEstimatedCardinality(is_scan ? idx_t(*copy_scan_rows) : idx_t(source_rows));
	}
	semi->SetEstimatedCardinality(idx_t(MaxValue(best_rows, 1.0)));
	semi->children.push_back(std::move(nullable_child));
	semi->children.push_back(std::move(source_copy));
	nullable_child = std::move(semi);
}

void OuterJoinKeyTransfer::VisitOperator(LogicalOperator &op, RelationStatsExtractor &extractor) {
	for (auto &child : op.children) {
		VisitOperator(*child, extractor);
	}
	if (op.type != LogicalOperatorType::LOGICAL_COMPARISON_JOIN) {
		return;
	}
	auto &join = op.Cast<LogicalComparisonJoin>();
	if (join.join_type == JoinType::LEFT) {
		TransferKeys(join, 0, extractor);
	} else if (join.join_type == JoinType::RIGHT) {
		TransferKeys(join, 1, extractor);
	}
}

void OuterJoinKeyTransfer::Optimize(unique_ptr<LogicalOperator> &plan) {
	if (plan->type == LogicalOperatorType::LOGICAL_PREPARE) {
		parameter_data = plan->Cast<LogicalPrepare>().prepared->value_map;
	}
	RelationStatsExtractor extractor(optimizer.context);
	VisitOperator(*plan, extractor);
}

} // namespace duckdb
