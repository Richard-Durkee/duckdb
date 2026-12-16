//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/optimizer/remove_redundant_distinct.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/common/unique_ptr.hpp"
#include "duckdb/optimizer/column_binding_replacer.hpp"
#include "duckdb/optimizer/relation_properties.hpp"

namespace duckdb {

class LogicalOperator;

//! Removes duplicate eliminations whose input is already distinct. A duplicate elimination is an aggregate that only
//! has groups (DISTINCT, GROUP BY without aggregate functions). If its input has at most one row per value of the
//! groups, it is replaced by a projection of the groups. The same holds for the aggregate that only combines exported
//! aggregate states (the upper half of an aggregate that was split around a join): with one row per group, it is
//! replaced by a projection of the groups and the states.
class RemoveRedundantDistinct {
public:
	RemoveRedundantDistinct() : properties(DistinctnessPropagation::UNARY_OPERATORS_AND_JOINS) {
	}

	//! Removes the redundant aggregates of the plan, and re-binds the references to the aggregates of the removed ones
	void Optimize(unique_ptr<LogicalOperator> &plan);

	void VisitOperator(unique_ptr<LogicalOperator> &op);

private:
	//! The operators are visited bottom-up, so the unique sets of an operator are only computed (and cached) after
	//! the operator and everything below it has been visited: an aggregate is replaced before it is asked about
	RelationProperties properties;
	//! The aggregate columns of a removed aggregate, and the projection columns that replace them
	vector<ReplacementBinding> replacements;
};

} // namespace duckdb
