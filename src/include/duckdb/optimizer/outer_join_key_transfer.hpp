//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/optimizer/outer_join_key_transfer.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/common/optional_ptr.hpp"
#include "duckdb/common/unique_ptr.hpp"
#include "duckdb/common/vector.hpp"
#include "duckdb/planner/bound_parameter_map.hpp"
#include "duckdb/planner/column_binding.hpp"

namespace duckdb {

class LogicalComparisonJoin;
class LogicalOperator;
class Optimizer;
class RelationStatsExtractor;

//! Restricts the nullable side of a LEFT or RIGHT join by the keys that its preserved side is already restricted to.
//!
//! In `s JOIN d ON (s.k = d.k) LEFT JOIN r ON (s.k = r.k)` every row that leaves the preserved side has a key that
//! occurs in `d`. A row of `r` whose key does not occur in `d` can never match one of them, so it can be removed
//! before the join, which turns `r` into `r SEMI JOIN d ON (r.k = d.k)`. This is only done when `d` is a filtered scan
//! that is much smaller than `r` and keeps a minor part of its keys: then `r` becomes small enough to be the build side
//! of the outer join, and the semi join's own filter reaches the scan of `r`.
class OuterJoinKeyTransfer {
public:
	explicit OuterJoinKeyTransfer(Optimizer &optimizer);

	void Optimize(unique_ptr<LogicalOperator> &plan);

private:
	struct KeySource {
		//! The subtree that restricts the key; it is copied for the semi join
		unique_ptr<LogicalOperator> &subtree;
		//! The key as the source outputs it
		ColumnBinding key;
	};

	void VisitOperator(LogicalOperator &op, RelationStatsExtractor &extractor);
	void TransferKeys(LogicalComparisonJoin &join, idx_t preserved_idx, RelationStatsExtractor &extractor);
	//! Collect the subtrees below `op` that every row with the value of `binding` in `op`'s output was joined with
	void FindKeySources(LogicalOperator &op, ColumnBinding binding, vector<KeySource> &sources);

private:
	Optimizer &optimizer;
	//! Parameter data, in case the plan is part of a prepared statement and a subtree must be copied
	optional_ptr<bound_parameter_map_t> parameter_data;
};

} // namespace duckdb
