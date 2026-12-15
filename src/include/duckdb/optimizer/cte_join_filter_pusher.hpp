//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/optimizer/cte_join_filter_pusher.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/common/insertion_order_preserving_map.hpp"
#include "duckdb/common/optional.hpp"
#include "duckdb/planner/bound_parameter_map.hpp"
#include "duckdb/optimizer/relation_statistics/cardinality_value.hpp"
#include "duckdb/planner/column_binding.hpp"

namespace duckdb {

class ClientContext;
class LogicalOperator;
class LogicalCTERef;
class Optimizer;

//! The rows of the scan at the bottom of a chain of filters and projections, before any of its filters
optional<idx_t> GetJoinFilterSourceScanRows(ClientContext &context, LogicalOperator &op);
//! Whether a copy of this source is cheap enough to be the build side of a semi join that restricts the target input:
//! the scan, before its filters, must not produce more rows than the target
bool CanAffordJoinFilterSource(ClientContext &context, LogicalOperator &op, CardinalityValue target_cardinality);

class CTEJoinFilterPusher {
public:
	explicit CTEJoinFilterPusher(Optimizer &optimizer);
	void Optimize(LogicalOperator &op);

private:
	struct MaterializedCTEInfo {
		MaterializedCTEInfo(LogicalOperator &cte, idx_t definition_index)
		    : materialized_cte(cte), definition_index(definition_index) {
		}

		bool IsVisibleTo(const MaterializedCTEInfo &target) const {
			return consumer_begin <= target.definition_index && target.definition_index < consumer_end;
		}

		LogicalOperator &materialized_cte;
		vector<reference<LogicalCTERef>> references;
		//! Preorder position in the CTE inventory.
		idx_t definition_index;
		//! Definitions in the consumer subtree can reference this CTE; definitions in its producer cannot.
		idx_t consumer_begin = 0;
		idx_t consumer_end = 0;
	};

	void FindCandidates(LogicalOperator &op);
	bool HasValidDependency(const MaterializedCTEInfo &info);

private:
	Optimizer &optimizer;
	InsertionOrderPreservingMap<unique_ptr<MaterializedCTEInfo>, TableIndex, unordered_map<TableIndex, idx_t>>
	    cte_info_map;
	//! Parameter data, in case the plan is part of a prepared statement and a subtree must be copied
	optional_ptr<bound_parameter_map_t> parameter_data;
};

} // namespace duckdb
