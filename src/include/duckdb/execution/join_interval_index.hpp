//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/execution/join_interval_index.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/common/array_ptr.hpp"
#include "duckdb/common/atomic.hpp"
#include "duckdb/common/types/selection_vector.hpp"
#include "duckdb/common/types/vector.hpp"
#include "duckdb/planner/joinside.hpp"
#include "duckdb/storage/arena_allocator.hpp"

namespace duckdb {

class ClientContext;
class TupleDataLayout;

struct IntervalChain;

//! Per-row position of one probe vector inside the indexed chains
struct IntervalProbeState {
	const IntervalChain *chains[STANDARD_VECTOR_SIZE];
	idx_t positions[STANDARD_VECTOR_SIZE];
};

//! The two range conditions that an interval index serves. Conditions compare probe (left) to build (right).
struct IntervalConditions {
	//! The condition "probe > build" or "probe >= build": chains are sorted on this build column
	idx_t lower;
	//! The condition "probe < build" or "probe <= build": a max tree is built over this build column
	idx_t upper;
	bool lower_strict;
	bool upper_strict;
};

//! Index over the long chains of a JoinHashTable for joins of the shape
//! "key = key AND probe >= build_start AND probe < build_stop".
//! Each indexed chain is sorted on build_start, with a max tree over build_stop, so that a probe only visits the
//! rows that satisfy both bounds. The row matcher still evaluates every condition on the rows that are returned.
class JoinIntervalIndex {
public:
	//! Chains shorter than this are walked linearly
	static constexpr idx_t MIN_CHAIN_LENGTH = 32;
	//! Set in the next pointer of a chain head to mark that it holds an IntervalChain
	static constexpr uint64_t CHAIN_TAG = uint64_t(1) << 63;

	virtual ~JoinIntervalIndex() = default;

	//! Returns false if the conditions do not contain a supported pair of range conditions
	static bool TryGetConditions(const vector<JoinCondition> &conditions, IntervalConditions &result);
	//! Approximate memory used to index "count" rows. Sorting a chain temporarily needs more.
	static idx_t EstimateSize(const IntervalConditions &interval, const vector<JoinCondition> &conditions, idx_t count);
	static unique_ptr<JoinIntervalIndex> Create(ClientContext &context, const IntervalConditions &interval,
	                                            const vector<JoinCondition> &conditions);

	//! Index the chains that start in "slots" (hash table entries), and tag their heads
	virtual void Build(array_ptr<const uint64_t> slots, uint64_t pointer_mask, const TupleDataLayout &layout,
	                   idx_t pointer_offset) = 0;
	//! Position the probe row on its first candidate, returning nullptr if it has none
	virtual data_ptr_t Start(const IntervalChain &chain, const UnifiedVectorFormat &lower_keys,
	                         const UnifiedVectorFormat &upper_keys, idx_t probe_idx, idx_t &position) const = 0;
	//! Move to the next candidate, returning nullptr when there are none left
	virtual data_ptr_t Next(const IntervalChain &chain, const UnifiedVectorFormat &upper_keys, idx_t probe_idx,
	                        idx_t &position) const = 0;

	//! Memory held by the index
	virtual idx_t SizeInBytes() const = 0;
	idx_t IndexedChains() const {
		return indexed_chains;
	}
	idx_t IndexedRows() const {
		return indexed_rows;
	}

	IntervalConditions interval;

protected:
	explicit JoinIntervalIndex(const IntervalConditions &interval_p) : interval(interval_p) {
	}

	atomic<idx_t> indexed_chains {0};
	atomic<idx_t> indexed_rows {0};
};

} // namespace duckdb
