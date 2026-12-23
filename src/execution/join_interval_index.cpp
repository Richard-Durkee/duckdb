#include "duckdb/execution/join_interval_index.hpp"

#include "duckdb/common/error_data.hpp"
#include "duckdb/common/operator/comparison_operators.hpp"
#include "pdqsort.h"
#include "duckdb/common/types/row/tuple_data_layout.hpp"
#include "duckdb/common/types/validity_mask.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/parallel/task_executor.hpp"
#include "duckdb/parallel/task_scheduler.hpp"
#include "duckdb/storage/buffer_manager.hpp"

namespace duckdb {

static constexpr idx_t INTERVAL_FANOUT = 16;
//! INTERVAL_FANOUT^INTERVAL_MAX_LEVELS bounds the chain length
static constexpr idx_t INTERVAL_MAX_LEVELS = 12;

struct IntervalChain {
	idx_t count;
	idx_t level_count;
	//! Rows sorted on the lower bound column
	data_ptr_t *rows;
	//! The lower bound values, in row order
	data_ptr_t lower;
	//! levels[0] holds the upper bound values in row order, levels[i] the maximum of each group of levels[i - 1]
	data_ptr_t levels[INTERVAL_MAX_LEVELS];
};

static bool SupportsIntervalType(const LogicalType &type) {
	switch (type.InternalType()) {
	case PhysicalType::INT8:
	case PhysicalType::INT16:
	case PhysicalType::INT32:
	case PhysicalType::INT64:
	case PhysicalType::INT128:
	case PhysicalType::UINT8:
	case PhysicalType::UINT16:
	case PhysicalType::UINT32:
	case PhysicalType::UINT64:
	case PhysicalType::UINT128:
	case PhysicalType::FLOAT:
	case PhysicalType::DOUBLE:
		return true;
	default:
		return false;
	}
}

bool JoinIntervalIndex::TryGetConditions(const vector<JoinCondition> &conditions, IntervalConditions &result) {
	// the tag of an indexed chain head needs the upper bits of a 64-bit pointer
	if (sizeof(data_ptr_t) < sizeof(uint64_t)) {
		return false;
	}
	// pick the first lower bound, then the first upper bound of the same type
	for (idx_t lower = 0; lower < conditions.size(); lower++) {
		const auto lower_type = conditions[lower].GetComparisonType();
		if (lower_type != ExpressionType::COMPARE_GREATERTHAN &&
		    lower_type != ExpressionType::COMPARE_GREATERTHANOREQUALTO) {
			continue;
		}
		const auto &type = conditions[lower].GetLHS().GetReturnType();
		if (!SupportsIntervalType(type)) {
			continue;
		}
		for (idx_t upper = 0; upper < conditions.size(); upper++) {
			const auto upper_type = conditions[upper].GetComparisonType();
			if (upper_type != ExpressionType::COMPARE_LESSTHAN &&
			    upper_type != ExpressionType::COMPARE_LESSTHANOREQUALTO) {
				continue;
			}
			if (conditions[upper].GetLHS().GetReturnType().InternalType() != type.InternalType()) {
				continue;
			}
			result.lower = lower;
			result.upper = upper;
			result.lower_strict = lower_type == ExpressionType::COMPARE_GREATERTHAN;
			result.upper_strict = upper_type == ExpressionType::COMPARE_LESSTHAN;
			return true;
		}
	}
	return false;
}

idx_t JoinIntervalIndex::EstimateSize(const IntervalConditions &interval, const vector<JoinCondition> &conditions,
                                      idx_t count) {
	const auto width = GetTypeIdSize(conditions[interval.lower].GetLHS().GetReturnType().InternalType());
	// the row pointers, both bounds, the upper levels of the tree and one header per chain
	return count * (sizeof(data_ptr_t) + 2 * width + width / 8 + 1 + sizeof(IntervalChain) / MIN_CHAIN_LENGTH);
}

template <class T>
class TemplatedIntervalIndex : public JoinIntervalIndex {
public:
	TemplatedIntervalIndex(ClientContext &context_p, const IntervalConditions &interval_p)
	    : JoinIntervalIndex(interval_p), context(context_p) {
	}

	struct SortEntry {
		T lower;
		T upper;
		data_ptr_t row;
	};

	class BuildTask : public BaseExecutorTask {
	public:
		BuildTask(TaskExecutor &executor, TemplatedIntervalIndex &index_p, ArenaAllocator &arena_p,
		          array_ptr<const uint64_t> slots_p, uint64_t pointer_mask_p, const TupleDataLayout &layout_p,
		          idx_t pointer_offset_p, idx_t begin_p, idx_t end_p)
		    : BaseExecutorTask(executor), index(index_p), arena(arena_p), slots(slots_p), pointer_mask(pointer_mask_p),
		      layout(layout_p), pointer_offset(pointer_offset_p), begin(begin_p), end(end_p) {
		}

		void ExecuteTask() override {
			for (idx_t slot = begin; slot < end; slot++) {
				const auto head = cast_uint64_to_pointer(slots[slot] & pointer_mask);
				if (head) {
					index.context.FastInterruptCheck();
					IndexChain(head);
				}
			}
		}

		string TaskType() const override {
			return "JoinIntervalIndexTask";
		}

	private:
		void IndexChain(data_ptr_t head) {
			idx_t length = 0;
			for (auto row = head; row; row = cast_uint64_to_pointer(Load<uint64_t>(row + pointer_offset))) {
				length++;
			}
			if (length < MIN_CHAIN_LENGTH) {
				return;
			}
			if (length > sort_capacity) {
				sort_capacity = NextPowerOfTwo(length);
				auto &allocator = BufferManager::GetBufferManager(index.context).GetBufferAllocator();
				sort_buffer = allocator.Allocate(sort_capacity * sizeof(SortEntry));
			}
			auto entries = reinterpret_cast<SortEntry *>(sort_buffer.get());

			// rows with a NULL bound never match, so they are left out
			const auto column_count = layout.ColumnCount();
			const auto lower_offset = layout.GetOffsets()[index.interval.lower];
			const auto upper_offset = layout.GetOffsets()[index.interval.upper];
			idx_t count = 0;
			for (auto row = head; row; row = cast_uint64_to_pointer(Load<uint64_t>(row + pointer_offset))) {
				const TemplatedValidityMask<uint8_t> validity(row, column_count);
				if (!validity.RowIsValid(index.interval.lower) || !validity.RowIsValid(index.interval.upper)) {
					continue;
				}
				entries[count].lower = Load<T>(row + lower_offset);
				entries[count].upper = Load<T>(row + upper_offset);
				entries[count].row = row;
				count++;
			}
			duckdb_pdqsort::pdqsort(entries, entries + count, [](const SortEntry &a, const SortEntry &b) {
				return LessThan::Operation<T>(a.lower, b.lower);
			});

			auto &chain = *reinterpret_cast<IntervalChain *>(arena.AllocateAligned(sizeof(IntervalChain)));
			chain.count = count;
			chain.rows = reinterpret_cast<data_ptr_t *>(arena.AllocateAligned(count * sizeof(data_ptr_t)));
			chain.lower = arena.AllocateAligned(count * sizeof(T));
			chain.levels[0] = arena.AllocateAligned(count * sizeof(T));
			auto lower = reinterpret_cast<T *>(chain.lower);
			auto upper = reinterpret_cast<T *>(chain.levels[0]);
			for (idx_t i = 0; i < count; i++) {
				chain.rows[i] = entries[i].row;
				lower[i] = entries[i].lower;
				upper[i] = entries[i].upper;
			}
			chain.level_count = 1;
			auto level_size = count;
			while (level_size > INTERVAL_FANOUT) {
				D_ASSERT(chain.level_count < INTERVAL_MAX_LEVELS);
				const auto parent_size = (level_size + INTERVAL_FANOUT - 1) / INTERVAL_FANOUT;
				chain.levels[chain.level_count] = arena.AllocateAligned(parent_size * sizeof(T));
				const auto child = reinterpret_cast<const T *>(chain.levels[chain.level_count - 1]);
				auto parent = reinterpret_cast<T *>(chain.levels[chain.level_count]);
				for (idx_t i = 0; i < level_size; i++) {
					const auto group = i / INTERVAL_FANOUT;
					if (i % INTERVAL_FANOUT == 0 || GreaterThan::Operation<T>(child[i], parent[group])) {
						parent[group] = child[i];
					}
				}
				level_size = parent_size;
				chain.level_count++;
			}

			// the head stays the hash table entry, its next pointer now refers to the index of the whole chain
			Store<uint64_t>(cast_pointer_to_uint64(&chain) | CHAIN_TAG, head + pointer_offset);
			index.indexed_chains++;
			index.indexed_rows += count;
		}

		TemplatedIntervalIndex &index;
		ArenaAllocator &arena;
		const array_ptr<const uint64_t> slots;
		const uint64_t pointer_mask;
		const TupleDataLayout &layout;
		const idx_t pointer_offset;
		const idx_t begin;
		const idx_t end;
		AllocatedData sort_buffer;
		idx_t sort_capacity = 0;
	};

	void Build(array_ptr<const uint64_t> slots, uint64_t pointer_mask, const TupleDataLayout &layout,
	           idx_t pointer_offset) override {
		// more tasks than threads, as chain lengths can be skewed
		const auto threads = NumericCast<idx_t>(TaskScheduler::GetScheduler(context).NumberOfThreads());
		const auto slot_count = slots.size();
		const auto task_count = MaxValue<idx_t>(1, MinValue<idx_t>(threads * 8, slot_count / 1024));
		auto &allocator = BufferManager::GetBufferManager(context).GetBufferAllocator();

		TaskExecutor executor(context);
		arenas.reserve(task_count);
		for (idx_t task_idx = 0; task_idx < task_count; task_idx++) {
			arenas.push_back(make_uniq<ArenaAllocator>(allocator));
			executor.ScheduleTask(make_uniq<BuildTask>(executor, *this, *arenas.back(), slots, pointer_mask, layout,
			                                           pointer_offset, slot_count * task_idx / task_count,
			                                           slot_count * (task_idx + 1) / task_count));
		}
		try {
			executor.WorkOnTasks();
		} catch (std::exception &ex) {
			// a head is only tagged once its chain is complete, so the chains indexed so far remain usable
			// and the others are walked linearly
			if (ErrorData(ex).Type() != ExceptionType::OUT_OF_MEMORY) {
				throw;
			}
		}
	}

	idx_t SizeInBytes() const override {
		idx_t result = 0;
		for (auto &arena : arenas) {
			result += arena->AllocationSize();
		}
		return result;
	}

	data_ptr_t Start(const IntervalChain &chain, const UnifiedVectorFormat &lower_keys,
	                 const UnifiedVectorFormat &upper_keys, idx_t probe_idx, idx_t &position) const override {
		const auto lower_idx = lower_keys.sel->get_index(probe_idx);
		if (!lower_keys.validity.RowIsValid(lower_idx) ||
		    !upper_keys.validity.RowIsValid(upper_keys.sel->get_index(probe_idx))) {
			return nullptr;
		}
		const auto value = UnifiedVectorFormat::GetData<T>(lower_keys)[lower_idx];
		// binary search for the first row whose lower bound excludes the probe value
		const auto lower = reinterpret_cast<const T *>(chain.lower);
		const auto end = interval.lower_strict
		                     ? std::lower_bound(lower, lower + chain.count, value,
		                                        [](const T &a, const T &b) { return LessThan::Operation<T>(a, b); })
		                     : std::upper_bound(lower, lower + chain.count, value,
		                                        [](const T &a, const T &b) { return LessThan::Operation<T>(a, b); });
		position = NumericCast<idx_t>(end - lower);
		return Next(chain, upper_keys, probe_idx, position);
	}

	data_ptr_t Next(const IntervalChain &chain, const UnifiedVectorFormat &upper_keys, idx_t probe_idx,
	                idx_t &position) const override {
		const auto value = UnifiedVectorFormat::GetData<T>(upper_keys)[upper_keys.sel->get_index(probe_idx)];
		return interval.upper_strict ? FindPrevious<true>(chain, value, position)
		                             : FindPrevious<false>(chain, value, position);
	}

private:
	template <bool STRICT>
	static bool Matches(const T &probe, const T &bound) {
		return STRICT ? LessThan::Operation<T>(probe, bound) : LessThanEquals::Operation<T>(probe, bound);
	}

	//! Find the last row before "position" whose upper bound admits "value"
	template <bool STRICT>
	static data_ptr_t FindPrevious(const IntervalChain &chain, const T &value, idx_t &position) {
		idx_t level = 0;
		idx_t index = position;
		while (true) {
			const auto values = reinterpret_cast<const T *>(chain.levels[level]);
			const auto group_begin = index == 0 ? 0 : (index - 1) / INTERVAL_FANOUT * INTERVAL_FANOUT;
			while (index > group_begin) {
				if (Matches<STRICT>(value, values[--index])) {
					// descend to the last matching row below this node
					while (level > 0) {
						level--;
						auto level_size = chain.count;
						for (idx_t i = 0; i < level; i++) {
							level_size = (level_size + INTERVAL_FANOUT - 1) / INTERVAL_FANOUT;
						}
						const auto children = reinterpret_cast<const T *>(chain.levels[level]);
						index = MinValue<idx_t>((index + 1) * INTERVAL_FANOUT, level_size) - 1;
						while (!Matches<STRICT>(value, children[index])) {
							index--;
						}
					}
					position = index;
					return chain.rows[index];
				}
			}
			if (group_begin == 0) {
				position = 0;
				return nullptr;
			}
			// the whole group does not match: continue to its left on the level above
			index = group_begin / INTERVAL_FANOUT;
			level++;
			D_ASSERT(level < chain.level_count);
		}
	}

	ClientContext &context;
	vector<unique_ptr<ArenaAllocator>> arenas;
};

unique_ptr<JoinIntervalIndex> JoinIntervalIndex::Create(ClientContext &context, const IntervalConditions &interval,
                                                        const vector<JoinCondition> &conditions) {
	switch (conditions[interval.lower].GetLHS().GetReturnType().InternalType()) {
	case PhysicalType::INT8:
		return make_uniq<TemplatedIntervalIndex<int8_t>>(context, interval);
	case PhysicalType::INT16:
		return make_uniq<TemplatedIntervalIndex<int16_t>>(context, interval);
	case PhysicalType::INT32:
		return make_uniq<TemplatedIntervalIndex<int32_t>>(context, interval);
	case PhysicalType::INT64:
		return make_uniq<TemplatedIntervalIndex<int64_t>>(context, interval);
	case PhysicalType::INT128:
		return make_uniq<TemplatedIntervalIndex<hugeint_t>>(context, interval);
	case PhysicalType::UINT8:
		return make_uniq<TemplatedIntervalIndex<uint8_t>>(context, interval);
	case PhysicalType::UINT16:
		return make_uniq<TemplatedIntervalIndex<uint16_t>>(context, interval);
	case PhysicalType::UINT32:
		return make_uniq<TemplatedIntervalIndex<uint32_t>>(context, interval);
	case PhysicalType::UINT64:
		return make_uniq<TemplatedIntervalIndex<uint64_t>>(context, interval);
	case PhysicalType::UINT128:
		return make_uniq<TemplatedIntervalIndex<uhugeint_t>>(context, interval);
	case PhysicalType::FLOAT:
		return make_uniq<TemplatedIntervalIndex<float>>(context, interval);
	case PhysicalType::DOUBLE:
		return make_uniq<TemplatedIntervalIndex<double>>(context, interval);
	default:
		throw InternalException("Unsupported type for JoinIntervalIndex");
	}
}

} // namespace duckdb
