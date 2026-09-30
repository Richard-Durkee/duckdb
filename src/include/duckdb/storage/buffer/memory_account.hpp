//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/storage/buffer/memory_account.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/common/array.hpp"
#include "duckdb/common/atomic.hpp"
#include "duckdb/common/shared_ptr.hpp"

namespace duckdb {

//! Buffer-managed memory attributed to a query: its current usage and its peak. Accounts can form a tree: charges roll
//! up to the parent. Accounts are shared, so they are created through Create
class MemoryAccount : public enable_shared_from_this<MemoryAccount> {
public:
	static shared_ptr<MemoryAccount> Create(shared_ptr<MemoryAccount> parent = nullptr);

	void Update(int64_t delta);
	//! Same as above, for a caller that already looked up the CPU id of the current thread
	void Update(int64_t delta, idx_t cpu_id);
	//! Current memory, including updates still cached per CPU
	idx_t GetMemoryUsage() const;
	//! At least the current usage; cached updates reach it late (by up to CACHE_COUNT * CACHE_THRESHOLD bytes), and a
	//! parent's peak is at least each child's peak
	idx_t GetPeakMemoryUsage() const;

private:
	explicit MemoryAccount(shared_ptr<MemoryAccount> parent);

	//! Small updates are cached per CPU as in BufferPool (MEMORY_USAGE_CACHE_COUNT and _THRESHOLD)
	static constexpr idx_t CACHE_COUNT = 64;
	static constexpr int64_t CACHE_THRESHOLD = 32 << 10;
	struct alignas(64) CacheSlot {
		atomic<int64_t> value {0};
	};

	void AddToTotal(int64_t delta);
	void RaisePeak(int64_t value);

	atomic<int64_t> usage {0};
	atomic<int64_t> peak {0};
	array<CacheSlot, CACHE_COUNT> caches;
	shared_ptr<MemoryAccount> parent;
};

} // namespace duckdb
