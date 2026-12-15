//===----------------------------------------------------------------------===//
//                         DuckDB
//
// parquet_page_pin_budget.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/common/atomic.hpp"
#include "duckdb/common/common.hpp"
#include "duckdb/storage/object_cache.hpp"

namespace duckdb {
class BufferManager;
class ClientContext;

//! Bounds how many bytes of page buffers all Parquet readers of a database keep pinned between vectors. A page that
//! does not get a share stays evictable between vectors.
class ParquetPagePinBudget : public ObjectCacheEntry {
public:
	//! Readers together keep at most 1/PIN_BUDGET_DIVISOR of the memory limit pinned between vectors
	static constexpr idx_t PIN_BUDGET_DIVISOR = 8;

	static shared_ptr<ParquetPagePinBudget> Get(ClientContext &context);

	//! Take bytes of the budget. The limit is derived from the current memory limit on every call, because the entry
	//! outlives SET memory_limit.
	bool TryAcquire(BufferManager &buffer_manager, idx_t bytes);
	void Release(idx_t bytes);

public:
	static string ObjectType();
	string GetObjectType() override;
	optional_idx GetEstimatedCacheMemory() const override {
		return optional_idx {};
	}

private:
	atomic<idx_t> retained {0};
};

} // namespace duckdb
