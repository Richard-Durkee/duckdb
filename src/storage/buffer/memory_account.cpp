#include "duckdb/storage/buffer/memory_account.hpp"

#include "duckdb/common/numeric_utils.hpp"
#include "duckdb/parallel/task_scheduler.hpp"

namespace duckdb {

MemoryAccount::MemoryAccount(shared_ptr<MemoryAccount> parent_p) : parent(std::move(parent_p)) {
}

shared_ptr<MemoryAccount> MemoryAccount::Create(shared_ptr<MemoryAccount> parent) {
	return shared_ptr<MemoryAccount>(new MemoryAccount(std::move(parent)));
}

void MemoryAccount::AddToTotal(int64_t delta) {
	const auto total = usage.fetch_add(delta, std::memory_order_relaxed) + delta;
	if (delta > 0) {
		RaisePeak(total);
	}
}

void MemoryAccount::RaisePeak(int64_t value) {
	auto current_peak = peak.load(std::memory_order_relaxed);
	while (value > current_peak && !peak.compare_exchange_weak(current_peak, value)) {
	}
	// a parent holds at least what its child holds, even while the parent's share is still cached per CPU
	if (parent) {
		parent->RaisePeak(value);
	}
}

void MemoryAccount::Update(int64_t delta) {
	Update(delta, TaskScheduler::GetEstimatedCPUId());
}

void MemoryAccount::Update(int64_t delta, idx_t cpu_id) {
	if (AbsValue(delta) >= CACHE_THRESHOLD) {
		AddToTotal(delta);
	} else {
		auto &cache = caches[cpu_id % CACHE_COUNT].value;
		auto cached = cache.fetch_add(delta, std::memory_order_relaxed) + delta;
		if (AbsValue(cached) >= CACHE_THRESHOLD) {
			AddToTotal(cache.exchange(0, std::memory_order_relaxed));
		}
	}
	if (parent) {
		parent->Update(delta, cpu_id);
	}
}

idx_t MemoryAccount::GetMemoryUsage() const {
	auto total = usage.load(std::memory_order_relaxed);
	for (auto &cache : caches) {
		total += cache.value.load(std::memory_order_relaxed);
	}
	return total > 0 ? NumericCast<idx_t>(total) : 0;
}

idx_t MemoryAccount::GetPeakMemoryUsage() const {
	// updates still cached per CPU have not reached the peak yet
	auto result = peak.load(std::memory_order_relaxed);
	return MaxValue<idx_t>(result > 0 ? NumericCast<idx_t>(result) : 0, GetMemoryUsage());
}

} // namespace duckdb
