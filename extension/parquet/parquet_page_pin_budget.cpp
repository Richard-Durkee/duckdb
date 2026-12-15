#include "parquet_page_pin_budget.hpp"

#include "duckdb/main/client_context.hpp"
#include "duckdb/storage/buffer_manager.hpp"

namespace duckdb {

shared_ptr<ParquetPagePinBudget> ParquetPagePinBudget::Get(ClientContext &context) {
	return ObjectCache::GetObjectCache(context).GetOrCreate<ParquetPagePinBudget>(ObjectType());
}

bool ParquetPagePinBudget::TryAcquire(BufferManager &buffer_manager, idx_t bytes) {
	const auto limit = buffer_manager.GetMaxMemory() / PIN_BUDGET_DIVISOR;
	auto current = retained.load();
	while (current + bytes <= limit) {
		if (retained.compare_exchange_weak(current, current + bytes)) {
			return true;
		}
	}
	return false;
}

void ParquetPagePinBudget::Release(idx_t bytes) {
	retained -= bytes;
}

string ParquetPagePinBudget::ObjectType() {
	return "parquet_page_pin_budget";
}

string ParquetPagePinBudget::GetObjectType() {
	return ObjectType();
}

} // namespace duckdb
