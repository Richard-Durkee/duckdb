#include "catch.hpp"
#include "duckdb/common/allocator.hpp"
#include "duckdb/common/thread.hpp"
#include "duckdb/storage/buffer/block_handle.hpp"
#include <atomic>
#include <set>
#include <fstream>
#include <sstream>
#include "duckdb/main/client_context.hpp"
#include "duckdb/main/context.hpp"
#include "duckdb/main/profiler/metrics.hpp"
#include "duckdb/main/database.hpp"
#include "duckdb/storage/block_allocator.hpp"
#include "duckdb/storage/buffer/memory_account.hpp"
#include "duckdb/storage/standard_buffer_manager.hpp"
#include "test_helpers.hpp"

using namespace duckdb; // NOLINT

//! Installs an account on a buffer manager and uninstalls it when the test ends, also if a REQUIRE fails
struct ScopedMemoryAccount {
	ScopedMemoryAccount(BufferManager &buffer_manager_p, MemoryAccount &account) : buffer_manager(buffer_manager_p) {
		buffer_manager.SetMemoryAccount(&account);
	}
	~ScopedMemoryAccount() {
		buffer_manager.SetMemoryAccount(nullptr);
	}

	BufferManager &buffer_manager;
};

static string ReadFile(const string &path) {
	std::ifstream file(path);
	std::stringstream buffer;
	buffer << file.rdbuf();
	return buffer.str();
}

//! An account-bound allocator that is given back when the scope ends, or at once with Release
struct ScopedBufferAllocator {
	ScopedBufferAllocator(StandardBufferManager &buffer_manager_p, shared_ptr<MemoryAccount> account)
	    : buffer_manager(buffer_manager_p), allocator(*buffer_manager.AcquireBufferAllocator(std::move(account))) {
	}
	~ScopedBufferAllocator() {
		Release();
	}
	void Release() {
		if (!released) {
			released = true;
			buffer_manager.ReleaseBufferAllocator(allocator);
		}
	}

	StandardBufferManager &buffer_manager;
	BufferAllocator &allocator;
	bool released = false;
};

//! An allocation that is freed when the scope ends, so that a failed REQUIRE does not leak it
struct ScopedAllocation {
	ScopedAllocation(Allocator &allocator_p, idx_t size_p)
	    : allocator(allocator_p), size(size_p), pointer(allocator.AllocateData(size)) {
	}
	~ScopedAllocation() {
		Free();
	}
	void Resize(idx_t new_size) {
		pointer = allocator.ReallocateData(pointer, size, new_size);
		size = new_size;
	}
	void Free() {
		if (pointer) {
			allocator.FreeData(pointer, size);
			pointer = nullptr;
		}
	}

	Allocator &allocator;
	idx_t size;
	data_ptr_t pointer;
};

TEST_CASE("Live query metrics report the memory of a running profiled query", "[api][memory_accounts]") {
	DuckDB db(nullptr);
	Connection con(db);
	const string query = "SELECT x FROM range(4000000) t(x) ORDER BY hash(x)";

	// without profiling there are no memory accounts to report
	{
		auto streaming = OpenStream(con, query);
		REQUIRE(streaming->Fetch());
		auto metrics = con.context->GetLiveQueryMetrics();
		REQUIRE(metrics.count(MetricQueryMemoryUsage::Name) == 0);
	}

	// pause a streaming sort after its first chunk: the sorted data is built and still held
	REQUIRE_NO_FAIL(con.Query("SET enable_profiling = 'no_output'"));
	auto streaming = OpenStream(con, query);
	REQUIRE(streaming->Fetch());
	auto metrics = con.context->GetLiveQueryMetrics();
	auto memory_usage = metrics[MetricQueryMemoryUsage::Name].GetValue<idx_t>();
	auto peak_memory = metrics[MetricQueryPeakMemory::Name].GetValue<idx_t>();
	REQUIRE(memory_usage > 0);
	REQUIRE(peak_memory >= memory_usage);
}

TEST_CASE("Memory accounts: account-bound buffer allocator charges allocate, reallocate and free",
          "[api][memory_accounts]") {
	DuckDB db(nullptr);
	auto &buffer_manager = dynamic_cast<StandardBufferManager &>(db.instance->GetBufferManager());
	auto account = MemoryAccount::Create();
	ScopedBufferAllocator allocator_holder(buffer_manager, account);
	auto &allocator = allocator_holder.allocator;

	// sizes above the per-CPU cache threshold reach the account's total (and peak) directly
	const idx_t mib = 1024 * 1024;
	{
		ScopedAllocation allocation(allocator, mib);
		REQUIRE(account->GetMemoryUsage() == mib);
		allocation.Resize(5 * mib);
		REQUIRE(account->GetMemoryUsage() == 5 * mib);
		allocation.Resize(2 * mib);
		REQUIRE(account->GetMemoryUsage() == 2 * mib);
	}
	REQUIRE(account->GetMemoryUsage() == 0);
	REQUIRE(account->GetPeakMemoryUsage() == 5 * mib);
	REQUIRE(buffer_manager.GetLargeAllocationCount() == 0);
}

TEST_CASE("Memory accounts: an allocation is released against the account it was charged to",
          "[api][memory_accounts]") {
	DuckDB db(nullptr);
	auto &buffer_manager = dynamic_cast<StandardBufferManager &>(db.instance->GetBufferManager());
	const idx_t large = 4 * 1024 * 1024;
	// small allocations carry the account in a header, large ones do not
	const idx_t small = 64 * 1024;
	auto first_account = MemoryAccount::Create();
	ScopedBufferAllocator allocator_holder(buffer_manager, first_account);
	auto &allocator = allocator_holder.allocator;
	ScopedAllocation large_allocation(allocator, large);
	ScopedAllocation small_allocation(allocator, small);
	REQUIRE(first_account->GetMemoryUsage() == large + small);

	// the released allocator is reused at once, by another account
	allocator_holder.Release();
	auto second_account = MemoryAccount::Create();
	ScopedBufferAllocator reused_holder(buffer_manager, second_account);
	auto &reused = reused_holder.allocator;
	REQUIRE(&reused == &allocator);
	REQUIRE(buffer_manager.GetAccountAllocatorCount() == 1);

	// so the late frees still release the account the allocations were charged to
	large_allocation.Free();
	REQUIRE(first_account->GetMemoryUsage() == small);
	small_allocation.Free();
	REQUIRE(first_account->GetMemoryUsage() == 0);
	REQUIRE(second_account->GetMemoryUsage() == 0);
	REQUIRE(buffer_manager.GetLargeAllocationCount() == 0);

	// code that kept the allocator from the first query allocates for the second one: that is the documented limit
	{
		ScopedAllocation stale_holder(reused, large);
		REQUIRE(second_account->GetMemoryUsage() == large);
		REQUIRE(first_account->GetMemoryUsage() == 0);
	}
	REQUIRE(second_account->GetMemoryUsage() == 0);
}

TEST_CASE("Memory accounts: an allocation that changes between a small and a large one keeps its account",
          "[api][memory_accounts]") {
	DuckDB db(nullptr);
	auto &buffer_manager = dynamic_cast<StandardBufferManager &>(db.instance->GetBufferManager());
	const idx_t kib = 1024;
	const idx_t large = 8 * 1024 * 1024;
	// the allocator is bound to another account, or to none, when the allocation changes
	for (auto recycled : {true, false}) {
		auto owner = MemoryAccount::Create();
		ScopedBufferAllocator allocator_holder(buffer_manager, owner);
		auto &allocator = allocator_holder.allocator;
		ScopedAllocation allocation(allocator, 64 * kib);
		memset(allocation.pointer, 0x5a, allocation.size);
		allocator_holder.Release();
		auto other = MemoryAccount::Create();
		unique_ptr<ScopedBufferAllocator> reused;
		if (recycled) {
			reused = make_uniq<ScopedBufferAllocator>(buffer_manager, other);
			REQUIRE(&reused->allocator == &allocator);
		}

		// grows from a small allocation to a large one: the content is kept and the owner stays the same
		allocation.Resize(large);
		REQUIRE(owner->GetMemoryUsage() == large);
		REQUIRE(other->GetMemoryUsage() == 0);
		for (idx_t i = 0; i < 64 * kib; i += 4 * kib) {
			REQUIRE(allocation.pointer[i] == 0x5a);
		}
		REQUIRE(buffer_manager.GetLargeAllocationCount() == 1);
		// and back
		allocation.Resize(32 * kib);
		REQUIRE(owner->GetMemoryUsage() == 32 * kib);
		REQUIRE(other->GetMemoryUsage() == 0);
		REQUIRE(allocation.pointer[0] == 0x5a);
		REQUIRE(buffer_manager.GetLargeAllocationCount() == 0);
		allocation.Free();
		REQUIRE(owner->GetMemoryUsage() == 0);
	}
}

TEST_CASE("Memory accounts: growing across the small and large boundary reserves only the growth",
          "[api][memory_accounts]") {
	DuckDB db(nullptr);
	auto &buffer_manager = dynamic_cast<StandardBufferManager &>(db.instance->GetBufferManager());
	auto account = MemoryAccount::Create();
	ScopedBufferAllocator allocator_holder(buffer_manager, account);
	auto &allocator = allocator_holder.allocator;
	const idx_t small = 128 * 1024;
	const idx_t large = 8 * 1024 * 1024;
	const idx_t noise = 32 * 1024;
	ScopedAllocation allocation(allocator, small);
	const auto before = buffer_manager.GetUsedMemory();
	// the buffer manager is told about the growth only: reserving the whole new allocation next to the old one would
	// count `small` more
	allocation.Resize(large);
	const auto grown = buffer_manager.GetUsedMemory() - before;
	REQUIRE(grown + noise >= large - small);
	REQUIRE(grown <= large - small + noise);
	REQUIRE(account->GetMemoryUsage() == large);
	allocation.Resize(small);
	REQUIRE(buffer_manager.GetUsedMemory() <= before + noise);
	REQUIRE(account->GetMemoryUsage() == small);
}

TEST_CASE("Memory accounts: a reallocation is not refused by the memory limit, with or without an account",
          "[api][memory_accounts]") {
	DuckDB db(nullptr);
	auto &buffer_manager = dynamic_cast<StandardBufferManager &>(db.instance->GetBufferManager());
	const idx_t small = 64 * 1024;
	const idx_t large = 4 * 1024 * 1024;
	const idx_t beyond = 32 * 1024 * 1024;
	auto account = MemoryAccount::Create();
	ScopedBufferAllocator allocator_holder(buffer_manager, account);
	for (auto allocator : {&allocator_holder.allocator, &buffer_manager.GetBufferAllocator()}) {
		const bool bound = allocator == &allocator_holder.allocator;
		for (auto start : {small, large}) {
			ScopedAllocation allocation(*allocator, start);
			memset(allocation.pointer, 0x21, start);
			const auto pointer = allocation.pointer;
			// the same size changes nothing
			allocation.Resize(start);
			REQUIRE(allocation.pointer == pointer);
			REQUIRE(account->GetMemoryUsage() == (bound ? start : 0));
			// growth is not subject to the limit, as for an allocator without an account: the content is kept
			buffer_manager.SetMemoryLimit(buffer_manager.GetUsedMemory() + 1024 * 1024);
			allocation.Resize(beyond);
			buffer_manager.SetMemoryLimit();
			REQUIRE(allocation.pointer[0] == 0x21);
			REQUIRE(allocation.pointer[start - 1] == 0x21);
			REQUIRE(account->GetMemoryUsage() == (bound ? beyond : 0));
			allocation.Free();
			REQUIRE(account->GetMemoryUsage() == 0);
			REQUIRE(buffer_manager.GetLargeAllocationCount() == 0);
		}
	}
}

TEST_CASE("Memory accounts: a huge allocation is charged until it is freed", "[api][memory_accounts]") {
	DuckDB db(nullptr);
	auto &buffer_manager = dynamic_cast<StandardBufferManager &>(db.instance->GetBufferManager());
	auto account = MemoryAccount::Create();
	ScopedBufferAllocator allocator_holder(buffer_manager, account);
	auto &allocator = allocator_holder.allocator;
	const idx_t size = 16 * 1024 * 1024;
	{
		auto huge = allocator.AllocateHuge(size);
		REQUIRE(account->GetMemoryUsage() == size);
		// freeing after the allocator was released and rebound releases the first account
		allocator_holder.Release();
		auto other_account = MemoryAccount::Create();
		ScopedBufferAllocator reused_holder(buffer_manager, other_account);
		auto &reused = reused_holder.allocator;
		REQUIRE(&reused == &allocator);
		huge.Reset();
		REQUIRE(account->GetMemoryUsage() == 0);
		REQUIRE(other_account->GetMemoryUsage() == 0);
		reused_holder.Release();
	}
	REQUIRE(account->GetPeakMemoryUsage() == size);
	REQUIRE(buffer_manager.GetLargeAllocationCount() == 0);
}

TEST_CASE("Memory accounts: a small huge allocation is placed like an unbound one", "[api][memory_accounts]") {
	DuckDB db(nullptr);
	auto &buffer_manager = dynamic_cast<StandardBufferManager &>(db.instance->GetBufferManager());
	auto account = MemoryAccount::Create();
	ScopedBufferAllocator bound_holder(buffer_manager, account);
	auto &bound = bound_holder.allocator;
	auto &unbound = buffer_manager.GetBufferAllocator();
	// sizes below the block size, powers of two and others, as bitmaps and bloom filters are
	const idx_t pool_size_class = 1 << 19;
	auto alignment = [](const_data_ptr_t pointer) {
		const auto address = reinterpret_cast<uintptr_t>(pointer);
		return address & (~address + 1);
	};
	const idx_t sizes[] = {4096, 65536, 100000, 131072, 262144 - 16, pool_size_class, 2 * pool_size_class};
	for (idx_t size : sizes) {
		auto with_account = bound.AllocateHuge(size);
		auto without = unbound.AllocateHuge(size);
		REQUIRE(account->GetMemoryUsage() == size);
		// no header in front of it: at least the alignment (up to 64 bytes) that the allocation without an account has,
		// which is more than 16 for the size classes of the block allocator
		REQUIRE(alignment(with_account.get()) >= MinValue<idx_t>(alignment(without.get()), 64));
		if (size >= pool_size_class && alignment(without.get()) >= 64) {
			REQUIRE(alignment(with_account.get()) >= 64);
		}
		REQUIRE(with_account.GetAllocationShard().IsValid() == without.GetAllocationShard().IsValid());
		without.Reset();
		with_account.Reset();
		REQUIRE(account->GetMemoryUsage() == 0);
		REQUIRE(buffer_manager.GetLargeAllocationCount() == 0);
	}
}

TEST_CASE("Memory accounts: pointers from the block pool spread over the shards of the large allocation table",
          "[api][memory_accounts]") {
	DuckDB db(nullptr);
	auto &buffer_manager = dynamic_cast<StandardBufferManager &>(db.instance->GetBufferManager());
	const idx_t block_size = BlockAllocator::Get(*db.instance).GetBlockSize();
	auto account = MemoryAccount::Create();
	ScopedBufferAllocator allocator_holder(buffer_manager, account);
	auto &allocator = allocator_holder.allocator;
	// a block-sized allocation comes from the block pool, whose pointers are a multiple of the block size apart
	{
		ScopedAllocation probe(allocator, block_size);
		if (!BlockAllocator::Get(*db.instance).GetAllocationShard(probe.pointer).IsValid()) {
			SKIP_TEST("requires mapped allocation pools");
			return;
		}
	}
	vector<unique_ptr<ScopedAllocation>> allocations;
	std::set<idx_t> shards;
	for (idx_t i = 0; i < 400; i++) {
		allocations.push_back(make_uniq<ScopedAllocation>(allocator, block_size));
		shards.insert(StandardBufferManager::GetLargeAllocationShard(allocations.back()->pointer));
	}
	REQUIRE(shards.size() >= 12);
}

TEST_CASE("Memory accounts: a huge allocation can be moved and reset more than once", "[api][memory_accounts]") {
	DuckDB db(nullptr);
	Connection con(db);
	auto &context = con.context->GetContext();
	auto &buffer_manager = context.GetBufferManager();
	auto &standard_manager = dynamic_cast<StandardBufferManager &>(db.instance->GetBufferManager());
	auto account = MemoryAccount::Create();
	ScopedMemoryAccount scoped(buffer_manager, *account);
	const idx_t mib = 1024 * 1024;
	auto &allocator = BufferAllocator::Get(context);

	auto first = allocator.AllocateHuge(2 * mib);
	auto pointer = first.get();
	// moving transfers the allocation and its charge
	HugeAllocation moved(std::move(first));
	REQUIRE(!first.IsSet());
	REQUIRE(moved.get() == pointer);
	REQUIRE(account->GetMemoryUsage() == 2 * mib);
	auto second = allocator.AllocateHuge(3 * mib);
	REQUIRE(account->GetMemoryUsage() == 5 * mib);
	// assigning swaps, so the allocation it held is released when the other one is reset or destroyed
	moved = std::move(second);
	REQUIRE(moved.GetSize() == 3 * mib);
	REQUIRE(second.GetSize() == 2 * mib);
	second.Reset();
	REQUIRE(account->GetMemoryUsage() == 3 * mib);
	// resetting twice releases once
	moved.Reset();
	moved.Reset();
	REQUIRE(account->GetMemoryUsage() == 0);
	REQUIRE(standard_manager.GetLargeAllocationCount() == 0);
}

TEST_CASE("Memory accounts: a huge allocation is released from the account it was made under",
          "[api][memory_accounts]") {
	DuckDB db(nullptr);
	Connection con(db);
	auto &context = con.context->GetContext();
	auto &buffer_manager = context.GetBufferManager();
	auto &standard_manager = dynamic_cast<StandardBufferManager &>(db.instance->GetBufferManager());
	const idx_t mib = 1024 * 1024;
	auto account = MemoryAccount::Create();

	// made without an account, freed while one is installed: that account is not charged or released
	auto without = BufferAllocator::Get(context).AllocateHuge(2 * mib);
	{
		ScopedMemoryAccount scoped(buffer_manager, *account);
		without.Reset();
		REQUIRE(account->GetMemoryUsage() == 0);
	}

	// made with an account, freed after it was uninstalled: the account of the allocation is released
	HugeAllocation with;
	{
		ScopedMemoryAccount scoped(buffer_manager, *account);
		with = BufferAllocator::Get(context).AllocateHuge(2 * mib);
		REQUIRE(account->GetMemoryUsage() == 2 * mib);
	}
	with.Reset();
	REQUIRE(account->GetMemoryUsage() == 0);
	REQUIRE(standard_manager.GetLargeAllocationCount() == 0);
}

TEST_CASE("Memory accounts: an account is installed only if there is none", "[api][memory_accounts]") {
	DuckDB db(nullptr);
	Connection con(db);
	auto &buffer_manager = con.context->GetContext().GetBufferManager();
	auto first = MemoryAccount::Create();
	auto second = MemoryAccount::Create();
	REQUIRE(buffer_manager.SetMemoryAccountIfNone(first.get()));
	REQUIRE(!buffer_manager.SetMemoryAccountIfNone(second.get()));
	REQUIRE(buffer_manager.GetMemoryAccount().get() == first.get());
	REQUIRE(buffer_manager.ClearMemoryAccountIf(first.get()));
	REQUIRE(buffer_manager.SetMemoryAccountIfNone(second.get()));
	REQUIRE(buffer_manager.ClearMemoryAccountIf(second.get()));
}

TEST_CASE("Memory accounts: sizes around the boundary between small and large allocations", "[api][memory_accounts]") {
	DuckDB db(nullptr);
	auto &buffer_manager = dynamic_cast<StandardBufferManager &>(db.instance->GetBufferManager());
	const idx_t block_size = BlockAllocator::Get(*db.instance).GetBlockSize();
	auto account = MemoryAccount::Create();
	ScopedBufferAllocator allocator_holder(buffer_manager, account);
	auto &allocator = allocator_holder.allocator;
	// the header is 16 bytes: up to block_size - 16 a header fits in a block, from block_size - 15 the allocation is
	// large and found by its pointer
	const idx_t sizes[] = {1,
	                       17,
	                       block_size - 32,
	                       block_size - 17,
	                       block_size - 16,
	                       block_size - 15,
	                       block_size,
	                       block_size + 1,
	                       2 * block_size};
	for (auto size : sizes) {
		// spelled out, not derived from the allocator's own rule
		const idx_t expected_large = size >= block_size - 15 ? 1 : 0;
		{
			ScopedAllocation allocation(allocator, size);
			REQUIRE(reinterpret_cast<uintptr_t>(allocation.pointer) % 16 == 0);
			memset(allocation.pointer, 0x7f, size);
			REQUIRE(account->GetMemoryUsage() == size);
			REQUIRE(buffer_manager.GetLargeAllocationCount() == expected_large);
			allocation.Resize(size + 1);
			REQUIRE(account->GetMemoryUsage() == size + 1);
			REQUIRE(allocation.pointer[size - 1] == 0x7f);
		}
		REQUIRE(account->GetMemoryUsage() == 0);
		REQUIRE(buffer_manager.GetLargeAllocationCount() == 0);
	}
}

TEST_CASE("Memory accounts: allocations are freed from another thread", "[api][memory_accounts]") {
	DuckDB db(nullptr);
	auto &buffer_manager = dynamic_cast<StandardBufferManager &>(db.instance->GetBufferManager());
	auto account = MemoryAccount::Create();
	ScopedBufferAllocator allocator_holder(buffer_manager, account);
	auto &allocator = allocator_holder.allocator;
	const idx_t sizes[] = {8 * 1024, 512 * 1024, 1024 * 1024};
	vector<pair<data_ptr_t, idx_t>> allocations;
	idx_t total = 0;
	for (idx_t i = 0; i < 64; i++) {
		auto size = sizes[i % 3];
		allocations.emplace_back(allocator.AllocateData(size), size);
		total += size;
	}
	REQUIRE(account->GetMemoryUsage() == total);
	vector<thread> threads;
	for (idx_t t = 0; t < 4; t++) {
		threads.emplace_back([&, t]() {
			for (idx_t i = t; i < allocations.size(); i += 4) {
				allocator.FreeData(allocations[i].first, allocations[i].second);
			}
		});
	}
	for (auto &worker : threads) {
		worker.join();
	}
	REQUIRE(account->GetMemoryUsage() == 0);
	REQUIRE(buffer_manager.GetLargeAllocationCount() == 0);
}

TEST_CASE("Memory accounts: the peak is never below the current usage", "[api][memory_accounts]") {
	// below the per-CPU cache threshold, updates stay cached and have not reached the peak yet
	auto parent = MemoryAccount::Create();
	auto child = MemoryAccount::Create(parent);
	child->Update(20 * 1024);
	REQUIRE(child->GetMemoryUsage() == 20 * 1024);
	REQUIRE(child->GetPeakMemoryUsage() >= child->GetMemoryUsage());
	REQUIRE(parent->GetPeakMemoryUsage() >= parent->GetMemoryUsage());
	// a parent's peak covers its child's peak
	child->Update(4 * 1024 * 1024);
	child->Update(-4 * 1024 * 1024);
	REQUIRE(parent->GetPeakMemoryUsage() >= child->GetPeakMemoryUsage());
}

TEST_CASE("Memory accounts: every way to reach the allocator of a context charges its account",
          "[api][memory_accounts]") {
	DuckDB db(nullptr);
	Connection con(db);
	auto &context = con.context->GetContext();
	auto &buffer_manager = context.GetBufferManager();
	auto account = MemoryAccount::Create();
	ScopedMemoryAccount scoped(buffer_manager, *account);

	const idx_t mib = 1024 * 1024;
	// the accessors that take a ClientContext, a Context and the buffer manager of the context name the same allocator
	auto &from_client = BufferAllocator::Get(*con.context);
	auto &from_context = BufferAllocator::Get(context);
	REQUIRE(&from_client == &from_context);
	REQUIRE(&from_context == &buffer_manager.GetBufferAllocator());

	{
		ScopedAllocation allocation(from_context, mib);
		REQUIRE(account->GetMemoryUsage() == mib);
	}
	REQUIRE(account->GetMemoryUsage() == 0);

	// huge allocations are charged and released as well
	{
		auto huge = from_context.AllocateHuge(8 * mib);
		REQUIRE(account->GetMemoryUsage() == 8 * mib);
	}
	REQUIRE(account->GetMemoryUsage() == 0);
	REQUIRE(account->GetPeakMemoryUsage() == 8 * mib);

	// blocks are charged while they exist
	{
		auto handle = buffer_manager.Allocate(context, MemoryTag::EXTENSION, 256 * 1024);
		REQUIRE(account->GetMemoryUsage() >= 256 * 1024);
	}
	REQUIRE(account->GetMemoryUsage() == 0);
}

TEST_CASE("Memory accounts: clients are charged separately", "[api][memory_accounts]") {
	DuckDB db(nullptr);
	Connection first(db);
	Connection second(db);
	auto &first_buffers = first.context->GetContext().GetBufferManager();
	auto &second_buffers = second.context->GetContext().GetBufferManager();
	auto first_account = MemoryAccount::Create();
	auto second_account = MemoryAccount::Create();
	ScopedMemoryAccount first_scoped(first_buffers, *first_account);
	ScopedMemoryAccount second_scoped(second_buffers, *second_account);

	const idx_t mib = 1024 * 1024;
	{
		ScopedAllocation first_allocation(first_buffers.GetBufferAllocator(), 2 * mib);
		ScopedAllocation second_allocation(second_buffers.GetBufferAllocator(), 3 * mib);
		REQUIRE(first_account->GetMemoryUsage() == 2 * mib);
		REQUIRE(second_account->GetMemoryUsage() == 3 * mib);
	}
	REQUIRE(first_account->GetMemoryUsage() == 0);
	REQUIRE(second_account->GetMemoryUsage() == 0);
}

TEST_CASE("Memory accounts: an allocation that fails charges and registers nothing", "[api][memory_accounts]") {
	DuckDB db(nullptr);
	Connection con(db);
	auto &buffer_manager = dynamic_cast<StandardBufferManager &>(db.instance->GetBufferManager());
	auto account = MemoryAccount::Create();
	ScopedBufferAllocator allocator_holder(buffer_manager, account);
	auto &allocator = allocator_holder.allocator;
	REQUIRE_NO_FAIL(con.Query("SET memory_limit = '10MB'"));
	const idx_t mib = 1024 * 1024;
	const auto used_before = buffer_manager.GetUsedMemory();

	// the reservation fails before anything is allocated: nothing is charged, registered or reserved
	REQUIRE_THROWS(allocator.AllocateData(64 * mib));
	REQUIRE_THROWS(allocator.AllocateData(64 * 1024 + 10 * mib));
	REQUIRE(account->GetMemoryUsage() == 0);
	REQUIRE(account->GetPeakMemoryUsage() == 0);
	REQUIRE(buffer_manager.GetLargeAllocationCount() == 0);
	REQUIRE(buffer_manager.GetUsedMemory() == used_before);
}

TEST_CASE("Memory accounts: no account stays installed once profiling ended", "[api][memory_accounts]") {
	DuckDB db(nullptr);
	Connection con(db);
	auto &buffer_manager = con.context->GetContext().GetBufferManager();
	REQUIRE(buffer_manager.GetMemoryAccount() == nullptr);

	REQUIRE_NO_FAIL(con.Query("SET enable_profiling = 'no_output'"));
	REQUIRE_NO_FAIL(con.Query("SELECT x FROM range(1000000) t(x) ORDER BY hash(x) OFFSET 999999"));
	REQUIRE(buffer_manager.GetMemoryAccount() == nullptr);
	REQUIRE(buffer_manager.GetMemoryAccountRef() == nullptr);

	// with profiling off again, a query neither installs an account nor leaves one behind
	REQUIRE_NO_FAIL(con.Query("PRAGMA disable_profiling"));
	REQUIRE_NO_FAIL(con.Query("SELECT x FROM range(1000000) t(x) ORDER BY hash(x) OFFSET 999999"));
	REQUIRE(buffer_manager.GetMemoryAccount() == nullptr);
	REQUIRE(&buffer_manager.GetBufferAllocator() == &db.instance->GetBufferManager().GetBufferAllocator());
}

TEST_CASE("Memory accounts: the number of account-bound allocators is bounded by the accounts bound at once",
          "[api][memory_accounts]") {
	DuckDB db(nullptr);
	auto &buffer_manager = dynamic_cast<StandardBufferManager &>(db.instance->GetBufferManager());
	const idx_t mib = 1024 * 1024;
	// allocations that outlive their account do not keep their allocator from being reused
	vector<unique_ptr<ScopedAllocation>> allocations;
	vector<shared_ptr<MemoryAccount>> accounts;
	for (idx_t i = 0; i < 100; i++) {
		accounts.push_back(MemoryAccount::Create());
		ScopedBufferAllocator allocator_holder(buffer_manager, accounts.back());
		auto &allocator = allocator_holder.allocator;
		allocations.push_back(make_uniq<ScopedAllocation>(allocator, mib));
		allocator_holder.Release();
	}
	REQUIRE(buffer_manager.GetAccountAllocatorCount() == 1);
	for (auto &account : accounts) {
		REQUIRE(account->GetMemoryUsage() == mib);
	}
	// two accounts bound at once need two allocators
	auto first = MemoryAccount::Create();
	auto second = MemoryAccount::Create();
	ScopedBufferAllocator first_allocator_holder(buffer_manager, first);
	auto &first_allocator = first_allocator_holder.allocator;
	ScopedBufferAllocator second_allocator_holder(buffer_manager, second);
	auto &second_allocator = second_allocator_holder.allocator;
	REQUIRE(&first_allocator != &second_allocator);
	REQUIRE(buffer_manager.GetAccountAllocatorCount() == 2);

	// each allocation releases its own account when it is freed
	for (idx_t i = 0; i < allocations.size(); i++) {
		allocations[i]->Free();
		REQUIRE(accounts[i]->GetMemoryUsage() == 0);
	}
}

TEST_CASE("Memory accounts: profiling leaves an account that was installed through the API in place",
          "[api][memory_accounts]") {
	DuckDB db(nullptr);
	Connection con(db);
	auto &buffer_manager = con.context->GetContext().GetBufferManager();
	auto account = MemoryAccount::Create();
	ScopedMemoryAccount scoped(buffer_manager, *account);

	// a profiled query neither replaces the account nor removes it when it ends, and reports no memory of its own
	REQUIRE_NO_FAIL(con.Query("SET enable_profiling = 'no_output'"));
	REQUIRE_NO_FAIL(con.Query("SELECT x FROM range(1000000) t(x) ORDER BY hash(x) OFFSET 999999"));
	REQUIRE(buffer_manager.GetMemoryAccount().get() == account.get());
	auto metrics = con.context->GetLiveQueryMetrics();
	REQUIRE(metrics.count(MetricQueryMemoryUsage::Name) == 0);

	// neither does the start of the next query
	REQUIRE_NO_FAIL(con.Query("SELECT 42"));
	REQUIRE(buffer_manager.GetMemoryAccount().get() == account.get());
}

TEST_CASE("Memory accounts: a profiled query that tracks no memory metric installs no account",
          "[api][memory_accounts]") {
	DuckDB db(nullptr);
	Connection con(db);
	auto &buffer_manager = con.context->GetContext().GetBufferManager();
	const string query = "SELECT x FROM range(4000000) t(x) ORDER BY hash(x)";
	REQUIRE_NO_FAIL(con.Query("SET enable_profiling = 'no_output'"));

	// by default the memory metrics are tracked, so a profiled query has an account while it runs
	{
		auto streaming = OpenStream(con, query);
		REQUIRE(streaming->Fetch());
		REQUIRE(buffer_manager.GetMemoryAccount() != nullptr);
	}
	REQUIRE(buffer_manager.GetMemoryAccount() == nullptr);

	// when neither is tracked nothing reads the account, so none is installed
	REQUIRE_NO_FAIL(con.Query("SET tracked_metrics = ['query.total_time']"));
	{
		auto streaming = OpenStream(con, query);
		REQUIRE(streaming->Fetch());
		REQUIRE(buffer_manager.GetMemoryAccount() == nullptr);
		REQUIRE(con.context->GetLiveQueryMetrics().count(MetricQueryMemoryUsage::Name) == 0);
	}
}

TEST_CASE("Memory accounts: an account installed during a profiled query ends the profiler's memory metrics",
          "[api][memory_accounts]") {
	DuckDB db(nullptr);
	Connection con(db);
	auto &buffer_manager = con.context->GetContext().GetBufferManager();
	REQUIRE_NO_FAIL(con.Query("SET enable_profiling = 'no_output'"));
	auto streaming = OpenStream(con, "SELECT x FROM range(4000000) t(x) ORDER BY hash(x)");
	REQUIRE(streaming->Fetch());
	REQUIRE(con.context->GetLiveQueryMetrics().count(MetricQueryMemoryUsage::Name) == 1);

	// the profiler's account no longer follows the query once another one replaces it
	auto other = MemoryAccount::Create();
	ScopedMemoryAccount scoped(buffer_manager, *other);
	REQUIRE(con.context->GetLiveQueryMetrics().count(MetricQueryMemoryUsage::Name) == 0);

	// and after the query ended, the profiler's account is not reported as if it still followed it
	streaming.reset();
	REQUIRE(buffer_manager.GetMemoryAccount().get() == other.get());
	REQUIRE(con.context->GetLiveQueryMetrics().count(MetricQueryMemoryUsage::Name) == 0);
}

TEST_CASE("Memory accounts: the memory metrics stay readable after a materialized profiled query",
          "[api][memory_accounts]") {
	DuckDB db(nullptr);
	Connection con(db);
	auto &buffer_manager = con.context->GetContext().GetBufferManager();
	const string query = "SELECT x FROM range(1000000) t(x) ORDER BY hash(x) OFFSET 999999";
	REQUIRE_NO_FAIL(con.Query("SET enable_profiling = 'no_output'"));

	// a materialized query ends its profile twice, when the statement ends and when the call returns: the account is
	// still there afterwards and uninstalled. Two queries in a row each report their own
	for (idx_t i = 0; i < 2; i++) {
		REQUIRE_NO_FAIL(con.Query(query));
		REQUIRE(buffer_manager.GetMemoryAccount() == nullptr);
		auto metrics = con.context->GetLiveQueryMetrics();
		REQUIRE(metrics.count(MetricQueryMemoryUsage::Name) == 1);
		REQUIRE(metrics.count(MetricQueryPeakMemory::Name) == 1);
		// sorting 1M rows holds at least their 8-byte payloads at its peak
		auto usage = metrics[MetricQueryMemoryUsage::Name].GetValue<idx_t>();
		auto peak = metrics[MetricQueryPeakMemory::Name].GetValue<idx_t>();
		REQUIRE(peak >= 8000000);
		REQUIRE(peak >= usage);
	}

	// a materialized result is held outside the query's account, so holding it adds nothing to the usage
	auto held = con.Query("SELECT x FROM range(1000000) t(x) ORDER BY hash(x)");
	REQUIRE_NO_FAIL(*held);
	REQUIRE(con.context->GetLiveQueryMetrics()[MetricQueryMemoryUsage::Name].GetValue<idx_t>() < 1000000);

	// a query without profiling reports none
	REQUIRE_NO_FAIL(con.Query("PRAGMA disable_profiling"));
	REQUIRE_NO_FAIL(con.Query(query));
	REQUIRE(buffer_manager.GetMemoryAccount() == nullptr);
	REQUIRE(con.context->GetLiveQueryMetrics().count(MetricQueryMemoryUsage::Name) == 0);
}

TEST_CASE("Memory accounts: a profiled statement that profiles no operator leaves no account",
          "[api][memory_accounts]") {
	DuckDB db(nullptr);
	Connection con(db);
	auto &buffer_manager = con.context->GetContext().GetBufferManager();
	REQUIRE_NO_FAIL(con.Query("SET enable_profiling = 'no_output'"));
	REQUIRE_NO_FAIL(con.Query("CREATE TABLE t(i INTEGER)"));
	REQUIRE(buffer_manager.GetMemoryAccount() == nullptr);
	REQUIRE(con.context->GetLiveQueryMetrics().count(MetricQueryMemoryUsage::Name) == 0);
}

TEST_CASE("Memory accounts: a streaming query closed before it is read to the end leaves no account behind",
          "[api][memory_accounts]") {
	DuckDB db(nullptr);
	Connection con(db);
	auto &buffer_manager = con.context->GetContext().GetBufferManager();
	const string query = "SELECT x FROM range(1000000) t(x) ORDER BY hash(x)";
	REQUIRE_NO_FAIL(con.Query("SET enable_profiling = 'no_output'"));

	auto first = OpenStream(con, query);
	REQUIRE(first->Fetch());
	REQUIRE(buffer_manager.GetMemoryAccount() != nullptr);
	first.reset();
	REQUIRE(buffer_manager.GetMemoryAccount() == nullptr);

	// a result that was never read leaves none either
	auto unread = OpenStream(con, query);
	unread.reset();
	REQUIRE(buffer_manager.GetMemoryAccount() == nullptr);

	// the next query gets an account of its own
	auto second = OpenStream(con, query);
	REQUIRE(second->Fetch());
	REQUIRE(buffer_manager.GetMemoryAccount() != nullptr);
	second.reset();
	REQUIRE(buffer_manager.GetMemoryAccount() == nullptr);
}

TEST_CASE("Memory accounts: an account is only removed if it is the installed one", "[api][memory_accounts]") {
	DuckDB db(nullptr);
	Connection con(db);
	auto &buffer_manager = con.context->GetContext().GetBufferManager();
	auto installed = MemoryAccount::Create();
	auto other = MemoryAccount::Create();
	ScopedMemoryAccount scoped(buffer_manager, *installed);
	REQUIRE(!buffer_manager.ClearMemoryAccountIf(other.get()));
	REQUIRE(buffer_manager.GetMemoryAccount().get() == installed.get());
	REQUIRE(buffer_manager.ClearMemoryAccountIf(installed.get()));
	REQUIRE(buffer_manager.GetMemoryAccount() == nullptr);
	REQUIRE(!buffer_manager.ClearMemoryAccountIf(installed.get()));
}

TEST_CASE("Memory accounts: EXPLAIN ANALYZE reports the memory metrics and leaves no account",
          "[api][memory_accounts]") {
	DuckDB db(nullptr);
	Connection con(db);
	auto &buffer_manager = con.context->GetContext().GetBufferManager();
	REQUIRE_NO_FAIL(con.Query("EXPLAIN ANALYZE SELECT x FROM range(1000000) t(x) ORDER BY hash(x) OFFSET 999999"));
	REQUIRE(buffer_manager.GetMemoryAccount() == nullptr);
	auto metrics = con.context->GetLiveQueryMetrics();
	REQUIRE(metrics.count(MetricQueryPeakMemory::Name) == 1);
	REQUIRE(metrics[MetricQueryPeakMemory::Name].GetValue<idx_t>() >= 8000000);
}

TEST_CASE("Memory accounts: a query that fails or is interrupted leaves no account", "[api][memory_accounts]") {
	DuckDB db(nullptr);
	Connection con(db);
	auto &buffer_manager = con.context->GetContext().GetBufferManager();
	REQUIRE_NO_FAIL(con.Query("SET enable_profiling = 'no_output'"));

	// fails while it runs, after the account was installed
	auto failed = con.Query("SELECT x FROM range(1000000) t(x) ORDER BY hash(x) + "
	                        "CAST(CASE WHEN x = 999999 THEN 'bad' ELSE '1' END AS BIGINT)");
	REQUIRE(failed->HasError());
	REQUIRE(buffer_manager.GetMemoryAccount() == nullptr);
	// the account was installed while it ran: it sorted 1M rows before it failed
	auto metrics = con.context->GetLiveQueryMetrics();
	REQUIRE(metrics.count(MetricQueryPeakMemory::Name) == 1);
	REQUIRE(metrics[MetricQueryPeakMemory::Name].GetValue<idx_t>() >= 4000000);

	// the retained account of the failed query is still read live: a small query replaces it, so that the peak the
	// interrupter polls below can only come from the query it is meant to interrupt
	REQUIRE_NO_FAIL(con.Query("SELECT x FROM range(1000) t(x) ORDER BY hash(x) OFFSET 999"));
	metrics = con.context->GetLiveQueryMetrics();
	REQUIRE(metrics.count(MetricQueryPeakMemory::Name) == 1);
	REQUIRE(metrics[MetricQueryPeakMemory::Name].GetValue<idx_t>() < 4000000);

	// interrupted from another thread once the running query holds some memory
	std::atomic<bool> done(false);
	std::atomic<idx_t> peak_at_interrupt(0);
	thread interrupter([&]() {
		const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(120);
		while (!done && std::chrono::steady_clock::now() < deadline) {
			auto live = con.context->GetLiveQueryMetrics();
			auto peak = live.find(MetricQueryPeakMemory::Name);
			if (peak != live.end() && peak->second.GetValue<idx_t>() >= 4000000) {
				peak_at_interrupt = peak->second.GetValue<idx_t>();
				break;
			}
			std::this_thread::sleep_for(std::chrono::milliseconds(10));
		}
		if (!done) {
			con.Interrupt();
		}
	});
	auto interrupted = con.Query("SELECT x FROM range(100000000) t(x) ORDER BY hash(x)");
	done = true;
	interrupter.join();
	// the interrupt came from the running query's own memory, and is what ended it
	REQUIRE(peak_at_interrupt >= 4000000);
	REQUIRE(interrupted->HasError());
	REQUIRE(interrupted->GetErrorObject().Type() == ExceptionType::INTERRUPT);
	REQUIRE(buffer_manager.GetMemoryAccount() == nullptr);
	metrics = con.context->GetLiveQueryMetrics();
	REQUIRE(metrics.count(MetricQueryPeakMemory::Name) == 1);
	REQUIRE(metrics[MetricQueryPeakMemory::Name].GetValue<idx_t>() >= 4000000);

	// and the next query works as usual
	REQUIRE_NO_FAIL(con.Query("SELECT x FROM range(1000000) t(x) ORDER BY hash(x) OFFSET 999999"));
	REQUIRE(buffer_manager.GetMemoryAccount() == nullptr);
	REQUIRE(con.context->GetLiveQueryMetrics().count(MetricQueryPeakMemory::Name) == 1);
}

TEST_CASE("Memory accounts: the finalized profile has no memory metrics once another account replaced ours",
          "[api][memory_accounts]") {
	DuckDB db(nullptr);
	Connection con(db);
	auto &buffer_manager = con.context->GetContext().GetBufferManager();
	const string query = "SELECT x FROM range(4000000) t(x) ORDER BY hash(x)";
	auto output = TestCreatePath("memory_accounts_profile.json");
	REQUIRE_NO_FAIL(con.Query("SET enable_profiling = 'json'"));
	REQUIRE_NO_FAIL(con.Query("SET profiling_output = '" + output + "'"));

	// the profile written when the query ends holds the memory metrics
	{
		auto streaming = OpenStream(con, query);
		REQUIRE(streaming->Fetch());
	}
	auto profile = ReadFile(output);
	REQUIRE(profile.find("\"peak_memory\"") != string::npos);
	REQUIRE(profile.find("\"memory_usage\"") != string::npos);

	// but not when an account that was installed in the meantime replaced ours
	auto other = MemoryAccount::Create();
	unique_ptr<ScopedMemoryAccount> scoped;
	{
		auto streaming = OpenStream(con, query);
		REQUIRE(streaming->Fetch());
		scoped = make_uniq<ScopedMemoryAccount>(buffer_manager, *other);
	}
	scoped.reset();
	profile = ReadFile(output);
	REQUIRE(profile.find("\"peak_memory\"") == string::npos);
	REQUIRE(profile.find("\"memory_usage\"") == string::npos);
	REQUIRE(profile.find("\"cpu_time\"") != string::npos);
}

TEST_CASE("Memory accounts: a block stays on the account it was created under when it is unloaded and pinned again",
          "[api][memory_accounts]") {
	DuckDB db(nullptr);
	Connection con(db);
	auto &context = con.context->GetContext();
	auto &buffer_manager = context.GetBufferManager();
	REQUIRE_NO_FAIL(con.Query("SET temp_directory = '" + TestCreatePath("memory_accounts_temp") + "'"));
	REQUIRE_NO_FAIL(con.Query("SET threads = 1"));
	REQUIRE_NO_FAIL(con.Query("SET memory_limit = '6MB'"));
	const idx_t mib = 1024 * 1024;

	auto creator = MemoryAccount::Create();
	shared_ptr<BlockHandle> block;
	{
		ScopedMemoryAccount scoped(buffer_manager, *creator);
		auto pin = buffer_manager.Allocate(context, MemoryTag::EXTENSION, mib, false);
		memset(pin.GetDataMutable(), 0x33, mib);
		block = pin.GetBlockHandle();
	}
	REQUIRE(creator->GetMemoryUsage() >= mib);

	// other blocks, under another account, push it out of memory
	auto filler = MemoryAccount::Create();
	vector<shared_ptr<BlockHandle>> fillers;
	{
		ScopedMemoryAccount scoped(buffer_manager, *filler);
		for (idx_t i = 0; i < 8 && !block->GetMemory().IsUnloaded(); i++) {
			// evicted in the order they were unpinned, and spilled like the block
			auto pin = buffer_manager.Allocate(context, MemoryTag::EXTENSION, mib, false);
			memset(pin.GetDataMutable(), 0x44, mib);
			fillers.push_back(pin.GetBlockHandle());
		}
	}
	REQUIRE(block->GetMemory().IsUnloaded());
	REQUIRE(creator->GetMemoryUsage() < mib);

	// pinned again by a query with an account of its own: the block returns to the creator's account
	auto pinner = MemoryAccount::Create();
	{
		ScopedMemoryAccount scoped(buffer_manager, *pinner);
		auto pin = buffer_manager.Pin(block);
		REQUIRE(pin.Ptr()[0] == 0x33);
		REQUIRE(creator->GetMemoryUsage() >= mib);
		REQUIRE(pinner->GetMemoryUsage() < mib);
	}
}

TEST_CASE("Memory accounts: a prepared statement and a multi-statement query report like any other query",
          "[api][memory_accounts]") {
	DuckDB db(nullptr);
	Connection con(db);
	auto &buffer_manager = con.context->GetContext().GetBufferManager();
	const string query = "SELECT x FROM range(1000000) t(x) ORDER BY hash(x) OFFSET 999999";
	REQUIRE_NO_FAIL(con.Query("SET enable_profiling = 'no_output'"));

	auto prepared = con.Prepare(query);
	REQUIRE(!prepared->HasError());
	for (idx_t i = 0; i < 2; i++) {
		auto result = prepared->Execute();
		REQUIRE_NO_FAIL(*result);
		REQUIRE(buffer_manager.GetMemoryAccount() == nullptr);
		auto metrics = con.context->GetLiveQueryMetrics();
		REQUIRE(metrics.count(MetricQueryPeakMemory::Name) == 1);
		REQUIRE(metrics[MetricQueryPeakMemory::Name].GetValue<idx_t>() >= 8000000);
	}

	REQUIRE_NO_FAIL(con.Query("SELECT 42; " + query));
	REQUIRE(buffer_manager.GetMemoryAccount() == nullptr);
	auto metrics = con.context->GetLiveQueryMetrics();
	REQUIRE(metrics.count(MetricQueryPeakMemory::Name) == 1);
	// the value comes from the statement that sorts, not from the one before it
	REQUIRE(metrics[MetricQueryPeakMemory::Name].GetValue<idx_t>() >= 8000000);
}
