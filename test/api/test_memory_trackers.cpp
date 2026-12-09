#include "catch.hpp"
#include "duckdb/common/allocator.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/main/context.hpp"
#include "duckdb/main/profiler/metrics.hpp"
#include "duckdb/main/database.hpp"
#include "duckdb/storage/buffer/memory_tracker.hpp"
#include "duckdb/storage/standard_buffer_manager.hpp"
#include "test_helpers.hpp"

using namespace duckdb; // NOLINT

//! Installs a tracker on a buffer manager and uninstalls it when the test ends, also if a REQUIRE fails
struct ScopedMemoryTracker {
	ScopedMemoryTracker(BufferManager &buffer_manager_p, MemoryTracker &tracker) : buffer_manager(buffer_manager_p) {
		buffer_manager.SetMemoryTracker(&tracker);
	}
	~ScopedMemoryTracker() {
		buffer_manager.SetMemoryTracker(nullptr);
	}

	BufferManager &buffer_manager;
};

TEST_CASE("Live query metrics report the memory of a running profiled query", "[api][memory_trackers]") {
	DuckDB db(nullptr);
	Connection con(db);
	const string query = "SELECT x FROM range(4000000) t(x) ORDER BY hash(x)";

	// without profiling there are no memory trackers to report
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

TEST_CASE("Memory trackers: tracker-bound buffer allocator charges allocate, reallocate and free",
          "[api][memory_trackers]") {
	DuckDB db(nullptr);
	auto &buffer_manager = dynamic_cast<StandardBufferManager &>(db.instance->GetBufferManager());
	auto tracker = MemoryTracker::Create();
	auto &allocator = *buffer_manager.AcquireBufferAllocator(tracker);

	// sizes above the per-CPU cache threshold reach the tracker's total (and peak) directly
	const idx_t mib = 1024 * 1024;
	auto pointer = allocator.AllocateData(mib);
	REQUIRE(tracker->GetMemoryUsage() == mib);
	pointer = allocator.ReallocateData(pointer, mib, 5 * mib);
	REQUIRE(tracker->GetMemoryUsage() == 5 * mib);
	pointer = allocator.ReallocateData(pointer, 5 * mib, 2 * mib);
	REQUIRE(tracker->GetMemoryUsage() == 2 * mib);

	// a released allocator is not rebound while something it allocated is outstanding
	buffer_manager.ReleaseBufferAllocator(allocator);
	auto other_tracker = MemoryTracker::Create();
	auto &other = *buffer_manager.AcquireBufferAllocator(other_tracker);
	REQUIRE(&other != &allocator);
	// so the late free still releases the tracker the allocation was charged to
	allocator.FreeData(pointer, 2 * mib);
	REQUIRE(tracker->GetMemoryUsage() == 0);
	REQUIRE(tracker->GetPeakMemoryUsage() == 5 * mib);
	REQUIRE(other_tracker->GetMemoryUsage() == 0);
	// once drained, it is reused
	buffer_manager.ReleaseBufferAllocator(other);
	auto third_tracker = MemoryTracker::Create();
	auto &reused = *buffer_manager.AcquireBufferAllocator(third_tracker);
	REQUIRE((&reused == &allocator || &reused == &other));
	buffer_manager.ReleaseBufferAllocator(reused);
	REQUIRE(buffer_manager.GetTrackerAllocatorCount() == 2);
}

TEST_CASE("Memory trackers: the peak is never below the current usage", "[api][memory_trackers]") {
	// below the per-CPU cache threshold, updates stay cached and have not reached the peak yet
	auto parent = MemoryTracker::Create();
	auto child = MemoryTracker::Create(parent);
	child->Update(20 * 1024);
	REQUIRE(child->GetMemoryUsage() == 20 * 1024);
	REQUIRE(child->GetPeakMemoryUsage() >= child->GetMemoryUsage());
	REQUIRE(parent->GetPeakMemoryUsage() >= parent->GetMemoryUsage());
	// a parent's peak covers its child's peak
	child->Update(4 * 1024 * 1024);
	child->Update(-4 * 1024 * 1024);
	REQUIRE(parent->GetPeakMemoryUsage() >= child->GetPeakMemoryUsage());
}

TEST_CASE("Memory trackers: every way to reach the allocator of a context charges its tracker",
          "[api][memory_trackers]") {
	DuckDB db(nullptr);
	Connection con(db);
	auto &context = con.context->GetContext();
	auto &buffer_manager = context.GetBufferManager();
	auto tracker = MemoryTracker::Create();
	ScopedMemoryTracker scoped(buffer_manager, *tracker);

	const idx_t mib = 1024 * 1024;
	// the accessors that take a ClientContext, a Context and the buffer manager of the context name the same allocator
	auto &from_client = BufferAllocator::Get(*con.context);
	auto &from_context = BufferAllocator::Get(context);
	REQUIRE(&from_client == &from_context);
	REQUIRE(&from_context == &buffer_manager.GetBufferAllocator());

	auto pointer = from_context.AllocateData(mib);
	REQUIRE(tracker->GetMemoryUsage() == mib);
	from_context.FreeData(pointer, mib);
	REQUIRE(tracker->GetMemoryUsage() == 0);

	// huge allocations are charged and released as well
	{
		auto huge = from_context.AllocateHuge(8 * mib);
		REQUIRE(tracker->GetMemoryUsage() == 8 * mib);
	}
	REQUIRE(tracker->GetMemoryUsage() == 0);
	REQUIRE(tracker->GetPeakMemoryUsage() == 8 * mib);

	// blocks are charged while they exist
	{
		auto handle = buffer_manager.Allocate(context, MemoryTag::EXTENSION, 256 * 1024);
		REQUIRE(tracker->GetMemoryUsage() >= 256 * 1024);
	}
	REQUIRE(tracker->GetMemoryUsage() == 0);
}

TEST_CASE("Memory trackers: clients are charged separately and an allocation that fails charges nothing",
          "[api][memory_trackers]") {
	DuckDB db(nullptr);
	Connection first(db);
	Connection second(db);
	auto &first_buffers = first.context->GetContext().GetBufferManager();
	auto &second_buffers = second.context->GetContext().GetBufferManager();
	auto first_tracker = MemoryTracker::Create();
	auto second_tracker = MemoryTracker::Create();
	ScopedMemoryTracker first_scoped(first_buffers, *first_tracker);
	ScopedMemoryTracker second_scoped(second_buffers, *second_tracker);

	const idx_t mib = 1024 * 1024;
	auto first_pointer = first_buffers.GetBufferAllocator().AllocateData(2 * mib);
	auto second_pointer = second_buffers.GetBufferAllocator().AllocateData(3 * mib);
	REQUIRE(first_tracker->GetMemoryUsage() == 2 * mib);
	REQUIRE(second_tracker->GetMemoryUsage() == 3 * mib);
	first_buffers.GetBufferAllocator().FreeData(first_pointer, 2 * mib);
	second_buffers.GetBufferAllocator().FreeData(second_pointer, 3 * mib);
	REQUIRE(first_tracker->GetMemoryUsage() == 0);
	REQUIRE(second_tracker->GetMemoryUsage() == 0);

	// an allocation above the memory limit throws before anything is charged
	REQUIRE_NO_FAIL(first.Query("SET memory_limit = '10MB'"));
	REQUIRE_THROWS(first_buffers.GetBufferAllocator().AllocateData(64 * mib));
	REQUIRE(first_tracker->GetMemoryUsage() == 0);
}

TEST_CASE("Memory trackers: no tracker stays installed once profiling ended", "[api][memory_trackers]") {
	DuckDB db(nullptr);
	Connection con(db);
	auto &buffer_manager = con.context->GetContext().GetBufferManager();
	REQUIRE(buffer_manager.GetMemoryTracker() == nullptr);

	REQUIRE_NO_FAIL(con.Query("SET enable_profiling = 'no_output'"));
	REQUIRE_NO_FAIL(con.Query("SELECT x FROM range(1000000) t(x) ORDER BY hash(x) OFFSET 999999"));
	REQUIRE(buffer_manager.GetMemoryTracker() == nullptr);
	REQUIRE(buffer_manager.GetMemoryTrackerRef() == nullptr);

	// with profiling off again, a query neither installs a tracker nor leaves one behind
	REQUIRE_NO_FAIL(con.Query("PRAGMA disable_profiling"));
	REQUIRE_NO_FAIL(con.Query("SELECT x FROM range(1000000) t(x) ORDER BY hash(x) OFFSET 999999"));
	REQUIRE(buffer_manager.GetMemoryTracker() == nullptr);
	REQUIRE(&buffer_manager.GetBufferAllocator() == &db.instance->GetBufferManager().GetBufferAllocator());
}

TEST_CASE("Memory trackers: a released allocator that still holds allocations is skipped, not lost",
          "[api][memory_trackers]") {
	DuckDB db(nullptr);
	auto &buffer_manager = dynamic_cast<StandardBufferManager &>(db.instance->GetBufferManager());
	const idx_t mib = 1024 * 1024;
	auto first_tracker = MemoryTracker::Create();
	auto &held = *buffer_manager.AcquireBufferAllocator(first_tracker);
	auto pointer = held.AllocateData(mib);
	buffer_manager.ReleaseBufferAllocator(held);

	// many bindings while `held` is not drained create allocators without scanning an unbounded list
	auto second_tracker = MemoryTracker::Create();
	auto &other = *buffer_manager.AcquireBufferAllocator(second_tracker);
	REQUIRE(&other != &held);
	buffer_manager.ReleaseBufferAllocator(other);
	// the drained allocator is found behind the one that is still held
	auto third_tracker = MemoryTracker::Create();
	auto &reused = *buffer_manager.AcquireBufferAllocator(third_tracker);
	REQUIRE(&reused == &other);
	REQUIRE(buffer_manager.GetTrackerAllocatorCount() == 2);

	// once the held allocation is freed, that allocator is reusable too
	held.FreeData(pointer, mib);
	REQUIRE(first_tracker->GetMemoryUsage() == 0);
	buffer_manager.ReleaseBufferAllocator(reused);
	auto fourth_tracker = MemoryTracker::Create();
	auto &again = *buffer_manager.AcquireBufferAllocator(fourth_tracker);
	REQUIRE((&again == &held || &again == &reused));
	REQUIRE(buffer_manager.GetTrackerAllocatorCount() == 2);
	buffer_manager.ReleaseBufferAllocator(again);
}

TEST_CASE("Memory trackers: profiling leaves a tracker that was installed through the API in place",
          "[api][memory_trackers]") {
	DuckDB db(nullptr);
	Connection con(db);
	auto &buffer_manager = con.context->GetContext().GetBufferManager();
	auto tracker = MemoryTracker::Create();
	ScopedMemoryTracker scoped(buffer_manager, *tracker);

	// a profiled query neither replaces the tracker nor removes it when it ends, and reports no memory of its own
	REQUIRE_NO_FAIL(con.Query("SET enable_profiling = 'no_output'"));
	REQUIRE_NO_FAIL(con.Query("SELECT x FROM range(1000000) t(x) ORDER BY hash(x) OFFSET 999999"));
	REQUIRE(buffer_manager.GetMemoryTracker().get() == tracker.get());
	auto metrics = con.context->GetLiveQueryMetrics();
	REQUIRE(metrics.count(MetricQueryMemoryUsage::Name) == 0);

	// neither does the start of the next query
	REQUIRE_NO_FAIL(con.Query("SELECT 42"));
	REQUIRE(buffer_manager.GetMemoryTracker().get() == tracker.get());
}

TEST_CASE("Memory trackers: a profiled query that tracks no memory metric installs no tracker",
          "[api][memory_trackers]") {
	DuckDB db(nullptr);
	Connection con(db);
	auto &buffer_manager = con.context->GetContext().GetBufferManager();
	const string query = "SELECT x FROM range(4000000) t(x) ORDER BY hash(x)";
	REQUIRE_NO_FAIL(con.Query("SET enable_profiling = 'no_output'"));

	// by default the memory metrics are tracked, so a profiled query has a tracker while it runs
	{
		auto streaming = OpenStream(con, query);
		REQUIRE(streaming->Fetch());
		REQUIRE(buffer_manager.GetMemoryTracker() != nullptr);
	}
	REQUIRE(buffer_manager.GetMemoryTracker() == nullptr);

	// when neither is tracked nothing reads the tracker, so none is installed
	REQUIRE_NO_FAIL(con.Query("SET tracked_metrics = ['query.total_time']"));
	{
		auto streaming = OpenStream(con, query);
		REQUIRE(streaming->Fetch());
		REQUIRE(buffer_manager.GetMemoryTracker() == nullptr);
		REQUIRE(con.context->GetLiveQueryMetrics().count(MetricQueryMemoryUsage::Name) == 0);
	}
}

TEST_CASE("Memory trackers: a tracker installed during a profiled query ends the profiler's memory metrics",
          "[api][memory_trackers]") {
	DuckDB db(nullptr);
	Connection con(db);
	auto &buffer_manager = con.context->GetContext().GetBufferManager();
	REQUIRE_NO_FAIL(con.Query("SET enable_profiling = 'no_output'"));
	auto streaming = OpenStream(con, "SELECT x FROM range(4000000) t(x) ORDER BY hash(x)");
	REQUIRE(streaming->Fetch());
	REQUIRE(con.context->GetLiveQueryMetrics().count(MetricQueryMemoryUsage::Name) == 1);

	// the profiler's tracker no longer follows the query once another one replaces it
	auto other = MemoryTracker::Create();
	ScopedMemoryTracker scoped(buffer_manager, *other);
	REQUIRE(con.context->GetLiveQueryMetrics().count(MetricQueryMemoryUsage::Name) == 0);

	// and after the query ended, the profiler's tracker is not reported as if it still followed it
	streaming.reset();
	REQUIRE(buffer_manager.GetMemoryTracker().get() == other.get());
	REQUIRE(con.context->GetLiveQueryMetrics().count(MetricQueryMemoryUsage::Name) == 0);
}

TEST_CASE("Memory trackers: the memory metrics stay readable after a materialized profiled query",
          "[api][memory_trackers]") {
	DuckDB db(nullptr);
	Connection con(db);
	auto &buffer_manager = con.context->GetContext().GetBufferManager();
	const string query = "SELECT x FROM range(1000000) t(x) ORDER BY hash(x) OFFSET 999999";
	REQUIRE_NO_FAIL(con.Query("SET enable_profiling = 'no_output'"));

	// a materialized query ends its profile twice: when the statement ends and when the call returns
	for (idx_t i = 0; i < 2; i++) {
		REQUIRE_NO_FAIL(con.Query(query));
		REQUIRE(buffer_manager.GetMemoryTracker() == nullptr);
		auto metrics = con.context->GetLiveQueryMetrics();
		REQUIRE(metrics.count(MetricQueryMemoryUsage::Name) == 1);
		REQUIRE(metrics.count(MetricQueryPeakMemory::Name) == 1);
		// sorting 1M rows holds at least their 8-byte payloads at its peak
		auto usage = metrics[MetricQueryMemoryUsage::Name].GetValue<idx_t>();
		auto peak = metrics[MetricQueryPeakMemory::Name].GetValue<idx_t>();
		REQUIRE(peak >= 8000000);
		REQUIRE(peak >= usage);
	}

	// a query without profiling reports none
	REQUIRE_NO_FAIL(con.Query("PRAGMA disable_profiling"));
	REQUIRE_NO_FAIL(con.Query(query));
	REQUIRE(buffer_manager.GetMemoryTracker() == nullptr);
	REQUIRE(con.context->GetLiveQueryMetrics().count(MetricQueryMemoryUsage::Name) == 0);
}

TEST_CASE("Memory trackers: a profiled statement that profiles no operator leaves no tracker",
          "[api][memory_trackers]") {
	DuckDB db(nullptr);
	Connection con(db);
	auto &buffer_manager = con.context->GetContext().GetBufferManager();
	REQUIRE_NO_FAIL(con.Query("SET enable_profiling = 'no_output'"));
	REQUIRE_NO_FAIL(con.Query("CREATE TABLE t(i INTEGER)"));
	REQUIRE(buffer_manager.GetMemoryTracker() == nullptr);
	REQUIRE(con.context->GetLiveQueryMetrics().count(MetricQueryMemoryUsage::Name) == 0);
}

TEST_CASE("Memory trackers: a tracker is only removed conditionally, and a query closed early leaves none behind",
          "[api][memory_trackers]") {
	DuckDB db(nullptr);
	Connection con(db);
	auto &buffer_manager = con.context->GetContext().GetBufferManager();
	const string query = "SELECT x FROM range(1000000) t(x) ORDER BY hash(x)";
	REQUIRE_NO_FAIL(con.Query("SET enable_profiling = 'no_output'"));

	// a streaming result that is closed before it is read to the end ends its query then
	auto first = OpenStream(con, query);
	REQUIRE(first->Fetch());
	REQUIRE(buffer_manager.GetMemoryTracker() != nullptr);
	first.reset();
	REQUIRE(buffer_manager.GetMemoryTracker() == nullptr);

	// the next query gets a tracker of its own
	auto second = OpenStream(con, query);
	REQUIRE(second->Fetch());
	auto installed = buffer_manager.GetMemoryTracker();
	REQUIRE(installed != nullptr);

	// a new query closes the open result of the previous one first, so an older query cannot end after a newer one
	// installed its tracker. A removal that names another tracker than the installed one still leaves it in place
	auto stale = MemoryTracker::Create();
	REQUIRE(!buffer_manager.ClearMemoryTrackerIf(stale.get()));
	REQUIRE(buffer_manager.GetMemoryTracker().get() == installed.get());
	REQUIRE(buffer_manager.ClearMemoryTrackerIf(installed.get()));
	REQUIRE(buffer_manager.GetMemoryTracker() == nullptr);
}

TEST_CASE("Memory trackers: a prepared statement and a multi-statement query report like any other query",
          "[api][memory_trackers]") {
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
		REQUIRE(buffer_manager.GetMemoryTracker() == nullptr);
		auto metrics = con.context->GetLiveQueryMetrics();
		REQUIRE(metrics.count(MetricQueryPeakMemory::Name) == 1);
		REQUIRE(metrics[MetricQueryPeakMemory::Name].GetValue<idx_t>() >= 8000000);
	}

	REQUIRE_NO_FAIL(con.Query("SELECT 42; " + query));
	REQUIRE(buffer_manager.GetMemoryTracker() == nullptr);
	auto metrics = con.context->GetLiveQueryMetrics();
	REQUIRE(metrics.count(MetricQueryPeakMemory::Name) == 1);
	// the value comes from the statement that sorts, not from the one before it
	REQUIRE(metrics[MetricQueryPeakMemory::Name].GetValue<idx_t>() >= 8000000);
}

static const char *JOIN_QUERY = "SELECT count(*) FROM range(300000) a JOIN range(300000) b ON a.range = b.range";

TEST_CASE("Memory trackers: the buffer manager of an operator charges the operator and its parents",
          "[api][memory_trackers]") {
	DuckDB db(nullptr);
	Connection con(db);
	auto &context = con.context->GetContext();
	auto &client_buffers = context.GetBufferManager();
	auto query = MemoryTracker::Create();
	auto unattributed = MemoryTracker::Create(query);
	auto op = MemoryTracker::Create(query);
	ScopedMemoryTracker scoped(client_buffers, *unattributed);
	auto operator_buffers = CreateOperatorBufferManager(context, op);

	const idx_t mib = 1024 * 1024;
	{
		// a block is charged to the operator and, through it, to the query: nothing stays with the client's tracker
		auto handle = operator_buffers->Allocate(MemoryTag::EXTENSION, 256 * 1024);
		REQUIRE(op->GetMemoryUsage() >= 256 * 1024);
		REQUIRE(unattributed->GetMemoryUsage() == 0);
		REQUIRE(query->GetMemoryUsage() == op->GetMemoryUsage());

		// so is the allocator of the operator
		auto before = op->GetMemoryUsage();
		auto pointer = operator_buffers->GetBufferAllocator().AllocateData(mib);
		REQUIRE(op->GetMemoryUsage() == before + mib);
		REQUIRE(unattributed->GetMemoryUsage() == 0);
		operator_buffers->GetBufferAllocator().FreeData(pointer, mib);
		REQUIRE(op->GetMemoryUsage() == before);

		// the client's own buffer manager still charges the tracker of the client
		auto client_handle = client_buffers.Allocate(context, MemoryTag::EXTENSION, 256 * 1024);
		REQUIRE(unattributed->GetMemoryUsage() >= 256 * 1024);
		REQUIRE(op->GetMemoryUsage() == before);
		REQUIRE(query->GetMemoryUsage() == op->GetMemoryUsage() + unattributed->GetMemoryUsage());
	}
	REQUIRE(op->GetMemoryUsage() == 0);
	REQUIRE(unattributed->GetMemoryUsage() == 0);
	REQUIRE(query->GetMemoryUsage() == 0);
	// the query held the block of the operator at its peak, and the move to the operator did not count it twice
	REQUIRE(query->GetPeakMemoryUsage() < 2 * mib);
}

TEST_CASE("Memory trackers: prepared statement re-executed many times", "[api][memory_trackers]") {
	DuckDB db(nullptr);
	Connection con(db);
	REQUIRE_NO_FAIL(con.Query("SET enable_profiling = 'no_output'"));
	auto prepared = con.Prepare(JOIN_QUERY);
	REQUIRE(!prepared->HasError());
	for (idx_t i = 0; i < 100; i++) {
		auto result = prepared->Execute();
		REQUIRE(CHECK_COLUMN(result, 0, {300000}));
	}
	// released allocators are reused, so the pool stays bounded
	auto &buffer_manager =
	    dynamic_cast<StandardBufferManager &>(DatabaseInstance::GetDatabase(*con.context).GetBufferManager());
	REQUIRE(buffer_manager.GetTrackerAllocatorCount() < 10);
}

TEST_CASE("Memory trackers: results outlive the prepared statement and later queries", "[api][memory_trackers]") {
	DuckDB db(nullptr);
	Connection con(db);
	REQUIRE_NO_FAIL(con.Query("SET enable_profiling = 'no_output'"));
	unique_ptr<QueryResult> held;
	{
		auto prepared = con.Prepare("SELECT a.range FROM range(300000) a JOIN range(300000) b ON a.range = b.range "
		                            "ORDER BY 1 LIMIT 5");
		duckdb::vector<Value> no_values;
		held = prepared->Execute(no_values);
		REQUIRE_NO_FAIL(con.Query(JOIN_QUERY));
		REQUIRE_NO_FAIL(con.Query("SELECT count(*) FROM range(1000000) GROUP BY range % 7"));
	}
	REQUIRE(CHECK_COLUMN(held, 0, {0, 1, 2, 3, 4}));
}

TEST_CASE("Memory trackers: streaming join abandoned mid-probe, then plan destroyed", "[api][memory_trackers]") {
	DuckDB db(nullptr);
	Connection con(db);
	REQUIRE_NO_FAIL(con.Query("SET enable_profiling = 'no_output'"));
	{
		auto streaming =
		    OpenStream(con, "SELECT a.range FROM range(1000000) a JOIN range(1000000) b ON a.range = b.range");
		REQUIRE(streaming->Fetch());
	}
	REQUIRE_NO_FAIL(con.Query(JOIN_QUERY));
}

TEST_CASE("Memory trackers: connection closed while a result is still held", "[api][memory_trackers]") {
	DuckDB db(nullptr);
	unique_ptr<QueryResult> held;
	{
		Connection con(db);
		REQUIRE_NO_FAIL(con.Query("SET enable_profiling = 'no_output'"));
		held = con.Query("SELECT a.range FROM range(300000) a JOIN range(300000) b ON a.range = b.range "
		                 "ORDER BY 1 LIMIT 3");
	}
	REQUIRE(CHECK_COLUMN(held, 0, {0, 1, 2}));
}

TEST_CASE("Memory trackers: profiling toggled between executions of one plan", "[api][memory_trackers]") {
	DuckDB db(nullptr);
	Connection con(db);
	auto prepared = con.Prepare(JOIN_QUERY);
	for (idx_t i = 0; i < 20; i++) {
		REQUIRE_NO_FAIL(con.Query(i % 2 == 0 ? "SET enable_profiling = 'no_output'" : "PRAGMA disable_profiling"));
		auto result = prepared->Execute();
		REQUIRE(CHECK_COLUMN(result, 0, {300000}));
	}
}
