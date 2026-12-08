#include "duckdb/storage/buffer/buffer_handle.hpp"

#include "duckdb/storage/block_manager.hpp"
#include "duckdb/storage/buffer_manager.hpp"
#include "duckdb/storage/buffer/block_handle.hpp"

#include "duckdb/common/pin_phase.hpp"
#include <atomic>
#include <execinfo.h>
#include <map>
#include <mutex>
#include <string>
#include <cstdio>
#include <cstdlib>

namespace duckdb {
namespace pindbg {
static std::atomic<int64_t> cur[64], peak[64], cur_ph[16], peak_ph[16];
static std::mutex snap_mutex;
static int64_t snap[16];
static int64_t best_total = 0;
static std::atomic<int64_t> cur_total {0}, peak_total {0}, peak_thread {0}, cur_count {0}, peak_count {0};
static thread_local int64_t tl_cur = 0;
static void Max(std::atomic<int64_t> &a, int64_t v) {
	auto o = a.load();
	while (v > o && !a.compare_exchange_weak(o, v)) {
	}
}
static std::mutex hist_mutex;
static std::map<std::string, int> hist;
static int64_t Threshold() {
	static int64_t t = getenv("PINPEAK") ? atoll(getenv("PINPEAK")) * 1024 : 0;
	return t;
}
static void Sample() {
	void *bt[14];
	int n = backtrace(bt, 14);
	char **syms = backtrace_symbols(bt, n);
	std::string key;
	for (int i = 2; i < n; i++) {
		std::string f = syms[i];
		auto a = f.find('(');
		auto b = f.find('+', a);
		key += (a != std::string::npos && b != std::string::npos ? f.substr(a + 1, b - a - 1) : f) + "\n";
	}
	free(syms);
	std::lock_guard<std::mutex> g(hist_mutex);
	hist[key]++;
}
static void Add(int tag, int64_t sz, int ph) {
	Max(peak_ph[ph], cur_ph[ph].fetch_add(sz) + sz);
	Max(peak[tag], cur[tag].fetch_add(sz) + sz);
	auto now_total = cur_total.fetch_add(sz) + sz;
	Max(peak_total, now_total);
	if (now_total > best_total) {
		std::lock_guard<std::mutex> g(snap_mutex);
		if (now_total > best_total) {
			best_total = now_total;
			for (int i = 0; i < 16; i++) {
				snap[i] = cur_ph[i].load();
			}
		}
	}
	Max(peak_count, cur_count.fetch_add(1) + 1);
	tl_cur += sz;
	g_tl_pinned += sz;
	g_tl_sizes[sz]++;
	Max(peak_thread, tl_cur);
	if (Threshold() && cur_total >= Threshold()) {
		Sample();
	}
}
static void Sub(int tag, int64_t sz, int ph) {
	cur_ph[ph].fetch_sub(sz);
	cur[tag].fetch_sub(sz);
	cur_total.fetch_sub(sz);
	cur_count.fetch_sub(1);
	tl_cur -= sz;
	g_tl_pinned -= sz;
	if (--g_tl_sizes[sz] == 0) {
		g_tl_sizes.erase(sz);
	}
}
struct Printer {
	~Printer() {
		if (!getenv("PINDBG")) {
			return;
		}
		fprintf(stderr, "PIN peak_total=%lldKB peak_thread=%lldKB peak_count=%lld", (long long)(peak_total / 1024),
		        (long long)(peak_thread / 1024), (long long)peak_count.load());
		for (int i = 0; i < 64; i++) {
			if (peak[i] > 1024 * 256) {
				fprintf(stderr, " tag%d=%lldKB", i, (long long)(peak[i] / 1024));
			}
		}
		fprintf(stderr, "\n");
		fprintf(stderr, "PHASEPEAK");
		for (int i = 0; i < 16; i++) {
			if (peak_ph[i] > 0) {
				fprintf(stderr, " p%d=%lldKB", i, (long long)(peak_ph[i] / 1024));
			}
		}
		fprintf(stderr, "\nSNAP@peak(%lldKB)", (long long)(best_total / 1024));
		for (int i = 0; i < 16; i++) {
			if (snap[i] > 0) {
				fprintf(stderr, " p%d=%lldKB", i, (long long)(snap[i] / 1024));
			}
		}
		fprintf(stderr, "\n");
		for (auto &e : hist) {
			fprintf(stderr, "HIST %d\n%s--\n", e.second, e.first.c_str());
		}
	}
};
static Printer printer;
} // namespace pindbg

BufferHandle::BufferHandle() : handle(nullptr), node(nullptr) {
}

BufferHandle::BufferHandle(shared_ptr<BlockHandle> handle_p, optional_ptr<FileBuffer> node_p)
    : handle(std::move(handle_p)), node(node_p) {
	if (handle && node) {
		pin_phase = g_pin_phase;
		pindbg::Add((int)handle->GetMemory().GetMemoryTag(), (int64_t)node->AllocSize(), pin_phase);
	}
}

BufferHandle::BufferHandle(BufferHandle &&other) noexcept : node(nullptr) {
	std::swap(node, other.node);
	std::swap(handle, other.handle);
	std::swap(pin_phase, other.pin_phase);
}

BufferHandle &BufferHandle::operator=(BufferHandle &&other) noexcept {
	std::swap(node, other.node);
	std::swap(handle, other.handle);
	std::swap(pin_phase, other.pin_phase);
	return *this;
}

BufferHandle::~BufferHandle() {
	Destroy();
}

bool BufferHandle::IsValid() const {
	return node != nullptr;
}

void BufferHandle::Destroy() {
	if (!handle || !IsValid()) {
		return;
	}
	pindbg::Sub((int)handle->GetMemory().GetMemoryTag(), (int64_t)node->AllocSize(), pin_phase);
	handle->GetMemory().GetBufferManager().Unpin(handle);
	handle.reset();
	node = nullptr;
}

FileBuffer &BufferHandle::GetFileBuffer() {
	D_ASSERT(node);
	return *node;
}

const FileBuffer &BufferHandle::GetFileBuffer() const {
	D_ASSERT(node);
	return *node;
}

} // namespace duckdb
