#pragma once
#include <map>
namespace duckdb {
inline thread_local int g_pin_phase = 0;
inline thread_local long long g_tl_pinned = 0;
inline thread_local std::map<long long, int> g_tl_sizes;
struct PinPhase {
	int prev;
	explicit PinPhase(int p) : prev(g_pin_phase) {
		g_pin_phase = p;
	}
	~PinPhase() {
		g_pin_phase = prev;
	}
};
} // namespace duckdb
