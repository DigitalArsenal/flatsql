#ifndef FLATSQL_P4_HEAP_GAUGE_H
#define FLATSQL_P4_HEAP_GAUGE_H
// The engine's heap against its linear-memory ceiling (stack #1347).
//
// The wasm build counts every C++ allocation (capi_wasm.cpp operator new) and
// SQLite counts its own (p4sql heap.cpp). Under -fno-exceptions an allocation
// that fails aborts the instance, so a step whose memory grows with the store
// (a feed's DAG cache, a checkpoint's tail walk) checks heapShort as it goes
// and stops with FLATSQL_E_BUDGET, keeping nothing, while the heap can still
// serve everything else. A native build has no ceiling: heapShort is false.
//
// The ceiling is the maximum the module declares (FLATSQL_LINEAR_MEMORY_MAX,
// cmake/flatsql_p4_wasm.cmake): a host that grants less is not guarded.
#include <cstdint>

namespace flatsql { namespace p4 {
// What other threads may still allocate while a guarded step runs.
constexpr uint64_t kHeapReserve = 384ull << 20;
uint64_t heapInUse();    // C++ plus SQLite bytes; SQLite's alone natively
uint64_t heapCeiling();  // UINT64_MAX natively
// True when fewer than need + kHeapReserve bytes are left under the ceiling.
bool heapShort(uint64_t need = 0);
} }
#endif
