// The engine's heap gauge (heap_gauge.h; stack #1347).
#include "heap_gauge.h"
#include "sql_bridge.h"

#if defined(__wasm__)
// The wasm entry (capi_wasm.cpp) counts every C++ allocation.
extern "C" uint64_t flatsql_cpp_heap_bytes(void);
#endif

namespace flatsql { namespace p4 {
uint64_t heapInUse() {
#if defined(__wasm__)
    return flatsql_cpp_heap_bytes() + p4sql_heap_used();
#else
    return p4sql_heap_used();  // a native build counts no C++ allocations
#endif
}

uint64_t heapCeiling() {
#ifdef FLATSQL_LINEAR_MEMORY_MAX
    return uint64_t(FLATSQL_LINEAR_MEMORY_MAX);
#else
    return UINT64_MAX;
#endif
}

bool heapShort(uint64_t need) {
    const uint64_t ceiling = heapCeiling();
    if (ceiling == UINT64_MAX) return false;
    const uint64_t used = heapInUse();
    return used >= ceiling || need + kHeapReserve > ceiling - used;
}
} }
