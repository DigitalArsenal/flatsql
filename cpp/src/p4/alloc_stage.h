#ifndef FLATSQL_P4_ALLOC_STAGE_H
#define FLATSQL_P4_ALLOC_STAGE_H
// What this thread is doing, for the report the wasm build prints when an
// allocation fails (capi_wasm.cpp operator new; stack #1347). The checkpoint
// worker names its feed.
#include <string>

namespace flatsql { namespace p4 {
struct AllocStage { const char* stage = nullptr; const std::string* feed = nullptr; };
extern thread_local AllocStage gAllocStage;
struct AllocStageScope {
    AllocStage saved;
    AllocStageScope(const char* stage, const std::string* feed) : saved(gAllocStage) { gAllocStage = {stage, feed ? feed : saved.feed}; }
    ~AllocStageScope() { gAllocStage = saved; }
};
} }
#endif
