#include "checkpoint.h"
#include "alloc_stage.h"
#include "heap_gauge.h"
#include "dag.h"
#include "sds_frames.h"
#include <algorithm>
#include <map>
#include <mutex>
#include <string_view>
#include <tuple>
#include <unordered_map>
#include <cstdio>
#include <cerrno>

namespace flatsql { namespace p4 {
bool checkpointHasRowOrders(const CheckpointState& ck,uint8_t kind) {
    return std::any_of(ck.segments.begin(),ck.segments.end(),[&](const CheckpointSegment& d){return d.kind==kind;});
}
namespace {
using DictKey=std::pair<uint8_t,uint32_t>;
struct SegmentData {
    std::map<DictKey,FmbEntry> dictionary;
    std::map<uint32_t,CheckpointLatest> latest;
    std::map<InstId,InstCount> instances;
    std::map<InstId,uint32_t> instanceUrls; // INSTANCE_URL_IDS, parallel to instances (0 = none)
    std::map<uint32_t,FmbEntry> tokens;
    std::set<uint64_t> tombstones;
    std::vector<FsgPairV> pairs; // ROWS_BY_SEQ / ROWS_BY_OBJECT_EPOCH, sorted by (KEY_HI, KEY_LO, RID)
    uint64_t size(uint8_t k) const { switch(k) { case 0:return dictionary.size(); case 1:return latest.size(); case 2:return instances.size(); case 3:return tokens.size(); case 4:return tombstones.size(); default:return pairs.size(); } }
};
std::string text(sqlite3_stmt* q,int i) {
    auto* p=reinterpret_cast<const char*>(sqlite3_column_text(q,i));
    return p?std::string(p,size_t(sqlite3_column_bytes(q,i))):std::string();
}
int32_t frame(Stream* stream,uint64_t at,std::vector<uint64_t>* storage,uint32_t* length) {
    if(at>uint64_t(INT64_MAX)) return FLATSQL_E_CORRUPT;
    std::string prefix; int32_t rc=streamReadRange(stream,int64_t(at),4,&prefix);
    if(rc!=FLATSQL_OK || prefix.size()!=4) return FLATSQL_E_CORRUPT;
    const uint32_t n=ld32(reinterpret_cast<const uint8_t*>(prefix.data()));
    if(n<8 || n>(128u<<20)) return FLATSQL_E_CORRUPT;
    std::string data; rc=streamRead(stream,int64_t(at),n,&data);
    if(rc!=FLATSQL_OK || data.size()!=n) return FLATSQL_E_CORRUPT;
    storage->resize((n+7)/8); std::memcpy(storage->data(),data.data(),n); *length=n; return FLATSQL_OK;
}
// Recovery may end at a complete FSG whose following FCK was torn. Coverage
// still names the last folded FMB end, never the segment's end.
int32_t appliedEnd(Stream* stream,uint64_t previous,uint64_t* end) {
    uint64_t at=previous;
    while(at!=UINT64_MAX) {
        std::vector<uint64_t> storage; uint32_t n=0;
        const int32_t rc=frame(stream,at,&storage,&n); if(rc!=FLATSQL_OK) return rc;
        const auto* p=reinterpret_cast<const uint8_t*>(storage.data()); flatbuffers::Verifier v(p,n,frameVerifierOptions(n));
        if(flatbuffers::BufferHasIdentifier(p,"$FMB")) { if(!VerifyFMBBuffer(v)) return FLATSQL_E_CORRUPT; *end=at+4+n; return FLATSQL_OK; }
        if(flatbuffers::BufferHasIdentifier(p,"$FCK")) { if(!VerifyFCKBuffer(v)) return FLATSQL_E_CORRUPT; *end=GetFCK(p)->APPLIED_THROUGH(); return FLATSQL_OK; }
        if(!VerifyFSGBuffer(v)) return FLATSQL_E_CORRUPT;
        const uint64_t next=GetFSG(p)->PREVIOUS(); if(next>=at) return FLATSQL_E_CORRUPT; at=next;
    }
    *end=0; return FLATSQL_OK;
}
int32_t append(Stream* stream,const uint8_t* data,size_t size,int64_t* end,const char* kind) {
    std::vector<uint8_t> bytes(size+4); st32(bytes.data(),uint32_t(size));
    std::memcpy(bytes.data()+4,data,size);
#ifndef __wasm__
    if(const char* pause=std::getenv("FLATSQL_STATE_PAUSE_MS")) {
        const size_t half=bytes.size()/2; int32_t rc=streamWrite(stream,*end,bytes.data(),half);
        if(rc!=FLATSQL_OK) return rc;
        if(std::getenv("FLATSQL_STATE_DEBUG")) { std::fprintf(stderr,"state-write-begin %s offset=%lld bytes=%zu\n",kind,(long long)*end,bytes.size()); std::fflush(stderr); }
        ps::sleepNs(uint64_t(std::max(0,std::atoi(pause)))*1000000ull);
        rc=streamWrite(stream,*end+int64_t(half),bytes.data()+half,bytes.size()-half);
        if(rc!=FLATSQL_OK) return rc;
    } else
#endif
    { const int32_t rc=streamWrite(stream,*end,bytes.data(),bytes.size()); if(rc!=FLATSQL_OK) return rc; }
    *end+=int64_t(bytes.size());
#ifndef __wasm__
    if(std::getenv("FLATSQL_STATE_DEBUG")) { std::fprintf(stderr,"state-write-end %s\n",kind); std::fflush(stderr); }
#endif
    return FLATSQL_OK;
}
FmbEntry entry(const ::FMBEntry* d) {
    FmbEntry out; out.kind=uint8_t(d->KIND()); out.id=d->ID();
    if(d->TEXT()) for(const auto* s:*d->TEXT()) out.text.push_back(s->str());
    return out;
}
flatbuffers::Offset<::FMBEntry> entry(flatbuffers::FlatBufferBuilder& b,const FmbEntry& d) {
    std::vector<flatbuffers::Offset<flatbuffers::String>> v;
    for(const auto& s:d.text) v.push_back(b.CreateString(s));
    return CreateFMBEntry(b,fmbDictKind(d.kind),d.id,b.CreateVector(v));
}
FmbEntry tokenEntry(uint32_t id,const TokCount& k,const std::string& token) {
    return {0,id,{token,std::to_string(k.n),std::to_string(k.bytes),std::to_string(k.mints),std::to_string(k.maxts),std::to_string(k.maxseq)}};
}
bool number(const std::string& s,int64_t* out) {
    if(s.empty()) return false; char* end=nullptr; errno=0; long long value=std::strtoll(s.c_str(),&end,10);
    if(errno || !end || *end) return false; *out=int64_t(value); return true;
}
bool instanceEqual(const InstCount& a,const InstCount& b) {
    return a.n==b.n && a.bytes==b.bytes && a.minw==b.minw && a.maxw==b.maxw && a.minseq==b.minseq && a.maxseq==b.maxseq &&
      a.first==b.first && a.updated==b.updated && a.maxat==b.maxat && a.maxts==b.maxts && a.url==b.url;
}
bool tokenEqual(const TokCount& a,const TokCount& b) {
    return a.n==b.n && a.bytes==b.bytes && a.mints==b.mints && a.maxts==b.maxts && a.maxseq==b.maxseq;
}
// The batches that instances hold. A dictionary segment also lists batches that
// went with their last instance; a reader or a merge given the held ones leaves
// the others out.
std::set<uint32_t> heldBatches(const std::map<InstId,InstCount>& instances) {
    std::set<uint32_t> held;
    for(const auto& x:instances) if(x.second.n) held.insert(held.end(),x.first.first);
    return held;
}
int32_t readSegment(Feed* f,Stream* stream,const CheckpointSegment& desc,SegmentData* out,const std::set<uint32_t>* batches=nullptr,uint32_t* batchTop=nullptr) {
    std::vector<uint64_t> storage; uint32_t n=0;
    int32_t rc=frame(stream,desc.offset,&storage,&n); if(rc!=FLATSQL_OK || n!=desc.length) return FLATSQL_E_CORRUPT;
    const auto* p=reinterpret_cast<const uint8_t*>(storage.data());
    std::array<uint8_t,32> digest{}; ps::sha256(p,n,digest.data()); if(digest!=desc.digest) return FLATSQL_E_CORRUPT;
    flatbuffers::Verifier v(p,n,frameVerifierOptions(n)); if(!VerifyFSGBuffer(v)) return FLATSQL_E_CORRUPT;
    const auto* s=GetFSG(p);
    if(s->SELF_OFFSET()!=desc.offset || s->FEED_ID()!=f->fid || s->KIND()!=desc.kind || s->LEVEL()!=desc.level ||
       s->COVERS_THROUGH()!=desc.coversThrough || s->MIN_SEQ()!=desc.minSeq || s->MAX_SEQ()!=desc.maxSeq || desc.kind>kFsgMaxKind) return FLATSQL_E_CORRUPT;
    size_t left=0;
    if(s->ENTRIES()) for(const auto* e:*s->ENTRIES()) {
        if(!e->ID()) return FLATSQL_E_CORRUPT;
        if(batchTop && e->KIND()==fmbDictKind_BATCH) *batchTop=std::max(*batchTop,e->ID());
        if(batches && e->KIND()==fmbDictKind_BATCH && !batches->count(e->ID())) { left++; continue; }
        auto d=entry(e); out->dictionary[{d.kind,d.id}]=std::move(d);
    }
    if(s->LATEST()) for(const auto* e:*s->LATEST()) {
        if(!e->OBJECT_KEY_ID() || e->RESERVED()) return FLATSQL_E_CORRUPT;
        out->latest[e->OBJECT_KEY_ID()]={e->OBJECT_KEY_ID(),e->EPOCH(),e->RID(),e->ROW_REF()};
    }
    const auto* urls=s->INSTANCE_URL_IDS();
    if(urls && (!s->INSTANCES() || urls->size()!=s->INSTANCES()->size())) return FLATSQL_E_CORRUPT;
    if(s->INSTANCES()) for(flatbuffers::uoffset_t i=0;i<s->INSTANCES()->size();i++) { const auto* e=s->INSTANCES()->Get(i);
        out->instanceUrls[{e->BATCH_ID(),e->CONTENT_KEY_ID()}]=urls?urls->Get(i):0;
        InstCount x; x.n=int64_t(e->RECORDS()); x.bytes=int64_t(e->BYTES()); x.minw=e->MIN_W(); x.maxw=e->MAX_W();
        x.minseq=int64_t(e->MIN_SEQ()); x.maxseq=int64_t(e->MAX_SEQ()); x.first=e->FIRST(); x.updated=e->UPDATED(); x.maxat=e->MAX_AT(); x.maxts=e->MAX_TS();
        out->instances[{e->BATCH_ID(),e->CONTENT_KEY_ID()}]=std::move(x);
    }
    if(s->TOKENS()) for(const auto* e:*s->TOKENS()) { auto d=entry(e); if(!d.id || d.text.size()!=6) return FLATSQL_E_CORRUPT; out->tokens[d.id]=std::move(d); }
    if(s->PAIRS()) for(const auto* e:*s->PAIRS()) {
        if(desc.kind==4) out->tombstones.insert(e->KEY_HI()); else out->pairs.push_back({e->KEY_HI(),e->KEY_LO(),e->RID(),e->ROW_REF()});
    }
    return out->size(desc.kind)+left==desc.entries?FLATSQL_OK:FLATSQL_E_CORRUPT;
}
void merge(SegmentData* dst,const SegmentData& src) {
    for(const auto& x:src.dictionary) dst->dictionary[x.first]=x.second;
    for(const auto& x:src.latest) dst->latest[x.first]=x.second;
    for(const auto& x:src.instances) dst->instances[x.first]=x.second;
    for(const auto& x:src.instanceUrls) dst->instanceUrls[x.first]=x.second;
    for(const auto& x:src.tokens) dst->tokens[x.first]=x.second;
    dst->tombstones.insert(src.tombstones.begin(),src.tombstones.end());
    dst->pairs.insert(dst->pairs.end(),src.pairs.begin(),src.pairs.end());
}
// Encodes one segment at the provisional offset *cursor. Defaults are forced
// so SELF_OFFSET, PREVIOUS and every REPLACES entry exist to be patched.
void encodeSegment(Feed* f,uint8_t kind,uint8_t level,const SegmentData& data,const std::vector<uint64_t>& replaces,
    uint64_t applied,const Counters& counters,uint64_t* cursor,CheckpointPlan* plan,CheckpointSegment* desc) {
    flatbuffers::FlatBufferBuilder b; b.ForceDefaults(true);
    std::vector<flatbuffers::Offset<::FMBEntry>> entries,tokens;
    std::vector<::FSGLatest> latest; std::vector<::FSGInstance> instances; std::vector<::FSGPair> pairs; std::vector<uint32_t> urls;
    for(const auto& x:data.dictionary) entries.push_back(entry(b,x.second));
    for(const auto& x:data.tokens) tokens.push_back(entry(b,x.second));
    for(const auto& x:data.latest) { const auto& l=x.second; latest.emplace_back(l.objectKey,0,l.epoch,l.rid,l.rowRef); }
    for(const auto& item:data.instances) { const auto& x=item.second;
        instances.emplace_back(item.first.first,item.first.second,uint64_t(x.n),uint64_t(x.bytes),x.minw,x.maxw,uint64_t(x.minseq),uint64_t(x.maxseq),x.first,x.updated,x.maxat,x.maxts);
        auto u=data.instanceUrls.find(item.first); urls.push_back(u==data.instanceUrls.end()?0:u->second); }
    for(auto rid:data.tombstones) pairs.emplace_back(rid,0,rid,0);
    for(const auto& x:data.pairs) pairs.emplace_back(x.hi,x.lo,x.rid,x.ref);
    auto ev=b.CreateVector(entries),tv=b.CreateVector(tokens); auto lv=b.CreateVectorOfStructs(latest);
    auto iv=b.CreateVectorOfStructs(instances); auto uv=b.CreateVector(urls); auto pv=b.CreateVectorOfStructs(pairs); auto rv=b.CreateVector(replaces);
    desc->offset=*cursor; desc->kind=kind; desc->level=level; desc->coversThrough=applied; desc->entries=data.size(kind);
    desc->minSeq=counters.minseq==INT64_MAX?0:uint64_t(counters.minseq); desc->maxSeq=uint64_t(counters.maxseq);
    if(kind>=kFsgSeq) {
        // A row-order segment's MIN_SEQ / MAX_SEQ are its own rows' seqs.
        uint64_t lo=UINT64_MAX,hi=0; for(const auto& x:data.pairs) { lo=std::min(lo,x.rid>>16); hi=std::max(hi,x.rid>>16); }
        desc->minSeq=lo==UINT64_MAX?0:lo; desc->maxSeq=hi;
    }
    FSGBuilder root(b); root.add_SELF_OFFSET(desc->offset); root.add_PREVIOUS(0); root.add_FEED_ID(f->fid);
    root.add_KIND(fckSegmentKind(kind)); root.add_LEVEL(level); root.add_MIN_SEQ(desc->minSeq); root.add_MAX_SEQ(desc->maxSeq);
    root.add_COVERS_THROUGH(applied); root.add_REPLACES(rv);
    if(kind==0) root.add_ENTRIES(ev); else if(kind==1) root.add_LATEST(lv); else if(kind==2) { root.add_INSTANCES(iv); root.add_INSTANCE_URL_IDS(uv); } else if(kind==3) root.add_TOKENS(tv); else root.add_PAIRS(pv);
    auto x=root.Finish(); FinishFSGBuffer(b,x); desc->length=uint32_t(b.GetSize());
    std::vector<uint64_t> frame((b.GetSize()+7)/8); std::memcpy(frame.data(),b.GetBufferPointer(),b.GetSize());
    plan->frames.push_back(std::move(frame)); plan->lengths.push_back(desc->length); *cursor+=4+uint64_t(desc->length);
}
// Whether only $FSG frames lie in [from,to): size prefixes only.
bool onlySegments(Stream* stream,uint64_t from,uint64_t to) {
    while(from<to) {
        if(to-from<12) return false;
        std::string prefix; if(streamReadRange(stream,int64_t(from),12,&prefix)!=FLATSQL_OK || prefix.size()!=12) return false;
        const uint32_t n=ld32(reinterpret_cast<const uint8_t*>(prefix.data()));
        if(n<8 || uint64_t(n)>to-from-4 || std::memcmp(prefix.data()+8,"$FSG",4)) return false;
        from+=4+uint64_t(n);
    }
    return from==to;
}
// Metadata-only backward chain; unchanged latest entries retain their ROW_REF.
// The walk grows with the tail (a fold after a checkpoint without row orders
// walks the whole stream): it checks the heap gauge at every frame and stops
// with FLATSQL_E_BUDGET, keeping nothing, when the heap runs short.
struct TailChanges { std::map<uint64_t,uint64_t> rows; std::set<uint64_t> removed,removedSeqs; };
int32_t changes(Stream* stream,uint64_t previous,uint64_t after,TailChanges* changes,CheckpointState* state,bool allRefs) {
    std::map<uint64_t,uint32_t> wanted;
    for(const auto& item:state->latest) if(!item.second.rowRef) wanted[item.second.rid]=item.first;
    uint64_t at=previous;
    while(at!=UINT64_MAX) {
        std::vector<uint64_t> storage; uint32_t n=0; int32_t rc=frame(stream,at,&storage,&n); if(rc!=FLATSQL_OK) return rc;
        const auto* p=reinterpret_cast<const uint8_t*>(storage.data()); flatbuffers::Verifier v(p,n,frameVerifierOptions(n)); uint64_t prev;
        const bool tail=at+4+n>after;
        if(flatbuffers::BufferHasIdentifier(p,"$FMB")) {
            if(!VerifyFMBBuffer(v)) return FLATSQL_E_CORRUPT; const auto* m=GetFMB(p); prev=m->PREVIOUS();
            if(tail && m->REMOVALS()) for(const auto* r:*m->REMOVALS()) {
                if(r->ROW_J()==UINT32_MAX) changes->removedSeqs.insert(r->SEQ()); else changes->removed.insert((r->SEQ()<<16)|r->ROW_J());
            }
            if(m->ROWS()) for(size_t i=0;i<m->ROWS()->size();i++) {
                const auto* r=m->ROWS()->Get(flatbuffers::uoffset_t(i)); const uint64_t rid=(r->SEQ()<<16)|r->ROW_J();
                auto wi=wanted.find(rid); if(wi!=wanted.end()) { state->latest[wi->second].rowRef=(at<<16)|uint64_t(i); wanted.erase(wi); }
                if(tail && allRefs) changes->rows.emplace(rid,(at<<16)|uint64_t(i));
                if(changes->removedSeqs.count(r->SEQ())) changes->removed.insert(rid);
            }
        } else if(flatbuffers::BufferHasIdentifier(p,"$FSG")) { if(!VerifyFSGBuffer(v)) return FLATSQL_E_CORRUPT; prev=GetFSG(p)->PREVIOUS(); }
        else if(flatbuffers::BufferHasIdentifier(p,"$FCK")) { if(!VerifyFCKBuffer(v)) return FLATSQL_E_CORRUPT; prev=GetFCK(p)->PREVIOUS(); }
        else return FLATSQL_E_CORRUPT;
        if(heapShort()) { *changes=TailChanges(); return FLATSQL_E_BUDGET; }
        if(at==0 || (!tail && wanted.empty() && changes->removedSeqs.empty())) break;
        if(prev>=at) return FLATSQL_E_CORRUPT; at=prev;
    }
    state->tombstones.insert(changes->removed.begin(),changes->removed.end());
    return wanted.empty()?FLATSQL_OK:FLATSQL_E_CORRUPT;
}
int32_t latestSnapshot(Feed* f,Conn* c,Stream* stream,uint64_t previous,const CheckpointState& old,CheckpointState* state) {
    const bool hasObject=f->type->spec()->hasObject;
    if(!old.appliedThrough) {
        if(hasObject) {
            // Each object's latest row is the one ORDER BY kk,e DESC,cid,rid puts first: the newest epoch, then the
            // lowest CID (a NULL first, as SQLite orders it), then the lowest rid. One walk of the rows in table order
            // keeps each object's winner so far: SQLite's sorter would keep every row of the feed in the heap
            // (SQLITE_TEMP_STORE=3), and a compaction of tens of millions of rows failed there (stack #3020).
            auto* q=c->sql("SELECT kk,e,rid,cid FROM r WHERE kk IS NOT NULL AND e IS NOT NULL"); if(!q) return FLATSQL_E_IO; int rc;
            std::unordered_map<uint32_t,std::pair<bool,std::string>> cids;  // the winner's CID: held, and its bytes
            while((rc=sqlite3_step(q))==SQLITE_ROW) {
                const uint32_t key=uint32_t(sqlite3_column_int64(q,0)); const int64_t epoch=sqlite3_column_int64(q,1);
                const uint64_t rid=uint64_t(sqlite3_column_int64(q,2));
                const bool held=sqlite3_column_type(q,3)!=SQLITE_NULL;
                const auto* bytes=static_cast<const char*>(sqlite3_column_blob(q,3)); const size_t n=size_t(sqlite3_column_bytes(q,3));
                auto it=state->latest.find(key);
                bool better=it==state->latest.end() || epoch>it->second.epoch;
                if(!better && epoch==it->second.epoch) {
                    const auto& w=cids[key];
                    const int order=held!=w.first?(held?1:-1):std::string_view(bytes?bytes:"",n).compare(w.second);
                    better=order<0 || (order==0 && rid<it->second.rid);
                }
                if(!better) continue;
                state->latest[key]={key,epoch,rid,0};
                cids[key]={held,std::string(bytes?bytes:"",n)};
            }
            sqlite3_reset(q); if(rc!=SQLITE_DONE) return statusOfSqlite(rc);
        }
        TailChanges tail; return changes(stream,previous,0,&tail,state,false);
    }
    state->latest=old.latest; TailChanges tail;
    int32_t rc=changes(stream,previous,old.appliedThrough,&tail,state,hasObject); if(rc!=FLATSQL_OK || !hasObject) return rc;
    std::set<uint32_t> refresh;
    for(const auto& item:state->latest) if(tail.removed.count(item.second.rid) || tail.removedSeqs.count(item.second.rid>>16)) refresh.insert(item.first);
    // Only a removed winner needs a new object seek. Ordinary checkpoints read
    // precisely the tail's rows by their integer primary keys.
    auto* best=c->sql("SELECT e,rid FROM r WHERE kk=?1 AND e IS NOT NULL ORDER BY e DESC,cid,rid LIMIT 1");
    if(!best) return FLATSQL_E_IO;
    for(uint32_t key:refresh) { sqlite3_bind_int64(best,1,key); const int sr=sqlite3_step(best);
        if(sr==SQLITE_ROW) state->latest[key]={key,sqlite3_column_int64(best,0),uint64_t(sqlite3_column_int64(best,1)),0};
        else if(sr==SQLITE_DONE) state->latest.erase(key); else { sqlite3_reset(best); return statusOfSqlite(sr); } sqlite3_reset(best);
    }
    auto* q=c->sql("SELECT kk,e,rid,cid FROM r WHERE rid=?1 AND kk IS NOT NULL AND e IS NOT NULL");
    auto* cid=c->sql("SELECT cid FROM r WHERE rid=?1"); if(!q || !cid) return FLATSQL_E_IO;
    for(const auto& item:tail.rows) {
        sqlite3_bind_int64(q,1,sqlite3_int64(item.first)); const int sr=sqlite3_step(q);
        if(sr==SQLITE_ROW) {
            const uint32_t key=uint32_t(sqlite3_column_int64(q,0)); const int64_t epoch=sqlite3_column_int64(q,1); auto oldWinner=state->latest.find(key);
            bool better=oldWinner==state->latest.end() || epoch>oldWinner->second.epoch;
            if(!better && oldWinner!=state->latest.end() && epoch==oldWinner->second.epoch) {
                sqlite3_bind_int64(cid,1,sqlite3_int64(oldWinner->second.rid)); const int cr=sqlite3_step(cid);
                if(cr!=SQLITE_ROW) better=true;
                else if(sqlite3_column_bytes(q,3)==32 && sqlite3_column_bytes(cid,0)==32) { const int order=std::memcmp(sqlite3_column_blob(q,3),sqlite3_column_blob(cid,0),32); better=order<0 || (order==0 && item.first<oldWinner->second.rid); }
                sqlite3_reset(cid);
            }
            if(better) state->latest[key]={key,epoch,item.first,item.second};
        } else if(sr!=SQLITE_DONE) { sqlite3_reset(q); return statusOfSqlite(sr); }
        sqlite3_reset(q);
    }
    if(!refresh.empty()) { TailChanges refs; return changes(stream,previous,old.appliedThrough,&refs,state,false); }
    return FLATSQL_OK;
}
int32_t snapshot(Feed* f,Conn* c,Stream* stream,uint64_t previous,const CheckpointState& old,const Counters& counters,CheckpointState* state) {
    state->counters=counters;
    { std::lock_guard<std::mutex> g(f->type->mu);
        state->typeSeqHigh=uint64_t(f->type->nextSeq-1);
        for(size_t i=0;i<f->type->toks.size();i++) { const auto& t=f->type->toks[i]; state->dictionary[{0,uint32_t(i+1)}]={0,uint32_t(i+1),{t.token,t.peer}}; }
    }
    const char* dict[]={"SELECT id,producer,peer FROM node ORDER BY id","SELECT id,batch,ppeer,pkey FROM batch WHERE " P4_BATCH_LIVE " OR id=(SELECT max(id) FROM batch) ORDER BY id","SELECT id,ckey FROM ckey ORDER BY id","SELECT id,url FROM url ORDER BY id","SELECT id,k FROM okey ORDER BY id"};
    // Placeholders stay out, but for the highest id: an engine of 3.12.22 or
    // older gives out the id after the highest it read here.
    for(uint8_t kind=1;kind<=5;kind++) {
        auto* q=c->sql(dict[kind-1]); if(!q) return FLATSQL_E_IO; int rc;
        while((rc=sqlite3_step(q))==SQLITE_ROW) {
            FmbEntry d; d.kind=kind; d.id=uint32_t(sqlite3_column_int64(q,0));
            for(int i=1;i<sqlite3_column_count(q);i++) d.text.push_back(text(q,i));
            if(kind==5) { KVal k; k.from(q,1); d.text={std::string(k.type==1?"i":"s")+k.text()}; }
            state->dictionary[{kind,d.id}]=std::move(d);
        }
        sqlite3_reset(q); if(rc!=SQLITE_DONE) return statusOfSqlite(rc);
    }
    // Names come from this snapshot's own dictionary: the feed's shared
    // dictionary cache belongs to its writer.
    std::vector<std::pair<InstId,InstCount>> rows; int sql=readInstRows(c,&rows); if(sql!=SQLITE_OK) return statusOfSqlite(sql);
    for(auto& row:rows) {
        auto b=state->dictionary.find({2,row.first.first}); if(b==state->dictionary.end() || b->second.text.size()!=3) return FLATSQL_E_CORRUPT;
        row.second.batch=b->second.text[0]; row.second.ppeer=b->second.text[1]; row.second.pkey=b->second.text[2];
        auto k=state->dictionary.find({3,row.first.second}); if(k!=state->dictionary.end() && k->second.text.size()==1) row.second.ckey=k->second.text[0];
        state->instances[row.first]=std::move(row.second);
    }
    sql=readTokc(f->type,c,&state->tokens); if(sql!=SQLITE_OK) return statusOfSqlite(sql);
    return latestSnapshot(f,c,stream,previous,old,state);
}
// The row orders of the rows the metadata added since old's APPLIED_THROUGH
// (all rows for a fresh generation) that c's snapshot still holds: their
// keys from the index rows, their ROW_REFs from the $FMB chain.
int32_t rowOrders(Feed* f,Conn* c,Stream* stream,uint64_t previous,const CheckpointState& old,std::vector<FsgPairV>* bySeq,std::vector<FsgPairV>* byObject) {
    CheckpointState scratch; TailChanges tail;
    // A checkpoint without row orders for its rows (written before they
    // existed) is folded whole: the new segments cover every live row.
    const bool whole=old.counters.rows>0 && !checkpointHasRowOrders(old,kFsgSeq);
    int32_t rc;
    { AllocStageScope st("checkpoint row-order tail walk",nullptr); rc=changes(stream,previous,whole?0:old.appliedThrough,&tail,&scratch,true); }
    if(rc!=FLATSQL_OK) return rc;
    if(tail.rows.empty()) return FLATSQL_OK;
    const bool hasObject=f->type->spec()->hasObject;
    // The pairs, then their encoded segments (held until install).
    if(heapShort(uint64_t(tail.rows.size())*sizeof(FsgPairV)*(hasObject?2:1)*2)) return FLATSQL_E_BUDGET;
    AllocStageScope pairs("checkpoint row-order pairs",nullptr);
    bySeq->reserve(tail.rows.size());
    if(hasObject) byObject->reserve(tail.rows.size());
    auto add=[&](uint64_t rid,uint64_t ref,sqlite3_stmt* q,int k) {
        bySeq->push_back({rid,0,rid,ref});
        if(!hasObject) return;
        const uint64_t hi=sqlite3_column_type(q,k)==SQLITE_NULL?0:uint64_t(sqlite3_column_int64(q,k));
        const uint64_t lo=sqlite3_column_type(q,k+1)==SQLITE_NULL?0:uint64_t(sqlite3_column_int64(q,k+1))^(uint64_t(1)<<63);
        byObject->push_back({hi,lo,rid,ref});
    };
    int sr=SQLITE_DONE;
    if(tail.rows.size()>8192) {  // most of the file: one walk
        auto* q=c->sql("SELECT rid,kk,e FROM r"); if(!q) return FLATSQL_E_IO;
        while((sr=sqlite3_step(q))==SQLITE_ROW) { auto it=tail.rows.find(uint64_t(sqlite3_column_int64(q,0))); if(it!=tail.rows.end()) add(it->first,it->second,q,1); }
        sqlite3_reset(q);
    } else {
        auto* q=c->sql("SELECT kk,e FROM r WHERE rid=?1"); if(!q) return FLATSQL_E_IO;
        for(const auto& x:tail.rows) {
            sqlite3_bind_int64(q,1,sqlite3_int64(x.first)); sr=sqlite3_step(q);
            if(sr==SQLITE_ROW) add(x.first,x.second,q,0);
            sqlite3_reset(q); if(sr!=SQLITE_ROW && sr!=SQLITE_DONE) break;
        }
        if(sr==SQLITE_ROW) sr=SQLITE_DONE;
    }
    if(sr!=SQLITE_DONE) return statusOfSqlite(sr);
    std::sort(bySeq->begin(),bySeq->end()); std::sort(byObject->begin(),byObject->end());
    return FLATSQL_OK;
}
// Drops the pairs whose rows c's snapshot no longer holds: a tombstoned
// rid whose row is gone (a tombstoned rid that a later row reuses stays).
int32_t dropDead(Conn* c,const std::set<uint64_t>& tombstones,std::vector<FsgPairV>* pairs) {
    if(tombstones.empty()) return FLATSQL_OK;
    sqlite3_stmt* q=nullptr; size_t w=0;
    for(const auto& x:*pairs) {
        bool keep=true;
        if(tombstones.count(x.rid)) {
            if(!q && !(q=c->sql("SELECT 1 FROM r WHERE rid=?1"))) return FLATSQL_E_IO;
            sqlite3_bind_int64(q,1,sqlite3_int64(x.rid)); const int r=sqlite3_step(q); sqlite3_reset(q);
            if(r!=SQLITE_ROW && r!=SQLITE_DONE) return statusOfSqlite(r);
            keep=r==SQLITE_ROW;
        }
        if(keep) (*pairs)[w++]=x;
    }
    pairs->resize(w); return FLATSQL_OK;
}
// This plan's own segments by offset, merged from memory.
using MadeSegments=std::map<uint64_t,SegmentData>;
// Merges the four inputs into one segment a level up (FORMAT.md section 6),
// the later input winning. filter, when set, edits the merged data first;
// batches, when set, are the ones a dictionary keeps.
int32_t mergeFour(Feed* f,Stream* stream,const CheckpointSegment* inputs,const Counters& counters,uint64_t* cursor,
                  MadeSegments* made,CheckpointPlan* plan,CheckpointSegment* desc,const std::function<int32_t(SegmentData*)>& filter={},
                  const std::set<uint32_t>* batches=nullptr) {
    AllocStageScope st("checkpoint segment merge",nullptr);
    SegmentData combined; std::vector<uint64_t> replaces;
    for(size_t i=0;i<4;i++) {
        const auto& d=inputs[i]; auto own=made->find(d.offset);
        if(own!=made->end()) { merge(&combined,own->second); made->erase(own); }
        else { SegmentData part; const int32_t rc=readSegment(f,stream,d,&part,batches); if(rc!=FLATSQL_OK) return rc; merge(&combined,part); }
        replaces.push_back(d.offset);
    }
    if(filter) { const int32_t rc=filter(&combined); if(rc!=FLATSQL_OK) return rc; }
    encodeSegment(f,inputs[0].kind,uint8_t(inputs[0].level+1),combined,replaces,plan->state.appliedThrough,counters,cursor,plan,desc);
    (*made)[desc->offset]=std::move(combined);
    return FLATSQL_OK;
}
// The row-order merges of one checkpoint and kind. Inputs are four segments
// of one level next to each other in seq order among ALL live segments of
// the kind, whose output stays within 1/8 of the live rows (at least 4,096):
// the first such run in seq order merges, then the next. A segment too large
// to merge stays where it is, and no merge reaches across it, so seq ranges
// stay as narrow as their rows and retention still drops whole segments.
// One checkpoint makes at most kRowOrderMerges merges of kRowOrderMergeEntries
// pairs (its first merge always runs); later checkpoints drain the rest.
constexpr int kRowOrderMerges=256;
constexpr uint64_t kRowOrderMergeEntries=262144;
int32_t mergeRowOrders(Feed* f,Conn* c,Stream* stream,uint8_t kind,const Counters& counters,uint64_t* cursor,MadeSegments* made,CheckpointPlan* plan) {
    CheckpointState& out=plan->state;
    const uint64_t mergeCap=std::min<uint64_t>(2097152,std::max<uint64_t>(4096,uint64_t(std::max<int64_t>(counters.rows,0))/8));
    // Offsets do not give seq order: a merged or rewritten segment is
    // appended behind segments that hold later rows.
    std::vector<CheckpointSegment> order; for(const auto& d:out.segments) if(d.kind==kind) order.push_back(d);
    std::sort(order.begin(),order.end(),[](const CheckpointSegment& a,const CheckpointSegment& b){return std::tie(a.minSeq,a.maxSeq,a.offset)<std::tie(b.minSeq,b.maxSeq,b.offset);});
    int merges=0; uint64_t entries=0;
    for(size_t at=0;at+4<=order.size();) {
        uint64_t n=0; bool run=order[at].level<63;
        for(size_t i=at;i<at+4;i++) { n+=order[i].entries; run=run && order[i].level==order[at].level; }
        if(!run || n>mergeCap) { at++; continue; }
        if(merges==kRowOrderMerges || (merges && entries+n>kRowOrderMergeEntries)) break;
        merges++; entries+=n;
        // One sorted run without the pairs of removed rows (readers check
        // each candidate's row for the rest).
        CheckpointSegment desc;
        const int32_t rc=mergeFour(f,stream,&order[at],counters,cursor,made,plan,&desc,[&](SegmentData* data) {
            const int32_t st=dropDead(c,out.tombstones,&data->pairs); if(st!=FLATSQL_OK) return st;
            std::sort(data->pairs.begin(),data->pairs.end()); return int32_t(FLATSQL_OK);
        });
        if(rc!=FLATSQL_OK) return rc;
        for(size_t i=at;i<at+4;i++) out.deadPairs.erase(order[i].offset);
        order[at]=desc; order.erase(order.begin()+at+1,order.begin()+at+4);
        at-=std::min<size_t>(at,3); // runs that end in the new segment
    }
    if(!merges) return FLATSQL_OK;
    out.segments.erase(std::remove_if(out.segments.begin(),out.segments.end(),[&](const CheckpointSegment& d){return d.kind==kind;}),out.segments.end());
    out.segments.insert(out.segments.end(),order.begin(),order.end());
    return FLATSQL_OK;
}
} // namespace

namespace {
std::string verifiedKey(Stream* s,uint64_t offset,uint32_t length,const std::array<uint8_t,32>& digest) {
    return s->path+"/"+std::to_string(s->gen)+"/"+std::to_string(offset)+"/"+std::to_string(length)+"/"+
        std::string(reinterpret_cast<const char*>(digest.data()),digest.size());
}
std::mutex gVerifiedMu;
FsgVerifyStats gVerifyStats;

// The fence keys and PAIRS place of an FSG row-order buffer p (n bytes) at
// stream offset at; sorted is checked when check is set.
std::shared_ptr<FsgVerified> pairsLayout(const uint8_t* p,uint64_t at,bool check) {
    const auto* s=GetFSG(p); if(!s->PAIRS()) return nullptr;
    static_assert(sizeof(::FSGPair)==sizeof(FsgPairV),"FSGPair");
    auto ver=std::make_shared<FsgVerified>();
    ver->n=s->PAIRS()->size();
    ver->base=at+4+uint64_t(reinterpret_cast<const uint8_t*>(s->PAIRS()->Data())-p);
    ver->fences.reserve((ver->n+FsgRun::kPage-1)/FsgRun::kPage);
    FsgPairV prev{};
    for(uint64_t i=0;i<ver->n;i+=check?1:FsgRun::kPage) {
        const auto* e=s->PAIRS()->Get(flatbuffers::uoffset_t(i));
        const FsgPairV x{e->KEY_HI(),e->KEY_LO(),e->RID(),e->ROW_REF()};
        if(check && i && x<prev) return nullptr;
        if(i%FsgRun::kPage==0) ver->fences.push_back(x);
        prev=x;
    }
    return ver;
}
void remember(Feed* f,const std::string& key,std::shared_ptr<const FsgVerified> ver) {
    f->type->e->rowCache->load<FsgVerified>(key,sizeof(FsgVerified)+ver->fences.capacity()*sizeof(FsgPairV),[&] { return ver; });
}
} // namespace

FsgVerifyStats fsgVerifyStats() { std::lock_guard<std::mutex> g(gVerifiedMu); return gVerifyStats; }

bool checkpointPairsVerified(Feed* f,Stream* stream,const CheckpointSegment& desc) {
    return bool(f->type->e->rowCache->find<FsgVerified>(verifiedKey(stream,desc.offset,desc.length,desc.digest)));
}

int32_t checkpointVerifyPairs(Feed* f,Stream* stream,const CheckpointSegment& desc,std::shared_ptr<const FsgVerified>* out,bool* fresh) {
    if(fresh) *fresh=false;
    if(desc.kind<kFsgSeq || desc.kind>kFsgMaxKind) return FLATSQL_E_ARG;
    const auto key=verifiedKey(stream,desc.offset,desc.length,desc.digest);
    if(auto failed=f->type->e->rowCache->find<int32_t>(key+"/failed")) return *failed;
    if(auto value=f->type->e->rowCache->find<FsgVerified>(key)) {
        std::lock_guard<std::mutex> g(gVerifiedMu); gVerifyStats.reused++; *out=std::move(value); return FLATSQL_OK;
    }
    int32_t status=FLATSQL_E_CACHE_BUDGET;
    *out=f->type->e->rowCache->load<FsgVerified>(key,sizeof(FsgVerified)+size_t((desc.entries+FsgRun::kPage-1)/FsgRun::kPage)*sizeof(FsgPairV),[&]() -> std::shared_ptr<const FsgVerified> {
    status=FLATSQL_E_CORRUPT;
    // Verify the table header with a temporarily empty PAIRS vector, then
    // hash and check the actual vector in bounded chunks. The generated
    // verifier still validates every other field in the header.
    const uint64_t t0=ps::monoNs();
    constexpr size_t chunk=64u<<10;
    std::string prefix;
    int32_t rc=streamReadRange(stream,int64_t(desc.offset),4,&prefix);
    if(rc!=FLATSQL_OK) { status=rc; return {}; }
    if(prefix.size()!=4 || ld32(reinterpret_cast<const uint8_t*>(prefix.data()))!=desc.length) return {};
    const uint32_t n=desc.length;
    std::string header;
    rc=streamReadRange(stream,int64_t(desc.offset+4),std::min<size_t>(n,chunk),&header);
    if(rc!=FLATSQL_OK) { status=rc; return {}; }
    const size_t size=header.size();
    if(size<8) return {};
    auto* p=reinterpret_cast<uint8_t*>(&header[0]);
    const uint64_t table=ld32(p);
    if(table>size-4) return {};
    const int64_t vt=int64_t(table)-int32_t(ld32(p+table));
    if(vt<0 || uint64_t(vt)>size-4) return {};
    const uint16_t vn=ld16(p+vt),tn=ld16(p+vt+2);
    if(vn<=FSG::VT_PAIRS+1 || vn>size-uint64_t(vt) || tn<4 || tn>size-table) return {};
    const uint16_t slot=ld16(p+vt+FSG::VT_PAIRS);
    if(slot<4 || slot>tn-4) return {};
    const uint64_t vec=table+slot+ld32(p+table+slot);
    if(vec>size-4) return {};
    const uint64_t entries=ld32(p+vec),base=vec+4;
    if(entries!=desc.entries || base>n || entries>(n-base)/sizeof(FsgPairV)) return {};
    st32(p+vec,0);
    flatbuffers::Verifier v(p,size,frameVerifierOptions(size)); if(!VerifyFSGBuffer(v)) return {};
    const auto* s=GetFSG(p);
    if(s->SELF_OFFSET()!=desc.offset || s->FEED_ID()!=f->fid || s->KIND()!=desc.kind || s->LEVEL()!=desc.level ||
       s->COVERS_THROUGH()!=desc.coversThrough || s->MIN_SEQ()!=desc.minSeq || s->MAX_SEQ()!=desc.maxSeq) return {};
    st32(p+vec,uint32_t(entries));
    auto ver=std::make_shared<FsgVerified>(); ver->n=entries; ver->base=desc.offset+4+base;
    ver->fences.reserve(size_t((entries+FsgRun::kPage-1)/FsgRun::kPage));
    ps::Sha256 hash; hash.update(p,size_t(base));
    FsgPairV previous{};
    for(uint64_t first=0;first<entries;) {
        const size_t count=size_t(std::min<uint64_t>(entries-first,chunk/sizeof(FsgPairV)));
        std::string bytes;
        rc=streamReadRange(stream,int64_t(ver->base+first*sizeof(FsgPairV)),count*sizeof(FsgPairV),&bytes);
        if(rc!=FLATSQL_OK) { status=rc; return {}; }
        if(bytes.size()!=count*sizeof(FsgPairV)) return {};
        hash.update(bytes.data(),bytes.size());
        const auto* q=reinterpret_cast<const uint8_t*>(bytes.data());
        for(size_t i=0;i<count;i++,q+=sizeof(FsgPairV)) {
            const FsgPairV pair{ld64(q),ld64(q+8),ld64(q+16),ld64(q+24)};
            if(first+i && pair<previous) return {};
            if((first+i)%FsgRun::kPage==0) ver->fences.push_back(pair);
            previous=pair;
        }
        first+=count;
    }
    for(uint64_t at=base+entries*sizeof(FsgPairV);at<n;) {
        const size_t count=size_t(std::min<uint64_t>(n-at,chunk));
        std::string bytes; rc=streamReadRange(stream,int64_t(desc.offset+4+at),count,&bytes);
        if(rc!=FLATSQL_OK) { status=rc; return {}; }
        if(bytes.size()!=count) return {};
        hash.update(bytes.data(),bytes.size()); at+=count;
    }
    std::array<uint8_t,32> digest{}; hash.finish(digest.data()); if(digest!=desc.digest) return {};
    { std::lock_guard<std::mutex> g(gVerifiedMu); gVerifyStats.hashed++; gVerifyStats.hashedBytes+=n; gVerifyStats.hashNs+=ps::monoNs()-t0; }
    if(fresh) *fresh=true;
    return ver;
    },(128u<<10)+1024,&status);
    if(!*out && status==FLATSQL_E_CORRUPT) {
        f->type->e->rowCache->load<int32_t>(key+"/failed",sizeof(int32_t),[] { return std::make_shared<const int32_t>(FLATSQL_E_CORRUPT); });
    }
    return *out?FLATSQL_OK:status;
}

int32_t checkpointReadPairs(Feed* f,const std::shared_ptr<Stream>& stream,const CheckpointSegment& desc,FsgRun* out) {
    const auto key=verifiedKey(stream.get(),desc.offset,desc.length,desc.digest);
    auto ver=f->type->e->rowCache->find<FsgVerified>(key);
    if(!ver) return FLATSQL_E_BUSY;
    // The PAIRS vector stays on disk, read a page at a time; the fence keys
    // are in memory.
    out->stream=stream; out->base=ver->base; out->n=size_t(ver->n); out->verified=ver;
    out->cache=f->type->e->rowCache; out->cacheKey=verifiedKey(stream.get(),desc.offset,desc.length,desc.digest);
    return FLATSQL_OK;
}

int32_t checkpointReadAt(Feed* f,Stream* stream,uint64_t offset,CheckpointState* state,std::string* err) {
    std::vector<uint64_t> storage; uint32_t n=0; int32_t rc=frame(stream,offset,&storage,&n);
    auto fail=[&]() { if(err) *err="invalid checkpoint or segment in "+stream->path+" at "+std::to_string(offset); return FLATSQL_E_CORRUPT; };
    if(rc!=FLATSQL_OK) return fail(); const auto* p=reinterpret_cast<const uint8_t*>(storage.data()); flatbuffers::Verifier v(p,n,frameVerifierOptions(n));
    if(!VerifyFCKBuffer(v)) return fail(); const auto* ck=GetFCK(p);
    if(ck->SELF_OFFSET()!=offset || ck->FEED_ID()!=f->fid || ck->GENERATION()!=stream->gen || !ck->COUNTERS() || ck->APPLIED_THROUGH()>offset) return fail();
    CheckpointState out; out.offset=offset; out.end=offset+4+n; out.appliedThrough=ck->APPLIED_THROUGH(); out.typeSeqHigh=ck->TYPE_SEQ_HIGH(); out.checkpointBytes=n+4;
    const auto* k=ck->COUNTERS(); out.counters.rows=int64_t(k->ROWS()); out.counters.recs=int64_t(k->RECORDS()); out.counters.bytes=int64_t(k->BYTES()); out.counters.nnull=int64_t(k->RECORDS_NO_EPOCH());
    out.counters.copies=int64_t(k->COPIES()); out.counters.cbytes=int64_t(k->COPY_BYTES()); out.counters.fbytes=int64_t(k->LIVE_FRAME_BYTES());
    out.counters.maxseq=int64_t(k->MAX_SEQ());
    if(k->ROWS()) { out.counters.minseq=int64_t(k->MIN_SEQ()); out.counters.mints=k->MIN_TS(); out.counters.maxts=k->MAX_TS();
        out.counters.rbytes=int64_t(ck->RECORD_BYTES()); out.counters.minw=ck->MIN_W(); out.counters.maxw=ck->MAX_W(); }
    // RECORDS_NO_EPOCH counts only under an epoch rule; without one no record
    // has an epoch. (A generation check reads with no type: bounds unused.)
    if((!f->type || f->type->spec()->hasEpochRule) && k->RECORDS()>k->RECORDS_NO_EPOCH()) { out.counters.mine=k->MIN_EPOCH(); out.counters.maxe=k->MAX_EPOCH(); }
    const size_t count=ck->SEGMENTS()?ck->SEGMENTS()->size():0;
    if((ck->SEGMENT_DIGESTS()?ck->SEGMENT_DIGESTS()->size():0)!=count*32) return fail();
    std::set<uint64_t> offsets;
    for(size_t i=0;i<count;i++) { const auto* s=ck->SEGMENTS()->Get(flatbuffers::uoffset_t(i)); CheckpointSegment d;
        d.offset=s->OFFSET(); d.length=s->LENGTH(); d.kind=uint8_t(s->KIND()); d.level=s->LEVEL(); d.minSeq=s->MIN_SEQ(); d.maxSeq=s->MAX_SEQ(); d.coversThrough=s->COVERS_THROUGH(); d.entries=s->ENTRIES();
        if(s->RESERVED() || d.kind>kFsgMaxKind || d.offset>=offset || d.length>offset-d.offset-4 || d.coversThrough>out.appliedThrough || !offsets.insert(d.offset).second) return fail();
        std::memcpy(d.digest.data(),ck->SEGMENT_DIGESTS()->data()+i*32,32); out.segmentBytes+=d.length+4; out.segments.push_back(d);
    }
    std::sort(out.segments.begin(),out.segments.end(),[](const CheckpointSegment& a,const CheckpointSegment& b){return a.offset<b.offset;});
    SegmentData data;
    // Row orders are read (and digest-checked) when a reader first needs them (fsg.cpp).
    // The instances first: they say which batches of the dictionary to keep.
    std::set<uint32_t> held;
    for(const bool dictionary:{false,true}) {
        for(const auto& d:out.segments) {
            if(d.kind>=kFsgSeq || (d.kind==0)!=dictionary) continue;
            SegmentData part; if(readSegment(f,stream,d,&part,&held,&out.batchTop)!=FLATSQL_OK) return fail(); merge(&data,part);
        }
        if(!dictionary) held=heldBatches(data.instances);
    }
    out.dictionary=std::move(data.dictionary); out.latest=std::move(data.latest); out.instances=std::move(data.instances); out.tombstones=std::move(data.tombstones);
    for(auto it=out.latest.begin();it!=out.latest.end();) { if(!it->second.rid) it=out.latest.erase(it); else ++it; }
    for(auto it=out.instances.begin();it!=out.instances.end();) {
        if(!it->second.n) { it=out.instances.erase(it); continue; }
        auto b=out.dictionary.find({2,it->first.first}); if(b!=out.dictionary.end() && b->second.text.size()==3) { it->second.batch=b->second.text[0]; it->second.ppeer=b->second.text[1]; it->second.pkey=b->second.text[2]; }
        auto c=out.dictionary.find({3,it->first.second}); if(c!=out.dictionary.end() && c->second.text.size()==1) it->second.ckey=c->second.text[0];
        auto u=data.instanceUrls.find(it->first); const uint32_t urlId=u==data.instanceUrls.end()?0:u->second;
        if(urlId) { auto d=out.dictionary.find({4,urlId}); if(d==out.dictionary.end() || d->second.text.size()!=1) return fail(); it->second.url=d->second.text[0]; }
        ++it;
    }
    for(const auto& item:data.tokens) { const auto& t=item.second.text; TokCount x;
        if(t.size()!=6 || !number(t[1],&x.n) || !number(t[2],&x.bytes) || !number(t[3],&x.mints) || !number(t[4],&x.maxts) || !number(t[5],&x.maxseq)) return fail(); if(x.n) out.tokens[item.first]=x;
    }
    out.current=onlySegments(stream,out.appliedThrough,offset);
    out.feedRoot=feedDagCheckpointCid(p,n);
    if(ck->COMMITS_ROOT_CID()) out.commitsRoot.assign(reinterpret_cast<const char*>(ck->COMMITS_ROOT_CID()->data()),ck->COMMITS_ROOT_CID()->size());
    *state=std::move(out); return FLATSQL_OK;
}

int32_t checkpointPrepare(Feed* f,Conn* c,Stream* stream,uint64_t previous,uint64_t mark,const Counters& counters,const CheckpointState& old,
                          bool fresh,const std::string& commitsRoot,CheckpointPlan* plan,std::string* err,bool includeRowOrders) {
    plan->at=mark; plan->previous=previous; plan->frames.clear(); plan->lengths.clear();
    CheckpointState& out=plan->state; out=CheckpointState();
    out.tombstones=old.tombstones;
    int32_t rc=appliedEnd(stream,previous,&out.appliedThrough); if(rc!=FLATSQL_OK) return rc;
    { AllocStageScope st("checkpoint snapshot",nullptr); rc=snapshot(f,c,stream,previous,old,counters,&out); }
    if(rc!=FLATSQL_OK) { if(err) *err="checkpoint snapshot "+f->path; return rc; }
    out.segments=old.segments; out.checkpointBytes=old.checkpointBytes; out.commitsRoot=commitsRoot;
    SegmentData deltas[kFsgMaxKind+1];
    for(const auto& x:out.dictionary) { auto it=old.dictionary.find(x.first); if(it==old.dictionary.end() || it->second.text!=x.second.text) deltas[0].dictionary[x.first]=x.second; }
    for(const auto& x:out.latest) { auto it=old.latest.find(x.first); if(it==old.latest.end() || !(it->second==x.second)) deltas[1].latest[x.first]=x.second; }
    for(const auto& x:old.latest) if(!out.latest.count(x.first)) deltas[1].latest[x.first]={x.first,INT64_MIN,0,0};
    for(const auto& x:out.instances) { auto it=old.instances.find(x.first); if(it==old.instances.end() || !instanceEqual(it->second,x.second)) deltas[2].instances[x.first]=x.second; }
    for(const auto& x:old.instances) if(!out.instances.count(x.first)) deltas[2].instances[x.first]=InstCount{};
    if(!deltas[2].instances.empty()) {
        std::map<std::string,uint32_t> urlIds;
        for(const auto& x:out.dictionary) if(x.first.first==4 && x.second.text.size()==1) urlIds.emplace(x.second.text[0],x.first.second);
        for(const auto& x:deltas[2].instances) {
            uint32_t id=0;
            if(!x.second.url.empty()) { auto u=urlIds.find(x.second.url); if(u==urlIds.end()) { if(err) *err="checkpoint instance url outside the url dictionary "+f->path; return FLATSQL_E_CORRUPT; } id=u->second; }
            deltas[2].instanceUrls[x.first]=id;
        }
    }
    for(const auto& x:out.tokens) { auto it=old.tokens.find(x.first); if(it==old.tokens.end() || !tokenEqual(it->second,x.second)) deltas[3].tokens[x.first]=tokenEntry(x.first,x.second,out.dictionary.at({0,x.first}).text[0]); }
    for(const auto& x:old.tokens) if(!out.tokens.count(x.first)) deltas[3].tokens[x.first]=tokenEntry(x.first,TokCount{},out.dictionary.at({0,x.first}).text[0]);
    for(auto rid:out.tombstones) if(!old.tombstones.count(rid)) deltas[4].tombstones.insert(rid);
    if(includeRowOrders) {
        rc=rowOrders(f,c,stream,previous,old,&deltas[kFsgSeq].pairs,&deltas[kFsgObjectEpoch].pairs);
        if(rc!=FLATSQL_OK) { if(err) *err="checkpoint row orders "+f->path; return rc; }
    }
    // This plan's own segments (offsets >= mark) are merged from memory.
    uint64_t cursor=mark; MadeSegments made;
    // Retention: each removal counts against the row-order segments whose
    // seq range holds it. A segment a quarter dead is rewritten without its
    // dead pairs (one input, same level), or dropped when none stay; so
    // retention by arrival drops whole segments.
    for(const auto& d:out.segments) if(d.kind>=kFsgSeq) { auto it=old.deadPairs.find(d.offset); if(it!=old.deadPairs.end()) out.deadPairs[d.offset]=it->second; }
    for(uint64_t rid:deltas[4].tombstones) for(const auto& d:out.segments)
        if(d.kind>=kFsgSeq && (rid>>16)>=d.minSeq && (rid>>16)<=d.maxSeq) out.deadPairs[d.offset]++;
    for(uint8_t kind=kFsgSeq;kind<=kFsgMaxKind;kind++) {
        std::vector<CheckpointSegment> garbage;
        for(const auto& d:out.segments) if(d.kind==kind) { auto it=out.deadPairs.find(d.offset); if(it!=out.deadPairs.end() && it->second*4>=d.entries) garbage.push_back(d); }
        for(const auto& d:garbage) {
            SegmentData part; rc=readSegment(f,stream,d,&part); if(rc!=FLATSQL_OK) return rc;
            rc=dropDead(c,out.tombstones,&part.pairs); if(rc!=FLATSQL_OK) return rc;
            out.deadPairs.erase(d.offset);
            out.segments.erase(std::remove_if(out.segments.begin(),out.segments.end(),[&](const CheckpointSegment& x){return x.offset==d.offset;}),out.segments.end());
            if(part.pairs.empty()) continue;
            CheckpointSegment desc; encodeSegment(f,kind,d.level,part,{d.offset},out.appliedThrough,counters,&cursor,plan,&desc);
            made[desc.offset]=std::move(part); out.segments.push_back(desc);
        }
    }
    // A merge keeps the held batches and the file's highest id (the snapshot's
    // highest entry, a placeholder or not): an engine of 3.12.22 or older gives
    // out the id after the highest a checkpoint names.
    std::set<uint32_t> held=heldBatches(out.instances);
    for(auto it=out.dictionary.rbegin();it!=out.dictionary.rend();++it) if(it->first.first==2) { held.insert(it->first.second); out.batchTop=it->first.second; break; }
    for(uint8_t kind=0;kind<=kFsgMaxKind;kind++) if(deltas[kind].size(kind)) {
        // Recovery accepts frames up to 128 MiB. A fresh whole-feed row
        // order can exceed that bound; write independently sorted runs.
        // Do not also retain their decoded copies in the merge cache.
        if(kind>=kFsgSeq && (fresh || deltas[kind].pairs.size()>2097152)) {
            const auto& pairs=deltas[kind].pairs;
            for(size_t at=0;at<pairs.size();at+=65536) {
                SegmentData part;
                const size_t end=std::min(pairs.size(),at+65536);
                part.pairs.assign(pairs.begin()+at,pairs.begin()+end);
                CheckpointSegment desc;
                encodeSegment(f,kind,0,part,{},out.appliedThrough,counters,&cursor,plan,&desc);
                out.segments.push_back(desc);
            }
            std::vector<FsgPairV>().swap(deltas[kind].pairs);
            continue;
        }
        CheckpointSegment desc; encodeSegment(f,kind,0,deltas[kind],{},out.appliedThrough,counters,&cursor,plan,&desc);
        made[desc.offset]=std::move(deltas[kind]); out.segments.push_back(desc);
        if(kind>=kFsgSeq) {
            rc=mergeRowOrders(f,c,stream,kind,counters,&cursor,&made,plan); if(rc!=FLATSQL_OK) return rc;
            continue;
        }
        for(uint8_t level=0;level<63;level++) {
            std::vector<CheckpointSegment> inputs; for(const auto& d:out.segments) if(d.kind==kind && d.level==level) inputs.push_back(d);
            if(inputs.size()<4) break;
            std::sort(inputs.begin(),inputs.end(),[](const CheckpointSegment& a,const CheckpointSegment& b){return a.offset<b.offset;}); inputs.resize(4);
            // LATEST deltas already include zero-rid deletion markers. Applying
            // the tombstone union again would erase a later reuse of ROW_J.
            rc=mergeFour(f,stream,inputs.data(),counters,&cursor,&made,plan,&desc,{},kind==0?&held:nullptr); if(rc!=FLATSQL_OK) return rc;
            out.segments.erase(std::remove_if(out.segments.begin(),out.segments.end(),[&](const CheckpointSegment& d){return std::any_of(inputs.begin(),inputs.end(),[&](const CheckpointSegment& x){return x.offset==d.offset;});}),out.segments.end()); out.segments.push_back(desc);
        }
    }
    std::sort(out.segments.begin(),out.segments.end(),[](const CheckpointSegment& a,const CheckpointSegment& b){return a.offset<b.offset;});
    plan->previousRoot=old.feedRoot;
    if(plan->previousRoot.empty() && fresh) { std::lock_guard<std::mutex> lock(f->type->mu); if(f->checkpoint) plan->previousRoot=f->checkpoint->feedRoot; }
    if(plan->previousRoot.empty()) {
        std::vector<uint64_t> genesis; uint32_t genesisSize=0;
        rc=frame(stream,0,&genesis,&genesisSize); if(rc!=FLATSQL_OK) return rc;
        plan->previousRoot=feedDagCheckpointCid(genesis.data(),genesisSize);
    }
    return FLATSQL_OK;
}

int32_t checkpointInstall(Feed* f,Stream* stream,CheckpointPlan& plan,int64_t* end,uint64_t* previous,CheckpointState* state) {
    if(*end<0 || uint64_t(*end)<plan.at || plan.frames.size()!=plan.lengths.size()) return FLATSQL_E_INTERNAL;
    const uint64_t shift=uint64_t(*end)-plan.at;
    auto place=[&](uint64_t offset) { return offset>=plan.at?offset+shift:offset; };
    CheckpointState out=std::move(plan.state); const Counters& counters=out.counters;
    out.current=*previous==plan.previous;
    std::map<uint64_t,std::array<uint8_t,32>> digests;
    for(size_t i=0;i<plan.frames.size();i++) {
        auto* p=reinterpret_cast<uint8_t*>(plan.frames[i].data()); const uint32_t n=plan.lengths[i]; const uint64_t at=uint64_t(*end);
        auto* table=const_cast<flatbuffers::Table*>(reinterpret_cast<const flatbuffers::Table*>(GetFSG(p)));
        if(!table->SetField<uint64_t>(FSG::VT_SELF_OFFSET,at,0) || !table->SetField<uint64_t>(FSG::VT_PREVIOUS,*previous,0)) return FLATSQL_E_INTERNAL;
        if(auto* replaces=const_cast<flatbuffers::Vector<uint64_t>*>(GetFSG(p)->REPLACES()))
            for(flatbuffers::uoffset_t j=0;j<replaces->size();j++) replaces->Mutate(j,place(replaces->Get(j)));
        ps::sha256(p,n,digests[at].data());
        const int32_t rc=append(stream,p,n,end,"FSG"); if(rc!=FLATSQL_OK) return rc; *previous=at;
        // A row-order segment this process wrote is checked: its digest is
        // the hash of these bytes.
        if(GetFSG(p)->KIND()>=kFsgSeq) if(auto ver=pairsLayout(p,at,false))
            remember(f,verifiedKey(stream,at,n,digests[at]),std::move(ver));
    }
    for(auto& s:out.segments) if(s.offset>=plan.at) {
        s.offset=place(s.offset); auto d=digests.find(s.offset); if(d==digests.end()) return FLATSQL_E_INTERNAL; s.digest=d->second;
    }
    flatbuffers::FlatBufferBuilder b; auto type=b.CreateString(f->type->name),provider=b.CreateString(f->provider),source=b.CreateString(f->source);
    int64_t minAt=INT64_MAX,maxAt=0; for(const auto& x:out.instances) { minAt=std::min(minAt,x.second.first); maxAt=std::max(maxAt,x.second.maxat); }
    FCKCounters k(uint64_t(counters.rows),uint64_t(counters.recs),uint64_t(counters.bytes),uint64_t(counters.nnull),uint64_t(counters.copies),uint64_t(counters.cbytes),uint64_t(counters.fbytes),counters.minseq==INT64_MAX?0:uint64_t(counters.minseq),uint64_t(counters.maxseq),counters.mine==INT64_MAX?0:counters.mine,counters.maxe==INT64_MIN?0:counters.maxe,counters.mints==INT64_MAX?0:counters.mints,counters.maxts,minAt==INT64_MAX?0:minAt,maxAt);
    std::vector<::FCKSegment> segments; std::vector<uint8_t> digestBytes;
    for(const auto& s:out.segments) { segments.emplace_back(s.offset,s.length,fckSegmentKind(s.kind),s.level,0,s.minSeq,s.maxSeq,s.coversThrough,s.entries); digestBytes.insert(digestBytes.end(),s.digest.begin(),s.digest.end()); out.segmentBytes+=s.length+4; }
    auto sv=b.CreateVectorOfStructs(segments); auto dv=b.CreateVector(digestBytes);
    auto cv=b.CreateVector(reinterpret_cast<const uint8_t*>(out.commitsRoot.data()),out.commitsRoot.size());
    auto pv=b.CreateVector(reinterpret_cast<const uint8_t*>(plan.previousRoot.data()),plan.previousRoot.size());
    out.offset=uint64_t(*end); FCKBuilder root(b); root.add_SELF_OFFSET(out.offset); root.add_PREVIOUS(*previous); root.add_FEED_ID(f->fid); root.add_TYPE(type); root.add_PROVIDER(provider); root.add_SOURCE(source); root.add_GENERATION(stream->gen); root.add_COMMITTED_AT(nowSec()); root.add_APPLIED_THROUGH(out.appliedThrough); root.add_TYPE_SEQ_HIGH(out.typeSeqHigh); root.add_COUNTERS(&k); root.add_SEGMENTS(sv); root.add_SEGMENT_DIGESTS(dv); root.add_COMMITS_ROOT_CID(cv); if(!plan.previousRoot.empty()) root.add_PREVIOUS_FEED_ROOT_CID(pv);
    if(counters.rows) { root.add_RECORD_BYTES(uint64_t(counters.rbytes)); root.add_MIN_W(counters.minw); root.add_MAX_W(counters.maxw); }
    auto x=root.Finish(); FinishFCKBuffer(b,x); out.checkpointBytes+=b.GetSize()+4;
    out.feedRoot=feedDagCheckpointCid(b.GetBufferPointer(),b.GetSize());
    const int32_t rc=append(stream,b.GetBufferPointer(),b.GetSize(),end,"FCK"); if(rc!=FLATSQL_OK) return rc;
    *previous=out.offset; out.end=uint64_t(*end); *state=std::move(out); return FLATSQL_OK;
}

int32_t checkpointAppend(Feed* f,Conn* c,Stream* stream,const Counters& counters,int64_t* end,uint64_t* previous,CheckpointState* state,bool fresh,std::string* err) {
    std::string commitsRoot; const CheckpointState empty; CheckpointPlan plan;
    const uint64_t recordsThrough=*previous;
    int32_t rc=feedDagCommitRoot(f,stream,*previous,uint64_t(*end),&commitsRoot,err); if(rc!=FLATSQL_OK) return rc;
    rc=checkpointPrepare(f,c,stream,*previous,uint64_t(*end),counters,fresh?empty:*state,fresh,commitsRoot,&plan,err,!fresh); if(rc!=FLATSQL_OK) return rc;
    rc=checkpointInstall(f,stream,plan,end,previous,state);
    if(rc!=FLATSQL_OK || !fresh || !counters.rows) return rc;

    // A fresh generation contains only consolidated live rows, in bounded
    // FMB commits. Each commit becomes its own sorted row-order runs. Never
    // materialize a whole feed's RID map, pair vectors, or encoded segments.
    const bool hasObject=f->type->spec()->hasObject;
    auto* keys=hasObject?c->sql("SELECT kk,e FROM r WHERE rid=?1"):nullptr;
    if(hasObject && !keys) return FLATSQL_E_IO;
    uint64_t count=0,at=recordsThrough;
    const std::string previousRoot=state->feedRoot;
    auto writeRun=[&](uint8_t kind,SegmentData& data) -> int32_t {
        if(data.pairs.empty()) return FLATSQL_OK;
        std::sort(data.pairs.begin(),data.pairs.end());
        CheckpointPlan chunk; CheckpointSegment desc; uint64_t cursor=uint64_t(*end);
        encodeSegment(f,kind,0,data,{},state->appliedThrough,counters,&cursor,&chunk,&desc);
        auto* bytes=reinterpret_cast<uint8_t*>(chunk.frames[0].data());
        auto* table=const_cast<flatbuffers::Table*>(reinterpret_cast<const flatbuffers::Table*>(GetFSG(bytes)));
        if(!table->SetField<uint64_t>(FSG::VT_PREVIOUS,*previous,0)) return FLATSQL_E_INTERNAL;
        ps::sha256(bytes,desc.length,desc.digest.data());
        const int32_t st=append(stream,bytes,desc.length,end,"FSG");
        if(st!=FLATSQL_OK) return st;
        *previous=desc.offset; state->segments.push_back(desc);
        return FLATSQL_OK;
    };
    while(at) {
        std::vector<uint64_t> storage; uint32_t n=0;
        rc=frame(stream,at,&storage,&n); if(rc!=FLATSQL_OK) return rc;
        const auto* bytes=reinterpret_cast<const uint8_t*>(storage.data());
        flatbuffers::Verifier verifier(bytes,n,frameVerifierOptions(n));
        if(!VerifyFMBBuffer(verifier)) return FLATSQL_E_CORRUPT;
        const auto* m=GetFMB(bytes);
        if(m->PREVIOUS()>=at || (m->REMOVALS() && m->REMOVALS()->size()) ||
           (m->ROWS() && m->ROWS()->size()>65536)) return FLATSQL_E_CORRUPT;
        SegmentData seq,object;
        if(m->ROWS()) {
            seq.pairs.reserve(m->ROWS()->size());
            if(hasObject) object.pairs.reserve(m->ROWS()->size());
            for(size_t i=0;i<m->ROWS()->size();i++) {
                const auto* row=m->ROWS()->Get(flatbuffers::uoffset_t(i));
                if(!(row->FLAGS()&FmbCompacted)) return FLATSQL_E_CORRUPT;
                const uint64_t rid=(row->SEQ()<<16)|row->ROW_J(),ref=(at<<16)|uint64_t(i);
                seq.pairs.push_back({rid,0,rid,ref}); ++count;
                if(hasObject) {
                    sqlite3_bind_int64(keys,1,sqlite3_int64(rid));
                    const int sr=sqlite3_step(keys);
                    if(sr!=SQLITE_ROW) { sqlite3_reset(keys); return FLATSQL_E_CORRUPT; }
                    const uint64_t hi=sqlite3_column_type(keys,0)==SQLITE_NULL?0:uint64_t(sqlite3_column_int64(keys,0));
                    const uint64_t lo=sqlite3_column_type(keys,1)==SQLITE_NULL?0:uint64_t(sqlite3_column_int64(keys,1))^(uint64_t(1)<<63);
                    sqlite3_reset(keys); object.pairs.push_back({hi,lo,rid,ref});
                }
            }
        }
        rc=writeRun(kFsgSeq,seq); if(rc!=FLATSQL_OK) return rc;
        rc=writeRun(kFsgObjectEpoch,object); if(rc!=FLATSQL_OK) return rc;
        at=m->PREVIOUS();
    }
    if(count!=uint64_t(counters.rows)) { if(err) *err="fresh checkpoint row count mismatch"; return FLATSQL_E_CORRUPT; }
    // The final checkpoint covers every run. Neither checkpoint is visible
    // to another writer until the enclosing generation swap commits.
    CheckpointPlan final;
    final.at=uint64_t(*end); final.previous=*previous; final.previousRoot=previousRoot;
    final.state=std::move(*state); final.state.segmentBytes=0;
    return checkpointInstall(f,stream,final,end,previous,state);
}

static_assert(sizeof(::FMBRow)==size_t(kFmbRowBytes),"FMBRow");
uint64_t checkpointStateBytes(const CheckpointState& ck) { return ck.segmentBytes+(ck.end-ck.offset); }

int32_t checkpointLiveMetadata(Feed* f,Conn* c,Stream* stream,const CheckpointState& ck,uint64_t previous,uint64_t* live) {
    if(ck.counters.rows>0 && !checkpointHasRowOrders(ck,kFsgSeq)) return FLATSQL_E_UNSUPPORTED;
    auto frameBytes=[&](uint64_t at,uint64_t* bytes) -> int32_t {
        std::string prefix; const int32_t rc=streamReadRange(stream,int64_t(at),4,&prefix); if(rc!=FLATSQL_OK) return rc;
        *bytes+=4+uint64_t(ld32(reinterpret_cast<const uint8_t*>(prefix.data()))); return FLATSQL_OK;
    };
    uint64_t total=checkpointStateBytes(ck);
    int32_t rc=frameBytes(0,&total); if(rc!=FLATSQL_OK) return rc; // the genesis $FCK
    // Every $FMB the checkpoint does not cover: open still folds it.
    const uint64_t covered=ck.current?ck.end:ck.appliedThrough;
    for(uint64_t at=previous;at && at>=covered;) {
        std::vector<uint64_t> storage; uint32_t n=0; rc=frame(stream,at,&storage,&n); if(rc!=FLATSQL_OK) return rc;
        const auto* p=reinterpret_cast<const uint8_t*>(storage.data()); flatbuffers::Verifier v(p,n,frameVerifierOptions(n)); uint64_t prev;
        if(flatbuffers::BufferHasIdentifier(p,"$FMB")) { if(!VerifyFMBBuffer(v)) return FLATSQL_E_CORRUPT; prev=GetFMB(p)->PREVIOUS(); total+=4+uint64_t(n); }
        else if(flatbuffers::BufferHasIdentifier(p,"$FSG")) { if(!VerifyFSGBuffer(v)) return FLATSQL_E_CORRUPT; prev=GetFSG(p)->PREVIOUS(); }
        else if(flatbuffers::BufferHasIdentifier(p,"$FCK")) { if(!VerifyFCKBuffer(v)) return FLATSQL_E_CORRUPT; prev=GetFCK(p)->PREVIOUS(); }
        else return FLATSQL_E_CORRUPT;
        if(prev>=at) return FLATSQL_E_CORRUPT; at=prev;
    }
    // The covered $FMBs that live rows name, each once: ROWS_BY_SEQ holds
    // every covered row's ROW_REF. One segment's refs are in memory at a time;
    // an $FMB two segments share counts twice, which only delays a compaction.
    constexpr size_t chunk=2048;
    for(const auto& d:ck.segments) if(d.kind==kFsgSeq) {
        std::shared_ptr<const FsgVerified> ver; rc=checkpointVerifyPairs(f,stream,d,&ver); if(rc!=FLATSQL_OK) return rc;
        if(heapShort(d.entries*sizeof(uint64_t))) return FLATSQL_E_BUDGET;
        std::vector<uint64_t> commits;
        for(uint64_t first=0;first<ver->n;first+=chunk) {
            if(f->type->e->stopping.load()) return FLATSQL_E_STOPPED;
            std::vector<FsgPairV> pairs(size_t(std::min<uint64_t>(chunk,ver->n-first))); std::string bytes;
            rc=streamReadRange(stream,int64_t(ver->base+first*sizeof(FsgPairV)),pairs.size()*sizeof(FsgPairV),&bytes); if(rc!=FLATSQL_OK) return rc;
            std::memcpy(pairs.data(),bytes.data(),bytes.size());
            rc=dropDead(c,ck.tombstones,&pairs); if(rc!=FLATSQL_OK) return rc;
            for(const auto& x:pairs) if(commits.empty() || commits.back()!=x.ref>>16) commits.push_back(x.ref>>16);
        }
        std::sort(commits.begin(),commits.end()); commits.erase(std::unique(commits.begin(),commits.end()),commits.end());
        for(uint64_t at:commits) {
            if(f->type->e->stopping.load()) return FLATSQL_E_STOPPED;
            if(at<ck.appliedThrough) { rc=frameBytes(at,&total); if(rc!=FLATSQL_OK) return rc; }
        }
    }
    *live=total; return FLATSQL_OK;
}

bool checkpointDue(const Feed* f,bool idle) {
    if(!f->created || f->quarantined || !f->mark) return false;
    if(f->pendingCheckpoint) return idle;
    const uint64_t through=f->checkpoint?f->checkpoint->appliedThrough:0;
    if(uint64_t(f->mark)<=through || (f->checkpoint && uint64_t(f->mark)==f->checkpoint->end)) return false;
    const uint64_t segmentBytes=f->checkpoint?f->checkpoint->segmentBytes:0;
    const uint64_t lastEnd=f->checkpoint?f->checkpoint->end:0;
    return uint64_t(f->mark)-lastEnd>=std::max<uint64_t>(64ull<<20,4*segmentBytes) || f->checkpointRows>=65536 ||
        (idle && f->checkpointAt && monoNs()-f->checkpointAt>=30000000000ull);
}
int32_t checkpointFeed(Feed* f,bool force,std::string* err) {
    Engine* e=f->type->e; Counters counters; CheckpointState state; int64_t end,start; uint64_t previous; bool pending=false;
    { std::lock_guard<std::mutex> g(f->type->mu);
        if(!f->created || f->quarantined || !f->mark || (!force && !checkpointDue(f,true))) return FLATSQL_OK;
        if(f->checkpoint && uint64_t(f->mark)==f->checkpoint->end && !f->pendingCheckpoint && !f->checkpoint->commitsRoot.empty()) return FLATSQL_OK;
        pending=bool(f->pendingCheckpoint);
        if(pending) state=*f->pendingCheckpoint; else if(f->checkpoint) state=*f->checkpoint;
        counters=f->k; start=f->mark; end=pending?int64_t(state.end):start; previous=pending?state.offset:f->lastCommit;
    }
    int32_t rc=FLATSQL_OK; Conn* c=writerPin(e,f,&rc,err); if(!c) return rc;
    std::shared_ptr<Stream> stream=streamCur(f,&rc);
    if(rc==FLATSQL_OK && f->end!=end) { writerUnpin(e,f); return FLATSQL_E_BUSY; }
    if(rc==FLATSQL_OK && !pending) rc=checkpointAppend(f,c,stream.get(),counters,&end,&previous,&state,false,err);
    if(rc==FLATSQL_OK) rc=streamSync(stream.get());
    if(rc==FLATSQL_OK) {
        int sql=c->exec("BEGIN IMMEDIATE");
        if(sql==SQLITE_OK) sql=writeMeta(c,counters,nowSec(),end,f->gen);
        if(sql==SQLITE_OK) {
            auto* q=c->sql("INSERT OR REPLACE INTO meta(k,v) VALUES('commit',?1)");
            if(!q) sql=SQLITE_ERROR; else { sqlite3_bind_int64(q,1,sqlite3_int64(previous)); int step=sqlite3_step(q); sqlite3_reset(q); if(step!=SQLITE_DONE) sql=step; }
        }
        if(sql==SQLITE_OK) sql=writeStreamCache(c,f,end,previous,f->metadataBytes+end-start,state.typeSeqHigh,f->streamTokens,f->streamObjects,f->streamMoves);
        if(sql==SQLITE_OK) sql=c->exec("COMMIT"); if(sql!=SQLITE_OK) { c->exec("ROLLBACK"); rc=statusOfSqlite(sql); }
    }
    if(rc==FLATSQL_OK) { std::lock_guard<std::mutex> g(f->type->mu); f->checkpoint=std::make_shared<CheckpointState>(std::move(state)); f->pendingCheckpoint.reset(); f->checkpointRows=0; f->end=f->mark=f->streamBytes=end; f->lastCommit=previous; f->metadataBytes+=end-start; }
    else if(stream) { streamTruncate(stream.get(),start,false); std::lock_guard<std::mutex> g(f->type->mu); f->pendingCheckpoint.reset(); f->end=start; }
    writerUnpin(e,f); return rc;
}
} }
