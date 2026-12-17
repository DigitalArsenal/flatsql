// Store format 4 under power loss (flatsql_p4_fault_test only).
//
// The seven host I/O functions are served by FaultFs (cpp/test/ps/io_fault.h):
// every file keeps the image reads see and the image a crash leaves, and a
// crash applies one of five modes to the unsynced writes (all vanish, a
// random subset survives in order, the last write is torn, a random subset
// survives reordered, or everything survives: kill -9). The engine runs a
// workload (three producers over three feeds: prov@src, prov@<kOddSource>
// and the local file; a fifth of the calls repeat earlier records, so records sit in
// more than one feed file) until the device freezes at a random mutating
// call, is stopped (its I/O failing, as a dying machine's), the crash is
// applied, and the store is reopened and checked through the engine:
//   - every record whose PUT was acknowledged is there, and every
//     acknowledged tag instance still lists its source (C-4: the ack follows
//     the commit, so a power loss cannot take it);
//   - REBUILD 8 finds no mismatch (each feed file's counters against the
//     rows, every row's frame in its stream, and PRAGMA integrity_check on
//     every index file and the type index, C-27);
//   - the count equals the records a full scan returns (C-38: a record of
//     two feeds once per feed; each answer its own seq), and no VFS node is
//     left open after the close;
//   - P/PNM holds the three feeds' files (index, sidecars, stream) only,
//     flat: the odd source's file is its escaped name (C-37 (1));
//   - every stream walks as a stock reader walks it (BRIEF4): back-to-back
//     [u32 LE size][FlatBuffer] frames ending exactly at the end of the file.
#include <algorithm>
#include <atomic>
#include <cstring>
#include <random>
#include <set>
#include <thread>

#include "flatsql/flatsql_io.h"
#include "flatsql/p4/p4_reader.h"
#include "flatsql/ps/platform.h"
#include "internal.h"
#include "p4/p4_test.h"
#include "p4/frame_walk.h"
#include "ps/io_fault.h"
#include "QRP/main_generated.h"

using namespace p4t;
namespace fp = flatsql::p4;
using flatsql::ps::test::FaultFs;

namespace flatsql {
namespace p4 {
const std::string& lastError();
P4Engine* currentEngine();
}
}  // namespace flatsql

namespace {
// Target real state-frame writes for the first two crash rounds; the rest
// retain the seeded random operation schedule and all five device modes.
std::atomic<int> stateFaultKind{0};
std::atomic<int> stateFaultHits{0};
std::atomic<int> specFailureMode{0},specFailureHandle{-1};
std::atomic<int> storeFailureWrites{0},storeFailureHandle{-1},storeFailureCode{FLATSQL_IO_ERR_IO};
FaultFs& faultFs() {
    static FaultFs* fs = new FaultFs(true);
    return *fs;
}
}  // namespace

namespace flatsql { namespace p4 {
bool p4ListStreams(const std::string& directory, std::vector<std::string>* names) {
    names->clear();
    const std::string prefix = directory + "/";
    for (const std::string& path : faultFs().list(prefix)) {
        if (path.size() <= prefix.size() || path.compare(0, prefix.size(), prefix) != 0) continue;
        const std::string name = path.substr(prefix.size());
        if (name.find('/') == std::string::npos && name.size() > 7 && name.compare(name.size() - 7, 7, ".fsdata") == 0)
            names->push_back(name);
    }
    std::sort(names->begin(), names->end());
    return true;
}
} }  // namespace flatsql::p4

extern "C" {
int32_t flatsql_io_open(const char* path, int32_t pathLen, int32_t flags) {
    const int32_t h=faultFs().open(path,pathLen,flags);
    const std::string name(path,size_t(pathLen));
    if(specFailureMode.load() && name.size()>=5 && name.compare(name.size()-5,5,".spec")==0 && (flags&FLATSQL_IO_TRUNC)) specFailureHandle.store(h);
    if(storeFailureWrites.load()>0 && name.size()>=6 && name.compare(name.size()-6,6,"/STORE")==0 && (flags&FLATSQL_IO_TRUNC)) storeFailureHandle.store(h);
    return h;
}
int32_t flatsql_io_read(int32_t h, void* dst, int32_t len, double off) { return faultFs().read(h, dst, len, off); }
int32_t flatsql_io_write(int32_t h, const void* src, int32_t len, double off) {
    if(h==specFailureHandle.load() && specFailureMode.load()==1) { specFailureMode.store(0); return FLATSQL_IO_ERR_IO; }
    // The STORE overwrite fails (EIO or a full device) after its truncation.
    if(h==storeFailureHandle.load() && storeFailureWrites.load()>0) {
        storeFailureWrites--; storeFailureHandle.store(-1);
        return storeFailureCode.load();
    }
    const int kind=stateFaultKind.load();
    const auto* p=static_cast<const uint8_t*>(src);
    if(kind && off>0 && len>=12 && !std::memcmp(p+8,kind==1?"$FSG":"$FCK",4) && stateFaultKind.exchange(0)==kind) {
        const int32_t n=len/2;
        const int32_t rc=faultFs().write(h,src,n,off);
        if(rc!=n) return rc;
        stateFaultHits++;
        faultFs().armCrashAtOp(faultFs().mutatingOps()+1);
        return faultFs().write(h,p+n,len-n,off+n); // freezes with only half a state frame written
    }
    return faultFs().write(h, src, len, off);
}
int32_t flatsql_io_truncate(int32_t h, double size) { return faultFs().truncate(h, size); }
int32_t flatsql_io_sync(int32_t h) {
    if(h==specFailureHandle.load() && specFailureMode.load()==2) { specFailureMode.store(0); return FLATSQL_IO_ERR_IO; }
    return faultFs().sync(h);
}
double flatsql_io_size(int32_t h) { return faultFs().size(h); }
int32_t flatsql_io_close(int32_t h) { return faultFs().close(h); }
}

namespace {

TestType& faultType() {
    static TestType t = [] {
        TestType x = pnmLikeType("PNM");
        x.fullText = true;
        return x;
    }();
    return t;
}

std::vector<uint8_t> faultFrame(uint64_t id) {
    char name[32];
    std::snprintf(name, sizeof name, "2026-%02d-15T00:00:00", 7 + int((id / 200) % 2));
    return buildFrame(faultType(), {Field::str("FILE_ID", "file-" + std::to_string(id)), Field::str("NAME", name),
                                    Field::raw("BODY", std::vector<uint8_t>(96, uint8_t(id)))});
}

// The second source feed's source needs escaping in a file name (space, '/',
// "/../", '%' before hex digits, '?', '#', non-ASCII); its file is exactly
// kOddFeedFile.
const char* const kOddSource = "s rc/../2 %41?#\xC3\xA9";
const char* const kOddFeedFile = "prov@s%20rc%2F..%2F2%20%2541%3F%23%C3%A9.db";

// A feed's file name without its kind: "<feed>.db" (and its -wal, -shm,
// -journal) and "<feed>.fsdata" / "<feed>.<generation>.fsdata" give "<feed>";
// anything else gives "".
std::string feedOfFile(std::string n) {
    for (const char* sfx : {"-wal", "-shm", "-journal"}) {
        const size_t k = std::strlen(sfx);
        if (n.size() > k && n.compare(n.size() - k, k, sfx) == 0) n.resize(n.size() - k);
    }
    if (n.size() > 3 && n.compare(n.size() - 3, 3, ".db") == 0) return n.substr(0, n.size() - 3);
    if (n.size() > 7 && n.compare(n.size() - 7, 7, ".fsdata") == 0) {
        n.resize(n.size() - 7);
        const size_t dot = n.rfind('.');
        if (dot != std::string::npos && dot + 1 < n.size() && n.find_first_not_of("0123456789", dot + 1) == std::string::npos)
            n.resize(dot);
        return n;
    }
    return "";
}

// A path under P/PNM that is not one of the three feeds' files (index,
// sidecars, stream) ("" when there is none).
std::string strayPath(FaultFs& fs, const std::string& root) {
    const std::string dir = root + "/P/PNM/";
    const std::string odd = std::string(kOddFeedFile).substr(0, std::strlen(kOddFeedFile) - 3);
    for (const std::string& p : fs.list(dir)) {
        const std::string n = feedOfFile(p.substr(dir.size()));
        if (n != "prov@src" && n != "local" && n != odd) return p;
    }
    return "";
}

// Every stream under P/PNM after the reopen, walked as a stock reader walks
// it: back-to-back [u32 LE size][FlatBuffer] frames, each a "$PNM" buffer,
// ending exactly at the end of the file ("" when all walk clean).
std::string streamWalk(FaultFs& fs, const std::string& root) {
    const std::string dir = root + "/P/PNM/";
    for (const std::string& p : fs.list(dir)) {
        if (p.size() < 7 || p.compare(p.size() - 7, 7, ".fsdata") != 0) continue;
        const std::vector<uint8_t> b = fs.contents(p);
        FrameWalk result;
        const std::string why = walkFrames(b.size(), [&](uint64_t off, void* dst, size_t n) {
            if (off > b.size() || n > b.size() - off) return false;
            std::memcpy(dst, b.data() + off, n);
            return true;
        }, "$PNM", &result);
        if (!why.empty()) return p + ": " + why;
    }
    return "";
}

std::string cidKeyOf(const std::vector<uint8_t>& frame) {
    uint8_t c[36];
    cidOf(frame, c);
    return std::string(reinterpret_cast<const char*>(c), 36);
}

struct Check {
    bool ok = true;
    std::string why;
    void fail(const std::string& w) {
        if (ok) why = w;
        ok = false;
    }
};

// The store after a crash, through the engine only (the files are in memory).
// acked: CID keys; inst: (CID key, source) of acknowledged tagged writes,
// each of which must still list that source's tag (C-37: the record's row
// in that feed's file).
Check checkStore(const std::string& root, const std::vector<std::string>& acked,
                 const std::vector<std::pair<std::string, std::string>>& inst) {
    Check ck;
    EngineOpts o;
    o.flushEntries = 2000;
    const int32_t orc = openEngine(root, o);
    if (orc != FLATSQL_OK) {
        ck.fail("reopen failed: " + std::to_string(orc) + " " + fp::lastError());
        return ck;
    }
    if (registerType(faultType()) != FLATSQL_OK) ck.fail("register failed");
    // every acknowledged record is there
    std::vector<std::vector<uint8_t>> want;
    for (const std::string& c : acked) want.emplace_back(c.begin(), c.end());
    size_t found = 0;
    for (size_t i = 0; i < want.size(); i += 512) {
        std::vector<std::vector<uint8_t>> part(want.begin() + long(i), want.begin() + long(std::min(want.size(), i + 512)));
        Result g = get("PNM", part, false);
        if (g.status != FLATSQL_OK) ck.fail("GET failed: " + g.err);
        found += g.rows.size();
    }
    if (found != want.size()) ck.fail("acknowledged records lost: " + std::to_string(want.size() - found));
    // every acknowledged tag instance is there, in its feed
    size_t instLost = 0;
    for (size_t i = 0; i < inst.size(); i += 256) {
        const size_t end = std::min(inst.size(), i + 256);
        TlvW tw;
        tw.text(1, "PNM");
        std::vector<uint8_t> cl(4);
        fp::st32(cl.data(), uint32_t(end - i));
        for (size_t k = i; k < end; k++) cl.insert(cl.end(), inst[k].first.begin(), inst[k].first.end());
        tw.raw(40, cl.data(), cl.size());
        Result tg = call(FLATSQL_OPC_TAGS, tw.b);
        if (tg.status != FLATSQL_OK) {
            ck.fail("TAGS failed: " + tg.err);
            break;
        }
        std::set<std::string> have;
        for (size_t r = 0; r < tg.rows.size(); r++) have.insert(tg.s(r, "cid") + "|" + tg.s(r, "source"));
        for (size_t k = i; k < end; k++)
            if (!have.count(cidText(reinterpret_cast<const uint8_t*>(inst[k].first.data())) + "|" + inst[k].second)) instLost++;
    }
    if (instLost) ck.fail("acknowledged tag instances lost: " + std::to_string(instLost));
    // count = the records of a full scan (once per feed), each its own seq
    std::set<std::string> distinct;
    std::set<int64_t> seqs;
    int64_t scanned = 0;
    int64_t after = 0;
    for (;;) {
        TlvW sc;
        sc.text(1, "PNM").u8(5, FLATSQL_ORDER_SEQ_ASC).i64(6, after).u64(3, 5000);
        Result r = call(FLATSQL_OPC_SCAN, sc.b);
        if (r.status != FLATSQL_OK) {
            ck.fail("SCAN failed: " + r.err);
            break;
        }
        for (size_t i = 0; i < r.rows.size(); i++) {
            distinct.insert(r.s(i, "cid"));
            seqs.insert(r.i(i, "seq"));
            scanned++;
            after = std::max(after, r.i(i, "seq"));
        }
        if (r.rows.size() < 5000) break;
    }
    TlvW s1;
    s1.u8(45, 1).text(1, "PNM");
    Result s = call(FLATSQL_OPC_SUMMARY, s1.b);
    const int64_t count = s.rows.size() == 1 ? s.i(0, "records") : (scanned == 0 ? 0 : -1);
    if (count != scanned) ck.fail("count " + std::to_string(count) + " vs scanned " + std::to_string(scanned));
    if (int64_t(seqs.size()) != scanned) ck.fail("scanned " + std::to_string(scanned) + " records, " + std::to_string(seqs.size()) + " seqs");
    TlvW rb;
    rb.u32(63, 8);
    Result v = call(FLATSQL_OPC_REBUILD, rb.b);
    if (v.status != FLATSQL_OK || v.rows.size() != 1) ck.fail("REBUILD 8 failed: " + std::to_string(v.status) + " " + v.err);
    else if (v.i(0, "mismatches") != 0) ck.fail("mismatches " + std::to_string(v.i(0, "mismatches")) + " " + v.err);
    closeEngine();
    if (flatsql::flatSqlIoVfsStats().nodes != 0) ck.fail("VFS nodes left open");
    return ck;
}

}  // namespace

FLATSQL_SLOW_TEST(t_power_loss) {
    FaultFs& fs = faultFs();
    const int rounds = int(argInt("rounds", 200));
    // A fresh store every 50 rounds keeps each round's check (a full scan and
    // REBUILD 8) bounded.
    std::string root;
    std::mt19937_64 rng(uint64_t(argInt("seed", 1)));
    std::set<std::string> acked;
    std::set<std::pair<std::string, std::string>> ackedInst;
    uint64_t id = 1;
    int pass = 0, fail = 0;
    const char* modes[] = {"drop-all", "drop-subset", "tear-last", "reorder", "keep-all"};
    for (int round = 1; round <= rounds; round++) {
        if ((round - 1) % 50 == 0) {
            root = "/p4fault/s" + std::to_string((round - 1) / 50) + "/fsql4";
            acked.clear();
            ackedInst.clear();
        }
        EngineOpts o;
        o.writers = 3;
        o.flushEntries = 2000;
        if (openEngine(root, o) != FLATSQL_OK || registerType(faultType()) != FLATSQL_OK) {
            std::printf("  round %d: open failed before the workload\n", round);
            fail++;
            break;
        }
        // Two deterministic torn state frames, then the original random loop.
        const bool stateRound=round<=2;
        const int hitsBefore=stateFaultHits.load();
        stateFaultKind=stateRound?round:0;
        fs.armCrashAtOp(stateRound?0:fs.mutatingOps() + 50 + rng() % 4000);
        std::atomic<bool> stop{false};
        std::mutex mu;
        std::set<std::string> newAcks;
        std::set<std::pair<std::string, std::string>> newInst;
        std::vector<std::thread> producers;
        for (int pi = 0; pi < 3; pi++)
            producers.emplace_back([&, pi] {
                std::mt19937 r(uint32_t(round * 7 + pi));
                for (int c = 0; !stop.load() && !fs.frozen() && c < 400; c++) {
                    Batch b;
                    b.type = "PNM";
                    b.peer = "12D3KooWFault" + std::to_string(pi);
                    // three feeds (C-37, C-38): prov@src, prov@<kOddSource> and the local file
                    const int feed = (c + pi) % 3;
                    const std::string src = feed == 0 ? "src" : kOddSource;
                    if (feed < 2) b.tags.push_back(Tag{"prov", src, "", "b" + std::to_string(c % 5), "", "", ""});
                    b.at = 1790000000;
                    uint64_t base;
                    {
                        std::lock_guard<std::mutex> g(mu);
                        base = id;
                        id += 100;
                    }
                    for (int i = 0; i < 100; i++) {
                        In in;
                        // a fifth of the calls repeat earlier records (copies, retags)
                        const uint64_t rid = (c % 5 == 4 && base > 1000) ? base - 1 - (r() % 900) : base + uint64_t(i);
                        in.frame = faultFrame(rid);
                        in.ts = 1790000000;
                        b.recs.push_back(std::move(in));
                    }
                    Result res = put(b);
                    if (res.status != FLATSQL_OK) continue;
                    std::lock_guard<std::mutex> g(mu);
                    for (auto& in : b.recs) {
                        newAcks.insert(cidKeyOf(in.frame));
                        if (feed < 2) newInst.emplace(cidKeyOf(in.frame), src);
                    }
                }
            });
        for (int i = 0; i < 3000 && !fs.frozen(); i++) flatsql::ps::sleepNs(1000000);
        stop = true;
        for (auto& t : producers) t.join();
        closeEngine(10000);  // close also forces the targeted idle checkpoint
        if(stateRound) {
            const bool landed=stateFaultHits.load()==hitsBefore+1 && fs.frozen();
            std::printf("  t_power_loss: state_write=%s partial_write=1 crash=%s\n",round==1?"FSG":"FCK",landed?"landed":"missed");
            if(!landed) { fail++; break; }
        }
        stateFaultKind=0;
        // This round's acknowledged records, all of them, and a sample of
        // the earlier rounds' (each was checked whole in its own round).
        std::vector<std::string> want(newAcks.begin(), newAcks.end());
        {
            std::vector<std::string> older(acked.begin(), acked.end());
            std::shuffle(older.begin(), older.end(), rng);
            if (older.size() > 5000) older.resize(5000);
            want.insert(want.end(), older.begin(), older.end());
        }
        acked.insert(newAcks.begin(), newAcks.end());
        std::vector<std::pair<std::string, std::string>> wantInst(newInst.begin(), newInst.end());
        {
            std::vector<std::pair<std::string, std::string>> older(ackedInst.begin(), ackedInst.end());
            std::shuffle(older.begin(), older.end(), rng);
            if (older.size() > 5000) older.resize(5000);
            wantInst.insert(wantInst.end(), older.begin(), older.end());
        }
        ackedInst.insert(newInst.begin(), newInst.end());
        const int mode = int(round % FaultFs::kModeCount);
        fs.crash(FaultFs::CrashMode(mode), rng());
        Check ck = checkStore(root, want, wantInst);
        const std::string stray = strayPath(fs, root);
        if (!stray.empty()) ck.fail("not a feed file of the workload: " + stray);
        const std::string walk = streamWalk(fs, root);
        if (!walk.empty()) ck.fail("stream: " + walk);
        if (ck.ok) pass++;
        else {
            fail++;
            std::printf("  round %d (%s) FAIL: %s\n", round, modes[mode], ck.why.c_str());
            if (argInt("list", 0))
                for (const std::string& p : fs.list("/p4fault"))
                    std::printf("    %s %zu\n", p.c_str(), fs.contents(p).size());
            if (argInt("stop-on-fail", 0)) break;
        }
        if (round % 25 == 0)
            std::printf("  t_power_loss: %d rounds, %d pass, %d fail, %zu acknowledged records, %zu tag instances (load %.1f)\n", round,
                        pass, fail, acked.size(), ackedInst.size(), loadAvg());
    }
    std::printf("  t_power_loss: %d pass, %d fail of %d rounds\n", pass, fail, pass + fail);
    CHECK_EQ(fail, 0, "every round");
}

FLATSQL_TEST(t_rejected_spec_does_not_recover) {
    auto& fs=faultFs();
    for(int mode=0;mode<3;mode++) {
        const auto root="/rejected-spec/"+std::to_string(mode);
        auto type=faultType(); type.a18=2; type.fullText=false;
        REQUIRE(openEngine(root)==FLATSQL_OK,"open");
        REQUIRE(registerType(type)==FLATSQL_OK,"original registration");
        if(mode==0) fs.failSyncs(".spec.intent",1);
        else specFailureMode.store(mode);
        type.a18=3;
        CHECK_EQ(registerType(type),FLATSQL_E_IO,"injected replacement error");
        CHECK(!fs.exists(root+"/T/PNM.spec.intent"),"rejected intent removed");
        REQUIRE(closeEngine()==FLATSQL_OK,"close");
        REQUIRE(openEngine(root)==FLATSQL_OK,"reopen");
        CHECK_EQ(fp::currentEngine()->findType("PNM")->spec()->a18Bound,2u,"rejected policy never becomes effective");
        REQUIRE(closeEngine()==FLATSQL_OK,"close recovered");
    }
}

FLATSQL_TEST(t_unlimited_promotion_power_loss) {
    auto& fs=faultFs();
    uint64_t boundaries=0;
    int cases=0;
    for(int mode=0;mode<FaultFs::kModeCount;mode++) {
        for(uint64_t boundary=0;boundary<=boundaries || boundary==0;boundary++) {
            const auto root="/promotion/"+std::to_string(mode)+"/"+std::to_string(boundary);
            auto type=faultType(); type.a18=2; type.fullText=false;
            REQUIRE(openEngine(root)==FLATSQL_OK,"open bounded store");
            REQUIRE(registerType(type)==FLATSQL_OK,"bounded registration");
            Batch batch; batch.type="PNM";
            for(int i=1;i<=8;i++) { In row; row.frame=faultFrame(i); batch.recs.push_back(std::move(row)); }
            REQUIRE(put(batch).status==FLATSQL_OK,"acknowledged baseline");
            REQUIRE(closeEngine()==FLATSQL_OK,"settle baseline");
            REQUIRE(openEngine(root)==FLATSQL_OK,"reopen baseline");
            const auto start=fs.mutatingOps();
            fs.armCrashAtOp(boundary?start+boundary:0);
            type.a18=0;
            const auto status=registerType(type);
            if(!boundary) {
                REQUIRE(status==FLATSQL_OK,"control promotion");
                boundaries=fs.mutatingOps()-start;
                REQUIRE(boundaries>0,"observed mutating boundaries");
            } else CHECK(fs.frozen(),"fault boundary reached");
            fs.freeze();
            closeEngine(10000);
            fs.crash(FaultFs::CrashMode(mode),mode*100+boundary);
            REQUIRE(openEngine(root)==FLATSQL_OK,"unattended recovery");
            REQUIRE(registerType(type)==FLATSQL_OK,"complete unlimited registration");
            std::vector<std::vector<uint8_t>> cids;
            for(const auto& row:batch.recs) { uint8_t cid[36]; cidOf(row.frame,cid); cids.emplace_back(cid,cid+36); }
            auto records=get("PNM",cids,true);
            CHECK_EQ(records.status,FLATSQL_OK,records.err);
            CHECK_EQ(records.rows.size(),size_t(8),"all acknowledged records");
            TlvW scan; scan.text(1,"PNM").u8(5,FLATSQL_ORDER_SEQ_ASC).u64(3,100);
            auto rows=call(FLATSQL_OPC_SCAN,scan.b);
            REQUIRE(rows.status==FLATSQL_OK && rows.rows.size()==8,"complete scan");
            for(size_t i=0;i<8;i++) CHECK_EQ(rows.i(i,"seq"),int64_t(i+1),"no gap or duplicate");
            REQUIRE(closeEngine()==FLATSQL_OK,"close recovered store");
            cases++;
        }
    }
    std::printf("  promotion: %llu mutation boundaries, five device modes, %d recovered cases\n",
                (unsigned long long)boundaries,cases);
}

FLATSQL_TEST(t_unlimited_transition_power_loss) {
    auto& fs=faultFs();
    auto query=[](const std::string& text) {
        flatbuffers::FlatBufferBuilder b;
        auto sql=b.CreateString(text); QRPBuilder q(b); q.add_SQL(sql); q.add_REPRESENTATION(qrpRepresentation_FlatBuffer);
        FinishSizePrefixedQRPBuffer(b,q.Finish());
        return call(FLATSQL_OPC_SQL,std::vector<uint8_t>(b.GetBufferPointer(),b.GetBufferPointer()+b.GetSize()));
    };
    const char* names[]={"ingest","checkpoint-close","compaction"};
    for(int op=0;op<3;op++) {
        uint64_t boundaries=0; int cases=0;
        for(int mode=0;mode<FaultFs::kModeCount;mode++) for(uint64_t cut=0;cut<=boundaries || !cut;cut++) {
            const auto root="/transition/"+std::to_string(op)+"/"+std::to_string(mode)+"/"+std::to_string(cut);
            auto type=faultType(); type.a18=0; type.fullText=false;
            REQUIRE(openEngine(root)==FLATSQL_OK,"open baseline");
            REQUIRE(registerType(type)==FLATSQL_OK,"unlimited registration");
            Batch base; base.type="PNM";
            for(int i=1;i<=8;i++) { In r; r.frame=faultFrame(i); base.recs.push_back(std::move(r)); }
            REQUIRE(put(base).status==FLATSQL_OK,"acknowledged baseline");
            REQUIRE(closeEngine()==FLATSQL_OK,"settle baseline");
            REQUIRE(openEngine(root)==FLATSQL_OK,"reopen baseline");
            Batch extra; extra.type="PNM";
            for(int i=9;i<=12;i++) { In r; r.frame=faultFrame(i); extra.recs.push_back(std::move(r)); }
            if(op==1) REQUIRE(put(extra).status==FLATSQL_OK,"acknowledged checkpoint input");
            auto* e=fp::currentEngine(); auto* t=e->findType("PNM");
            uint32_t fid=0;
            { std::lock_guard<std::mutex> g(t->mu); for(auto& f:t->feeds) if(f->created) fid=f->fid; }
            const auto start=fs.mutatingOps(); fs.armCrashAtOp(cut?start+cut:0);
            int32_t status=FLATSQL_OK;
            if(op==0) status=put(extra).status;
            if(op==1) status=closeEngine(10000);
            if(op==2) { fp::Internal in; in.what=fid; in.force=true; status=fp::runOnWriter(e,t,fp::kOpCompact,&in); }
            if(!cut) { REQUIRE(status==FLATSQL_OK,"control operation"); boundaries=fs.mutatingOps()-start; REQUIRE(boundaries>0,"operation boundaries"); }
            else CHECK(fs.frozen(),"boundary reached");
            fs.freeze(); if(op!=1) closeEngine(10000);
            fs.crash(FaultFs::CrashMode(mode),op*10000+mode*1000+cut);
            REQUIRE(openEngine(root)==FLATSQL_OK,"automatic recovery");
            auto rows=query("SELECT _seq,_cid,_data FROM PNM ORDER BY _seq");
            REQUIRE(rows.status==FLATSQL_OK,rows.err);
            const size_t count=rows.rows.size();
            CHECK(count==8 || (op!=2 && count==12),"unacknowledged batch absent or complete");
            if(op==1 || (op==0 && status==FLATSQL_OK)) CHECK_EQ(count,size_t(12),"acknowledged input survived");
            auto total=query("SELECT COUNT(*) AS n FROM PNM");
            CHECK_EQ(total.status,FLATSQL_OK,total.err); CHECK_EQ(total.i(0,"n"),int64_t(count),"COUNT equals scan");
            for(size_t i=0;i<count;i++) {
                auto frame=faultFrame(i+1); uint8_t cid[36]; cidOf(frame,cid);
                CHECK_EQ(rows.i(i,"_seq"),int64_t(i+1),"no gap or duplicate");
                CHECK(rows.s(i,"_cid")==cidText(cid),"exact CID");
                CHECK(rows.s(i,"_data")==std::string(reinterpret_cast<const char*>(frame.data()+4),frame.size()-4),"no half-visible payload");
            }
            REQUIRE(closeEngine()==FLATSQL_OK,"close recovered store"); cases++;
        }
        std::printf("  %s: %llu mutation boundaries, five device modes, %d cases\n",names[op],(unsigned long long)boundaries,cases);
    }
}

namespace {
uint16_t storeLayout(const std::vector<uint8_t>& marker) {
    return marker.size()==64 ? uint16_t(marker[6]|(marker[7]<<8)) : 0;
}
bool storeUnlimited(const std::vector<uint8_t>& marker) { return storeLayout(marker)==3 && marker[44]==1; }
// A bounded PNM store holding eight acknowledged records, reopened.
void boundedEightRecords(const std::string& root) {
    auto type=faultType(); type.a18=2; type.fullText=false;
    REQUIRE(openEngine(root)==FLATSQL_OK,"open bounded store");
    REQUIRE(registerType(type)==FLATSQL_OK,"bounded registration");
    Batch batch; batch.type="PNM";
    for(int i=1;i<=8;i++) { In row; row.frame=faultFrame(i); batch.recs.push_back(std::move(row)); }
    REQUIRE(put(batch).status==FLATSQL_OK,"acknowledged baseline");
    REQUIRE(closeEngine()==FLATSQL_OK,"settle baseline");
    REQUIRE(openEngine(root)==FLATSQL_OK,"reopen baseline");
}
void requireEightRecords(const char* what) {
    std::vector<std::vector<uint8_t>> cids;
    for(int i=1;i<=8;i++) { uint8_t cid[36]; cidOf(faultFrame(i),cid); cids.emplace_back(cid,cid+36); }
    auto records=get("PNM",cids,true);
    CHECK_EQ(records.status,FLATSQL_OK,records.err);
    CHECK_EQ(records.rows.size(),size_t(8),what);
}
}  // namespace

// Review of stack #651: the STORE overwrite of a promotion fails after the
// intent is durable (EIO, or a full copy-on-write device). The registration
// returns the error, so it must not take effect at the next open, and the
// running store must not be left with a truncated marker. When the original
// marker cannot be restored either, the intent is the only complete marker:
// it stays, and the next open completes the promotion.
FLATSQL_TEST(t_unlimited_promotion_store_write_failure) {
    auto& fs=faultFs();
    for(int variant=0;variant<3;variant++) {
        const auto root="/promotion-store-failure/"+std::to_string(variant);
        boundedEightRecords(root);
        const auto original=fs.contents(root+"/STORE");
        REQUIRE(storeLayout(original)==3 && !storeUnlimited(original),"bounded store");
        storeFailureCode.store(variant==1?FLATSQL_IO_ERR_NOSPACE:FLATSQL_IO_ERR_IO);
        storeFailureWrites.store(variant==2?2:1);
        auto type=faultType(); type.a18=0; type.fullText=false;
        const auto status=registerType(type);
        storeFailureWrites.store(0); storeFailureHandle.store(-1);
        CHECK(status!=FLATSQL_OK,"injected STORE failure is reported");
        const auto running=fs.contents(root+"/STORE");
        if(variant<2) {
            CHECK(running==original,"running store keeps its complete bounded marker");
            CHECK(!fs.exists(root+"/STORE.unlimited"),"rejected promotion leaves no intent");
        } else {
            CHECK(fs.exists(root+"/STORE.unlimited"),"an unrestorable marker keeps the complete intent");
        }
        REQUIRE(closeEngine()==FLATSQL_OK,"close");
        fs.crash(FaultFs::kDropAll,uint64_t(variant));
        REQUIRE(openEngine(root)==FLATSQL_OK,"reopen after the failed promotion");
        CHECK_EQ(storeUnlimited(fs.contents(root+"/STORE")),variant>=2,
                 variant<2?"a promotion that returned an error never takes effect":"the intent completes the promotion");
        CHECK(!fs.exists(root+"/STORE.unlimited"),"no intent after reopen");
        CHECK_EQ(fp::currentEngine()->findType("PNM")->spec()->a18Bound,2u,"spec stays bounded");
        requireEightRecords("all acknowledged records after the failed promotion");
        REQUIRE(registerType(type)==FLATSQL_OK,"a later promotion succeeds");
        CHECK(storeUnlimited(fs.contents(root+"/STORE")),"promoted");
        REQUIRE(closeEngine()==FLATSQL_OK,"close promoted");
    }
}

// Review of stack #651: t_rejected_spec_does_not_recover with a power loss
// after the rejected replacement. The withdrawn intent must not come back
// (a non-durable unlink does after a power loss) and replay the rejected
// policy at the next open.
FLATSQL_TEST(t_rejected_spec_power_loss) {
    auto& fs=faultFs();
    for(int mode=1;mode<3;mode++) {
        const auto root="/rejected-spec-power-loss/"+std::to_string(mode);
        auto type=faultType(); type.a18=2; type.fullText=false;
        REQUIRE(openEngine(root)==FLATSQL_OK,"open");
        REQUIRE(registerType(type)==FLATSQL_OK,"original registration");
        REQUIRE(closeEngine()==FLATSQL_OK,"settle");
        REQUIRE(openEngine(root)==FLATSQL_OK,"reopen");
        specFailureMode.store(mode);
        type.a18=3;
        CHECK_EQ(registerType(type),FLATSQL_E_IO,"injected replacement error");
        specFailureMode.store(0);
        CHECK(!fs.exists(root+"/T/PNM.spec.intent"),"rejected intent removed");
        REQUIRE(closeEngine()==FLATSQL_OK,"close");
        fs.crash(FaultFs::kDropAll,uint64_t(mode));
        REQUIRE(openEngine(root)==FLATSQL_OK,"reopen after the power loss");
        CHECK(!fs.exists(root+"/T/PNM.spec.intent"),"no intent after reopen");
        CHECK_EQ(fp::currentEngine()->findType("PNM")->spec()->a18Bound,2u,"rejected policy never becomes effective after a power loss");
        REQUIRE(closeEngine()==FLATSQL_OK,"close recovered");
    }
}

// Review of stack #651: a promotion interrupted by a power loss, and the
// recovery of that promotion interrupted by a second power loss at each of
// its mutation boundaries. Every store opens, keeps every acknowledged
// record, completes the unlimited registration and leaves no intent.
FLATSQL_TEST(t_unlimited_promotion_interrupted_twice) {
    auto& fs=faultFs();
    uint64_t promotionOps=0;
    int cases=0,secondCrashes=0;
    const FaultFs::CrashMode modes[]={FaultFs::kDropAll,FaultFs::kTearLast,FaultFs::kKeepAll};
    for(const auto mode:modes) {
        for(uint64_t first=0;first<=promotionOps || first==0;first++) {
            for(uint64_t second=1;;second++) {
                const auto root="/promotion-twice/"+std::to_string(int(mode))+"/"+std::to_string(first)+"/"+std::to_string(second);
                boundedEightRecords(root);
                auto type=faultType(); type.a18=0; type.fullText=false;
                const auto start=fs.mutatingOps();
                fs.armCrashAtOp(first?start+first:0);
                const auto status=registerType(type);
                if(!first) {
                    REQUIRE(status==FLATSQL_OK,"control promotion");
                    promotionOps=fs.mutatingOps()-start;
                    REQUIRE(closeEngine()==FLATSQL_OK,"close control");
                    break;
                }
                fs.freeze(); closeEngine(10000);
                fs.crash(mode,uint64_t(mode)*100000+first*100+second);
                const auto reopen=fs.mutatingOps();
                fs.armCrashAtOp(reopen+second);
                const int32_t opened=openEngine(root);
                const bool interrupted=fs.frozen();
                if(!interrupted) {
                    // The recovery open finished before the second boundary.
                    fs.armCrashAtOp(0);
                    REQUIRE(opened==FLATSQL_OK,"recovery open");
                } else {
                    secondCrashes++;
                    fs.freeze(); closeEngine(10000);
                    fs.crash(mode,uint64_t(mode)*100000+first*100+second+50);
                    REQUIRE(openEngine(root)==FLATSQL_OK,"open after the second power loss");
                }
                REQUIRE(registerType(type)==FLATSQL_OK,"complete unlimited registration");
                CHECK(storeUnlimited(fs.contents(root+"/STORE")),"unlimited");
                CHECK(!fs.exists(root+"/STORE.unlimited"),"no intent left");
                requireEightRecords("all acknowledged records after two power losses");
                REQUIRE(closeEngine()==FLATSQL_OK,"close");
                cases++;
                if(!interrupted || second>64) break;
            }
        }
    }
    std::printf("  promotion: %llu boundaries; %d cases, %d with a second power loss during recovery\n",
                (unsigned long long)promotionOps,cases,secondCrashes);
}
