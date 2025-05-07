// consumer/src/dedup.cpp
//
// Bounded seen-key set for replay suppression.
//
// At-least-once means the same idempotency key can arrive again after a rebalance,
// a restart, or a retried sink batch. The sink upsert already makes that harmless
// (forward.cpp); this set exists to skip the network round trip for the common
// case, where a replay follows the original by seconds.
//
// Bounded is the entire design constraint. An unbounded set of every key ever seen
// grows with the topic and OOMs the pod eventually, which turns a memory leak into
// a consumer-group outage. So the set is a fixed-capacity ring: a fresh key evicts
// the oldest one. Capacity is chosen to cover the realistic replay window (roughly
// max in-flight records plus one commit interval of throughput), not history.
//
// Consequence, stated so nobody later "fixes" it: this set gives false negatives.
// A key evicted before its replay arrives is not suppressed and goes to the sink,
// where the upsert absorbs it. That is the intended failure mode. It must never
// give a false positive, since that would drop a record that was never written, so
// the full key is stored and compared, not a hash.

#include <cstddef>
#include <cstdint>
#include <mutex>
#include <string>
#include <string_view>
#include <unordered_map>
#include <vector>

namespace dlp {

namespace {

// ~1M keys at roughly 48 bytes each plus map overhead, call it 150 MB worst case.
// Sized against the pod memory limit in deploy/, not picked for round numbers.
constexpr size_t kDefaultCapacity = 1u << 20;

// Sharded to keep the lock off the hot path. Every record checks this set, so one
// global mutex would serialize all workers on it. 16 shards, key-hashed, so a
// worker usually lands on an uncontended shard.
constexpr size_t kShards = 16;

struct Shard {
    std::mutex mu;
    // key -> slot index in ring, so eviction can find and erase the map entry.
    std::unordered_map<std::string, size_t> index;
    std::vector<std::string> ring;  // fixed size; ring[cursor] is the next victim
    size_t cursor = 0;
    size_t capacity = 0;
    uint64_t hits = 0;
    uint64_t evictions = 0;

    void init(size_t cap) {
        capacity = cap;
        ring.assign(cap, std::string());
        index.reserve(cap * 2);  // keep load factor low, this map is probed constantly
    }
};

// Alignment: shards sit on separate cache lines so two workers hitting different
// shards do not ping-pong the same line (see worker_pool.cpp for the same issue).
struct alignas(64) PaddedShard {
    Shard s;
};

PaddedShard g_shards[kShards];
std::once_flag g_init;
size_t g_capacity_per_shard = kDefaultCapacity / kShards;

void init_shards() {
    for (auto& p : g_shards) p.s.init(g_capacity_per_shard);
}

inline size_t shard_of(std::string_view key) {
    return std::hash<std::string_view>{}(key) % kShards;
}

}  // namespace

// Optional: call once at startup before any traffic.
void dedup_configure(size_t total_capacity) {
    if (total_capacity < kShards) total_capacity = kShards;
    g_capacity_per_shard = total_capacity / kShards;
}

bool seen_before(std::string_view key) {
    std::call_once(g_init, init_shards);
    Shard& sh = g_shards[shard_of(key)].s;

    std::lock_guard<std::mutex> lk(sh.mu);
    auto it = sh.index.find(std::string(key));
    if (it == sh.index.end()) return false;
    ++sh.hits;
    return true;
}

void mark_seen(std::string_view key) {
    std::call_once(g_init, init_shards);
    Shard& sh = g_shards[shard_of(key)].s;

    std::lock_guard<std::mutex> lk(sh.mu);
    std::string k(key);
    if (sh.index.count(k)) return;  // already tracked, do not burn a slot

    // Evict whatever occupies the slot we are about to take. FIFO, not LRU: replays
    // cluster right behind the original, so recency ordering buys nothing here and
    // LRU bookkeeping would cost more than it saves.
    std::string& slot = sh.ring[sh.cursor];
    if (!slot.empty()) {
        sh.index.erase(slot);
        ++sh.evictions;
    }
    slot = k;
    sh.index.emplace(std::move(k), sh.cursor);

    sh.cursor = (sh.cursor + 1) % sh.capacity;
}

// Called on revoke: keys for a partition we no longer own are not going to replay
// here. Cheaper than scanning, we just let them age out, but expose a full reset
// for tests and for a full reassignment.
void dedup_clear() {
    for (auto& p : g_shards) {
        std::lock_guard<std::mutex> lk(p.s.mu);
        p.s.index.clear();
        p.s.ring.assign(p.s.capacity, std::string());
        p.s.cursor = 0;
    }
}

struct DedupStats {
    uint64_t hits = 0;
    uint64_t evictions = 0;
    size_t size = 0;
};

DedupStats dedup_stats() {
    DedupStats out;
    for (auto& p : g_shards) {
        std::lock_guard<std::mutex> lk(p.s.mu);
        out.hits += p.s.hits;
        out.evictions += p.s.evictions;
        out.size += p.s.index.size();
    }
    return out;
}

}  // namespace dlp
