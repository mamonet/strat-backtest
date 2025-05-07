// consumer/include/dedup.h
#pragma once

// Bounded seen-key set for replay suppression.
//
// At-least-once means the same idempotency key can arrive again after a
// rebalance, a restart, or a retried sink batch. The keyed upsert in forward.cpp
// already makes that harmless; this set exists to skip the round trip for the
// common case, where a replay follows the original by seconds.
//
// Bounded is the whole design. An unbounded set of every key ever seen grows with
// the topic and eventually OOMs the pod, turning a leak into a group outage. So:
// fixed capacity, FIFO eviction, a fresh key evicts the oldest.
//
// The failure mode is deliberate and asymmetric. False negatives are fine: a key
// evicted before its replay arrives goes to the sink and the upsert absorbs it.
// False positives are not, since that would drop a record that was never written.
// That is why the full key is stored and compared, never a hash.

#include <cstddef>
#include <cstdint>
#include <string>
#include <string_view>
#include <unordered_map>
#include <vector>

namespace dlp {

// One unsharded set. Header-only so tests exercise the real eviction logic, and
// so a caller that owns a partition can hold a private set with no locking at
// all. The process-wide sharded instance is the free functions below.
//
// Not thread safe by itself. Give one per worker, or use the free functions.
class DedupSet {
public:
    explicit DedupSet(std::size_t capacity)
        : ring_(capacity ? capacity : 1), capacity_(capacity ? capacity : 1) {
        index_.reserve(capacity_ * 2);  // low load factor; this map is probed constantly
    }

    // True if the key was new (caller should do the downstream write), false if it
    // was already seen (suppress). Insert and test are one call on purpose: two
    // calls leave a window where two threads both see "absent".
    bool insert_if_absent(std::string_view key) {
        std::string k(key);
        if (index_.count(k) != 0) {
            ++hits_;
            return false;
        }

        // Take the next slot, evicting whoever holds it. FIFO, not LRU: replays
        // cluster right behind the original, so recency ordering buys nothing and
        // LRU bookkeeping would cost more than it saves.
        std::string& slot = ring_[cursor_];
        if (!slot.empty()) {
            index_.erase(slot);
            ++evictions_;
        }
        slot = k;
        index_.emplace(std::move(k), cursor_);
        cursor_ = (cursor_ + 1) % capacity_;
        return true;
    }

    std::size_t size() const { return index_.size(); }
    std::size_t capacity() const { return capacity_; }
    uint64_t hits() const { return hits_; }
    uint64_t evictions() const { return evictions_; }

    void clear() {
        index_.clear();
        ring_.assign(capacity_, std::string());
        cursor_ = 0;
    }

private:
    std::unordered_map<std::string, std::size_t> index_;  // key -> slot, so eviction can erase
    std::vector<std::string> ring_;                       // fixed size; ring_[cursor_] is next victim
    std::size_t cursor_ = 0;
    std::size_t capacity_ = 0;
    uint64_t hits_ = 0;
    uint64_t evictions_ = 0;
};

struct DedupStats {
    uint64_t hits = 0;
    uint64_t evictions = 0;
    std::size_t size = 0;
};

// Process-wide sharded set, dedup.cpp. Sharded because every record probes it and
// one global mutex would serialize all workers on it.
//
// Call before any traffic. Capacity covers the realistic replay window (max
// in-flight plus one commit interval of throughput), not history.
void dedup_configure(std::size_t total_capacity);

bool seen_before(std::string_view key);
void mark_seen(std::string_view key);

// Full reset. Used on a full reassignment and by tests; a normal revoke just lets
// the keys age out, which is cheaper than scanning.
void dedup_clear();

DedupStats dedup_stats();

}  // namespace dlp
