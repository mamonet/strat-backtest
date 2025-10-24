// tests/test_offsets.cpp
// Offset tracking against an in-memory fake. No broker: the fake stands in for
// the commit RPC and records what would have been sent.

#include <catch2/catch_test_macros.hpp>

#include "offsets.h"

#include <cstdint>
#include <map>
#include <vector>

using dlp::OffsetTracker;

namespace {

// Records every commit the tracker asks for, so a test can assert both the value
// and that a commit happened at all.
struct FakeCommitter {
    std::vector<std::map<int32_t, int64_t>> commits;

    void commit(const std::map<int32_t, int64_t>& offsets) { commits.push_back(offsets); }

    int64_t last_for(int32_t partition) const {
        for (auto it = commits.rbegin(); it != commits.rend(); ++it) {
            auto f = it->find(partition);
            if (f != it->end()) return f->second;
        }
        return -1;
    }
    bool any() const { return !commits.empty(); }
};

}  // namespace

TEST_CASE("nothing is committed before processing completes", "[offsets]") {
    OffsetTracker t;
    FakeCommitter c;

    t.on_received(0, 100);
    t.on_received(0, 101);
    t.on_received(0, 102);

    t.maybe_commit(c);
    REQUIRE_FALSE(c.any());  // received != processed

    t.on_processed(0, 100);
    t.maybe_commit(c);

    // Kafka commits the NEXT offset to read, so finishing 100 commits 101.
    REQUIRE(c.last_for(0) == 101);
}

// The core at-least-once rule. If 101 is still in flight, committing 103 would
// mean a crash resumes at 103 and 101 is never processed: silent data loss.
TEST_CASE("commit never jumps past unfinished work", "[offsets][gap]") {
    OffsetTracker t;
    FakeCommitter c;

    for (int64_t o = 100; o <= 105; ++o) t.on_received(0, o);

    // Out of order completion, 101 still running.
    t.on_processed(0, 100);
    t.on_processed(0, 102);
    t.on_processed(0, 103);

    t.maybe_commit(c);
    REQUIRE(c.last_for(0) == 101);  // watermark stops at the gap

    // 101 lands: the whole contiguous run collapses at once.
    t.on_processed(0, 101);
    t.maybe_commit(c);
    REQUIRE(c.last_for(0) == 104);

    t.on_processed(0, 104);
    t.on_processed(0, 105);
    t.maybe_commit(c);
    REQUIRE(c.last_for(0) == 106);
}

TEST_CASE("committed offset never moves backwards", "[offsets]") {
    OffsetTracker t;
    FakeCommitter c;

    for (int64_t o = 0; o < 10; ++o) {
        t.on_received(0, o);
        t.on_processed(0, o);
    }
    t.maybe_commit(c);
    const int64_t high = c.last_for(0);
    REQUIRE(high == 10);

    // A late duplicate completion for already-committed work must not rewind.
    t.on_processed(0, 3);
    t.maybe_commit(c);
    REQUIRE(c.last_for(0) >= high);
}

TEST_CASE("partitions track independently", "[offsets]") {
    OffsetTracker t;
    FakeCommitter c;

    t.on_received(0, 50);
    t.on_received(1, 900);
    t.on_processed(1, 900);

    t.maybe_commit(c);

    REQUIRE(c.last_for(1) == 901);
    // Partition 0 has nothing finished, so it must not appear with an offset.
    REQUIRE(c.last_for(0) == -1);
}

// Crash replay: whatever was not committed comes back. The record that was
// in-flight at crash time must be redelivered, not skipped.
TEST_CASE("crash replays the in-flight record", "[offsets][crash]") {
    FakeCommitter c;
    int64_t resume_from = 0;

    {
        OffsetTracker t;
        for (int64_t o = 200; o <= 204; ++o) t.on_received(0, o);
        t.on_processed(0, 200);
        t.on_processed(0, 201);
        t.maybe_commit(c);
        // 202 is mid-flight here. Process dies; no destructor commit.
        resume_from = c.last_for(0);
    }

    REQUIRE(resume_from == 202);  // the unfinished record, not 203

    // Fresh consumer picks up from the committed offset.
    OffsetTracker t2;
    FakeCommitter c2;
    for (int64_t o = resume_from; o <= 204; ++o) {
        t2.on_received(0, o);
        t2.on_processed(0, o);
    }
    t2.maybe_commit(c2);
    REQUIRE(c2.last_for(0) == 205);
    // 202 was delivered twice overall. At-least-once by design; dedup downstream
    // makes the second one a no-op (see test_dedup.cpp).
}

// Rebalance revoke must commit what finished and drop what did not, so the new
// owner replays only the in-flight tail.
TEST_CASE("revoke commits finished work and drops the rest", "[offsets][rebalance]") {
    OffsetTracker t;
    FakeCommitter c;

    for (int64_t o = 10; o <= 15; ++o) t.on_received(0, o);
    t.on_processed(0, 10);
    t.on_processed(0, 11);

    t.on_revoke(0, c);
    REQUIRE(c.last_for(0) == 12);

    // State for a revoked partition is cleared: a stale completion arriving after
    // revoke must not commit against a partition we no longer own.
    t.on_processed(0, 12);
    FakeCommitter c2;
    t.maybe_commit(c2);
    REQUIRE(c2.last_for(0) == -1);
}

TEST_CASE("reassignment after revoke starts clean", "[offsets][rebalance]") {
    OffsetTracker t;
    FakeCommitter c;

    t.on_received(0, 10);
    t.on_processed(0, 10);
    t.on_revoke(0, c);

    t.on_assign(0, 11);
    t.on_received(0, 11);
    t.on_processed(0, 11);

    FakeCommitter c2;
    t.maybe_commit(c2);
    REQUIRE(c2.last_for(0) == 12);
}

TEST_CASE("empty tracker commits nothing", "[offsets][edge]") {
    OffsetTracker t;
    FakeCommitter c;
    t.maybe_commit(c);
    REQUIRE_FALSE(c.any());
}
