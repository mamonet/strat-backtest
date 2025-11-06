// tests/test_dedup.cpp
// Dedup + downstream idempotency against an in-memory sink. No broker.

#include <catch2/catch_test_macros.hpp>

#include "dedup.h"

#include <cstdint>
#include <map>
#include <string>
#include <vector>

using dlp::DedupSet;

namespace {

// Stands in for the downstream store. Counts applies so a replayed record shows
// up as an extra apply if suppression fails.
struct FakeSink {
    std::map<std::string, std::string> rows;
    int applies = 0;

    void upsert(const std::string& key, const std::string& value) {
        rows[key] = value;  // keyed write: replaying the same key is a no-op
        ++applies;
    }
    bool has(const std::string& key) const { return rows.count(key) != 0; }
};

struct Record {
    std::string idempotency_key;  // topic-partition-offset, or a business key
    std::string row_key;
    std::string value;
};

// The forward path: dedup gate, then the keyed write.
bool forward(DedupSet& seen, FakeSink& sink, const Record& r) {
    if (!seen.insert_if_absent(r.idempotency_key)) return false;  // already handled
    sink.upsert(r.row_key, r.value);
    return true;
}

}  // namespace

TEST_CASE("first delivery applies, replay is a no-op", "[dedup]") {
    DedupSet seen(1024);
    FakeSink sink;

    const Record r{"events.raw-3-1042", "entity-7", "v1"};

    REQUIRE(forward(seen, sink, r));
    REQUIRE(sink.applies == 1);

    // Same record redelivered after a crash or rebalance.
    REQUIRE_FALSE(forward(seen, sink, r));
    REQUIRE_FALSE(forward(seen, sink, r));
    REQUIRE(sink.applies == 1);
    REQUIRE(sink.rows.at("entity-7") == "v1");
}

TEST_CASE("distinct records all apply", "[dedup]") {
    DedupSet seen(1024);
    FakeSink sink;

    for (int i = 0; i < 100; ++i) {
        Record r{"events.raw-0-" + std::to_string(i), "entity-" + std::to_string(i), "v"};
        REQUIRE(forward(seen, sink, r));
    }
    REQUIRE(sink.applies == 100);
}

// Replaying a whole batch is the realistic crash case: everything after the last
// commit comes back. Only the uncommitted tail should reach the sink.
TEST_CASE("batch replay after crash applies only the new tail", "[dedup][crash]") {
    DedupSet seen(4096);
    FakeSink sink;

    std::vector<Record> batch;
    for (int i = 100; i < 110; ++i) {
        batch.push_back({"events.raw-1-" + std::to_string(i),
                         "entity-" + std::to_string(i % 4), "v" + std::to_string(i)});
    }

    for (const Record& r : batch) forward(seen, sink, r);
    const int after_first = sink.applies;
    REQUIRE(after_first == 10);

    // Consumer resumes from an earlier committed offset and replays 105..114.
    for (int i = 105; i < 115; ++i) {
        Record r{"events.raw-1-" + std::to_string(i),
                 "entity-" + std::to_string(i % 4), "v" + std::to_string(i)};
        forward(seen, sink, r);
    }

    // 105..109 suppressed, 110..114 new.
    REQUIRE(sink.applies == after_first + 5);
}

// Even without the dedup set, the downstream write is keyed, so a duplicate
// overwrites with the same value instead of appending. Dedup saves the round
// trip; idempotency is what makes it correct.
TEST_CASE("keyed write is idempotent on its own", "[dedup][idempotent]") {
    FakeSink sink;
    sink.upsert("entity-1", "v1");
    sink.upsert("entity-1", "v1");
    sink.upsert("entity-1", "v1");

    REQUIRE(sink.rows.size() == 1);
    REQUIRE(sink.rows.at("entity-1") == "v1");
}

// Unbounded dedup state is an OOM with a delay fuse: this process runs for weeks
// against an unbounded key space.
TEST_CASE("dedup set stays bounded under load", "[dedup][bounded]") {
    const std::size_t cap = 1000;
    DedupSet seen(cap);

    for (int i = 0; i < 100000; ++i) {
        seen.insert_if_absent("events.raw-0-" + std::to_string(i));
    }
    REQUIRE(seen.size() <= cap);
}

TEST_CASE("eviction is oldest first", "[dedup][bounded]") {
    DedupSet seen(3);

    REQUIRE(seen.insert_if_absent("a"));
    REQUIRE(seen.insert_if_absent("b"));
    REQUIRE(seen.insert_if_absent("c"));
    REQUIRE(seen.size() == 3);

    REQUIRE(seen.insert_if_absent("d"));  // evicts "a"
    REQUIRE(seen.size() == 3);

    REQUIRE_FALSE(seen.insert_if_absent("b"));
    REQUIRE_FALSE(seen.insert_if_absent("c"));
    REQUIRE_FALSE(seen.insert_if_absent("d"));

    // "a" aged out and would re-apply. Acceptable: the window only has to cover
    // the replay distance (a batch or two), and the keyed write above makes a
    // late duplicate harmless anyway.
    REQUIRE(seen.insert_if_absent("a"));
}

TEST_CASE("recent keys survive eviction pressure", "[dedup][bounded]") {
    const std::size_t cap = 500;
    DedupSet seen(cap);

    for (int i = 0; i < 10000; ++i) seen.insert_if_absent("k-" + std::to_string(i));

    // The most recent window must still suppress: that is the replay distance
    // the consumer actually needs covered.
    for (int i = 9990; i < 10000; ++i) {
        REQUIRE_FALSE(seen.insert_if_absent("k-" + std::to_string(i)));
    }
}

TEST_CASE("capacity of one still dedups the immediate repeat", "[dedup][edge]") {
    DedupSet seen(1);
    REQUIRE(seen.insert_if_absent("x"));
    REQUIRE_FALSE(seen.insert_if_absent("x"));
    REQUIRE(seen.size() == 1);
}

TEST_CASE("per-partition keys do not collide", "[dedup]") {
    DedupSet seen(1024);
    FakeSink sink;

    // Same offset on two partitions is two different records.
    REQUIRE(forward(seen, sink, {"events.raw-0-500", "a", "v"}));
    REQUIRE(forward(seen, sink, {"events.raw-1-500", "b", "v"}));
    REQUIRE(sink.applies == 2);
}
