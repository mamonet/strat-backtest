// consumer/src/rebalance.cpp
//
// RebalanceCb.
//
// Fix: revoke used to unassign immediately. That is the mid-flight rebalance bug.
//
// The window: records 100..150 of partition 3 have been polled and handed to a
// worker. A rebalance starts. If we unassign right away, the last commit for
// partition 3 is still at 100, and the new owner starts there.
//   - work already finished for 100..150 gets redone, so anything not idempotent
//     is double-counted
//   - work still running here races the new owner on the same offsets, and two
//     writers on one key breaks the per-key ordering the partitioner buys
//   - if we had instead committed 150 optimistically before the work finished,
//     records still in flight would be skipped entirely, which is loss
//
// Correct order on revoke, and it is the only correct order:
//   1. stop feeding the workers for these partitions
//   2. wait for in-flight records on these partitions to finish
//   3. commit SYNCHRONOUSLY, so the offset is durable at the coordinator
//   4. only then release the partitions
//
// Step 3 must be synchronous. An async commit may not reach the coordinator before
// the new owner fetches its start offset, which reopens the same window.
//
// The rebalance callback runs on the poll thread and blocks the rebalance while it
// works. That budget is max.poll.interval.ms; exceed it and the coordinator evicts
// this member, which forces another rebalance. So the drain is bounded, and a
// timeout is reported rather than waited out: replay on the new owner is safe (the
// downstream write is idempotent), being evicted mid-commit is not.

#include <librdkafka/rdkafkacpp.h>

#include <atomic>
#include <chrono>
#include <iostream>
#include <string>
#include <vector>

namespace dlp {

// worker_pool.cpp
void start_partition(int32_t partition);
void stop_partition(int32_t partition);
bool await_partition_idle(int32_t partition, std::chrono::milliseconds timeout);

// offsets.cpp
bool commit_partitions_sync(RdKafka::KafkaConsumer* consumer,
                            const std::vector<int32_t>& partitions);
void forget_partitions(const std::vector<int32_t>& partitions);

namespace {

std::atomic<int> g_assigned_count{0};

// Total budget for a revoke drain. Well under max.poll.interval.ms (300s) so a slow
// drain never costs us group membership.
constexpr std::chrono::milliseconds kRevokeDrainBudget{20000};

std::string describe(const std::vector<RdKafka::TopicPartition*>& parts) {
    std::string s;
    for (const auto* p : parts) {
        if (!s.empty()) s += ",";
        s += p->topic() + ":" + std::to_string(p->partition());
    }
    return s.empty() ? "<none>" : s;
}

std::vector<int32_t> ids_of(const std::vector<RdKafka::TopicPartition*>& parts) {
    std::vector<int32_t> v;
    v.reserve(parts.size());
    for (const auto* p : parts) v.push_back(p->partition());
    return v;
}

bool is_cooperative(RdKafka::KafkaConsumer* c) {
    return c->rebalance_protocol() == "COOPERATIVE";
}

class Rebalancer : public RdKafka::RebalanceCb {
public:
    void rebalance_cb(RdKafka::KafkaConsumer* consumer, RdKafka::ErrorCode err,
                      std::vector<RdKafka::TopicPartition*>& partitions) override {
        if (err == RdKafka::ERR__ASSIGN_PARTITIONS) {
            on_assign(consumer, partitions);
        } else if (err == RdKafka::ERR__REVOKE_PARTITIONS) {
            on_revoke(consumer, partitions);
        } else {
            std::cerr << "rebalance error: " << RdKafka::err2str(err) << "\n";
            // Do not try to commit here. The assignment is already gone as far as
            // the coordinator is concerned, and a commit would be rejected or,
            // worse, land after the new owner started.
            auto ids = ids_of(partitions);
            for (int32_t p : ids) stop_partition(p);
            forget_partitions(ids);
            consumer->unassign();
            g_assigned_count.store(0, std::memory_order_release);
        }
    }

private:
    void on_assign(RdKafka::KafkaConsumer* consumer,
                   std::vector<RdKafka::TopicPartition*>& partitions) {
        std::cerr << "assign: " << describe(partitions) << "\n";

        // Clear any stale offset state before taking these partitions. We may be
        // getting back a partition we owned before; the old tracking is not valid
        // across the gap, and the committed offset is the only truth.
        forget_partitions(ids_of(partitions));

        RdKafka::Error* e = nullptr;
        if (is_cooperative(consumer)) {
            e = consumer->incremental_assign(partitions);
        } else {
            RdKafka::ErrorCode ec = consumer->assign(partitions);
            if (ec != RdKafka::ERR_NO_ERROR) {
                std::cerr << "assign: " << RdKafka::err2str(ec) << "\n";
                return;
            }
        }
        if (e) {
            std::cerr << "incremental_assign: " << e->str() << "\n";
            delete e;
            return;
        }

        for (const auto* p : partitions) start_partition(p->partition());
        g_assigned_count.fetch_add(static_cast<int>(partitions.size()), std::memory_order_acq_rel);
    }

    void on_revoke(RdKafka::KafkaConsumer* consumer,
                   std::vector<RdKafka::TopicPartition*>& partitions) {
        std::cerr << "revoke: " << describe(partitions) << "\n";
        auto t0 = std::chrono::steady_clock::now();
        auto ids = ids_of(partitions);

        // 1. stop feeding. Workers finish what they hold, take nothing new.
        for (int32_t p : ids) stop_partition(p);

        // 2. wait for in-flight. Share the budget across partitions so one slow
        // partition cannot eat the whole window and starve the others' commits.
        auto per_partition = ids.empty() ? kRevokeDrainBudget : kRevokeDrainBudget / ids.size();
        bool all_idle = true;
        for (int32_t p : ids) {
            if (!await_partition_idle(p, per_partition)) {
                all_idle = false;
                std::cerr << "revoke: partition " << p << " did not drain in time\n";
            }
        }

        // 3. commit synchronously, BEFORE releasing. offsets.cpp commits only
        // contiguous completed offsets, so a partition that failed to drain
        // commits up to its last gap-free record and the rest is replayed by the
        // new owner. Replay is safe; a gap-ahead commit would not be.
        if (!commit_partitions_sync(consumer, ids)) {
            // The new owner will replay from the last successful commit. Noisy but
            // correct, which is the tradeoff this whole ordering is built around.
            std::cerr << "revoke: sync commit failed, expect replay\n";
        }

        // 4. release.
        RdKafka::Error* e = nullptr;
        if (is_cooperative(consumer)) {
            e = consumer->incremental_unassign(partitions);
        } else {
            consumer->unassign();
        }
        if (e) {
            std::cerr << "incremental_unassign: " << e->str() << "\n";
            delete e;
        }

        forget_partitions(ids);

        int n = g_assigned_count.fetch_sub(static_cast<int>(partitions.size()),
                                           std::memory_order_acq_rel) -
                static_cast<int>(partitions.size());
        if (n < 0) g_assigned_count.store(0, std::memory_order_release);

        auto ms = std::chrono::duration_cast<std::chrono::milliseconds>(
                      std::chrono::steady_clock::now() - t0)
                      .count();
        std::cerr << "revoke: released in " << ms << "ms drained=" << (all_idle ? "yes" : "partial")
                  << "\n";
    }
};

Rebalancer g_rebalancer;

}  // namespace

RdKafka::RebalanceCb* rebalance_cb() { return &g_rebalancer; }

bool has_assignment() { return g_assigned_count.load(std::memory_order_acquire) > 0; }

}  // namespace dlp
