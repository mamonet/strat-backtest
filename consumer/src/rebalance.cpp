// consumer/src/rebalance.cpp
//
// RebalanceCb. The group coordinator calls this from inside consume() whenever
// membership changes: a pod starts, stops, or is declared dead. Partitions are
// revoked from members and assigned to others.

#include <librdkafka/rdkafkacpp.h>

#include <atomic>
#include <iostream>
#include <string>
#include <vector>

namespace dlp {

// worker_pool.cpp
void start_partition(int32_t partition);
void stop_partition(int32_t partition);

namespace {

std::atomic<int> g_assigned_count{0};

std::string describe(const std::vector<RdKafka::TopicPartition*>& parts) {
    std::string s;
    for (const auto* p : parts) {
        if (!s.empty()) s += ",";
        s += p->topic() + ":" + std::to_string(p->partition());
    }
    return s.empty() ? "<none>" : s;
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
            // Anything else means the rebalance itself failed. Drop the assignment
            // so we are not holding partitions the coordinator thinks we lost.
            std::cerr << "rebalance error: " << RdKafka::err2str(err) << "\n";
            consumer->unassign();
            g_assigned_count.store(0, std::memory_order_release);
        }
    }

private:
    void on_assign(RdKafka::KafkaConsumer* consumer,
                   std::vector<RdKafka::TopicPartition*>& partitions) {
        std::cerr << "assign: " << describe(partitions) << "\n";

        // Cooperative assigns only the delta, so it is incremental; eager replaces
        // the whole assignment. Calling the wrong one is a protocol error.
        RdKafka::Error* e = nullptr;
        if (is_cooperative(consumer)) {
            e = consumer->incremental_assign(partitions);
        } else {
            RdKafka::ErrorCode ec = consumer->assign(partitions);
            if (ec != RdKafka::ERR_NO_ERROR) std::cerr << "assign: " << RdKafka::err2str(ec) << "\n";
        }
        if (e) {
            std::cerr << "incremental_assign: " << e->str() << "\n";
            delete e;
            return;
        }

        // One worker per partition. Started after the assign so the worker never
        // sees records for a partition it has not been told it owns.
        for (const auto* p : partitions) start_partition(p->partition());
        g_assigned_count.fetch_add(static_cast<int>(partitions.size()), std::memory_order_acq_rel);
    }

    void on_revoke(RdKafka::KafkaConsumer* consumer,
                   std::vector<RdKafka::TopicPartition*>& partitions) {
        std::cerr << "revoke: " << describe(partitions) << "\n";

        for (const auto* p : partitions) stop_partition(p->partition());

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

        int n = g_assigned_count.fetch_sub(static_cast<int>(partitions.size()),
                                           std::memory_order_acq_rel);
        if (n < 0) g_assigned_count.store(0, std::memory_order_release);
    }
};

Rebalancer g_rebalancer;

}  // namespace

RdKafka::RebalanceCb* rebalance_cb() { return &g_rebalancer; }

// Readiness probe reads this: ready means connected AND holding partitions.
// A member with zero partitions is doing no work and should not take traffic.
bool has_assignment() { return g_assigned_count.load(std::memory_order_acquire) > 0; }

}  // namespace dlp
