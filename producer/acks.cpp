// producer/acks.cpp
//
// Durability wiring. A write is durable when it is on disk on enough replicas that
// losing any one broker cannot lose it. That needs two settings that only work as a
// pair:
//
//   acks=all              producer waits for all in-sync replicas to ack
//   min.insync.replicas   broker-side floor on how many "all" has to mean
//
// acks=all alone is not enough: if the ISR has shrunk to one replica, "all" is one
// replica, and that ack is worth nothing. min.insync.replicas=2 on a 3x topic makes
// the broker reject the write instead of accepting an unsafe one. Set it on the
// topic (or broker default); it is listed here so the pairing is visible in one place.

#include <librdkafka/rdkafkacpp.h>

#include <chrono>
#include <condition_variable>
#include <mutex>
#include <string>

namespace dlp {

// Applied to the global conf before Producer::create.
bool configure_durability(RdKafka::Conf* conf, std::string& err) {
    auto set = [&](const char* k, const char* v) {
        return conf->set(k, v, err) == RdKafka::Conf::CONF_OK;
    };

    // Wait for the full ISR, not just the leader. acks=1 acknowledges on the leader
    // alone, so an unreplicated leader failure silently loses acknowledged writes.
    if (!set("acks", "all")) return false;

    // Idempotent producer: dedupes broker-side retries by producer id + sequence, so
    // a retry after a timed-out ack does not append the record twice, and retries
    // stay in order within a partition.
    if (!set("enable.idempotence", "true")) return false;

    // Retry long enough to ride out a leader election. delivery.timeout.ms is the
    // real deadline: total time from produce() to a delivery report, retries included.
    if (!set("retries", "2147483647")) return false;
    if (!set("retry.backoff.ms", "100")) return false;
    if (!set("delivery.timeout.ms", "120000")) return false;
    if (!set("request.timeout.ms", "30000")) return false;

    // Idempotence caps this at 5 anyway; stated so a future edit does not raise it
    // and reintroduce reordering on retry.
    if (!set("max.in.flight.requests.per.connection", "5")) return false;
    return true;
}

// Tracks outstanding produces so a caller can block until they are acknowledged.
// Counting a write as "done" at produce() time is the common mistake: produce()
// only means the record is in the local queue, and the local queue is lost if the
// process dies. Only the delivery report proves the ISR took it.
class DurableWriter : public RdKafka::DeliveryReportCb {
public:
    void on_produced() {
        std::lock_guard<std::mutex> lk(mu_);
        ++inflight_;
    }

    void dr_cb(RdKafka::Message& msg) override {
        {
            std::lock_guard<std::mutex> lk(mu_);
            --inflight_;
            if (msg.err()) {
                ++failed_;
                last_err_ = msg.errstr();
            } else {
                ++durable_;
            }
        }
        cv_.notify_all();
    }

    // Blocks until every produced record has a delivery report or the deadline hits.
    // Caller must be polling the producer on another thread, or use await_with_poll.
    bool await(std::chrono::milliseconds timeout) {
        std::unique_lock<std::mutex> lk(mu_);
        return cv_.wait_for(lk, timeout, [this] { return inflight_ == 0; });
    }

    // Single-threaded variant: poll drives the callbacks, so we cannot just sleep.
    bool await_with_poll(RdKafka::Producer* p, std::chrono::milliseconds timeout) {
        auto deadline = std::chrono::steady_clock::now() + timeout;
        for (;;) {
            {
                std::lock_guard<std::mutex> lk(mu_);
                if (inflight_ == 0) break;
            }
            if (std::chrono::steady_clock::now() >= deadline) return false;
            p->poll(50);
        }
        return failed_ == 0;
    }

    uint64_t durable() const { return durable_; }
    uint64_t failed() const { return failed_; }
    const std::string& last_error() const { return last_err_; }

private:
    mutable std::mutex mu_;
    std::condition_variable cv_;
    uint64_t inflight_ = 0;
    uint64_t durable_ = 0;
    uint64_t failed_ = 0;
    std::string last_err_;
};

// Produce and do not return until the record is acknowledged by the ISR. Slow by
// design; use it for control-plane records and checkpoints, not the bulk stream.
// Bulk traffic should produce async and check the aggregate counters at flush time.
bool produce_durable(RdKafka::Producer* p, DurableWriter& w, const std::string& topic,
                     const std::string& key, const std::string& payload,
                     std::chrono::milliseconds timeout, std::string& err) {
    RdKafka::ErrorCode ec = p->produce(topic, RdKafka::Topic::PARTITION_UA,
                                       RdKafka::Producer::RK_MSG_COPY,
                                       const_cast<char*>(payload.data()), payload.size(),
                                       key.data(), key.size(), 0, nullptr, nullptr);
    if (ec != RdKafka::ERR_NO_ERROR) {
        err = RdKafka::err2str(ec);
        return false;
    }
    w.on_produced();

    if (!w.await_with_poll(p, timeout)) {
        // Timed out or the ISR rejected it. NOT_ENOUGH_REPLICAS here means
        // min.insync.replicas was not met: the cluster is degraded and correctly
        // refused the write. Do not retry with weaker acks to "make it go through".
        err = w.last_error().empty() ? "durability wait timed out" : w.last_error();
        return false;
    }
    return true;
}

}  // namespace dlp
