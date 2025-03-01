// consumer/src/consume.cpp
//
// Consumer-group member. Subscribes, polls, deserializes, hands records to processing.
//
// Adds shutdown. On Kubernetes a rolling update sends SIGTERM and then SIGKILLs after
// terminationGracePeriodSeconds. Exiting from the signal handler abandons in-flight
// work and leaves the group without leaving cleanly, so the partitions sit unowned
// until session.timeout.ms expires. Instead the handler only flips a flag; the loop
// finishes what it has, then calls close(), which leaves the group and triggers an
// immediate rebalance so another replica picks the partitions up in seconds.

#include <librdkafka/rdkafkacpp.h>

#include <atomic>
#include <chrono>
#include <csignal>
#include <cstdlib>
#include <iostream>
#include <memory>
#include <string>

#include "record.h"

namespace dlp {

void process_record(const Record& rec, int32_t partition, int64_t offset);
void drain_inflight();  // process.cpp: block until queued work is done

namespace {

std::atomic<bool> g_running{true};

// Async-signal-safe: set a flag, nothing else. No logging, no locks, no rdkafka.
void on_signal(int) { g_running.store(false, std::memory_order_relaxed); }

const char* env_or(const char* name, const char* fallback) {
    const char* v = std::getenv(name);
    return (v && *v) ? v : fallback;
}

struct Options {
    std::string brokers;
    std::string topic;
    std::string group_id;
    int drain_ms = 15000;
};

bool load_options(Options& o) {
    o.brokers = env_or("DLP_BROKERS", "");
    o.topic = env_or("DLP_TOPIC", "");
    o.group_id = env_or("DLP_GROUP_ID", "dlp-consumer");
    o.drain_ms = std::atoi(env_or("DLP_DRAIN_MS", "15000"));
    return !o.brokers.empty() && !o.topic.empty();
}

bool configure(RdKafka::Conf* conf, const Options& o, std::string& err) {
    auto set = [&](const char* k, const std::string& v) {
        if (conf->set(k, v, err) != RdKafka::Conf::CONF_OK) {
            std::cerr << "conf " << k << ": " << err << "\n";
            return false;
        }
        return true;
    };

    if (!set("bootstrap.servers", o.brokers)) return false;
    if (!set("group.id", o.group_id)) return false;
    if (!set("client.id", env_or("HOSTNAME", "dlp-consumer"))) return false;
    if (!set("auto.offset.reset", "earliest")) return false;
    if (!set("fetch.min.bytes", "16384")) return false;
    if (!set("fetch.wait.max.ms", "100")) return false;

    // session.timeout.ms is how long the group waits before declaring this member
    // dead. Keep the pod's terminationGracePeriodSeconds above drain_ms so a clean
    // close beats the SIGKILL; the close itself makes the timeout irrelevant.
    if (!set("session.timeout.ms", "30000")) return false;
    if (!set("max.poll.interval.ms", "300000")) return false;
    return true;
}

bool handle(RdKafka::Message* msg) {
    switch (msg->err()) {
        case RdKafka::ERR_NO_ERROR:
            break;
        case RdKafka::ERR__TIMED_OUT:
        case RdKafka::ERR__PARTITION_EOF:
            return false;
        default:
            std::cerr << "consume error: " << msg->errstr() << "\n";
            return false;
    }

    Record rec;
    if (!deserialize(static_cast<const char*>(msg->payload()), msg->len(), rec)) {
        std::cerr << "undeserializable record at " << msg->partition() << ":" << msg->offset() << "\n";
        return false;
    }
    if (const std::string* k = msg->key()) rec.key = *k;

    process_record(rec, msg->partition(), msg->offset());
    return true;
}

// Ordering matters here and is the whole point of this function:
//   1. stop pulling new records
//   2. finish the ones already handed to processing
//   3. close(), which commits and leaves the group
// Doing 3 before 2 would release partitions with work still running, and the
// replacement owner would replay from a stale offset.
void shutdown(RdKafka::KafkaConsumer* consumer, int drain_ms) {
    std::cerr << "shutdown: draining\n";
    auto t0 = std::chrono::steady_clock::now();

    drain_inflight();

    auto drained_ms = std::chrono::duration_cast<std::chrono::milliseconds>(
                          std::chrono::steady_clock::now() - t0)
                          .count();
    if (drained_ms > drain_ms) {
        std::cerr << "warning: drain took " << drained_ms << "ms, over budget " << drain_ms << "ms\n";
    }

    // Blocks until the group has been left. Without it the coordinator waits out
    // session.timeout.ms before reassigning, and this partition stalls that long.
    RdKafka::ErrorCode ec = consumer->close();
    if (ec != RdKafka::ERR_NO_ERROR) {
        std::cerr << "close: " << RdKafka::err2str(ec) << "\n";
    }
    std::cerr << "shutdown: closed after " << drained_ms << "ms drain\n";
}

}  // namespace
}  // namespace dlp

int main() {
    dlp::Options opts;
    if (!dlp::load_options(opts)) {
        std::cerr << "DLP_BROKERS and DLP_TOPIC must be set\n";
        return 2;
    }

    std::signal(SIGINT, dlp::on_signal);
    std::signal(SIGTERM, dlp::on_signal);

    std::string err;
    std::unique_ptr<RdKafka::Conf> conf(RdKafka::Conf::create(RdKafka::Conf::CONF_GLOBAL));
    if (!dlp::configure(conf.get(), opts, err)) return 1;

    std::unique_ptr<RdKafka::KafkaConsumer> consumer(RdKafka::KafkaConsumer::create(conf.get(), err));
    if (!consumer) {
        std::cerr << "consumer create: " << err << "\n";
        return 1;
    }

    RdKafka::ErrorCode ec = consumer->subscribe({opts.topic});
    if (ec != RdKafka::ERR_NO_ERROR) {
        std::cerr << "subscribe: " << RdKafka::err2str(ec) << "\n";
        return 1;
    }
    std::cerr << "subscribed topic=" << opts.topic << " group=" << opts.group_id << "\n";

    uint64_t processed = 0;
    while (dlp::g_running.load(std::memory_order_relaxed)) {
        // Short poll timeout so a SIGTERM is noticed promptly instead of after a
        // full idle window.
        std::unique_ptr<RdKafka::Message> msg(consumer->consume(200));
        if (dlp::handle(msg.get())) ++processed;
    }

    dlp::shutdown(consumer.get(), opts.drain_ms);
    std::cerr << "processed=" << processed << "\n";
    return 0;
}
