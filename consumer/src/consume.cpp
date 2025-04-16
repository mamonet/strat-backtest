// consumer/src/consume.cpp
//
// Consumer-group member: subscribe, poll, process, commit.
//
// At-least-once contract, stated once here because everything else depends on it:
//
//   A record's offset is committed only AFTER processing and the downstream write
//   for that record have completed. Never before, never automatically.
//
// enable.auto.commit is off for exactly this reason. Auto-commit fires on a timer
// against whatever has been polled, so a crash between the commit and the actual
// work loses records outright, which is unrecoverable. Committing after means the
// other failure mode: a crash after the write but before the commit replays those
// records on restart. That is a duplicate, and duplicates are survivable because
// the downstream write is keyed and idempotent (forward.cpp) with a bounded dedup
// set in front of it (dedup.cpp).
//
// So: duplicates are expected and handled, loss is not tolerated. Any change that
// moves a commit earlier breaks the contract, no matter how much lag it saves.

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
void drain_inflight();

// offsets.cpp
void note_processed(int32_t partition, int64_t offset);
bool commit_ready(RdKafka::KafkaConsumer* consumer, bool force);

// rebalance.cpp
RdKafka::RebalanceCb* rebalance_cb();

namespace {

std::atomic<bool> g_running{true};

void on_signal(int) { g_running.store(false, std::memory_order_relaxed); }

const char* env_or(const char* name, const char* fallback) {
    const char* v = std::getenv(name);
    return (v && *v) ? v : fallback;
}

struct Options {
    std::string brokers;
    std::string topic;
    std::string group_id;
    int commit_interval_ms = 5000;
    int drain_ms = 15000;
};

bool load_options(Options& o) {
    o.brokers = env_or("DLP_BROKERS", "");
    o.topic = env_or("DLP_TOPIC", "");
    o.group_id = env_or("DLP_GROUP_ID", "dlp-consumer");
    o.commit_interval_ms = std::atoi(env_or("DLP_COMMIT_INTERVAL_MS", "5000"));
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
    if (!set("session.timeout.ms", "30000")) return false;
    if (!set("max.poll.interval.ms", "300000")) return false;

    // The contract, in config form. Both must stay off: enable.auto.offset.store
    // would have rdkafka mark offsets as it delivers them, which is the same bug
    // one level down.
    if (!set("enable.auto.commit", "false")) return false;
    if (!set("enable.auto.offset.store", "false")) return false;

    // Cooperative rebalancing: only the partitions actually moving get revoked,
    // so an unrelated scale-up does not stop every partition on this member.
    if (!set("partition.assignment.strategy", "cooperative-sticky")) return false;

    if (conf->set("rebalance_cb", rebalance_cb(), err) != RdKafka::Conf::CONF_OK) {
        std::cerr << "conf rebalance_cb: " << err << "\n";
        return false;
    }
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
        // Still counts as processed: the offset must advance or the partition wedges
        // on this record forever.
        note_processed(msg->partition(), msg->offset());
        return false;
    }
    if (const std::string* k = msg->key()) rec.key = *k;

    process_record(rec, msg->partition(), msg->offset());

    // Marks the offset eligible for commit. offsets.cpp decides what is actually
    // safe to commit; it will not commit past unfinished work.
    note_processed(msg->partition(), msg->offset());
    return true;
}

void shutdown(RdKafka::KafkaConsumer* consumer, int drain_ms) {
    std::cerr << "shutdown: draining\n";
    auto t0 = std::chrono::steady_clock::now();

    drain_inflight();
    commit_ready(consumer, /*force=*/true);  // sync commit of everything finished

    auto ms = std::chrono::duration_cast<std::chrono::milliseconds>(
                  std::chrono::steady_clock::now() - t0)
                  .count();
    if (ms > drain_ms) {
        std::cerr << "warning: drain took " << ms << "ms, over budget " << drain_ms << "ms\n";
    }

    RdKafka::ErrorCode ec = consumer->close();
    if (ec != RdKafka::ERR_NO_ERROR) std::cerr << "close: " << RdKafka::err2str(ec) << "\n";
    std::cerr << "shutdown: closed after " << ms << "ms\n";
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

    auto next_commit = std::chrono::steady_clock::now() +
                       std::chrono::milliseconds(opts.commit_interval_ms);
    uint64_t processed = 0;

    while (dlp::g_running.load(std::memory_order_relaxed)) {
        std::unique_ptr<RdKafka::Message> msg(consumer->consume(200));
        if (dlp::handle(msg.get())) ++processed;

        // Periodic async commit. Batching commits keeps the coordinator traffic down;
        // the cost of a longer interval is only more replay after a crash, never loss.
        auto now = std::chrono::steady_clock::now();
        if (now >= next_commit) {
            dlp::commit_ready(consumer.get(), /*force=*/false);
            next_commit = now + std::chrono::milliseconds(opts.commit_interval_ms);
        }
    }

    dlp::shutdown(consumer.get(), opts.drain_ms);
    std::cerr << "processed=" << processed << "\n";
    return 0;
}
