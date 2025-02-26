// producer/producer.cpp
//
// Publishes Records into the partitioned commit log. Produce is async: rdkafka
// queues the message and the delivery-report callback fires later from poll().
//
// Two things changed from the first cut:
//  1. Batching is configured explicitly (linger + batch size + compression) instead
//     of taking library defaults. Per-record round trips waste the broker.
//  2. produce() returning QUEUE_FULL is treated as backpressure, not an error. The
//     local queue is bounded on purpose; when it fills, the right move is to stop
//     accepting work and serve the delivery queue until it drains.

#include <librdkafka/rdkafkacpp.h>

#include <atomic>
#include <csignal>
#include <cstdlib>
#include <iostream>
#include <string>

#include "record.h"

namespace {

std::atomic<bool> g_running{true};

void on_signal(int) { g_running.store(false, std::memory_order_relaxed); }

const char* env_or(const char* name, const char* fallback) {
    const char* v = std::getenv(name);
    return (v && *v) ? v : fallback;
}

class DeliveryReporter : public RdKafka::DeliveryReportCb {
public:
    void dr_cb(RdKafka::Message& msg) override {
        if (msg.err()) {
            ++failed_;
            if (failed_ < 20) {
                std::cerr << "delivery failed: " << msg.errstr() << "\n";
            }
            return;
        }
        ++delivered_;
    }
    uint64_t delivered() const { return delivered_; }
    uint64_t failed() const { return failed_; }

private:
    uint64_t delivered_ = 0;
    uint64_t failed_ = 0;
};

class EventLogger : public RdKafka::EventCb {
public:
    void event_cb(RdKafka::Event& ev) override {
        if (ev.type() == RdKafka::Event::EVENT_ERROR) {
            std::cerr << "kafka error: " << RdKafka::err2str(ev.err()) << " " << ev.str() << "\n";
        }
    }
};

struct Args {
    std::string brokers;
    std::string topic;
    int count = 1000;
    int linger_ms = 20;
};

bool parse_args(int argc, char** argv, Args& a) {
    a.brokers = env_or("DLP_BROKERS", "");
    a.topic = env_or("DLP_TOPIC", "");
    a.linger_ms = std::atoi(env_or("DLP_LINGER_MS", "20"));

    for (int i = 1; i < argc; ++i) {
        std::string arg = argv[i];
        auto next = [&](std::string& dst) {
            if (i + 1 >= argc) return false;
            dst = argv[++i];
            return true;
        };
        std::string v;
        if (arg == "--brokers") {
            if (!next(a.brokers)) return false;
        } else if (arg == "--topic") {
            if (!next(a.topic)) return false;
        } else if (arg == "--count") {
            if (!next(v)) return false;
            a.count = std::atoi(v.c_str());
        } else if (arg == "--linger-ms") {
            if (!next(v)) return false;
            a.linger_ms = std::atoi(v.c_str());
        } else {
            std::cerr << "unknown arg: " << arg << "\n";
            return false;
        }
    }
    return !a.brokers.empty() && !a.topic.empty();
}

bool configure(RdKafka::Conf* conf, const Args& args, RdKafka::DeliveryReportCb* dr,
               RdKafka::EventCb* evl, std::string& err) {
    auto set = [&](const char* k, const std::string& v) {
        if (conf->set(k, v, err) != RdKafka::Conf::CONF_OK) {
            std::cerr << "conf " << k << ": " << err << "\n";
            return false;
        }
        return true;
    };

    if (!set("bootstrap.servers", args.brokers)) return false;
    if (!set("client.id", env_or("HOSTNAME", "dlp-producer"))) return false;

    // Batching. linger.ms is the knob that trades tail latency for throughput:
    // rdkafka waits up to this long collecting records for the same partition
    // before sending. 0 means one request per record, which is what kills a
    // producer under load.
    if (!set("linger.ms", std::to_string(args.linger_ms))) return false;
    if (!set("batch.num.messages", "10000")) return false;
    if (!set("batch.size", "1048576")) return false;  // 1 MiB per partition batch
    if (!set("compression.type", env_or("DLP_COMPRESSION", "lz4"))) return false;

    // Bounded local queue. This is the backpressure boundary: once these limits are
    // hit, produce() returns QUEUE_FULL rather than growing memory without limit.
    if (!set("queue.buffering.max.messages", "200000")) return false;
    if (!set("queue.buffering.max.kbytes", "262144")) return false;  // 256 MiB

    // In-order retries. Without idempotence, a retry after a partial failure can
    // reorder records within a partition and undo the ordering the partitioner buys.
    if (!set("enable.idempotence", "true")) return false;

    if (conf->set("dr_cb", dr, err) != RdKafka::Conf::CONF_OK) return false;
    if (conf->set("event_cb", evl, err) != RdKafka::Conf::CONF_OK) return false;
    return true;
}

// Produce with backpressure. On QUEUE_FULL we poll (which serves delivery reports
// and frees queue slots) and retry the same record. We never drop and never spin
// without polling, since only poll() drains the queue.
bool produce_blocking(RdKafka::Producer* p, const std::string& topic, const std::string& key,
                      const std::string& payload) {
    for (;;) {
        RdKafka::ErrorCode ec = p->produce(topic, RdKafka::Topic::PARTITION_UA,
                                           RdKafka::Producer::RK_MSG_COPY,
                                           const_cast<char*>(payload.data()), payload.size(),
                                           key.data(), key.size(), 0, nullptr, nullptr);
        if (ec == RdKafka::ERR_NO_ERROR) return true;

        if (ec == RdKafka::ERR__QUEUE_FULL) {
            // Blocking here is correct: it pushes the stall back to whatever feeds
            // this loop instead of buffering unbounded in this process.
            p->poll(100);
            if (!g_running.load(std::memory_order_relaxed)) return false;
            continue;
        }

        if (ec == RdKafka::ERR_MSG_SIZE_TOO_LARGE) {
            std::cerr << "record over message.max.bytes, dropping key=" << key << "\n";
            return false;  // retrying cannot help
        }

        std::cerr << "produce failed: " << RdKafka::err2str(ec) << "\n";
        return false;
    }
}

}  // namespace

int main(int argc, char** argv) {
    Args args;
    if (!parse_args(argc, argv, args)) {
        std::cerr << "usage: producer --brokers <list> --topic <name> [--count N] [--linger-ms N]\n";
        return 2;
    }

    std::signal(SIGINT, on_signal);
    std::signal(SIGTERM, on_signal);

    std::string err;
    std::unique_ptr<RdKafka::Conf> conf(RdKafka::Conf::create(RdKafka::Conf::CONF_GLOBAL));
    DeliveryReporter dr;
    EventLogger evl;
    if (!configure(conf.get(), args, &dr, &evl, err)) return 1;

    std::unique_ptr<RdKafka::Producer> producer(RdKafka::Producer::create(conf.get(), err));
    if (!producer) {
        std::cerr << "producer create: " << err << "\n";
        return 1;
    }

    dlp::Record rec;
    rec.headers.emplace_back("source", "dlp-producer");
    std::string buf;
    uint64_t queued = 0;

    for (int i = 0; i < args.count && g_running.load(std::memory_order_relaxed); ++i) {
        rec.key = "entity-" + std::to_string(i % 64);
        rec.timestamp = static_cast<int64_t>(i);
        rec.payload = "log line " + std::to_string(i);
        dlp::serialize(rec, buf);

        if (produce_blocking(producer.get(), args.topic, rec.key, buf)) ++queued;

        // Non-blocking poll on the happy path keeps delivery reports flowing without
        // adding latency; produce_blocking() does the waiting when it needs to.
        producer->poll(0);
    }

    // flush() polls internally until the queue is empty or the timeout expires.
    // Anything still queued after this was not durably written.
    producer->flush(60 * 1000);
    int undelivered = producer->outq_len();
    if (undelivered > 0) {
        std::cerr << "warning: " << undelivered << " messages undelivered at exit\n";
    }

    std::cerr << "queued=" << queued << " delivered=" << dr.delivered()
              << " failed=" << dr.failed() << "\n";
    return (dr.failed() == 0 && undelivered == 0) ? 0 : 1;
}
