// producer/producer.cpp
//
// Publishes Records into the partitioned commit log. Produce is async: rdkafka
// queues the message and the delivery-report callback fires later from poll().

#include <librdkafka/rdkafkacpp.h>

#include <atomic>
#include <csignal>
#include <cstdlib>
#include <cstring>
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

// Delivery reports are the only place a produce actually succeeds or fails.
// A produce() that returns OK means "queued", nothing more.
class DeliveryReporter : public RdKafka::DeliveryReportCb {
public:
    void dr_cb(RdKafka::Message& msg) override {
        if (msg.err()) {
            ++failed_;
            std::cerr << "delivery failed key=" << key_of(msg) << " err=" << msg.errstr() << "\n";
            return;
        }
        ++delivered_;
    }

    uint64_t delivered() const { return delivered_; }
    uint64_t failed() const { return failed_; }

private:
    static std::string key_of(const RdKafka::Message& msg) {
        const std::string* k = msg.key();
        return k ? *k : std::string("<null>");
    }

    uint64_t delivered_ = 0;
    uint64_t failed_ = 0;
};

class EventLogger : public RdKafka::EventCb {
public:
    void event_cb(RdKafka::Event& ev) override {
        switch (ev.type()) {
            case RdKafka::Event::EVENT_ERROR:
                std::cerr << "kafka error: " << RdKafka::err2str(ev.err()) << " " << ev.str() << "\n";
                break;
            case RdKafka::Event::EVENT_LOG:
                std::cerr << "kafka log [" << ev.severity() << "] " << ev.fac() << ": " << ev.str() << "\n";
                break;
            default:
                break;
        }
    }
};

struct Args {
    std::string brokers;
    std::string topic;
    int count = 1000;
};

bool parse_args(int argc, char** argv, Args& a) {
    // Brokers/creds default from env so nothing sensitive lands in argv or a manifest.
    a.brokers = env_or("DLP_BROKERS", "");
    a.topic = env_or("DLP_TOPIC", "");

    for (int i = 1; i < argc; ++i) {
        std::string arg = argv[i];
        auto next = [&](std::string& dst) {
            if (i + 1 >= argc) return false;
            dst = argv[++i];
            return true;
        };
        if (arg == "--brokers") {
            if (!next(a.brokers)) return false;
        } else if (arg == "--topic") {
            if (!next(a.topic)) return false;
        } else if (arg == "--count") {
            std::string v;
            if (!next(v)) return false;
            a.count = std::atoi(v.c_str());
        } else {
            std::cerr << "unknown arg: " << arg << "\n";
            return false;
        }
    }
    return !a.brokers.empty() && !a.topic.empty();
}

}  // namespace

int main(int argc, char** argv) {
    Args args;
    if (!parse_args(argc, argv, args)) {
        std::cerr << "usage: producer --brokers <list> --topic <name> [--count N]\n"
                  << "       (or set DLP_BROKERS / DLP_TOPIC)\n";
        return 2;
    }

    std::signal(SIGINT, on_signal);
    std::signal(SIGTERM, on_signal);

    std::string err;
    std::unique_ptr<RdKafka::Conf> conf(RdKafka::Conf::create(RdKafka::Conf::CONF_GLOBAL));

    DeliveryReporter dr;
    EventLogger evl;
    if (conf->set("bootstrap.servers", args.brokers, err) != RdKafka::Conf::CONF_OK ||
        conf->set("dr_cb", &dr, err) != RdKafka::Conf::CONF_OK ||
        conf->set("event_cb", &evl, err) != RdKafka::Conf::CONF_OK) {
        std::cerr << "conf: " << err << "\n";
        return 1;
    }
    conf->set("client.id", env_or("HOSTNAME", "dlp-producer"), err);

    std::unique_ptr<RdKafka::Producer> producer(RdKafka::Producer::create(conf.get(), err));
    if (!producer) {
        std::cerr << "producer create: " << err << "\n";
        return 1;
    }

    dlp::Record rec;
    rec.headers.emplace_back("source", "dlp-producer");
    std::string buf;

    for (int i = 0; i < args.count && g_running.load(std::memory_order_relaxed); ++i) {
        rec.key = "entity-" + std::to_string(i % 64);
        rec.timestamp = static_cast<int64_t>(i);
        rec.payload = "log line " + std::to_string(i);
        dlp::serialize(rec, buf);

        // Key is passed separately from the payload: the broker-side partition
        // assignment is driven by it, and consumers get it back on the message.
        RdKafka::ErrorCode ec = producer->produce(
            args.topic, RdKafka::Topic::PARTITION_UA, RdKafka::Producer::RK_MSG_COPY,
            const_cast<char*>(buf.data()), buf.size(), rec.key.data(), rec.key.size(),
            /*timestamp*/ 0, /*headers*/ nullptr, /*opaque*/ nullptr);

        if (ec != RdKafka::ERR_NO_ERROR) {
            std::cerr << "produce failed: " << RdKafka::err2str(ec) << "\n";
        }

        // Serves the delivery-report queue. Without this the callbacks never run.
        producer->poll(0);
    }

    // Block until the queue drains so the delivery counts below mean something.
    producer->flush(30 * 1000);
    if (producer->outq_len() > 0) {
        std::cerr << "warning: " << producer->outq_len() << " messages undelivered at exit\n";
    }

    std::cerr << "delivered=" << dr.delivered() << " failed=" << dr.failed() << "\n";
    return dr.failed() == 0 ? 0 : 1;
}
