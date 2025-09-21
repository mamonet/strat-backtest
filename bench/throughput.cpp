// bench/throughput.cpp
// Records/sec across batch sizes. Sweeps batch.num.messages and the app-level
// batch to find where the curve flattens, which is where extra batching only
// buys latency.
//
//   KAFKA_BROKERS=... KAFKA_TOPIC=bench.throughput ./bench_throughput --seconds 20

#include "config.h"

#include <rdkafkacpp.h>

#include <algorithm>
#include <atomic>
#include <chrono>
#include <cstdio>
#include <cstdlib>
#include <memory>
#include <string>
#include <vector>

namespace {

using clk = std::chrono::steady_clock;

std::atomic<uint64_t> g_delivered{0};
std::atomic<uint64_t> g_failed{0};

// Counting only. Anything expensive here shows up as producer backpressure,
// since the callback runs on the poll thread.
class CountingDr : public RdKafka::DeliveryReportCb {
public:
    void dr_cb(RdKafka::Message& m) override {
        if (m.err() == RdKafka::ERR_NO_ERROR) {
            g_delivered.fetch_add(1, std::memory_order_relaxed);
        } else {
            g_failed.fetch_add(1, std::memory_order_relaxed);
        }
    }
};

struct Result {
    std::size_t batch;
    double records_per_sec;
    double mb_per_sec;
    uint64_t delivered;
    uint64_t failed;
};

// One fixed payload reused for every produce. RD_KAFKA_MSG_F_COPY makes librdkafka
// take its own copy, so the bench measures the client, not our allocator.
const std::string& payload(std::size_t bytes) {
    static std::string buf(bytes, 'x');
    if (buf.size() != bytes) buf.assign(bytes, 'x');
    return buf;
}

std::string key_for(uint64_t i) {
    // Realistic key cardinality: per-entity ordering means keys repeat.
    return "entity-" + std::to_string(i % 10000);
}

Result run_one(const dlp::Config& cfg, std::size_t batch, int seconds, std::size_t payload_bytes) {
    std::string err;
    std::unique_ptr<RdKafka::Conf> conf(RdKafka::Conf::create(RdKafka::Conf::CONF_GLOBAL));

    conf->set("bootstrap.servers", cfg.brokers, err);
    conf->set("acks", cfg.acks, err);
    conf->set("linger.ms", "5", err);
    conf->set("compression.codec", "lz4", err);
    conf->set("batch.num.messages", std::to_string(batch), err);
    conf->set("queue.buffering.max.messages", "1000000", err);
    if (!cfg.security_protocol.empty()) {
        conf->set("security.protocol", cfg.security_protocol, err);
        conf->set("sasl.mechanism", cfg.sasl_mechanism, err);
        conf->set("sasl.username", cfg.sasl_username, err);
        conf->set("sasl.password", cfg.sasl_password, err);
    }

    CountingDr dr;
    conf->set("dr_cb", &dr, err);

    std::unique_ptr<RdKafka::Producer> p(RdKafka::Producer::create(conf.get(), err));
    if (!p) {
        std::fprintf(stderr, "producer create failed: %s\n", err.c_str());
        std::exit(1);
    }

    g_delivered.store(0);
    g_failed.store(0);

    const std::string& body = payload(payload_bytes);
    const clk::time_point start = clk::now();
    const auto deadline = start + std::chrono::seconds(seconds);

    uint64_t produced = 0;
    while (clk::now() < deadline) {
        for (std::size_t i = 0; i < batch; ++i) {
            const std::string k = key_for(produced);
            RdKafka::ErrorCode ec = p->produce(
                cfg.topic, RdKafka::Topic::PARTITION_UA,
                RdKafka::Producer::RK_MSG_COPY,
                const_cast<char*>(body.data()), body.size(),
                k.data(), k.size(), 0, nullptr);

            if (ec == RdKafka::ERR__QUEUE_FULL) {
                // Local queue full is the honest signal that the broker is the
                // bottleneck. Serve delivery reports and retry rather than drop.
                p->poll(100);
                --i;
                continue;
            }
            if (ec != RdKafka::ERR_NO_ERROR) {
                g_failed.fetch_add(1, std::memory_order_relaxed);
                continue;
            }
            ++produced;
        }
        p->poll(0);
    }

    // Flush before timing ends: unflushed records are not throughput.
    p->flush(30'000);

    const double secs = std::chrono::duration<double>(clk::now() - start).count();
    const uint64_t ok = g_delivered.load();

    Result r;
    r.batch = batch;
    r.delivered = ok;
    r.failed = g_failed.load();
    r.records_per_sec = static_cast<double>(ok) / secs;
    r.mb_per_sec = r.records_per_sec * static_cast<double>(payload_bytes) / (1024.0 * 1024.0);
    return r;
}

int flag_int(int argc, char** argv, const char* name, int fallback) {
    const std::string want = std::string("--") + name;
    for (int i = 1; i + 1 < argc; ++i) {
        if (want == argv[i]) return std::atoi(argv[i + 1]);
    }
    return fallback;
}

}  // namespace

int main(int argc, char** argv) {
    dlp::Config cfg = dlp::load_config(argc, argv);
    cfg.validate_producer();

    const int seconds = flag_int(argc, argv, "seconds", 15);
    const std::size_t payload_bytes =
        static_cast<std::size_t>(flag_int(argc, argv, "payload", 512));

    const std::vector<std::size_t> batches = {1, 10, 100, 500, 1000, 5000, 10000};

    std::printf("topic=%s payload=%zuB acks=%s window=%ds\n\n",
                cfg.topic.c_str(), payload_bytes, cfg.acks.c_str(), seconds);
    std::printf("%10s %16s %12s %12s %8s\n",
                "batch", "records/sec", "MB/sec", "delivered", "failed");

    std::vector<Result> results;
    for (std::size_t b : batches) {
        Result r = run_one(cfg, b, seconds, payload_bytes);
        results.push_back(r);
        std::printf("%10zu %16.0f %12.2f %12llu %8llu\n",
                    r.batch, r.records_per_sec, r.mb_per_sec,
                    static_cast<unsigned long long>(r.delivered),
                    static_cast<unsigned long long>(r.failed));
        std::fflush(stdout);
    }

    const auto best = std::max_element(
        results.begin(), results.end(),
        [](const Result& a, const Result& b) { return a.records_per_sec < b.records_per_sec; });

    // Knee, not peak: the smallest batch within 5% of best is the one to ship,
    // because everything past it pays latency for noise.
    const double threshold = best->records_per_sec * 0.95;
    for (const Result& r : results) {
        if (r.records_per_sec >= threshold) {
            std::printf("\nknee: batch=%zu at %.0f rec/s (peak %.0f at batch=%zu)\n",
                        r.batch, r.records_per_sec, best->records_per_sec, best->batch);
            break;
        }
    }
    return 0;
}
