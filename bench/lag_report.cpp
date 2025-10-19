// bench/lag_report.cpp
// Consumer lag over time under load. Produces above the consumer's drain rate for
// a while, then stops, and samples lag throughout.
//
// The point: lag rising during overload is the log doing its job as a buffer. The
// producer never blocks and nothing is dropped; the backlog is deferred work.
// What matters is that lag drains back to ~0 afterwards, and the drain slope tells
// you the spare capacity you have (and how many replicas a burst needs).
//
//   KAFKA_BROKERS=... KAFKA_TOPIC=bench.lag ./bench_lag_report --load 60 --drain 120

#include "config.h"
#include "lag.h"

#include <rdkafkacpp.h>

#include <atomic>
#include <chrono>
#include <cstdio>
#include <cstdlib>
#include <memory>
#include <string>
#include <thread>
#include <vector>

namespace {

using clk = std::chrono::steady_clock;

std::atomic<bool> g_producing{true};
std::atomic<uint64_t> g_produced{0};
std::atomic<uint64_t> g_consumed{0};

struct Sample {
    double t_sec;
    int64_t lag;
    double produce_rate;
    double consume_rate;
    int partitions;
};

void apply_security(RdKafka::Conf* conf, const dlp::Config& cfg) {
    std::string err;
    conf->set("bootstrap.servers", cfg.brokers, err);
    if (!cfg.security_protocol.empty()) {
        conf->set("security.protocol", cfg.security_protocol, err);
        conf->set("sasl.mechanism", cfg.sasl_mechanism, err);
        conf->set("sasl.username", cfg.sasl_username, err);
        conf->set("sasl.password", cfg.sasl_password, err);
    }
}

int flag_int(int argc, char** argv, const char* name, int fallback) {
    const std::string want = std::string("--") + name;
    for (int i = 1; i + 1 < argc; ++i) {
        if (want == argv[i]) return std::atoi(argv[i + 1]);
    }
    return fallback;
}

// Sustained overload at a fixed rate. No pacing off consumer progress: the whole
// point is to outrun it.
void produce_loop(const dlp::Config& cfg, int rate, std::size_t payload_bytes) {
    std::string err;
    std::unique_ptr<RdKafka::Conf> conf(RdKafka::Conf::create(RdKafka::Conf::CONF_GLOBAL));
    apply_security(conf.get(), cfg);
    conf->set("acks", cfg.acks, err);
    conf->set("linger.ms", "5", err);
    conf->set("queue.buffering.max.messages", "2000000", err);

    std::unique_ptr<RdKafka::Producer> p(RdKafka::Producer::create(conf.get(), err));
    if (!p) return;

    const std::string body(payload_bytes, 'x');
    const auto interval = std::chrono::nanoseconds(1'000'000'000LL / std::max(rate, 1));
    auto next = clk::now();
    uint64_t i = 0;

    while (g_producing.load(std::memory_order_relaxed)) {
        const std::string key = "entity-" + std::to_string(i % 10000);
        RdKafka::ErrorCode ec = p->produce(
            cfg.topic, RdKafka::Topic::PARTITION_UA,
            RdKafka::Producer::RK_MSG_COPY,
            const_cast<char*>(body.data()), body.size(),
            key.data(), key.size(), 0, nullptr);
        if (ec == RdKafka::ERR_NO_ERROR) {
            g_produced.fetch_add(1, std::memory_order_relaxed);
            ++i;
        } else if (ec == RdKafka::ERR__QUEUE_FULL) {
            p->poll(10);
            continue;
        }
        p->poll(0);
        next += interval;
        std::this_thread::sleep_until(next);
    }
    p->flush(15'000);
}

}  // namespace

int main(int argc, char** argv) {
    dlp::Config cfg = dlp::load_config(argc, argv);
    cfg.validate_consumer();

    const int load_sec = flag_int(argc, argv, "load", 60);
    const int drain_sec = flag_int(argc, argv, "drain", 120);
    const int rate = flag_int(argc, argv, "rate", 50000);
    const int work_us = flag_int(argc, argv, "work-us", 50);  // simulated per-record cost
    const std::size_t payload_bytes =
        static_cast<std::size_t>(flag_int(argc, argv, "payload", 512));

    std::string err;
    std::unique_ptr<RdKafka::Conf> conf(RdKafka::Conf::create(RdKafka::Conf::CONF_GLOBAL));
    apply_security(conf.get(), cfg);
    conf->set("group.id", cfg.group_id, err);
    conf->set("enable.auto.commit", "false", err);
    conf->set("auto.offset.reset", "latest", err);

    std::unique_ptr<RdKafka::KafkaConsumer> consumer(
        RdKafka::KafkaConsumer::create(conf.get(), err));
    if (!consumer) {
        std::fprintf(stderr, "consumer create failed: %s\n", err.c_str());
        return 1;
    }
    consumer->subscribe({cfg.topic});

    std::atomic<bool> consuming{true};
    std::thread reader([&] {
        std::size_t in_batch = 0;
        while (consuming.load(std::memory_order_relaxed)) {
            std::unique_ptr<RdKafka::Message> m(consumer->consume(200));
            if (!m || m->err() != RdKafka::ERR_NO_ERROR) continue;

            // Stand-in for real per-record work; this is what makes the consumer
            // slower than the producer.
            if (work_us > 0) std::this_thread::sleep_for(std::chrono::microseconds(work_us));
            g_consumed.fetch_add(1, std::memory_order_relaxed);

            // Commit after processing, in batches. Same ordering as production:
            // never commit ahead of work that has not finished.
            if (++in_batch >= cfg.batch_size) {
                consumer->commitSync();
                in_batch = 0;
            }
        }
        consumer->commitSync();
    });

    std::thread writer(produce_loop, std::cref(cfg), rate, payload_bytes);

    std::vector<Sample> samples;
    const clk::time_point start = clk::now();
    uint64_t last_p = 0, last_c = 0;
    auto last_t = start;

    std::printf("%8s %12s %14s %14s %6s %s\n",
                "t(s)", "lag", "produce/s", "consume/s", "parts", "phase");

    const int total_sec = load_sec + drain_sec;
    for (int tick = 0; tick < total_sec; ++tick) {
        std::this_thread::sleep_for(std::chrono::seconds(1));

        if (tick == load_sec) {
            g_producing.store(false);  // burst ends, drain begins
        }

        const auto now = clk::now();
        const uint64_t p = g_produced.load(), c = g_consumed.load();
        const double dt = std::chrono::duration<double>(now - last_t).count();

        std::vector<dlp::PartitionLag> lags = dlp::query_lag(consumer.get(), 5000);

        Sample s;
        s.t_sec = std::chrono::duration<double>(now - start).count();
        s.lag = dlp::total_lag(lags);
        s.produce_rate = static_cast<double>(p - last_p) / dt;
        s.consume_rate = static_cast<double>(c - last_c) / dt;
        s.partitions = static_cast<int>(lags.size());
        samples.push_back(s);

        std::printf("%8.0f %12lld %14.0f %14.0f %6d %s\n",
                    s.t_sec, static_cast<long long>(s.lag),
                    s.produce_rate, s.consume_rate, s.partitions,
                    (tick < load_sec) ? "load" : "drain");
        std::fflush(stdout);

        last_p = p;
        last_c = c;
        last_t = now;
    }

    consuming.store(false);
    reader.join();
    writer.join();
    consumer->close();

    int64_t peak = 0;
    double peak_at = 0.0;
    for (const Sample& s : samples) {
        if (s.lag > peak) { peak = s.lag; peak_at = s.t_sec; }
    }
    const int64_t final_lag = samples.empty() ? 0 : samples.back().lag;

    std::printf("\npeak lag %lld at t=%.0fs, final lag %lld\n",
                static_cast<long long>(peak), peak_at, static_cast<long long>(final_lag));
    std::printf("produced %llu, consumed %llu\n",
                static_cast<unsigned long long>(g_produced.load()),
                static_cast<unsigned long long>(g_consumed.load()));

    // Drain slope over the recovery window is the headroom number: peak lag
    // divided by it is how long a burst of that size takes to clear.
    if (final_lag > peak / 10) {
        std::printf("lag did not drain: consumer is under-provisioned for this rate, "
                    "add replicas (up to the partition count)\n");
    } else if (peak_at > 0.0) {
        const double drain_span = samples.back().t_sec - peak_at;
        if (drain_span > 0.0) {
            std::printf("drained %lld records in %.0fs (%.0f rec/s of headroom)\n",
                        static_cast<long long>(peak - final_lag), drain_span,
                        static_cast<double>(peak - final_lag) / drain_span);
        }
    }
    return 0;
}
