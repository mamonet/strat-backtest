// bench/latency.cpp
// End-to-end produce -> consume latency, p50/p95/p99.
//
// The clock is embedded in the payload at produce time and read at consume time,
// so both sides must be the same process (or the same machine): a cross-host run
// measures clock skew, not latency.
//
//   KAFKA_BROKERS=... KAFKA_TOPIC=bench.latency ./bench_latency --count 50000

#include "config.h"

#include <rdkafkacpp.h>

#include <algorithm>
#include <atomic>
#include <chrono>
#include <cmath>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <memory>
#include <string>
#include <thread>
#include <vector>

namespace {

using clk = std::chrono::steady_clock;

struct Stamped {
    int64_t sent_ns;
    uint64_t seq;
};

std::atomic<bool> g_done{false};

double percentile(std::vector<double>& v, double p) {
    if (v.empty()) return 0.0;
    // Nearest-rank on the sorted sample.
    const std::size_t idx = static_cast<std::size_t>(
        std::ceil(p / 100.0 * static_cast<double>(v.size()))) - 1;
    return v[std::min(idx, v.size() - 1)];
}

int64_t now_ns() {
    return std::chrono::duration_cast<std::chrono::nanoseconds>(
               clk::now().time_since_epoch()).count();
}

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

}  // namespace

int main(int argc, char** argv) {
    dlp::Config cfg = dlp::load_config(argc, argv);
    cfg.validate_producer();

    const int count = flag_int(argc, argv, "count", 20000);
    const int rate = flag_int(argc, argv, "rate", 5000);  // records/sec, paced
    const std::size_t pad = static_cast<std::size_t>(flag_int(argc, argv, "payload", 256));

    std::string err;

    // Producer: linger.ms=0. Batching is a throughput lever and it would show up
    // here as latency we did not cause.
    std::unique_ptr<RdKafka::Conf> pconf(RdKafka::Conf::create(RdKafka::Conf::CONF_GLOBAL));
    apply_security(pconf.get(), cfg);
    pconf->set("acks", cfg.acks, err);
    pconf->set("linger.ms", "0", err);
    std::unique_ptr<RdKafka::Producer> producer(RdKafka::Producer::create(pconf.get(), err));
    if (!producer) {
        std::fprintf(stderr, "producer create failed: %s\n", err.c_str());
        return 1;
    }

    // Consumer: own group per run so the bench always starts at the end of the
    // log and never inherits a backlog from a previous run.
    std::unique_ptr<RdKafka::Conf> cconf(RdKafka::Conf::create(RdKafka::Conf::CONF_GLOBAL));
    apply_security(cconf.get(), cfg);
    cconf->set("group.id", "bench-latency-" + std::to_string(now_ns()), err);
    cconf->set("auto.offset.reset", "latest", err);
    cconf->set("enable.auto.commit", "false", err);
    cconf->set("fetch.wait.max.ms", "10", err);
    std::unique_ptr<RdKafka::KafkaConsumer> consumer(
        RdKafka::KafkaConsumer::create(cconf.get(), err));
    if (!consumer) {
        std::fprintf(stderr, "consumer create failed: %s\n", err.c_str());
        return 1;
    }
    consumer->subscribe({cfg.topic});

    std::vector<double> samples;
    samples.reserve(static_cast<std::size_t>(count));

    // Consume on its own thread; the produce loop must not be blocked by fetches.
    std::thread reader([&] {
        int received = 0;
        while (!g_done.load(std::memory_order_relaxed) && received < count) {
            std::unique_ptr<RdKafka::Message> m(consumer->consume(500));
            if (!m || m->err() != RdKafka::ERR_NO_ERROR) continue;
            if (m->len() < sizeof(Stamped)) continue;

            Stamped s{};
            std::memcpy(&s, m->payload(), sizeof(s));
            const double ms = static_cast<double>(now_ns() - s.sent_ns) / 1e6;
            if (ms >= 0.0) samples.push_back(ms);
            ++received;
        }
    });

    // Let the group settle before the first produce, or the initial records land
    // before the assignment and never get measured.
    std::this_thread::sleep_for(std::chrono::seconds(3));

    std::vector<char> buf(sizeof(Stamped) + pad, 'x');
    const auto interval = std::chrono::nanoseconds(1'000'000'000LL / std::max(rate, 1));
    auto next = clk::now();

    for (int i = 0; i < count; ++i) {
        Stamped s{now_ns(), static_cast<uint64_t>(i)};
        std::memcpy(buf.data(), &s, sizeof(s));

        const std::string key = "entity-" + std::to_string(i % 1000);
        RdKafka::ErrorCode ec = producer->produce(
            cfg.topic, RdKafka::Topic::PARTITION_UA,
            RdKafka::Producer::RK_MSG_COPY,
            buf.data(), buf.size(), key.data(), key.size(), 0, nullptr);
        if (ec == RdKafka::ERR__QUEUE_FULL) {
            producer->poll(50);
            --i;
            continue;
        }
        producer->poll(0);

        // Paced, not open loop. Flooding measures queue depth instead of latency.
        next += interval;
        std::this_thread::sleep_until(next);
    }

    producer->flush(10'000);
    std::this_thread::sleep_for(std::chrono::seconds(5));  // drain the tail
    g_done.store(true);
    reader.join();
    consumer->close();

    if (samples.empty()) {
        std::fprintf(stderr, "no samples: check topic and assignment\n");
        return 1;
    }

    std::sort(samples.begin(), samples.end());
    double sum = 0.0;
    for (double d : samples) sum += d;

    std::printf("samples=%zu of %d (rate=%d/s payload=%zuB acks=%s)\n",
                samples.size(), count, rate, buf.size(), cfg.acks.c_str());
    std::printf("mean %8.3f ms\n", sum / static_cast<double>(samples.size()));
    std::printf("p50  %8.3f ms\n", percentile(samples, 50));
    std::printf("p95  %8.3f ms\n", percentile(samples, 95));
    std::printf("p99  %8.3f ms\n", percentile(samples, 99));
    std::printf("max  %8.3f ms\n", samples.back());

    // Loss shows up as a short sample count, so report it rather than hiding it
    // in a percentile over whatever arrived.
    if (samples.size() < static_cast<std::size_t>(count)) {
        std::printf("missing %zu records\n",
                    static_cast<std::size_t>(count) - samples.size());
    }
    return 0;
}
