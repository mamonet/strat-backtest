// consumer/src/consume.cpp
//
// Consumer-group member. Subscribes to the topic, polls, deserializes, and hands
// each record to processing. Group membership is what gives us horizontal scale:
// partitions are split across the group, and adding replicas adds throughput up to
// the partition count.

#include <librdkafka/rdkafkacpp.h>

#include <cstdlib>
#include <iostream>
#include <memory>
#include <string>

#include "record.h"

namespace dlp {

// Implemented in process.cpp.
void process_record(const Record& rec, int32_t partition, int64_t offset);

namespace {

const char* env_or(const char* name, const char* fallback) {
    const char* v = std::getenv(name);
    return (v && *v) ? v : fallback;
}

struct Options {
    std::string brokers;
    std::string topic;
    std::string group_id;
};

bool load_options(Options& o) {
    o.brokers = env_or("DLP_BROKERS", "");
    o.topic = env_or("DLP_TOPIC", "");
    o.group_id = env_or("DLP_GROUP_ID", "dlp-consumer");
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

    // Start at the beginning for a brand new group; an existing group resumes from
    // its committed offsets and ignores this.
    if (!set("auto.offset.reset", "earliest")) return false;

    // Fetch tuning: wait a little to fill a fetch rather than round trip per record.
    if (!set("fetch.min.bytes", "16384")) return false;
    if (!set("fetch.wait.max.ms", "100")) return false;
    return true;
}

// Returns false if the message was not a record (EOF, timeout, error).
bool handle(RdKafka::Message* msg) {
    switch (msg->err()) {
        case RdKafka::ERR_NO_ERROR:
            break;
        case RdKafka::ERR__TIMED_OUT:
            return false;  // normal: no data within the poll window
        case RdKafka::ERR__PARTITION_EOF:
            return false;  // caught up on this partition
        default:
            std::cerr << "consume error: " << msg->errstr() << "\n";
            return false;
    }

    Record rec;
    if (!deserialize(static_cast<const char*>(msg->payload()), msg->len(), rec)) {
        // Poison record. Skipping keeps the partition moving; a real deployment
        // routes these to a dead-letter topic instead of dropping them.
        std::cerr << "undeserializable record at " << msg->partition() << ":" << msg->offset() << "\n";
        return false;
    }

    // The message key is authoritative for partitioning; the payload copy should
    // match but we do not depend on it.
    if (const std::string* k = msg->key()) rec.key = *k;

    process_record(rec, msg->partition(), msg->offset());
    return true;
}

}  // namespace
}  // namespace dlp

int main() {
    dlp::Options opts;
    if (!dlp::load_options(opts)) {
        std::cerr << "DLP_BROKERS and DLP_TOPIC must be set\n";
        return 2;
    }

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
    for (;;) {
        // consume() also drives group management (heartbeats, rebalance callbacks),
        // so the loop has to keep calling it even when there is no data.
        std::unique_ptr<RdKafka::Message> msg(consumer->consume(500));
        if (dlp::handle(msg.get())) ++processed;

        if ((processed % 10000) == 0 && processed > 0) {
            std::cerr << "processed=" << processed << "\n";
        }
    }

    return 0;
}
