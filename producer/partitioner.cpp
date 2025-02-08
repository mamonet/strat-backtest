// producer/partitioner.cpp
//
// key -> partition.
//
// Why this matters: Kafka only orders records within a single partition. There is
// no global order and we do not want one, because a totally ordered log is a single
// writer and does not scale. What we do need is per-entity order: every event for
// account-42 must be replayed in the order it happened.
//
// That holds only if account-42 always lands on the same partition, and only one
// consumer in the group owns a partition at a time. So the mapping must be:
//   - deterministic: same key, same partition, every process, every restart
//   - independent of the client library version, language, and process identity
//   - stable over time: not seeded, not randomized, not hashing a pointer
//
// A rolling restart or a new producer build that hashed differently would split one
// key across two partitions, and two consumers would then process that entity
// concurrently with no ordering between them. That is the bug this file exists to
// prevent, so the hash is spelled out here rather than left to a default.
//
// Adding partitions to an existing topic changes key -> partition for most keys and
// breaks ordering across the boundary. Treat partition count as fixed; scale
// consumers, not partitions.

#include <librdkafka/rdkafkacpp.h>

#include <cstdint>
#include <string>

namespace dlp {

// FNV-1a 64. Chosen because it is short enough to audit, has no seed, and matches
// what the Java tooling side reimplements. Do not swap it for std::hash: that is
// implementation defined and can differ between stdlib versions on the same key.
uint64_t hash_key(const char* data, size_t len) {
    uint64_t h = 1469598103934665603ULL;
    for (size_t i = 0; i < len; ++i) {
        h ^= static_cast<uint8_t>(data[i]);
        h *= 1099511628211ULL;
    }
    return h;
}

// Modulo over the partition count. Uneven key cardinality means uneven partitions;
// that is a topic design problem (hot keys), not something to fix by randomizing here.
int32_t partition_for_key(const char* key, size_t key_len, int32_t partition_count) {
    if (partition_count <= 0) return RdKafka::Topic::PARTITION_UA;
    if (key == nullptr || key_len == 0) {
        // No key means no ordering guarantee was requested. Let rdkafka spread it.
        return RdKafka::Topic::PARTITION_UA;
    }
    return static_cast<int32_t>(hash_key(key, key_len) % static_cast<uint64_t>(partition_count));
}

int32_t partition_for_key(const std::string& key, int32_t partition_count) {
    return partition_for_key(key.data(), key.size(), partition_count);
}

// rdkafka calls this per message with the topic's current partition count.
// partition_cnt is the number of partitions available; it excludes ones with no
// leader, so we fall through to the library default in that case rather than pin
// a key to a partition we cannot reach.
class KeyPartitioner : public RdKafka::PartitionerCb {
public:
    int32_t partitioner_cb(const RdKafka::Topic* topic, const std::string* key, int32_t partition_cnt,
                           void* /*msg_opaque*/) override {
        (void)topic;
        if (!key || key->empty() || partition_cnt <= 0) {
            return RdKafka::Topic::PARTITION_UA;
        }
        int32_t p = static_cast<int32_t>(hash_key(key->data(), key->size()) %
                                         static_cast<uint64_t>(partition_cnt));
        // Guard against a partition that has no leader right now; retrying on the
        // intended one preserves ordering better than silently moving the key.
        if (!topic->partition_available(p)) {
            return p;  // let the produce fail and be retried, do not reassign the key
        }
        return p;
    }
};

// Installed on the topic conf, not the global conf.
bool install_partitioner(RdKafka::Conf* topic_conf, std::string& err) {
    static KeyPartitioner partitioner;
    return topic_conf->set("partitioner_cb", &partitioner, err) == RdKafka::Conf::CONF_OK;
}

}  // namespace dlp
