// consumer/include/partitioner.h
#pragma once

// key -> partition. Implementation lives in producer/partitioner.cpp; the header
// sits here because the consumer side and tests/ both need the mapping to reason
// about which partition owns a key.
//
// The hash is part of the wire contract, not an implementation detail. Same key ->
// same partition, in every process, every language, every restart, or per-entity
// ordering breaks (two partitions holding one entity get consumed concurrently).
// Changing the hash or the partition count is a topic migration.

#include <cstddef>
#include <cstdint>
#include <string>

// Only install_partitioner needs the client library; keep tests free of it.
namespace RdKafka {
class Conf;
}

namespace dlp {

// FNV-1a 64. No seed, no per-process state, short enough to reimplement elsewhere.
// Not std::hash: that is implementation defined and can differ across stdlib
// versions for the same bytes.
uint64_t hash_key(const char* data, size_t len);

// Returns [0, partition_count). partition_count <= 0 or a null key yields
// RdKafka::Topic::PARTITION_UA, which tells rdkafka to spread the record: no key
// means no ordering was requested.
//
// NOTE: an empty (but non-null) key is a real key and must hash normally, per
// tests/test_partitioner.cpp. producer/partitioner.cpp currently short-circuits
// key_len == 0 to PARTITION_UA; reconcile there, not by relaxing this contract.
int32_t partition_for_key(const char* key, size_t key_len, int32_t partition_count);
int32_t partition_for_key(const std::string& key, int32_t partition_count);

// Independent restatement of the mapping, spelled out rather than delegating to
// partition_for_key. The stability test compares the two, so this must stay a
// separate literal implementation: calling through would assert only that a
// function equals itself. Basis and prime are pinned to the values in
// producer/partitioner.cpp.
inline int32_t reference_partition(const std::string& key, int32_t partition_count) {
    if (partition_count <= 0) return -1;

    uint64_t h = 1469598103934665603ULL;
    for (std::size_t i = 0; i < key.size(); ++i) {
        h ^= static_cast<uint64_t>(static_cast<unsigned char>(key[i]));
        h *= 1099511628211ULL;
    }
    return static_cast<int32_t>(h % static_cast<uint64_t>(partition_count));
}

// Installs the partitioner callback on a TOPIC conf, not the global conf.
bool install_partitioner(RdKafka::Conf* topic_conf, std::string& err);

}  // namespace dlp
