// include/config.h
#pragma once

#include <cstddef>
#include <cstdint>
#include <string>

namespace dlp {

// Runtime configuration for producer and consumer processes.
// Brokers and credentials are never defaulted here: they come from the
// environment (populated from a k8s Secret). A default would be a leaked
// endpoint at best and a leaked credential at worst.
struct Config {
    std::string brokers;        // KAFKA_BROKERS, required, no default
    std::string group_id;       // consumer group, required for consumers
    std::string topic;          // topic to produce to / consume from

    std::size_t batch_size = 500;   // records per fetch/commit batch
    std::string acks = "all";       // producer durability: all + min.insync.replicas
    unsigned worker_count = 4;      // worker threads; one owns a partition at a time

    // SASL/SSL bits, all from env only.
    std::string security_protocol;  // e.g. SASL_SSL, empty = PLAINTEXT
    std::string sasl_mechanism;     // e.g. SCRAM-SHA-512
    std::string sasl_username;
    std::string sasl_password;

    // Throws std::runtime_error naming the missing field.
    void validate_consumer() const;
    void validate_producer() const;

    // Redacted form for logs. Never log sasl_password.
    std::string describe() const;
};

// env first for brokers/creds, then CLI flags for the rest.
Config load_config(int argc, char** argv);

}  // namespace dlp
