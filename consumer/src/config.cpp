// consumer/src/config.cpp
#include "config.h"

#include <cstdlib>
#include <sstream>
#include <stdexcept>
#include <string>

namespace dlp {
namespace {

const char* env_or_null(const char* name) {
    const char* v = std::getenv(name);
    if (v == nullptr || *v == '\0') return nullptr;
    return v;
}

std::string env_str(const char* name) {
    const char* v = env_or_null(name);
    return v ? std::string(v) : std::string();
}

std::size_t parse_size(const std::string& s, const char* what) {
    try {
        long long n = std::stoll(s);
        if (n <= 0) throw std::out_of_range("non-positive");
        return static_cast<std::size_t>(n);
    } catch (const std::exception&) {
        throw std::runtime_error(std::string("bad value for ") + what + ": " + s);
    }
}

// --flag=value and --flag value both accepted.
bool take_flag(int argc, char** argv, int& i, const char* name, std::string& out) {
    const std::string arg = argv[i];
    const std::string prefix = std::string("--") + name;
    if (arg.rfind(prefix + "=", 0) == 0) {
        out = arg.substr(prefix.size() + 1);
        return true;
    }
    if (arg == prefix) {
        if (i + 1 >= argc) throw std::runtime_error(prefix + " needs a value");
        out = argv[++i];
        return true;
    }
    return false;
}

void require(const std::string& v, const char* field, const char* env) {
    if (v.empty()) {
        throw std::runtime_error(std::string("missing ") + field +
                                 " (set " + env + ")");
    }
}

}  // namespace

void Config::validate_consumer() const {
    require(brokers, "brokers", "KAFKA_BROKERS");
    require(group_id, "group id", "KAFKA_GROUP_ID");
    require(topic, "topic", "KAFKA_TOPIC");
    if (batch_size == 0) throw std::runtime_error("batch size must be > 0");
    if (worker_count == 0) throw std::runtime_error("worker count must be > 0");
    if (!sasl_mechanism.empty() && sasl_username.empty()) {
        throw std::runtime_error("SASL mechanism set but KAFKA_SASL_USERNAME empty");
    }
}

void Config::validate_producer() const {
    require(brokers, "brokers", "KAFKA_BROKERS");
    require(topic, "topic", "KAFKA_TOPIC");
    if (acks != "all" && acks != "1" && acks != "0") {
        throw std::runtime_error("acks must be one of all|1|0");
    }
}

std::string Config::describe() const {
    std::ostringstream os;
    os << "brokers=" << brokers
       << " group=" << group_id
       << " topic=" << topic
       << " batch=" << batch_size
       << " acks=" << acks
       << " workers=" << worker_count
       << " security=" << (security_protocol.empty() ? "PLAINTEXT" : security_protocol)
       << " sasl_user=" << (sasl_username.empty() ? "-" : sasl_username)
       << " sasl_pass=" << (sasl_password.empty() ? "-" : "<redacted>");
    return os.str();
}

// Precedence: env wins for brokers and credentials, so a CLI flag in a pod spec
// or a shell history entry can never override what the Secret injected. Tunables
// (topic, batch, workers, acks) take CLI as an override on top of env.
Config load_config(int argc, char** argv) {
    Config c;

    c.brokers = env_str("KAFKA_BROKERS");
    c.security_protocol = env_str("KAFKA_SECURITY_PROTOCOL");
    c.sasl_mechanism = env_str("KAFKA_SASL_MECHANISM");
    c.sasl_username = env_str("KAFKA_SASL_USERNAME");
    c.sasl_password = env_str("KAFKA_SASL_PASSWORD");

    c.group_id = env_str("KAFKA_GROUP_ID");
    c.topic = env_str("KAFKA_TOPIC");
    if (const char* v = env_or_null("BATCH_SIZE")) c.batch_size = parse_size(v, "BATCH_SIZE");
    if (const char* v = env_or_null("WORKER_COUNT"))
        c.worker_count = static_cast<unsigned>(parse_size(v, "WORKER_COUNT"));
    if (const char* v = env_or_null("PRODUCER_ACKS")) c.acks = v;

    for (int i = 1; i < argc; ++i) {
        std::string v;
        if (take_flag(argc, argv, i, "group-id", v)) { c.group_id = v; continue; }
        if (take_flag(argc, argv, i, "topic", v)) { c.topic = v; continue; }
        if (take_flag(argc, argv, i, "batch-size", v)) {
            c.batch_size = parse_size(v, "--batch-size");
            continue;
        }
        if (take_flag(argc, argv, i, "workers", v)) {
            c.worker_count = static_cast<unsigned>(parse_size(v, "--workers"));
            continue;
        }
        if (take_flag(argc, argv, i, "acks", v)) { c.acks = v; continue; }

        // Accepted but ignored when the env already set it. Rejecting outright
        // breaks local runs where no Secret is mounted.
        if (take_flag(argc, argv, i, "brokers", v)) {
            if (c.brokers.empty()) c.brokers = v;
            continue;
        }
        throw std::runtime_error("unknown flag: " + std::string(argv[i]));
    }

    return c;
}

}  // namespace dlp
