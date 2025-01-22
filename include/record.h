// include/record.h
#pragma once

#include <cstdint>
#include <cstring>
#include <string>
#include <string_view>
#include <vector>

namespace dlp {

// Wire format is a length-prefixed binary blob. Not self-describing on purpose:
// both ends are built from this header, and we want a fixed cost per record.
//
//   u32 key_len | key
//   i64 timestamp_ms (little endian)
//   u32 payload_len | payload
//   u16 header_count | { u32 name_len | name | u32 value_len | value } * n
//
// Key doubles as the partition key, so it must be stable for the lifetime of an
// entity (see producer/partitioner.cpp).
struct Record {
    std::string key;
    int64_t timestamp = 0;  // ms since epoch, event time not ingest time
    std::string payload;
    std::vector<std::pair<std::string, std::string>> headers;
};

namespace detail {

inline void put_u16(std::string& out, uint16_t v) {
    out.append(reinterpret_cast<const char*>(&v), sizeof(v));
}
inline void put_u32(std::string& out, uint32_t v) {
    out.append(reinterpret_cast<const char*>(&v), sizeof(v));
}
inline void put_i64(std::string& out, int64_t v) {
    out.append(reinterpret_cast<const char*>(&v), sizeof(v));
}
inline void put_bytes(std::string& out, std::string_view s) {
    put_u32(out, static_cast<uint32_t>(s.size()));
    out.append(s.data(), s.size());
}

// Cursor over the input buffer. Every read bounds-checks; a short or corrupt
// record must fail cleanly rather than run off the end of a Kafka payload.
struct Cursor {
    const char* p;
    const char* end;
    bool ok = true;

    template <typename T>
    T fixed() {
        T v{};
        if (!ok || static_cast<size_t>(end - p) < sizeof(T)) {
            ok = false;
            return v;
        }
        std::memcpy(&v, p, sizeof(T));
        p += sizeof(T);
        return v;
    }

    std::string_view bytes() {
        uint32_t n = fixed<uint32_t>();
        if (!ok || static_cast<size_t>(end - p) < n) {
            ok = false;
            return {};
        }
        std::string_view v(p, n);
        p += n;
        return v;
    }
};

}  // namespace detail

// Appends to out so callers can reuse one buffer across a produce batch.
inline void serialize(const Record& r, std::string& out) {
    out.clear();
    detail::put_bytes(out, r.key);
    detail::put_i64(out, r.timestamp);
    detail::put_bytes(out, r.payload);
    detail::put_u16(out, static_cast<uint16_t>(r.headers.size()));
    for (const auto& h : r.headers) {
        detail::put_bytes(out, h.first);
        detail::put_bytes(out, h.second);
    }
}

inline std::string serialize(const Record& r) {
    std::string out;
    // Rough reserve: avoids the two or three reallocs a typical record triggers.
    out.reserve(r.key.size() + r.payload.size() + 32);
    serialize(r, out);
    return out;
}

// Returns false on truncated/garbage input; r is left partially filled.
inline bool deserialize(const char* data, size_t len, Record& r) {
    detail::Cursor c{data, data + len};

    std::string_view key = c.bytes();
    int64_t ts = c.fixed<int64_t>();
    std::string_view payload = c.bytes();
    uint16_t nh = c.fixed<uint16_t>();
    if (!c.ok) return false;

    r.key.assign(key);
    r.timestamp = ts;
    r.payload.assign(payload);
    r.headers.clear();
    r.headers.reserve(nh);
    for (uint16_t i = 0; i < nh; ++i) {
        std::string_view name = c.bytes();
        std::string_view value = c.bytes();
        if (!c.ok) return false;
        r.headers.emplace_back(std::string(name), std::string(value));
    }
    return c.p == c.end;
}

inline bool deserialize(std::string_view buf, Record& r) {
    return deserialize(buf.data(), buf.size(), r);
}

inline std::string_view header(const Record& r, std::string_view name) {
    for (const auto& h : r.headers) {
        if (h.first == name) return h.second;
    }
    return {};
}

}  // namespace dlp
