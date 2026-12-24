#pragma once

#if __has_include("volts.h")
#include "volts.h"
#else
#include "../../crates/volts-ffi/include/volts.h"
#endif

#include <memory>
#include <optional>
#include <stdexcept>
#include <string>
#include <vector>

namespace volts {

struct Frame {
    std::string op, rid, sid, key, level, offset, json;
};

// A move-only connection. Returned frames own their fields across subsequent reads.
class Session {
    std::unique_ptr<volts_session, decltype(&volts_session_close)> session_;

    static const char* text(const std::string& value) {
        if (value.find('\0') != std::string::npos) {
            throw std::invalid_argument("embedded NUL in Volts string");
        }
        return value.c_str();
    }

    static void check(int result) {
        if (result < 0) throw std::runtime_error(volts_last_error());
    }

public:
    explicit Session(const std::string& url, uint32_t timeout_ms = 5000,
                     const std::optional<std::string>& token = std::nullopt)
        : session_(volts_session_open(text(url), token ? text(*token) : nullptr, timeout_ms),
                   &volts_session_close) {
        if (!session_) throw std::runtime_error(volts_last_error());
    }

    std::string welcome() const {
        const auto* json = volts_session_welcome(session_.get());
        if (!json) throw std::runtime_error(volts_last_error());
        return json;
    }

    void subscribe(const std::string& rid, const std::string& sid, const std::string& topic,
                   const std::optional<std::string>& filter = std::nullopt) {
        check(volts_session_subscribe(session_.get(), text(rid), text(sid), text(topic),
                                      filter ? text(*filter) : nullptr));
    }

    void publish(const std::string& rid, const std::string& topic, const std::string& key,
                 const std::string& data_json) {
        check(volts_session_publish(session_.get(), text(rid), text(topic), text(key), text(data_json)));
    }

    void send(const std::string& frame_json) {
        check(volts_session_send(session_.get(), text(frame_json)));
    }

    std::optional<Frame> next() {
        volts_frame frame{};
        auto result = volts_session_next(session_.get(), &frame);
        check(result);
        if (!result) return std::nullopt;
        return Frame{frame.op, frame.rid, frame.sid, frame.key, frame.level, frame.offset, frame.json};
    }
};

namespace detail {

// The C API returns a signed length. Check errors before converting it to a size.
inline size_t checked_size(intptr_t n) {
    if (n < 0) {
        throw std::runtime_error(volts_last_error());
    }
    return static_cast<size_t>(n);
}

}  // namespace detail

inline std::vector<uint8_t> golden_welcome_frame() {
    std::vector<uint8_t> buf(4096);
    buf.resize(detail::checked_size(volts_golden_welcome_frame(buf.data(), buf.size())));
    return buf;
}

inline std::string decode_welcome_payload(const std::vector<uint8_t>& frame) {
    // The binary payload is length-delimited, but the JSON validator takes a C string.
    std::string payload(frame.size(), '\0');
    auto n = volts_decode_frame(frame.data(), frame.size(),
                                reinterpret_cast<uint8_t*>(payload.data()), payload.size());
    payload.resize(detail::checked_size(n));
    if (payload.find('\0') != std::string::npos) {
        throw std::runtime_error("embedded NUL in WELCOME payload");
    }
    if (volts_validate_welcome_json(payload.c_str()) != 0) {
        throw std::runtime_error(volts_last_error());
    }
    return payload;
}

}  // namespace volts
