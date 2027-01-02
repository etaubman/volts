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

/// Owning copy of one JSON frame. Strings absent from the wire are empty.
/// Parse json for the complete document or the achieved durability on an ACK.
struct Frame {
    std::string op, rid, sid, key, level, offset, json;
};

/// Non-owning view of one frame. Valid only for the duration of a {@link Session::visit} callback.
struct FrameView {
    std::string_view op, rid, sid, key, level, offset, json;
};

/// Move-only, blocking session with one caller at a time. Construction
/// completes the opening handshake. Destruction closes the native handle.
///
/// Local failures throw std::runtime_error. Embedded NUL bytes in input
/// strings throw std::invalid_argument. Broker refusals arrive via next().
class Session {
    std::unique_ptr<volts_session, decltype(&volts_session_close)> session_;

    Session(volts_session* handle, decltype(&volts_session_close) close)
        : session_(handle, close) {}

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
    /// The positive timeout applies separately to open and each I/O call.
    explicit Session(const std::string& url, uint32_t timeout_ms = 5000,
                     const std::optional<std::string>& token = std::nullopt)
        : session_(volts_session_open(text(url), token ? text(*token) : nullptr, timeout_ms),
                   &volts_session_close) {
        if (!session_) throw std::runtime_error(volts_last_error());
    }

    /// Opt in to negotiated application reads and queries.
    struct Application {};
    Session(Application, const std::string& url, uint32_t timeout_ms = 5000,
            const std::optional<std::string>& token = std::nullopt)
        : session_(volts_session_open_dx(text(url), token ? text(*token) : nullptr, timeout_ms),
                   &volts_session_close) {
        if (!session_) throw std::runtime_error(volts_last_error());
    }

    /// Require changefeed v1. A refused HELLO retains its JSON in what().
    static Session open_streams(const std::string& url, uint32_t timeout_ms = 5000,
                                const std::optional<std::string>& token = std::nullopt) {
        auto* handle = volts_session_open_streams(text(url), token ? text(*token) : nullptr, timeout_ms);
        if (!handle) throw std::runtime_error(volts_last_error());
        return Session(handle, &volts_session_close);
    }

    bool supports(const std::string& name) const {
        const auto result = volts_session_supports(session_.get(), text(name));
        check(result);
        return result == 1;
    }

    /// Read the matching GET_RESULT or ERROR via next().
    void get(const std::string& rid, const std::string& topic, const std::string& key) {
        check(volts_session_get(session_.get(), text(rid), text(topic), text(key)));
    }

    /// Send a negotiated application request. fields excludes op and rid.
    void read(const std::string& op, const std::string& rid, const std::string& fields) {
        check(volts_session_read(session_.get(), text(op), text(rid), text(fields)));
    }

    /// Copy the original WELCOME frame, including negotiated limits.
    std::string welcome() const {
        const auto* json = volts_session_welcome(session_.get());
        if (!json) throw std::runtime_error(volts_last_error());
        return json;
    }

    /// Request a snapshot followed by live changes. Match the reply by rid,
    /// then collect ROWS for sid through its SNAPSHOT_END.
    void subscribe(const std::string& rid, const std::string& sid, const std::string& topic,
                   const std::optional<std::string>& filter = std::nullopt) {
        check(volts_session_subscribe(session_.get(), text(rid), text(sid), text(topic),
                                      filter ? text(*filter) : nullptr));
    }

    /// Send a complete JSON object. Match ACK or ERROR by rid even when
    /// a subscription receives the change before the command reply.
    void publish(const std::string& rid, const std::string& topic, const std::string& key,
                 const std::string& data_json) {
        check(volts_session_publish(session_.get(), text(rid), text(topic), text(key), text(data_json)));
    }

    /// Write a JSON command. All replies remain available via next().
    void send(const std::string& frame_json) {
        check(volts_session_send(session_.get(), text(frame_json)));
    }

    /// Read in wire order. An idle timeout returns std::nullopt and leaves
    /// the session open. A pending write may already have committed.
    std::optional<Frame> next() {
        volts_frame frame{};
        auto result = volts_session_next(session_.get(), &frame);
        check(result);
        if (!result) return std::nullopt;
        // Copy all borrowed strings before the next native read can invalidate them.
        return Frame{frame.op, frame.rid, frame.sid, frame.key, frame.level, frame.offset, frame.json};
    }

    /// Invoke `fn` with a borrowed frame view. Do not retain the views or call read/close
    /// reentrantly from inside the callback. Returns false on idle timeout.
    template <class Fn>
    bool visit(Fn&& fn) {
        volts_frame frame{};
        auto result = volts_session_next(session_.get(), &frame);
        check(result);
        if (!result) return false;
        fn(FrameView{frame.op, frame.rid, frame.sid, frame.key, frame.level, frame.offset, frame.json});
        return true;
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

/// Decode a binary frame and validate the payload's WELCOME operation.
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
