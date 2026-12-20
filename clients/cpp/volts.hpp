#pragma once

#include "../../crates/volts-ffi/include/volts.h"

#include <cstring>
#include <stdexcept>
#include <string>
#include <vector>

namespace volts {

inline std::vector<uint8_t> golden_welcome_frame() {
    std::vector<uint8_t> buf(4096);
    auto n = volts_golden_welcome_frame(buf.data(), buf.size());
    if (n < 0) {
        throw std::runtime_error(volts_last_error());
    }
    buf.resize(static_cast<size_t>(n));
    return buf;
}

inline std::string decode_welcome_payload(const std::vector<uint8_t>& frame) {
    std::vector<uint8_t> payload(8192);
    auto n = volts_decode_frame(frame.data(), frame.size(), payload.data(), payload.size());
    if (n < 0) {
        throw std::runtime_error(volts_last_error());
    }
    payload.resize(static_cast<size_t>(n));
    payload.push_back('\0');
    if (volts_validate_welcome_json(reinterpret_cast<const char*>(payload.data())) != 0) {
        throw std::runtime_error(volts_last_error());
    }
    return std::string(reinterpret_cast<const char*>(payload.data()));
}

}  // namespace volts