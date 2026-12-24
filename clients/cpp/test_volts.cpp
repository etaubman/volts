#include "volts.hpp"

#include <cassert>
#include <iostream>
#include <type_traits>

int main() {
    static_assert(std::is_move_constructible_v<volts::Session>);
    static_assert(!std::is_copy_constructible_v<volts::Session>);
    try {
        volts::Session session("ws://localhost", 0);
        assert(false && "zero timeout must be rejected");
    } catch (const std::runtime_error& error) {
        assert(std::string(error.what()).find("timeout") != std::string::npos);
    }

    auto frame = volts::golden_welcome_frame();
    assert(!frame.empty());
    auto payload = volts::decode_welcome_payload(frame);
    assert(payload.find("\"WELCOME\"") != std::string::npos);
    std::cout << "cpp_volts_conformance_ok payload_bytes=" << payload.size() << "\n";
    return 0;
}
