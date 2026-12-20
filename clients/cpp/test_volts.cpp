#include "volts.hpp"

#include <cassert>
#include <iostream>

int main() {
    auto frame = volts::golden_welcome_frame();
    assert(!frame.empty());
    auto payload = volts::decode_welcome_payload(frame);
    assert(payload.find("\"WELCOME\"") != std::string::npos);
    std::cout << "cpp_volts_conformance_ok payload_bytes=" << payload.size() << "\n";
    return 0;
}