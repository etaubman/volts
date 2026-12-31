#include "volts.hpp"

#include <chrono>
#include <cstdlib>
#include <iostream>
#include <unistd.h>

int main() try {
    const auto url = std::getenv("VOLTS_WS_URL");
    volts::Session session(url ? url : "ws://127.0.0.1:9000/v1/ws");
    const auto now = std::chrono::system_clock::now().time_since_epoch().count();
    const auto key = "CPP-" + std::to_string(getpid()) + "-" + std::to_string(now);
    const auto read = [&] {
        for (int i = 0; i < 8; ++i) {
            auto frame = session.next();
            if (!frame) break;
            if (frame->op == "HEARTBEAT") continue;
            if (frame->op == "ERROR" || frame->op == "GAP" || frame->op == "END")
                throw std::runtime_error(frame->json);
            std::cout << frame->json << '\n';
            return *frame;
        }
        throw std::runtime_error("Read timed out");
    };

    session.publish("reading", "config", key, R"({"sensor":"sensor-a","revision":72.30,"ttl":72.32})");
    auto ack = read();
    if (ack.op != "ACK" || ack.rid != "reading" || ack.level != "APPLIED" || ack.offset.empty())
        throw std::runtime_error("Missing reading receipt");
    std::cout << "Config " << key << " applied at " << ack.offset << '\n';
} catch (const std::exception& error) {
    std::cerr << error.what() << '\n';
    return 1;
}
