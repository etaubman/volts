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

    for (std::string id : {"a", "b", "c"}) {
        std::string status = id == "c" ? "OFFLINE" : "ONLINE";
        auto reading = "{\"site\":\"" + key + "\",\"status\":\"" + status + "\"}";
        session.publish(id, "sensors", key + "-" + id, reading);
        auto ack = read();
        if (ack.op != "ACK" || ack.rid != id || ack.level != "APPLIED")
            throw std::runtime_error("Missing reading receipt");
    }

    session.subscribe("watch", "site", "sensors", "/site = '" + key + "' AND /status = 'ONLINE'");
    bool a = false, b = false;
    for (int i = 0; i < 16; ++i) {
        auto frame = read();
        if (frame.sid != "site") throw std::runtime_error("Unexpected subscription");
        if (frame.op == "ROWS") {
            // These unique strings occur only in the two matching rows.
            a |= frame.json.find(key + "-a") != std::string::npos;
            b |= frame.json.find(key + "-b") != std::string::npos;
            if (frame.json.find(key + "-c") != std::string::npos)
                throw std::runtime_error("Offline sensor passed the filter");
        }
        if (frame.op == "SNAPSHOT_END" && a && b) return 0;
    }
    throw std::runtime_error("Missing online sensors or snapshot end");
} catch (const std::exception& error) {
    std::cerr << error.what() << '\n';
    return 1;
}
