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

    session.publish("seed", "sensors", key, R"({"status":"ONLINE"})");
    auto seed = read();
    if (seed.op != "ACK" || seed.rid != "seed" || seed.level != "APPLIED" || seed.offset.empty())
        throw std::runtime_error("Missing seed receipt");

    session.subscribe("watch", "online", "sensors", "/key = '" + key + "' AND /status = 'ONLINE'");
    bool seen = false, complete = false;
    for (int i = 0; i < 16 && !complete; ++i) {
        auto frame = read();
        if (frame.sid != "online") throw std::runtime_error("Unexpected subscription");
        if (frame.op == "ROWS" && frame.json.find(key) != std::string::npos) seen = true;
        complete = frame.op == "SNAPSHOT_END";
    }
    if (!seen || !complete) throw std::runtime_error("Missing online sensor");

    session.publish("update", "sensors", key, R"({"status":"OFFLINE"})");
    // Delivery can precede the ACK.
    std::string ack, removed;
    for (int i = 0; i < 2; ++i) {
        auto frame = read();
        if (frame.op == "ACK" && frame.rid == "update" && frame.level == "APPLIED")
            ack = frame.offset;
        if (frame.op == "REMOVE" && frame.sid == "online" && frame.key == key &&
            frame.json.find("FILTER_EXIT") != std::string::npos)
            removed = frame.offset;
    }
    if (ack.empty() || removed != ack) throw std::runtime_error("Unmatched filter exit");
} catch (const std::exception& error) {
    std::cerr << error.what() << '\n';
    return 1;
}
