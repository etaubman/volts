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
        const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(10);
        while (std::chrono::steady_clock::now() < deadline) {
            auto frame = session.next();
            if (!frame) break;
            if (frame->op == "HEARTBEAT") continue;
            if (frame->op == "ERROR" || frame->op == "END" || frame->op == "GAP")
                throw std::runtime_error(frame->json);
            return *frame;
        }
        throw std::runtime_error("Read timed out");
    };

    session.publish("seed", "sensors", key,
                    R"({"sensor":"sensor-a","site":"hall-a","status":"ONLINE","value":"0"})");
    auto seed = read();
    if (seed.op != "ACK" || seed.rid != "seed" || seed.level != "APPLIED")
        throw std::runtime_error("Unexpected seed reply: " + seed.json);

    session.subscribe("sub", "online", "sensors", "/key = '" + key + "'");
    bool rows = false, complete = false;
    for (int i = 0; i < 32 && !complete; ++i) {
        auto frame = read();
        if (frame.sid != "online") continue;
        if (frame.op == "ROWS") {
            std::cout << "Snapshot row\n";
            rows = true;
        }
        complete = frame.op == "SNAPSHOT_END";
    }
    if (!rows || !complete) throw std::runtime_error("Missing snapshot row or boundary");

    session.publish("update", "sensors", key,
                    R"({"sensor":"sensor-a","site":"hall-a","status":"ONLINE","value":"25"})");
    // The live event can precede its ACK.
    std::string ack, live;
    for (int i = 0; i < 32 && (ack.empty() || live.empty()); ++i) {
        auto frame = read();
        if (frame.op == "ACK" && frame.rid == "update" && frame.level == "APPLIED")
            ack = frame.offset;
        if (frame.op == "UPSERT" && frame.sid == "online" && frame.key == key) {
            live = frame.offset;
            std::cout << "Live " << frame.key << " " << frame.offset << '\n';
        }
    }
    if (ack.empty() || live != ack) throw std::runtime_error("Missing or mismatched ACK and live event");
    std::cout << "ACK " << ack << '\n';
    return 0;
} catch (const std::exception& error) {
    std::cerr << error.what() << '\n';
    return 1;
}
