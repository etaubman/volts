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

    // The publisher knows the initial row. Recover only the later edit.
    session.publish("edit", "sensors", key, R"({"value":"25"})");
    auto edit = read();
    if (edit.op != "ACK" || edit.rid != "edit" || edit.level != "APPLIED" || edit.offset.empty())
        throw std::runtime_error("Missing edit receipt");

    // Only insert the generated key and decimal offset into this command.
    session.send(R"({"op":"SUBSCRIBE","rid":"restore","sid":"catchup","topic":"sensors",)"
                 R"("where":"/key = ')" + key + R"('","bookmark":{"0":")" + seed.offset + R"("}})");
    bool began = false;
    int updates = 0;
    for (int i = 0; i < 16; ++i) {
        auto frame = read();
        if (frame.sid != "catchup") throw std::runtime_error("Unexpected subscription");
        if (frame.op == "REPLAY_BEGIN") began = true;
        if (frame.op == "UPSERT") {
            if (!began || frame.key != key || frame.offset != edit.offset)
                throw std::runtime_error("Unexpected update");
            ++updates;
        }
        if (frame.op == "REPLAY_END" && updates == 1) return 0;
    }
    throw std::runtime_error("Expected one replayed update");
} catch (const std::exception& error) {
    std::cerr << error.what() << '\n';
    return 1;
}
