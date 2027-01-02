#include <iostream>
#include "volts.hpp"

int main(int argc, char** argv) try {
    if (argc != 2) return 2;
    auto session = volts::Session::open_streams(argv[1]);
    session.publish("write", "orders", "A", R"({"qty":1})");
    while (auto frame = session.next()) {
        if (frame->rid != "write") continue;
        std::cout << frame->json << '\n';
        return frame->op == "ACK" ? 0 : 1;
    }
    return 1;
} catch (const std::exception& error) {
    std::cerr << error.what() << '\n';
    return 1;
}
