#include <iostream>
#include "volts.hpp"

int main(int argc, char** argv) try {
    if (argc != 3) return 2;
    std::optional<std::string> token;
    if (*argv[2]) token = argv[2];
    auto session = volts::Session::open_streams(argv[1], 8000, token);
    std::cout << session.welcome() << std::endl;
    for (std::string line; std::getline(std::cin, line);) {
        if (!line.empty()) session.send(line);
        auto frame = session.next();
        if (!frame) return 1;
        std::cout << frame->json << std::endl;
    }
    return 0;
} catch (const std::exception& error) {
    std::cout << error.what() << std::endl;
    return 1;
}
