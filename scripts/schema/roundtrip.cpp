#include "topic.hpp"
#include <iostream>

int main() {
    using volts::generated::TopicRecord;
    static_assert(TopicRecord::topic == "desk.orders" && TopicRecord::version == "1.0.0");
    std::string line;
    while (std::getline(std::cin,line)) {
        try {
            TopicRecord parsed(line,"A");
            TopicRecord moved(std::move(parsed));
            std::cout << moved.encode() << '\n';
        } catch (const std::invalid_argument&) {
            std::cout << "null\n";
        }
    }
}
