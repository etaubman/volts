#include "volts.hpp"

#include <cassert>
#include <iostream>
#include <type_traits>
#include <utility>

template <typename Error = std::runtime_error, typename F>
void throws_with(F call, const std::string& message) {
    bool caught = false;
    try {
        call();
    } catch (const Error& error) {
        caught = true;
        assert(std::string(error.what()).find(message) != std::string::npos);
    }
    assert(caught && "expected an exception");
}

static void check_session(const std::string& url) {
    volts::Session original(url, 1000, "test-token");
    volts::Session session(std::move(original));
    throws_with([&] { original.welcome(); }, "null session");
    assert(session.welcome().find("WELCOME") != std::string::npos);
    // The peer waits for SUBSCRIBE, so an idle read must preserve the session.
    assert(!session.next());
    throws_with([&] { session.publish("bad", "orders", "A", "[]"); }, "object");
    throws_with<std::invalid_argument>(
        [&] { session.subscribe("s", "book", "orders", std::string("a\0b", 3)); }, "NUL");
    session.subscribe("s", "book", "orders");
    const auto accepted = session.next().value();
    session.subscribe("f", "open", "orders", "/qty > 0");
    const auto filtered = session.next().value();
    session.publish("p", "orders", "a\"b", R"({"qty":25})");
    const auto upsert = session.next().value();
    const auto ack = session.next().value();
    session.send(R"({"op":"TEST","rid":"x"})");
    const auto error = session.next().value();
    throws_with([&] { session.next(); }, "closed");

    // Earlier frames must still own their fields after subsequent reads.
    assert(accepted.op == "ACCEPTED" && accepted.sid == "book" && accepted.rid == "s");
    assert(filtered.op == "ACCEPTED" && filtered.sid == "open" && filtered.rid == "f");
    assert(upsert.op == "UPSERT" && upsert.key == "a\"b" && upsert.rid.empty());
    assert(ack.op == "ACK" && ack.rid == "p" && ack.level == "APPLIED");
    assert(ack.offset == upsert.offset && ack.offset == "9007199254740993");
    assert(error.op == "ERROR" && error.json.find("UNSUPPORTED") != std::string::npos);
}

int main(int argc, char **argv) {
    static_assert(std::is_move_constructible_v<volts::Session>);
    static_assert(!std::is_copy_constructible_v<volts::Session>);
    throws_with([] { volts::Session session("ws://localhost", 0); }, "timeout");

    auto frame = volts::golden_welcome_frame();
    auto payload = volts::decode_welcome_payload(frame);
    assert(payload.find("\"WELCOME\"") != std::string::npos);
    // A valid larger JSON payload must not depend on a fixed decoder buffer.
    auto large = frame;
    large.insert(large.end(), 8192, ' ');
    large[2] += 32;  // Increase the big-endian length by 32 * 256.
    assert(volts::decode_welcome_payload(large) == payload + std::string(8192, ' '));
    auto wrong_op = frame;
    wrong_op.at(44 + payload.find("WELCOME")) = 'X';
    throws_with([&] { volts::decode_welcome_payload(wrong_op); }, "expected WELCOME");
    auto trailing = frame;
    trailing.push_back(0);
    trailing.push_back('x');
    trailing[3] += 2;  // The fixture is smaller than 256 bytes.
    throws_with([&] { volts::decode_welcome_payload(trailing); }, "NUL");
    frame.pop_back();
    throws_with([&] { volts::decode_welcome_payload(frame); }, "incomplete");
    if (argc == 2) check_session(argv[1]);
    std::cout << "cpp_volts_conformance_ok payload_bytes=" << payload.size() << "\n";
    return 0;
}
