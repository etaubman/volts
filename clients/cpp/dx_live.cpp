#include "volts.hpp"
#include <cassert>
#include <type_traits>
#include <utility>

static_assert(!std::is_copy_constructible_v<volts::Session>);
static_assert(std::is_nothrow_move_constructible_v<volts::Session>);

int main(int argc, char** argv) {
    if (argc != 2) return 2;
    volts::Session client(volts::Session::Application{}, argv[1]);
    assert(client.supports("dx_read_v1"));
    client.get("get", "orders", "B");
    auto row = client.next();
    assert(row && row->rid == "get" && row->op == "GET_RESULT");
    auto saved = row->json;
    auto owner = std::move(client);
    try {
        client.get("moved", "orders", "B");
        return 1;
    } catch (const std::runtime_error&) { }
    try {
        owner.get("bad", "orders", std::string("B\0C", 3));
        return 1;
    } catch (const std::invalid_argument&) { }
    owner.read("GET_MANY", "batch", R"({"topic":"orders","keys":["C","none","C"]})");
    auto batch = owner.next();
    assert(batch && batch->rid == "batch" && batch->op == "GET_MANY_RESULT");
    if (row->json != saved) return 1;
    owner.get("borrow", "orders", "C");
    std::string retained;
    if (!owner.visit([&](volts::FrameView image) { retained = image.rid; })) return 1;
    if (retained != "borrow") return 1;
    owner.read("GET", "bad-key", R"({"topic":"orders","key":""})");
    const auto failure = owner.next();
    if (!failure || failure->op != "ERROR" || failure->rid != "bad-key") return 1;
}
