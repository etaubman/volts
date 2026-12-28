extern "C" {
#include "../c/fixture_registry.h"
#include "../c/volts_wire.h"
}

#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <fstream>
#include <vector>

static std::vector<uint8_t> read_bin(const char *path) {
    std::ifstream in(path, std::ios::binary);
    if (!in) {
        throw std::runtime_error(path);
    }
    return std::vector<uint8_t>(std::istreambuf_iterator<char>(in), {});
}

int main() {
    const char *root = "clients/fixtures/";
    int passed = 0;
    for (size_t i = 0; i < VOLTS_FIXTURE_CASE_COUNT; ++i) {
        const auto *tc = &VOLTS_FIXTURE_CASES[i];
        char path[512];
        std::snprintf(path, sizeof(path), "%s%s", root, tc->file);
        const auto data = read_bin(path);

        volts_wire_frame frame{};
        if (std::strstr(tc->meta_json, "\"frames\":2")) {
            volts_wire_frame first{};
            if (volts_wire_decode(data.data(), data.size(), &first) != VOLTS_WIRE_OK ||
                volts_wire_validate_payload(&first) != VOLTS_WIRE_ERR_NONE) {
                std::fprintf(stderr, "FAIL %s concat first\n", tc->id);
                return 1;
            }
            const auto off = first.consumed;
            if (volts_wire_decode(data.data() + off, data.size() - off, &frame) != VOLTS_WIRE_OK ||
                volts_wire_validate_payload(&frame) != VOLTS_WIRE_ERR_NONE ||
                frame.consumed != data.size() - off) {
                std::fprintf(stderr, "FAIL %s concat second\n", tc->id);
                return 1;
            }
        } else if (tc->expect_complete) {
            if (volts_wire_decode_exact(data.data(), data.size(), &frame) != VOLTS_WIRE_ERR_NONE) {
                std::fprintf(stderr, "FAIL %s expected complete\n", tc->id);
                return 1;
            }
        } else {
            const auto err = volts_wire_decode_exact(data.data(), data.size(), &frame);
            if (err == VOLTS_WIRE_ERR_NONE ||
                std::strcmp(volts_wire_error_name(err), tc->error_code) != 0) {
                std::fprintf(stderr, "FAIL %s expected %s got %s\n", tc->id, tc->error_code,
                            volts_wire_error_name(err));
                return 1;
            }
        }
        ++passed;
    }
    std::printf("cpp_wire_fixture_tests_ok passed=%d\n", passed);
    return 0;
}