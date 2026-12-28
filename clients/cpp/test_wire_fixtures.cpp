extern "C" {
#include "../c/fixture_expectations.h"
int fixture_catalog_run_all(void);
}

#include <cstdio>

int main() {
    const int passed = fixture_catalog_run_all();
    if (passed != static_cast<int>(VOLTS_FIXTURE_EXPECT_COUNT)) {
        return 1;
    }
    std::printf("cpp_wire_fixture_tests_ok passed=%d\n", passed);
    return 0;
}