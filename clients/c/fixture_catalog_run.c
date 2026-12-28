#include <stdio.h>
#include "fixture_expectations.h"

int fixture_catalog_run_all(void);

int main(void) {
    int passed = fixture_catalog_run_all();
    if (passed != (int)VOLTS_FIXTURE_EXPECT_COUNT) {
        return 1;
    }
    printf("c_wire_fixture_tests_ok passed=%d\n", passed);
    return 0;
}