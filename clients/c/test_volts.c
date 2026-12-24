#include "../../crates/volts-ffi/include/volts.h"

#include <assert.h>
#include <stdio.h>
#include <string.h>

int main(void) {
    assert(volts_session_open(NULL, NULL, 100) == NULL);
    assert(volts_last_error() != NULL);
    assert(volts_session_next(NULL, NULL) == -1);
    volts_session_close(NULL);

    uint8_t frame[4096];
    intptr_t n = volts_golden_welcome_frame(frame, sizeof(frame));
    assert(n > 0);

    uint8_t payload[4096];
    intptr_t plen = volts_decode_frame(frame, (size_t)n, payload, sizeof(payload) - 1);
    assert(plen > 0);
    payload[plen] = '\0';
    assert(volts_validate_welcome_json((const char *)payload) == 0);
    printf("c_volts_conformance_ok version=%s\n", volts_version());
    return 0;
}
