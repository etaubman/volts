/* Called only by scripts/test-dx.py against its isolated loopback broker. */
#include <stdio.h>
#include <string.h>
#include "volts.h"

static int reply(volts_session *s, const char *rid, const char *op) {
    volts_frame frame;
    while (volts_session_next(s, &frame) == 1) {
        if (!strcmp(frame.rid, rid)) {
            if (!strcmp(frame.op, op)) return 1;
            fprintf(stderr, "Unexpected reply: %s\n", frame.json);
            return 0;
        }
    }
    return 0;
}

int main(int argc, char **argv) {
    if (argc != 2) return 2;
    unsigned char truncated[] = {0, 1, 2};
    unsigned char destination[] = {42, 43};
    if (volts_decode_frame(truncated, sizeof truncated, destination, sizeof destination) >= 0 ||
        destination[0] != 42 || destination[1] != 43) return 1;
    volts_session *s = volts_session_open_dx(argv[1], NULL, 3000);
    if (!s) {
        fprintf(stderr, "Open failed: %s\n", volts_last_error());
        return 1;
    }
    if (volts_session_supports(s,"dx_read_v1")!=1)
        fprintf(stderr,"Missing registry: %s\n",volts_session_welcome(s));
    int ok = volts_session_supports(s, "dx_read_v1") == 1 &&
        volts_session_supports(s, "dx_queue_v1") == 0 &&
        volts_session_get(s, "image", "orders", "A") == 0 &&
        reply(s, "image", "GET_RESULT") &&
        volts_session_read(s, "QUERY", "page", "{\"topic\":\"orders\",\"plan\":{}}") == 0 &&
        reply(s, "page", "QUERY_PAGE") &&
        volts_session_read(s, "PUBLISH", "refuse", "{}") < 0;
    if (!ok && volts_last_error()) fprintf(stderr, "SDK failure: %s\n", volts_last_error());
    volts_session_close(s);
    return ok ? 0 : 1;
}
