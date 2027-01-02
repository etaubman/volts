#include <stdio.h>
#include <string.h>
#include "volts.h"

int main(int argc, char **argv) {
    if (argc != 2) return 2;
    volts_session *s = volts_session_open_streams(argv[1], NULL, 5000);
    if (!s) {
        fprintf(stderr, "%s\n", volts_last_error());
        return 1;
    }
    int status = 1;
    volts_frame frame;
    if (volts_session_publish(s, "write", "orders", "A", "{\"qty\":1}") == 0) {
        while (volts_session_next(s, &frame) == 1) {
            if (strcmp(frame.rid, "write") != 0) continue;
            puts(frame.json);
            status = strcmp(frame.op, "ACK") != 0;
            break;
        }
    }
    volts_session_close(s);
    return status;
}
