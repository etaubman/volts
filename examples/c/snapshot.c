#include "volts.h"

#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <time.h>
#include <unistd.h>

static int read_frame(volts_session *session, volts_frame *frame) {
    for (int i = 0; i < 8; ++i) {
        int result = volts_session_next(session, frame);
        if (result < 0) {
            fprintf(stderr, "%s\n", volts_last_error());
            return 0;
        }
        if (!result) break;
        if (!strcmp(frame->op, "HEARTBEAT")) continue;
        puts(frame->json);
        return strcmp(frame->op, "ERROR") && strcmp(frame->op, "END") && strcmp(frame->op, "GAP");
    }
    fprintf(stderr, "Read timed out\n");
    return 0;
}

static int run(volts_session *session) {
    struct timespec now;
    timespec_get(&now, TIME_UTC);
    char key[80];
    snprintf(key, sizeof key, "C-%ld-%ld-%ld", (long)getpid(), (long)now.tv_sec, now.tv_nsec);
    volts_frame frame;

    char keys[3][96], filter[160];
    const char *ids[] = {"a", "b", "c"};
    for (int i = 0; i < 3; ++i) {
        snprintf(keys[i], sizeof keys[i], "%s-%s", key, ids[i]);
        char reading[160];
        snprintf(reading, sizeof reading, "{\"site\":\"%s\",\"status\":\"%s\"}",
                 key, i == 2 ? "OFFLINE" : "ONLINE");
        if (volts_session_publish(session, ids[i], "sensors", keys[i], reading) < 0) goto failed;
        if (!read_frame(session, &frame) || strcmp(frame.op, "ACK") ||
            strcmp(frame.rid, ids[i]) || strcmp(frame.level, "APPLIED")) return 1;
    }

    snprintf(filter, sizeof filter, "/site = '%s' AND /status = 'ONLINE'", key);
    if (volts_session_subscribe(session, "watch", "site", "sensors", filter) < 0) goto failed;
    int a = 0, b = 0;
    for (int i = 0; i < 16; ++i) {
        if (!read_frame(session, &frame) || strcmp(frame.sid, "site")) return 1;
        if (!strcmp(frame.op, "ROWS")) {
            // These unique strings occur only in the two matching rows.
            if (strstr(frame.json, keys[0])) a = 1;
            if (strstr(frame.json, keys[1])) b = 1;
            if (strstr(frame.json, keys[2])) return 1;
        }
        if (!strcmp(frame.op, "SNAPSHOT_END")) return !(a && b);
    }
    return 1;
failed:
    fprintf(stderr, "%s\n", volts_last_error());
    return 1;
}

int main(void) {
    const char *url = getenv("VOLTS_WS_URL");
    volts_session *session = volts_session_open(url ? url : "ws://127.0.0.1:9000/v1/ws", NULL, 5000);
    if (!session) {
        fprintf(stderr, "%s\n", volts_last_error());
        return 1;
    }
    int status = run(session);
    volts_session_close(session);
    if (status) fprintf(stderr, "Expected snapshot result missing\n");
    return status;
}
