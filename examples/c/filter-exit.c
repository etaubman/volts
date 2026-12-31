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

    if (volts_session_publish(session, "seed", "sensors", key, "{\"status\":\"ONLINE\"}") < 0)
        goto failed;
    if (!read_frame(session, &frame) || strcmp(frame.op, "ACK") ||
        strcmp(frame.rid, "seed") || strcmp(frame.level, "APPLIED") || !*frame.offset) return 1;

    char filter[160];
    snprintf(filter, sizeof filter, "/key = '%s' AND /status = 'ONLINE'", key);
    if (volts_session_subscribe(session, "watch", "online", "sensors", filter) < 0) goto failed;
    int seen = 0;
    for (int i = 0; i < 16; ++i) {
        if (!read_frame(session, &frame) || strcmp(frame.sid, "online")) return 1;
        if (!strcmp(frame.op, "ROWS") && strstr(frame.json, key)) seen = 1;
        if (!strcmp(frame.op, "SNAPSHOT_END")) break;
    }
    if (!seen || strcmp(frame.op, "SNAPSHOT_END")) return 1;

    if (volts_session_publish(session, "update", "sensors", key, "{\"status\":\"OFFLINE\"}") < 0)
        goto failed;
    // Delivery can precede the ACK. Copy borrowed offsets before the next read.
    char ack[32] = "", removed[32] = "";
    for (int i = 0; i < 2; ++i) {
        if (!read_frame(session, &frame)) return 1;
        if (!strcmp(frame.op, "ACK") && !strcmp(frame.rid, "update") && !strcmp(frame.level, "APPLIED"))
            snprintf(ack, sizeof ack, "%s", frame.offset);
        if (!strcmp(frame.op, "REMOVE") && !strcmp(frame.sid, "online") &&
            !strcmp(frame.key, key) && strstr(frame.json, "FILTER_EXIT"))
            snprintf(removed, sizeof removed, "%s", frame.offset);
    }
    return !*ack || strcmp(ack, removed) != 0;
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
    if (status) fprintf(stderr, "Expected filter-exit result missing\n");
    return status;
}
