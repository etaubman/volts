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
    // The publisher knows the initial row. Save its offset before reading again.
    char saved[32], missed[32], command[320];
    snprintf(saved, sizeof saved, "%s", frame.offset);

    if (volts_session_publish(session, "edit", "sensors", key, "{\"value\":\"25\"}") < 0)
        goto failed;
    if (!read_frame(session, &frame) || strcmp(frame.op, "ACK") ||
        strcmp(frame.rid, "edit") || strcmp(frame.level, "APPLIED") || !*frame.offset) return 1;
    snprintf(missed, sizeof missed, "%s", frame.offset);

    // Only insert the generated key and decimal offset into this command.
    snprintf(command, sizeof command,
             "{\"op\":\"SUBSCRIBE\",\"rid\":\"restore\",\"sid\":\"catchup\",\"topic\":\"sensors\","
             "\"where\":\"/key = '%s'\",\"bookmark\":{\"0\":\"%s\"}}", key, saved);
    if (volts_session_send(session, command) < 0) goto failed;
    int began = 0, updates = 0;
    for (int i = 0; i < 16; ++i) {
        if (!read_frame(session, &frame) || strcmp(frame.sid, "catchup")) return 1;
        if (!strcmp(frame.op, "REPLAY_BEGIN")) began = 1;
        if (!strcmp(frame.op, "UPSERT")) {
            if (!began || strcmp(frame.key, key) || strcmp(frame.offset, missed)) return 1;
            ++updates;
        }
        if (!strcmp(frame.op, "REPLAY_END")) return updates != 1;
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
    if (status) fprintf(stderr, "Expected replay result missing\n");
    return status;
}
