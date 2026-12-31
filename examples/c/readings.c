#include "volts.h"

#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <time.h>
#include <unistd.h>

static int read_frame(volts_session *session, volts_frame *frame) {
    time_t deadline = time(NULL) + 10;
    while (time(NULL) < deadline) {
        int result = volts_session_next(session, frame);
        if (result < 0) {
            fprintf(stderr, "%s\n", volts_last_error());
            return 0;
        }
        if (!result) break;
        if (!strcmp(frame->op, "HEARTBEAT")) continue;
        if (!strcmp(frame->op, "ERROR") || !strcmp(frame->op, "END") || !strcmp(frame->op, "GAP")) {
            fprintf(stderr, "%s\n", frame->json);
            return 0;
        }
        return 1;
    }
    fprintf(stderr, "Read timed out\n");
    return 0;
}

static int sensors(volts_session *session) {
    struct timespec now;
    timespec_get(&now, TIME_UTC);
    char key[80], filter[128];
    snprintf(key, sizeof key, "C-%ld-%ld-%ld", (long)getpid(), (long)now.tv_sec, now.tv_nsec);
    snprintf(filter, sizeof filter, "/key = '%s'", key);

    const char *initial = "{\"sensor\":\"sensor-a\",\"site\":\"hall-a\",\"status\":\"ONLINE\",\"value\":\"0\"}";
    const char *update = "{\"sensor\":\"sensor-a\",\"site\":\"hall-a\",\"status\":\"ONLINE\",\"value\":\"25\"}";
    volts_frame frame;
    if (volts_session_publish(session, "seed", "sensors", key, initial) < 0) goto failed;
    if (!read_frame(session, &frame)) return 1;
    if (strcmp(frame.op, "ACK") || strcmp(frame.rid, "seed") || strcmp(frame.level, "APPLIED")) {
        fprintf(stderr, "Unexpected seed reply: %s\n", frame.json);
        return 1;
    }

    if (volts_session_subscribe(session, "sub", "online", "sensors", filter) < 0) goto failed;
    int rows = 0, complete = 0;
    for (int i = 0; i < 32 && !complete; ++i) {
        if (!read_frame(session, &frame)) return 1;
        if (strcmp(frame.sid, "online")) continue;
        if (!strcmp(frame.op, "ROWS")) {
            printf("Snapshot row\n");
            rows = 1;
        }
        complete = !strcmp(frame.op, "SNAPSHOT_END");
    }
    if (!rows || !complete) {
        fprintf(stderr, "Missing snapshot row or boundary\n");
        return 1;
    }

    if (volts_session_publish(session, "update", "sensors", key, update) < 0) goto failed;
    // The live event can precede its ACK. Copy borrowed offsets before reading again.
    char ack[32] = "", live[32] = "";
    for (int i = 0; i < 32 && (!*ack || !*live); ++i) {
        if (!read_frame(session, &frame)) return 1;
        if (!strcmp(frame.op, "ACK") && !strcmp(frame.rid, "update") && !strcmp(frame.level, "APPLIED"))
            snprintf(ack, sizeof ack, "%s", frame.offset);
        if (!strcmp(frame.op, "UPSERT") && !strcmp(frame.sid, "online") && !strcmp(frame.key, key)) {
            snprintf(live, sizeof live, "%s", frame.offset);
            printf("Live %s %s\n", frame.key, frame.offset);
        }
    }
    if (!*ack || strcmp(ack, live)) {
        fprintf(stderr, "Missing or mismatched ACK and live event\n");
        return 1;
    }
    printf("ACK %s\n", ack);
    return 0;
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
    int status = sensors(session);
    volts_session_close(session);
    return status;
}
