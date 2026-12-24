#include "../../crates/volts-ffi/include/volts.h"

#include <assert.h>
#include <stdio.h>
#include <string.h>

static void check_buffers(void) {
    uint8_t frame[4096];
    uint8_t payload[4096];
    intptr_t n = volts_golden_welcome_frame(frame, sizeof(frame));
    assert(n > 0);
    intptr_t plen = volts_decode_frame(frame, (size_t)n, payload, sizeof(payload) - 1);
    assert(plen > 0);
    payload[plen] = '\0';
    assert(volts_validate_welcome_json((const char *)payload) == 0);

    uint8_t guarded[4096];
    memset(guarded, 0xaa, sizeof(guarded));
    assert(volts_golden_welcome_frame(guarded, n - 1) == -2);
    assert(volts_decode_frame(frame, n, guarded, plen - 1) == -2);
    assert(volts_decode_frame(frame, n - 1, guarded, sizeof(guarded)) == -3);
    assert(volts_decode_frame(NULL, 0, guarded, sizeof(guarded)) == -1);
    for (size_t i = 0; i < sizeof(guarded); ++i) assert(guarded[i] == 0xaa);
    assert(volts_decode_frame(frame, n, guarded, plen) == plen);
    assert(memcmp(payload, guarded, plen) == 0 && guarded[plen] == 0xaa);

    frame[4] = 42;
    assert(volts_decode_frame(frame, n, guarded, sizeof(guarded)) == -4);
    assert(strstr(volts_last_error(), "version"));
    assert(volts_validate_welcome_json(NULL) == -1);
    assert(volts_validate_welcome_json("\xff") == -2);
    assert(volts_validate_welcome_json("{") == -3);
    assert(volts_validate_welcome_json("{\"op\":\"PUBLISH\"}") == -4);
}

static void check_session(const char *url) {
    volts_session *session = volts_session_open(url, "test-token", 5000);
    assert(session != NULL);
    const char *welcome = volts_session_welcome(session);
    assert(volts_validate_welcome_json(welcome) == 0);
    volts_frame f;
    assert(volts_session_next(session, NULL) == -1);
    assert(volts_session_send(session, "no JSON") == -1);
    assert(volts_session_publish(session, "bad", "orders", "A", "null") == -1);
    assert(volts_session_subscribe(session, "s", "book", "orders", NULL) == 0);
    assert(volts_session_next(session, &f) == 1);
    assert(strcmp(f.op, "ACCEPTED") == 0 && strcmp(f.sid, "book") == 0);
    assert(strcmp(f.rid, "s") == 0 && !*f.offset && !*f.key && !*f.level);
    assert(volts_session_subscribe(session, "f", "open", "orders", "/qty > 0") == 0);
    assert(volts_session_next(session, &f) == 1);
    assert(strcmp(f.op, "ACCEPTED") == 0 && strcmp(f.sid, "open") == 0);
    assert(volts_session_publish(session, "p", "orders", "a\"b", "{\"qty\":25}") == 0);
    assert(volts_session_next(session, &f) == 1);
    assert(strcmp(f.op, "UPSERT") == 0 && strcmp(f.key, "a\"b") == 0);
    char offset[32];
    assert(strlen(f.offset) < sizeof(offset));
    strcpy(offset, f.offset);
    assert(volts_session_next(session, &f) == 1);
    assert(strcmp(f.op, "ACK") == 0 && strcmp(f.rid, "p") == 0);
    assert(strcmp(f.level, "APPLIED") == 0 && strcmp(offset, f.offset) == 0);
    assert(strcmp(offset, "9007199254740993") == 0);
    assert(volts_session_send(session, "{\"op\":\"TEST\",\"rid\":\"x\"}") == 0);
    assert(volts_session_next(session, &f) == 1);
    assert(strcmp(f.op, "ERROR") == 0 && strstr(f.json, "UNSUPPORTED"));
    assert(volts_session_next(session, &f) == -1);
    assert(volts_validate_welcome_json(welcome) == 0);
    volts_session_close(session);
}

int main(int argc, char **argv) {
    assert(volts_last_error() == NULL);
    assert(volts_session_open(NULL, NULL, 100) == NULL);
    assert(volts_last_error() != NULL);
    assert(volts_session_next(NULL, NULL) == -1);
    assert(volts_session_welcome(NULL) == NULL);
    volts_session_close(NULL);
    check_buffers();
    if (argc == 2) check_session(argv[1]);
    printf("c_volts_conformance_ok version=%s\n", volts_version());
    return 0;
}
