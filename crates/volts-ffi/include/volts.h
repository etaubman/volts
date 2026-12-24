#ifndef VOLTS_H
#define VOLTS_H

#include <stddef.h>
#include <stdint.h>

#ifdef __cplusplus
extern "C" {
#endif

const char *volts_version(void);
/** Thread-local error, valid until the next failure on this thread or thread exit. */
const char *volts_last_error(void);

/** Live flux.json.v1 session. Use one caller at a time. All strings are UTF-8
 * and NUL-terminated. Inputs are borrowed only for the duration of the call. */
typedef struct volts_session volts_session;

/** Each field is borrowed from the session until its next read or close.
 * Absent string fields are empty. json contains the complete original frame. */
typedef struct volts_frame {
    const char *op;
    const char *rid;
    const char *sid;
    const char *key;
    const char *level;
    const char *offset;
    const char *json;
} volts_frame;

/** Connect to a ws:// endpoint and complete HELLO/WELCOME. token may be NULL.
 * timeout_ms must be positive and applies separately to open and each I/O call.
 * Returns NULL on failure. Close a successful session exactly once. */
volts_session *volts_session_open(const char *url, const char *token, uint32_t timeout_ms);
/** Original WELCOME JSON including negotiated limits, borrowed until close. */
const char *volts_session_welcome(const volts_session *session);
void volts_session_close(volts_session *session);

/** Send a snapshot_live subscription. Pass NULL for no filter.
 * All send functions return 0 after sending, -1 on failure. Read replies with
 * volts_session_next, including ERROR frames and publish acknowledgements. */
int32_t volts_session_subscribe(volts_session *session, const char *rid, const char *sid,
                                const char *topic, const char *filter);
/** Send an upsert. data_json must be a JSON object. */
int32_t volts_session_publish(volts_session *session, const char *rid, const char *topic,
                              const char *key, const char *data_json);
/** Send another JSON protocol command. */
int32_t volts_session_send(volts_session *session, const char *frame_json);

/** Receive one frame in wire order. Returns 1 for a frame, 0 on timeout and -1
 * on failure. Only inspect out on success. Read volts_last_error on failure. */
int32_t volts_session_next(volts_session *session, volts_frame *out);

/** Decode flux.bin.v1 frame. Returns payload length or negative error code. */
intptr_t volts_decode_frame(const uint8_t *data, size_t len, uint8_t *out_payload, size_t out_cap);

/** Copy golden WELCOME frame into out. Returns length or negative error. */
intptr_t volts_golden_welcome_frame(uint8_t *out, size_t out_cap);

/** Return 0 when payload JSON has op=WELCOME. */
int32_t volts_validate_welcome_json(const char *payload_utf8);

#ifdef __cplusplus
}
#endif

#endif /* VOLTS_H */
