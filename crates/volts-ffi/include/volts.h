#ifndef VOLTS_H
#define VOLTS_H

#include <stddef.h>
#include <stdint.h>

#ifdef __cplusplus
extern "C" {
#endif

/** Library-owned version string. Never free a pointer returned by this API. */
const char *volts_version(void);
/** NULL before the first failure on this thread. Successful calls leave the
 * previous error intact. Copy it before another failure or thread exit. */
const char *volts_last_error(void);

/** Live flux.json.v1 session. Use one caller at a time. All strings are UTF-8
 * and NUL-terminated. Inputs are borrowed only for the duration of the call.
 * Open and drive this blocking API outside a Tokio runtime. Each session owns
 * its own socket and runtime. Closing invalidates all session-owned strings. */
typedef struct volts_session volts_session;

/** Each field is borrowed from the session until its next read or close.
 * Copy fields that must survive another read. Absent string fields are empty.
 * Match command replies by rid and stream deliveries by sid. Parse json for
 * the full frame, including the document and the achieved durability on ACK.
 * The level member carries the legacy receipt level. */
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

/** Offer dx_read_v1 and dx_query_v1. Existing open keeps its original HELLO. */
volts_session *volts_session_open_dx(const char *url, const char *token, uint32_t timeout_ms);
/** Require changefeed v1. On HELLO refusal volts_last_error holds the JSON
 * ERROR frame. Other failures return a diagnostic string. */
volts_session *volts_session_open_streams(const char *url, const char *token, uint32_t timeout_ms);
/** 1 for confirmed version 1, 0 when unsupported, -1 on local error. */
int32_t volts_session_supports(const volts_session *session, const char *name);
/** Queue GET. Read the matching rid with volts_session_next, including ERROR. */
int32_t volts_session_get(volts_session *session, const char *rid, const char *topic, const char *key);
/** Queue a negotiated read or query. fields_json excludes op and rid. */
int32_t volts_session_read(volts_session *session, const char *operation, const char *rid,
                           const char *fields_json);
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

typedef struct volts_publish_item {
    const char *rid;
    const char *topic;
    const char *key;
    const char *data_json;
} volts_publish_item;

/** Send up to count publishes with one runtime entry. On failure, sent (if non-null)
 * reports how many writes completed before the error. */
int32_t volts_session_publish_batch(volts_session *session, const volts_publish_item *items,
                                    size_t count, size_t *sent);

/** Send another JSON protocol command. */
int32_t volts_session_send(volts_session *session, const char *frame_json);

/** Receive one frame in wire order. Returns 1 for a frame, 0 on timeout and -1
 * on failure. Only inspect out on success. Read volts_last_error on failure.
 * A broker ERROR is a successfully read frame. A timeout leaves the session
 * open and tells you nothing about the outcome of a pending write. */
int32_t volts_session_next(volts_session *session, volts_frame *out);

/** Decode a flux.bin.v1 frame. Returns the payload byte count without adding
 * a NUL terminator. Supply out_cap writable bytes for a non-NULL destination.
 * A NULL destination skips copying but still checks capacity.
 * Failures are -1 for NULL input, -2 for insufficient output space,
 * -3 for incomplete input and -4 for a malformed frame. */
intptr_t volts_decode_frame(const uint8_t *data, size_t len, uint8_t *out_payload, size_t out_cap);

/** Copy the binary WELCOME fixture into out. Returns the frame size or -2
 * if out_cap is too small. A NULL output still checks capacity. */
intptr_t volts_golden_welcome_frame(uint8_t *out, size_t out_cap);

/** Return 0 when a NUL-terminated UTF-8 JSON document has op=WELCOME.
 * Terminate decoded bytes yourself before passing them to this function. */
int32_t volts_validate_welcome_json(const char *payload_utf8);

#ifdef __cplusplus
}
#endif

#endif /* VOLTS_H */
