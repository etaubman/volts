#ifndef VOLTS_WIRE_H
#define VOLTS_WIRE_H

#include <stddef.h>
#include <stdint.h>

#ifdef __cplusplus
extern "C" {
#endif

#define VOLTS_WIRE_HEADER_LEN 40
#define VOLTS_WIRE_MAJOR 1
#define VOLTS_WIRE_MAX_PAYLOAD_BYTES 262144u

typedef struct volts_wire_header {
    uint32_t total_len;
    uint8_t major;
    uint8_t command;
    uint16_t flags;
    uint32_t topic_handle;
    uint32_t sub_handle;
    uint64_t source_offset;
    uint64_t ingest_ns;
    uint64_t correlation;
} volts_wire_header;

/** One decoded extension field. */
typedef struct volts_wire_extension {
    uint16_t type;
    const uint8_t *value;
    size_t value_len;
} volts_wire_extension;

typedef struct volts_wire_frame {
    volts_wire_header header;
    volts_wire_extension *owned_extensions;
    const volts_wire_extension *extensions;
    size_t extension_count;
    const uint8_t *payload;
    size_t payload_len;
    size_t consumed;
} volts_wire_frame;

/** Zero the frame struct only (does not free heap extensions). */
void volts_wire_frame_init(volts_wire_frame *frame);

/**
 * Frees extension storage from the last successful {@link volts_wire_decode} on this frame.
 * Safe when {@code owned_extensions} is NULL. Call when finished with a decoded frame, or
 * before reusing the same {@link volts_wire_frame} for another decode (see {@link volts_wire_decode}).
 */
void volts_wire_frame_release(volts_wire_frame *frame);

typedef enum volts_wire_outcome {
    VOLTS_WIRE_OK = 0,
    VOLTS_WIRE_INCOMPLETE = 1,
    VOLTS_WIRE_ERROR = 2
} volts_wire_outcome;

typedef enum volts_wire_error {
    VOLTS_WIRE_ERR_NONE = 0,
    VOLTS_WIRE_ERR_TOO_SHORT,
    VOLTS_WIRE_ERR_INVALID_LENGTH,
    VOLTS_WIRE_ERR_UNSUPPORTED_VERSION,
    VOLTS_WIRE_ERR_UNKNOWN_COMMAND,
    VOLTS_WIRE_ERR_TRAILING_BYTES,
    VOLTS_WIRE_ERR_INVALID_UTF8,
    VOLTS_WIRE_ERR_INVALID_JSON,
    VOLTS_WIRE_ERR_OP_MISMATCH,
    VOLTS_WIRE_ERR_FIELD_REQUIRED,
    VOLTS_WIRE_ERR_FIELD_BOUNDARY
} volts_wire_error;

const char *volts_wire_error_name(volts_wire_error err);

/**
 * Decode the first frame into {@code out} (pure out-parameter).
 * Always zero-initializes {@code *out} on entry without reading prior contents; stack garbage
 * (including patterned fill) is safe. Call {@link volts_wire_frame_release} when done, or before
 * decoding again into the same struct. Sets {@code out->consumed} on success.
 */
volts_wire_outcome volts_wire_decode(const uint8_t *data, size_t len, volts_wire_frame *out);

/**
 * Like {@link volts_wire_decode} with exact buffer length, then {@link volts_wire_validate_payload}.
 * Zero-initializes {@code *frame} on entry (safe before {@link volts_wire_frame_release}).
 */
volts_wire_error volts_wire_decode_exact(const uint8_t *data, size_t len, volts_wire_frame *out);

/** Structural JSON checks for the command carried in the header. */
volts_wire_error volts_wire_validate_payload(const volts_wire_frame *frame);

#ifdef __cplusplus
}
#endif

#endif /* VOLTS_WIRE_H */