#ifndef VOLTS_JSON_H
#define VOLTS_JSON_H

#include <stddef.h>
#include <stdint.h>

#ifdef __cplusplus
extern "C" {
#endif

#define VOLTS_JSON_MAX_DEPTH 64
#define VOLTS_JSON_MAX_KEY_NAME 64

typedef struct volts_json_slice {
    const uint8_t *data;
    size_t len;
} volts_json_slice;

/** Strict RFC 8259 check: single object, no trailing tokens, duplicate keys rejected. */
int volts_json_validate_document(volts_json_slice doc);

typedef enum volts_json_value_kind {
    VOLTS_JSON_NULL,
    VOLTS_JSON_BOOL,
    VOLTS_JSON_NUMBER,
    VOLTS_JSON_STRING,
    VOLTS_JSON_ARRAY,
    VOLTS_JSON_OBJECT
} volts_json_value_kind;

typedef struct volts_json_toplevel {
    char key[64];
    volts_json_value_kind kind;
    /** For strings: decoded utf-8 bytes view into source (not NUL-terminated). */
    volts_json_slice string;
    /** For numbers: integer if fits int64 and no fraction/exponent. */
    int64_t int_value;
    int has_int;
    /** For objects/arrays at top level only. */
    volts_json_slice raw_value;
} volts_json_toplevel;

typedef struct volts_json_object_view {
    volts_json_toplevel *items;
    size_t count;
    size_t capacity;
} volts_json_object_view;

/** Release heap storage owned by a parsed object view. */
void volts_json_object_view_free(volts_json_object_view *out);

/** Parse document and extract only top-level object members (after strict validation). */
int volts_json_parse_toplevel_object(volts_json_slice doc, volts_json_object_view *out);

int volts_utf8_validate_rfc3629(const uint8_t *s, size_t n);

/** Decode a JSON string body (bytes inside quotes, not including quotes). */
int volts_json_unescape_into(const uint8_t *in, size_t in_len, char *out, size_t out_cap, size_t *out_len);

/** Structural equality for two JSON object documents (strict parse). */
int volts_json_objects_equal(volts_json_slice a, volts_json_slice b);

#ifdef __cplusplus
}
#endif

#endif /* VOLTS_JSON_H */