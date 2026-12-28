#include "volts_wire.h"

#include <stdio.h>
#include <string.h>

static volts_wire_error g_last_error = VOLTS_WIRE_ERR_NONE;

enum {
    CMD_HELLO = 1,
    CMD_WELCOME = 2,
    CMD_PUBLISH = 10,
    CMD_ACK = 11,
    CMD_ROWS = 20,
    CMD_ERROR = 127,
    MAX_TOPIC_LEN = 256,
    MAX_RID_LEN = 128,
};

static uint32_t read_be32(const uint8_t *p) {
    return ((uint32_t)p[0] << 24) | ((uint32_t)p[1] << 16) | ((uint32_t)p[2] << 8) | (uint32_t)p[3];
}

static uint16_t read_be16(const uint8_t *p) {
    return (uint16_t)(((uint16_t)p[0] << 8) | (uint16_t)p[1]);
}

static uint64_t read_be64(const uint8_t *p) {
    return ((uint64_t)read_be32(p) << 32) | read_be32(p + 4);
}

static int known_command(uint8_t cmd) {
    switch (cmd) {
    case CMD_HELLO:
    case CMD_WELCOME:
    case CMD_PUBLISH:
    case CMD_ACK:
    case CMD_ROWS:
    case CMD_ERROR:
        return 1;
    default:
        return 0;
    }
}

const char *volts_wire_error_name(volts_wire_error err) {
    switch (err) {
    case VOLTS_WIRE_ERR_TOO_SHORT:
        return "TOO_SHORT";
    case VOLTS_WIRE_ERR_INVALID_LENGTH:
        return "INVALID_LENGTH";
    case VOLTS_WIRE_ERR_UNSUPPORTED_VERSION:
        return "UNSUPPORTED_VERSION";
    case VOLTS_WIRE_ERR_UNKNOWN_COMMAND:
        return "UNKNOWN_COMMAND";
    case VOLTS_WIRE_ERR_TRAILING_BYTES:
        return "TRAILING_BYTES";
    case VOLTS_WIRE_ERR_INVALID_UTF8:
        return "INVALID_UTF8";
    case VOLTS_WIRE_ERR_INVALID_JSON:
        return "INVALID_JSON";
    case VOLTS_WIRE_ERR_OP_MISMATCH:
        return "OP_MISMATCH";
    case VOLTS_WIRE_ERR_FIELD_REQUIRED:
        return "FIELD_REQUIRED";
    case VOLTS_WIRE_ERR_FIELD_BOUNDARY:
        return "FIELD_BOUNDARY";
    default:
        return "NONE";
    }
}

volts_wire_outcome volts_wire_decode(const uint8_t *data, size_t len, volts_wire_frame *frame) {
    g_last_error = VOLTS_WIRE_ERR_NONE;
    if (!data || !frame) {
        g_last_error = VOLTS_WIRE_ERR_TOO_SHORT;
        return VOLTS_WIRE_ERROR;
    }
    memset(frame, 0, sizeof(*frame));
    if (len < VOLTS_WIRE_HEADER_LEN) {
        g_last_error = VOLTS_WIRE_ERR_TOO_SHORT;
        return VOLTS_WIRE_INCOMPLETE;
    }
    const uint32_t total = read_be32(data);
    if (total < VOLTS_WIRE_HEADER_LEN) {
        g_last_error = VOLTS_WIRE_ERR_INVALID_LENGTH;
        return VOLTS_WIRE_ERROR;
    }
    if (len < total) {
        g_last_error = VOLTS_WIRE_ERR_TOO_SHORT;
        return VOLTS_WIRE_INCOMPLETE;
    }
    const uint8_t major = data[4];
    if (major != VOLTS_WIRE_MAJOR) {
        g_last_error = VOLTS_WIRE_ERR_UNSUPPORTED_VERSION;
        return VOLTS_WIRE_ERROR;
    }
    const uint8_t command = data[5];
    if (!known_command(command)) {
        g_last_error = VOLTS_WIRE_ERR_UNKNOWN_COMMAND;
        return VOLTS_WIRE_ERROR;
    }
    frame->header.total_len = total;
    frame->header.major = major;
    frame->header.command = command;
    frame->header.flags = read_be16(data + 6);
    frame->header.topic_handle = read_be32(data + 8);
    frame->header.sub_handle = read_be32(data + 12);
    frame->header.source_offset = read_be64(data + 16);
    frame->header.ingest_ns = read_be64(data + 24);
    frame->header.correlation = read_be64(data + 32);
    size_t pos = VOLTS_WIRE_HEADER_LEN;
    if (pos + 4 > total) {
        g_last_error = VOLTS_WIRE_ERR_TOO_SHORT;
        return VOLTS_WIRE_ERROR;
    }
    const uint32_t ext_total = read_be32(data + pos);
    pos += 4;
    if (pos + ext_total > total) {
        g_last_error = VOLTS_WIRE_ERR_INVALID_LENGTH;
        return VOLTS_WIRE_ERROR;
    }
    const size_t ext_end = pos + ext_total;
    static volts_wire_extension ext_storage[8];
    size_t ext_count = 0;
    while (pos < ext_end) {
        if (pos + 4 > ext_end || ext_count >= sizeof(ext_storage) / sizeof(ext_storage[0])) {
            g_last_error = VOLTS_WIRE_ERR_TOO_SHORT;
            return VOLTS_WIRE_ERROR;
        }
        const uint16_t ty = read_be16(data + pos);
        const uint16_t vlen = read_be16(data + pos + 2);
        pos += 4;
        if (pos + vlen > ext_end) {
            g_last_error = VOLTS_WIRE_ERR_TOO_SHORT;
            return VOLTS_WIRE_ERROR;
        }
        ext_storage[ext_count].type = ty;
        ext_storage[ext_count].value = data + pos;
        ext_storage[ext_count].value_len = vlen;
        ext_count++;
        pos += vlen;
    }
    frame->extensions = ext_storage;
    frame->extension_count = ext_count;
    frame->payload = data + pos;
    frame->payload_len = total - pos;
    frame->consumed = total;
    return VOLTS_WIRE_OK;
}

volts_wire_error volts_wire_decode_exact(const uint8_t *data, size_t len, volts_wire_frame *frame) {
    if (!data || !frame) {
        return VOLTS_WIRE_ERR_TOO_SHORT;
    }
    if (len < VOLTS_WIRE_HEADER_LEN) {
        return VOLTS_WIRE_ERR_TOO_SHORT;
    }
    const uint32_t total = read_be32(data);
    if (total < VOLTS_WIRE_HEADER_LEN) {
        return VOLTS_WIRE_ERR_INVALID_LENGTH;
    }
    if ((size_t)total > len) {
        return VOLTS_WIRE_ERR_TOO_SHORT;
    }
    if ((size_t)total < len) {
        return VOLTS_WIRE_ERR_TRAILING_BYTES;
    }
    const volts_wire_outcome outcome = volts_wire_decode(data, len, frame);
    if (outcome == VOLTS_WIRE_OK) {
        return volts_wire_validate_payload(frame);
    }
    return g_last_error != VOLTS_WIRE_ERR_NONE ? g_last_error : VOLTS_WIRE_ERR_TOO_SHORT;
}

static int utf8_valid(const uint8_t *s, size_t n) {
    size_t i = 0;
    while (i < n) {
        if (s[i] == 0) {
            return 0;
        }
        uint8_t c = s[i];
        if (c <= 0x7F) {
            i++;
        } else if ((c & 0xE0) == 0xC0) {
            if (i + 1 >= n || (s[i + 1] & 0xC0) != 0x80) {
                return 0;
            }
            i += 2;
        } else if ((c & 0xF0) == 0xE0) {
            if (i + 2 >= n || (s[i + 1] & 0xC0) != 0x80 || (s[i + 2] & 0xC0) != 0x80) {
                return 0;
            }
            i += 3;
        } else if ((c & 0xF8) == 0xF0) {
            if (i + 3 >= n || (s[i + 1] & 0xC0) != 0x80 || (s[i + 2] & 0xC0) != 0x80 ||
                (s[i + 3] & 0xC0) != 0x80) {
                return 0;
            }
            i += 4;
        } else {
            return 0;
        }
    }
    return 1;
}

static const char *find_key(const char *json, const char *key) {
    char pattern[64];
    snprintf(pattern, sizeof(pattern), "\"%s\"", key);
    return strstr(json, pattern);
}

static int json_string_at(const char *json, const char *key, char *out, size_t out_cap) {
    const char *hit = find_key(json, key);
    if (!hit) {
        return 0;
    }
    const char *colon = strchr(hit, ':');
    if (!colon) {
        return 0;
    }
    const char *p = colon + 1;
    while (*p == ' ' || *p == '\t') {
        p++;
    }
    if (*p != '"') {
        return -1;
    }
    p++;
    size_t o = 0;
    while (*p && *p != '"') {
        if (*p == '\\') {
            if (p[1] == 0) {
                return -1;
            }
            if (o + 1 >= out_cap) {
                return -1;
            }
            out[o++] = p[1];
            p += 2;
            continue;
        }
        if (o + 1 >= out_cap) {
            return -1;
        }
        out[o++] = *p++;
    }
    if (*p != '"') {
        return -1;
    }
    out[o] = '\0';
    return 1;
}

static const char *command_op(uint8_t cmd) {
    switch (cmd) {
    case CMD_HELLO:
        return "HELLO";
    case CMD_WELCOME:
        return "WELCOME";
    case CMD_PUBLISH:
        return "PUBLISH";
    case CMD_ACK:
        return "ACK";
    case CMD_ROWS:
        return "ROWS";
    case CMD_ERROR:
        return "ERROR";
    default:
        return NULL;
    }
}

static int has_object_field(const char *json, const char *key) {
    const char *hit = find_key(json, key);
    if (!hit) {
        return 0;
    }
    const char *colon = strchr(hit, ':');
    if (!colon) {
        return 0;
    }
    const char *p = colon + 1;
    while (*p == ' ' || *p == '\t') {
        p++;
    }
    return *p == '{';
}

volts_wire_error volts_wire_validate_payload(const volts_wire_frame *frame) {
    if (!frame || !frame->payload) {
        return VOLTS_WIRE_ERR_FIELD_REQUIRED;
    }
    if (!utf8_valid(frame->payload, frame->payload_len)) {
        return VOLTS_WIRE_ERR_INVALID_UTF8;
    }
    char doc[4096];
    if (frame->payload_len >= sizeof(doc)) {
        return VOLTS_WIRE_ERR_FIELD_BOUNDARY;
    }
    memcpy(doc, frame->payload, frame->payload_len);
    doc[frame->payload_len] = '\0';
    const char *op_hit = find_key(doc, "op");
    if (!op_hit) {
        return VOLTS_WIRE_ERR_INVALID_JSON;
    }
    if (doc[0] != '{' || doc[frame->payload_len - 1] != '}') {
        return VOLTS_WIRE_ERR_INVALID_JSON;
    }
    char op[32];
    if (json_string_at(doc, "op", op, sizeof(op)) != 1) {
        return VOLTS_WIRE_ERR_INVALID_JSON;
    }
    const char *expected = command_op(frame->header.command);
    if (!expected || strcmp(op, expected) != 0) {
        return VOLTS_WIRE_ERR_OP_MISMATCH;
    }
    char rid[160];
    switch (frame->header.command) {
    case CMD_HELLO:
        if (json_string_at(doc, "rid", rid, sizeof(rid)) != 1 || rid[0] == '\0') {
            return VOLTS_WIRE_ERR_FIELD_BOUNDARY;
        }
        if (!find_key(doc, "versions")) {
            return VOLTS_WIRE_ERR_FIELD_REQUIRED;
        }
        break;
    case CMD_WELCOME: {
        if (!find_key(doc, "version") || !find_key(doc, "sessionId")) {
            return VOLTS_WIRE_ERR_FIELD_REQUIRED;
        }
        char sid[128];
        if (json_string_at(doc, "sessionId", sid, sizeof(sid)) != 1 || sid[0] == '\0') {
            return VOLTS_WIRE_ERR_FIELD_BOUNDARY;
        }
        break;
    }
    case CMD_PUBLISH: {
        if (json_string_at(doc, "rid", rid, sizeof(rid)) != 1) {
            return VOLTS_WIRE_ERR_FIELD_REQUIRED;
        }
        char topic[512];
        if (json_string_at(doc, "topic", topic, sizeof(topic)) != 1) {
            return VOLTS_WIRE_ERR_FIELD_REQUIRED;
        }
        if (strlen(topic) > MAX_TOPIC_LEN) {
            return VOLTS_WIRE_ERR_FIELD_BOUNDARY;
        }
        if (!find_key(doc, "key") || !has_object_field(doc, "data")) {
            return VOLTS_WIRE_ERR_FIELD_REQUIRED;
        }
        break;
    }
    case CMD_ACK:
        if (json_string_at(doc, "rid", rid, sizeof(rid)) != 1 || !find_key(doc, "offset")) {
            return VOLTS_WIRE_ERR_FIELD_REQUIRED;
        }
        if (strlen(rid) > MAX_RID_LEN) {
            return VOLTS_WIRE_ERR_FIELD_BOUNDARY;
        }
        break;
    case CMD_ROWS:
        if (json_string_at(doc, "sid", rid, sizeof(rid)) != 1 || rid[0] == '\0') {
            return VOLTS_WIRE_ERR_FIELD_REQUIRED;
        }
        break;
    case CMD_ERROR:
        if (json_string_at(doc, "rid", rid, sizeof(rid)) != 1 || !find_key(doc, "code")) {
            return VOLTS_WIRE_ERR_FIELD_REQUIRED;
        }
        break;
    default:
        break;
    }
    return VOLTS_WIRE_ERR_NONE;
}