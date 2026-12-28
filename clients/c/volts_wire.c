#include "volts_wire.h"

#include "volts_json.h"

#include <stdlib.h>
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

void volts_wire_frame_init(volts_wire_frame *frame) {
    if (frame) {
        memset(frame, 0, sizeof(*frame));
    }
}

void volts_wire_frame_release(volts_wire_frame *frame) {
    if (!frame || frame->_wire_live != VOLTS_WIRE_FRAME_LIVE) {
        return;
    }
    free(frame->owned_extensions);
    memset(frame, 0, sizeof(*frame));
}

volts_wire_outcome volts_wire_decode(const uint8_t *data, size_t len, volts_wire_frame *frame) {
    g_last_error = VOLTS_WIRE_ERR_NONE;
    if (!data || !frame) {
        g_last_error = VOLTS_WIRE_ERR_TOO_SHORT;
        return VOLTS_WIRE_ERROR;
    }
    volts_wire_frame_release(frame);
    if (frame->_wire_live != VOLTS_WIRE_FRAME_LIVE) {
        memset(frame, 0, sizeof(*frame));
    }
    frame->_wire_live = VOLTS_WIRE_FRAME_LIVE;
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
    size_t ext_cap = 8;
    frame->owned_extensions = calloc(ext_cap, sizeof(volts_wire_extension));
    if (!frame->owned_extensions) {
        g_last_error = VOLTS_WIRE_ERR_TOO_SHORT;
        return VOLTS_WIRE_ERROR;
    }
    while (pos < ext_end) {
        if (pos + 4 > ext_end) {
            g_last_error = VOLTS_WIRE_ERR_TOO_SHORT;
            volts_wire_frame_release(frame);
            return VOLTS_WIRE_ERROR;
        }
        const uint16_t ty = read_be16(data + pos);
        const uint16_t vlen = read_be16(data + pos + 2);
        pos += 4;
        if (pos + vlen > ext_end) {
            g_last_error = VOLTS_WIRE_ERR_TOO_SHORT;
            volts_wire_frame_release(frame);
            return VOLTS_WIRE_ERROR;
        }
        if (frame->extension_count == ext_cap) {
            ext_cap *= 2;
            volts_wire_extension *grown =
                realloc(frame->owned_extensions, ext_cap * sizeof(volts_wire_extension));
            if (!grown) {
                volts_wire_frame_release(frame);
                g_last_error = VOLTS_WIRE_ERR_TOO_SHORT;
                return VOLTS_WIRE_ERROR;
            }
            frame->owned_extensions = grown;
        }
        frame->owned_extensions[frame->extension_count].type = ty;
        frame->owned_extensions[frame->extension_count].value = data + pos;
        frame->owned_extensions[frame->extension_count].value_len = vlen;
        frame->extension_count++;
        pos += vlen;
    }
    frame->extensions = frame->owned_extensions;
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

static const volts_json_toplevel *find_field(const volts_json_object_view *view, const char *key) {
    for (size_t i = 0; i < view->count; ++i) {
        if (strcmp(view->items[i].key, key) == 0) {
            return &view->items[i];
        }
    }
    return NULL;
}

static volts_wire_error read_string_field(const volts_json_toplevel *f, char *buf, size_t cap,
                                          int allow_empty) {
    if (!f) {
        return VOLTS_WIRE_ERR_FIELD_REQUIRED;
    }
    if (f->kind != VOLTS_JSON_STRING) {
        return VOLTS_WIRE_ERR_INVALID_JSON;
    }
    size_t len = 0;
    if (volts_json_unescape_into(f->string.data, f->string.len, buf, cap, &len) != 0) {
        return VOLTS_WIRE_ERR_INVALID_JSON;
    }
    if (!allow_empty && len == 0) {
        return VOLTS_WIRE_ERR_FIELD_BOUNDARY;
    }
    return VOLTS_WIRE_ERR_NONE;
}

static volts_wire_error offset_field_ok(const volts_json_toplevel *f) {
    if (!f) {
        return VOLTS_WIRE_ERR_FIELD_REQUIRED;
    }
    if (f->kind == VOLTS_JSON_NUMBER && f->has_int) {
        return VOLTS_WIRE_ERR_NONE;
    }
    if (f->kind == VOLTS_JSON_STRING) {
        char buf[128];
        size_t len = 0;
        if (volts_json_unescape_into(f->string.data, f->string.len, buf, sizeof(buf), &len) != 0) {
            return VOLTS_WIRE_ERR_INVALID_JSON;
        }
        for (size_t i = 0; i < len; ++i) {
            if (buf[i] < '0' || buf[i] > '9') {
                return VOLTS_WIRE_ERR_INVALID_JSON;
            }
        }
        return len > 0 ? VOLTS_WIRE_ERR_NONE : VOLTS_WIRE_ERR_FIELD_BOUNDARY;
    }
    return VOLTS_WIRE_ERR_INVALID_JSON;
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

volts_wire_error volts_wire_validate_payload(const volts_wire_frame *frame) {
    volts_json_object_view view;
    memset(&view, 0, sizeof(view));
    volts_wire_error out = VOLTS_WIRE_ERR_NONE;

    if (!frame || !frame->payload) {
        out = VOLTS_WIRE_ERR_FIELD_REQUIRED;
        goto done;
    }
    if (frame->payload_len > VOLTS_WIRE_MAX_PAYLOAD_BYTES) {
        out = VOLTS_WIRE_ERR_FIELD_BOUNDARY;
        goto done;
    }
    if (!volts_utf8_validate_rfc3629(frame->payload, frame->payload_len)) {
        out = VOLTS_WIRE_ERR_INVALID_UTF8;
        goto done;
    }
    volts_json_slice doc = {frame->payload, frame->payload_len};
    if (volts_json_parse_toplevel_object(doc, &view) != 0) {
        out = VOLTS_WIRE_ERR_INVALID_JSON;
        goto done;
    }
    const volts_json_toplevel *op_f = find_field(&view, "op");
    char op[32];
    volts_wire_error err = read_string_field(op_f, op, sizeof(op), 0);
    if (err != VOLTS_WIRE_ERR_NONE) {
        out = err == VOLTS_WIRE_ERR_FIELD_REQUIRED ? VOLTS_WIRE_ERR_INVALID_JSON : err;
        goto done;
    }
    const char *expected = command_op(frame->header.command);
    if (!expected || strcmp(op, expected) != 0) {
        out = VOLTS_WIRE_ERR_OP_MISMATCH;
        goto done;
    }
    char buf[1024];
    switch (frame->header.command) {
    case CMD_HELLO: {
        const volts_json_toplevel *rid_f = find_field(&view, "rid");
        if (!rid_f) {
            out = VOLTS_WIRE_ERR_FIELD_REQUIRED;
            goto done;
        }
        if (rid_f->kind != VOLTS_JSON_STRING) {
            out = VOLTS_WIRE_ERR_INVALID_JSON;
            goto done;
        }
        err = read_string_field(rid_f, buf, sizeof(buf), 0);
        if (err != VOLTS_WIRE_ERR_NONE) {
            out = err;
            goto done;
        }
        const volts_json_toplevel *vers = find_field(&view, "versions");
        if (!vers || vers->kind != VOLTS_JSON_ARRAY) {
            out = VOLTS_WIRE_ERR_FIELD_REQUIRED;
            goto done;
        }
        break;
    }
    case CMD_WELCOME: {
        const volts_json_toplevel *ver = find_field(&view, "version");
        if (!ver) {
            out = VOLTS_WIRE_ERR_FIELD_REQUIRED;
            goto done;
        }
        if (ver->kind != VOLTS_JSON_NUMBER || !ver->has_int) {
            out = VOLTS_WIRE_ERR_INVALID_JSON;
            goto done;
        }
        err = read_string_field(find_field(&view, "sessionId"), buf, sizeof(buf), 0);
        out = err;
        goto done;
    }
    case CMD_PUBLISH: {
        const volts_json_toplevel *rid = find_field(&view, "rid");
        const volts_json_toplevel *topic = find_field(&view, "topic");
        const volts_json_toplevel *key = find_field(&view, "key");
        const volts_json_toplevel *data = find_field(&view, "data");
        if (!rid) {
            out = VOLTS_WIRE_ERR_FIELD_REQUIRED;
            goto done;
        }
        err = read_string_field(rid, buf, sizeof(buf), 0);
        if (err != VOLTS_WIRE_ERR_NONE) {
            out = err;
            goto done;
        }
        if (!topic) {
            out = VOLTS_WIRE_ERR_FIELD_REQUIRED;
            goto done;
        }
        if (topic->kind != VOLTS_JSON_STRING) {
            out = VOLTS_WIRE_ERR_INVALID_JSON;
            goto done;
        }
        size_t tlen = 0;
        if (volts_json_unescape_into(topic->string.data, topic->string.len, buf, sizeof(buf), &tlen) != 0) {
            out = VOLTS_WIRE_ERR_INVALID_JSON;
            goto done;
        }
        if (tlen == 0) {
            out = VOLTS_WIRE_ERR_FIELD_BOUNDARY;
            goto done;
        }
        if (tlen > MAX_TOPIC_LEN) {
            out = VOLTS_WIRE_ERR_FIELD_BOUNDARY;
            goto done;
        }
        if (!key) {
            out = VOLTS_WIRE_ERR_FIELD_REQUIRED;
            goto done;
        }
        if (key->kind != VOLTS_JSON_STRING) {
            out = VOLTS_WIRE_ERR_INVALID_JSON;
            goto done;
        }
        if (!data || data->kind != VOLTS_JSON_OBJECT) {
            out = VOLTS_WIRE_ERR_FIELD_REQUIRED;
            goto done;
        }
        break;
    }
    case CMD_ACK: {
        err = read_string_field(find_field(&view, "rid"), buf, sizeof(buf), 0);
        if (err != VOLTS_WIRE_ERR_NONE) {
            out = err;
            goto done;
        }
        out = offset_field_ok(find_field(&view, "offset"));
        goto done;
    }
    case CMD_ROWS: {
        err = read_string_field(find_field(&view, "sid"), buf, sizeof(buf), 0);
        if (err != VOLTS_WIRE_ERR_NONE) {
            out = err;
            goto done;
        }
        const volts_json_toplevel *rows = find_field(&view, "rows");
        if (!rows || rows->kind != VOLTS_JSON_ARRAY) {
            out = VOLTS_WIRE_ERR_FIELD_REQUIRED;
            goto done;
        }
        break;
    }
    case CMD_ERROR: {
        err = read_string_field(find_field(&view, "rid"), buf, sizeof(buf), 0);
        if (err != VOLTS_WIRE_ERR_NONE) {
            out = err;
            goto done;
        }
        out = read_string_field(find_field(&view, "code"), buf, sizeof(buf), 0);
        goto done;
    }
    default:
        break;
    }
    out = VOLTS_WIRE_ERR_NONE;
done:
    volts_json_object_view_free(&view);
    return out;
}