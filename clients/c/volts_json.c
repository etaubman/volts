#include "volts_json.h"

#include <limits.h>
#include <stdlib.h>
#include <string.h>

typedef struct {
    const uint8_t *p;
    const uint8_t *end;
} cursor;

static int at_end(cursor *c) { return c->p >= c->end; }

static int skip_ws(cursor *c) {
    while (!at_end(c)) {
        uint8_t ch = *c->p;
        if (ch == ' ' || ch == '\t' || ch == '\n' || ch == '\r') {
            c->p++;
            continue;
        }
        return 0;
    }
    return 0;
}

int volts_utf8_validate_rfc3629(const uint8_t *s, size_t n) {
    size_t i = 0;
    while (i < n) {
        uint8_t c = s[i];
        if (c <= 0x7F) {
            if (c == 0) {
                return 0;
            }
            i++;
            continue;
        }
        if (c >= 0x80 && c <= 0xBF) {
            return 0;
        }
        if (c >= 0xC2 && c <= 0xDF) {
            if (i + 1 >= n || (s[i + 1] & 0xC0) != 0x80) {
                return 0;
            }
            i += 2;
            continue;
        }
        if (c >= 0xE0 && c <= 0xEF) {
            if (i + 2 >= n) {
                return 0;
            }
            uint8_t b1 = s[i + 1], b2 = s[i + 2];
            if ((b1 & 0xC0) != 0x80 || (b2 & 0xC0) != 0x80) {
                return 0;
            }
            if (c == 0xE0 && b1 < 0xA0) {
                return 0;
            }
            if (c == 0xED && b1 >= 0xA0) {
                return 0;
            }
            i += 3;
            continue;
        }
        if (c >= 0xF0 && c <= 0xF4) {
            if (i + 3 >= n) {
                return 0;
            }
            uint8_t b1 = s[i + 1], b2 = s[i + 2], b3 = s[i + 3];
            if ((b1 & 0xC0) != 0x80 || (b2 & 0xC0) != 0x80 || (b3 & 0xC0) != 0x80) {
                return 0;
            }
            if (c == 0xF0 && b1 < 0x90) {
                return 0;
            }
            if (c == 0xF4 && b1 >= 0x90) {
                return 0;
            }
            if (c > 0xF4) {
                return 0;
            }
            i += 4;
            continue;
        }
        return 0;
    }
    return 1;
}

static int key_duplicate_block(const char *key_block, size_t key_count, size_t key_stride,
                               const char *key) {
    for (size_t i = 0; i < key_count; ++i) {
        if (strcmp(key_block + i * key_stride, key) == 0) {
            return 1;
        }
    }
    return 0;
}

void volts_json_object_view_free(volts_json_object_view *out) {
    if (!out) {
        return;
    }
    free(out->items);
    out->items = NULL;
    out->count = 0;
    out->capacity = 0;
}

/** Parse decimal digits in [start,end) into int64 when they fit; otherwise clear has_int. */
static int classify_number_int(const uint8_t *start, const uint8_t *end, int64_t *value,
                               int *has_int) {
    *has_int = 0;
    if (start >= end) {
        return -1;
    }
    const uint8_t *p = start;
    int neg = 0;
    if (*p == '-') {
        neg = 1;
        p++;
    }
    if (p >= end) {
        return -1;
    }
    uint64_t acc = 0;
    const uint64_t limit = neg ? (uint64_t)INT64_MAX + 1u : (uint64_t)INT64_MAX;
    while (p < end) {
        uint8_t ch = *p;
        if (ch < '0' || ch > '9') {
            return -1;
        }
        uint8_t digit = (uint8_t)(ch - '0');
        if (acc > limit / 10u || (acc == limit / 10u && digit > (limit % 10u))) {
            *has_int = 0;
            return 0;
        }
        acc = acc * 10u + digit;
        p++;
    }
    *has_int = 1;
    if (neg) {
        if (acc == (uint64_t)INT64_MAX + 1u) {
            *value = INT64_MIN;
        } else {
            *value = -(int64_t)acc;
        }
    } else {
        *value = (int64_t)acc;
    }
    return 0;
}

static int hex_val(uint8_t ch) {
    if (ch >= '0' && ch <= '9') {
        return ch - '0';
    }
    if (ch >= 'a' && ch <= 'f') {
        return ch - 'a' + 10;
    }
    if (ch >= 'A' && ch <= 'F') {
        return ch - 'A' + 10;
    }
    return -1;
}

static int decode_string_utf8(const uint8_t *start, const uint8_t *end, uint8_t *out, size_t out_cap,
                              size_t *out_len);

int volts_json_unescape_into(const uint8_t *start, size_t in_len, char *out, size_t out_cap,
                             size_t *out_len) {
    const uint8_t *end = start + in_len;
    uint8_t tmp[8192];
    size_t dlen = 0;
    if (decode_string_utf8(start, end, tmp, sizeof(tmp), &dlen) != 0) {
        return -1;
    }
    if (dlen >= out_cap) {
        return -1;
    }
    memcpy(out, tmp, dlen);
    out[dlen] = '\0';
    *out_len = dlen;
    return 0;
}

static int decode_string_utf8(const uint8_t *start, const uint8_t *end, uint8_t *out, size_t out_cap,
                            size_t *out_len) {
    size_t o = 0;
    const uint8_t *q = start;
    while (q < end) {
        uint8_t ch = *q++;
        if (ch != '\\') {
            if (o < out_cap) {
                out[o++] = ch;
            }
            continue;
        }
        if (q >= end) {
            return -1;
        }
        uint8_t esc = *q++;
        if (esc == 'u') {
            if (q + 3 >= end) {
                return -1;
            }
            int h0 = hex_val(q[0]), h1 = hex_val(q[1]), h2 = hex_val(q[2]), h3 = hex_val(q[3]);
            if (h0 < 0 || h1 < 0 || h2 < 0 || h3 < 0) {
                return -1;
            }
            q += 4;
            uint32_t cp = (uint32_t)((h0 << 12) | (h1 << 8) | (h2 << 4) | h3);
            if (cp >= 0xD800 && cp <= 0xDFFF) {
                return -1;
            }
            uint8_t seq[4];
            size_t sl = 0;
            if (cp < 0x80) {
                seq[sl++] = (uint8_t)cp;
            } else if (cp < 0x800) {
                seq[0] = (uint8_t)(0xC0 | (cp >> 6));
                seq[1] = (uint8_t)(0x80 | (cp & 0x3F));
                sl = 2;
            } else {
                seq[0] = (uint8_t)(0xE0 | (cp >> 12));
                seq[1] = (uint8_t)(0x80 | ((cp >> 6) & 0x3F));
                seq[2] = (uint8_t)(0x80 | (cp & 0x3F));
                sl = 3;
            }
            for (size_t i = 0; i < sl && o < out_cap; ++i) {
                out[o++] = seq[i];
            }
            continue;
        }
        if (esc == '"' || esc == '\\' || esc == '/') {
            if (o < out_cap) {
                out[o++] = esc;
            }
        } else if (esc == 'b' && o < out_cap) {
            out[o++] = '\b';
        } else if (esc == 'f' && o < out_cap) {
            out[o++] = '\f';
        } else if (esc == 'n' && o < out_cap) {
            out[o++] = '\n';
        } else if (esc == 'r' && o < out_cap) {
            out[o++] = '\r';
        } else if (esc == 't' && o < out_cap) {
            out[o++] = '\t';
        } else {
            return -1;
        }
    }
    *out_len = o;
    return 0;
}

static int parse_string(cursor *c) {
    if (at_end(c) || *c->p != '"') {
        return -1;
    }
    const uint8_t *start = ++c->p;
    while (!at_end(c)) {
        uint8_t ch = *c->p;
        if (ch == '"') {
            uint8_t buf[4096];
            size_t dlen = 0;
            if (decode_string_utf8(start, c->p, buf, sizeof(buf), &dlen) != 0) {
                return -1;
            }
            if (!volts_utf8_validate_rfc3629(buf, dlen)) {
                return -1;
            }
            c->p++;
            return 0;
        }
        if (ch == '\\') {
            c->p++;
            if (at_end(c)) {
                return -1;
            }
            uint8_t esc = *c->p++;
            if (esc == 'u') {
                if (c->p + 3 >= c->end) {
                    return -1;
                }
                if (hex_val(c->p[0]) < 0 || hex_val(c->p[1]) < 0 || hex_val(c->p[2]) < 0 ||
                    hex_val(c->p[3]) < 0) {
                    return -1;
                }
                c->p += 4;
            } else if (esc != '"' && esc != '\\' && esc != '/' && esc != 'b' && esc != 'f' && esc != 'n' &&
                       esc != 'r' && esc != 't') {
                return -1;
            }
            continue;
        }
        if (ch < 0x20) {
            return -1;
        }
        c->p++;
    }
    return -1;
}

static int parse_number(cursor *c) {
    if (at_end(c)) {
        return -1;
    }
    const uint8_t *start = c->p;
    if (*c->p == '-') {
        c->p++;
    }
    if (at_end(c) || (*c->p < '0' || *c->p > '9')) {
        return -1;
    }
    if (*c->p == '0') {
        c->p++;
    } else {
        while (!at_end(c) && *c->p >= '0' && *c->p <= '9') {
            c->p++;
        }
    }
    if (!at_end(c) && *c->p == '.') {
        return -1;
    }
    if (!at_end(c) && (*c->p == 'e' || *c->p == 'E')) {
        return -1;
    }
    (void)start;
    return 0;
}

static int parse_value(cursor *c, int depth);

static int parse_object(cursor *c, int depth) {
    char *key_block = NULL;
    size_t key_count = 0;
    size_t key_cap = 0;
    const size_t key_stride = VOLTS_JSON_MAX_KEY_NAME;
    int rc = -1;

    if (at_end(c) || *c->p != '{') {
        return -1;
    }
    c->p++;
    skip_ws(c);
    if (!at_end(c) && *c->p == '}') {
        c->p++;
        return 0;
    }
    for (;;) {
        skip_ws(c);
        if (at_end(c) || *c->p != '"') {
            goto done;
        }
        const uint8_t *kstart = ++c->p;
        while (!at_end(c) && *c->p != '"') {
            if (*c->p == '\\') {
                goto done;
            }
            c->p++;
        }
        if (at_end(c)) {
            goto done;
        }
        size_t klen = (size_t)(c->p - kstart);
        if (klen >= key_stride) {
            goto done;
        }
        if (key_count >= key_cap) {
            size_t new_cap = key_cap ? key_cap * 2u : 16u;
            char *grown = realloc(key_block, new_cap * key_stride);
            if (!grown) {
                goto done;
            }
            key_block = grown;
            key_cap = new_cap;
        }
        char *slot = key_block + key_count * key_stride;
        memcpy(slot, kstart, klen);
        slot[klen] = '\0';
        c->p++;
        if (key_duplicate_block(key_block, key_count, key_stride, slot)) {
            goto done;
        }
        key_count++;
        skip_ws(c);
        if (at_end(c) || *c->p != ':') {
            goto done;
        }
        c->p++;
        skip_ws(c);
        if (parse_value(c, depth + 1) != 0) {
            goto done;
        }
        skip_ws(c);
        if (at_end(c)) {
            goto done;
        }
        if (*c->p == '}') {
            c->p++;
            rc = 0;
            goto done;
        }
        if (*c->p != ',') {
            goto done;
        }
        c->p++;
    }
done:
    free(key_block);
    return rc;
}

static int parse_array(cursor *c, int depth) {
    if (at_end(c) || *c->p != '[') {
        return -1;
    }
    c->p++;
    skip_ws(c);
    if (!at_end(c) && *c->p == ']') {
        c->p++;
        return 0;
    }
    for (;;) {
        skip_ws(c);
        if (parse_value(c, depth + 1) != 0) {
            return -1;
        }
        skip_ws(c);
        if (at_end(c)) {
            return -1;
        }
        if (*c->p == ']') {
            c->p++;
            return 0;
        }
        if (*c->p != ',') {
            return -1;
        }
        c->p++;
    }
}

static int parse_literal(cursor *c, const char *lit) {
    size_t n = strlen(lit);
    if ((size_t)(c->end - c->p) < n || memcmp(c->p, lit, n) != 0) {
        return -1;
    }
    c->p += n;
    return 0;
}

static int parse_value(cursor *c, int depth) {
    if (depth > VOLTS_JSON_MAX_DEPTH) {
        return -1;
    }
    skip_ws(c);
    if (at_end(c)) {
        return -1;
    }
    uint8_t ch = *c->p;
    if (ch == '"') {
        return parse_string(c);
    }
    if (ch == '{') {
        return parse_object(c, depth);
    }
    if (ch == '[') {
        return parse_array(c, depth);
    }
    if (ch == '-' || (ch >= '0' && ch <= '9')) {
        return parse_number(c);
    }
    if (ch == 't') {
        return parse_literal(c, "true");
    }
    if (ch == 'f') {
        return parse_literal(c, "false");
    }
    if (ch == 'n') {
        return parse_literal(c, "null");
    }
    return -1;
}

int volts_json_validate_document(volts_json_slice doc) {
    if (!doc.data) {
        return -1;
    }
    cursor c = {doc.data, doc.data + doc.len};
    skip_ws(&c);
    skip_ws(&c);
    if (at_end(&c) || *c.p != '{') {
        return -1;
    }
    if (parse_value(&c, 0) != 0) {
        return -1;
    }
    skip_ws(&c);
    if (!at_end(&c)) {
        return -1;
    }
    return 0;
}

static int match_literal(cursor *c, const uint8_t *lit, size_t n) {
    if ((size_t)(c->end - c->p) < n) {
        return -1;
    }
    if (memcmp(c->p, lit, n) != 0) {
        return -1;
    }
    c->p += n;
    return 0;
}

static int classify_toplevel_value(cursor *c, volts_json_toplevel *item) {
    const uint8_t *raw = c->p;
    skip_ws(c);
    if (at_end(c)) {
        return -1;
    }
    uint8_t ch = *c->p;
    if (ch == '"') {
        const uint8_t *s = ++c->p;
        while (!at_end(c) && *c->p != '"') {
            if (*c->p == '\\') {
                c->p++;
                if (at_end(c)) {
                    return -1;
                }
                if (*c->p == 'u') {
                    c->p += 5;
                } else {
                    c->p++;
                }
                continue;
            }
            c->p++;
        }
        if (at_end(c)) {
            return -1;
        }
        c->p++;
        item->kind = VOLTS_JSON_STRING;
        item->raw_value = (volts_json_slice){raw, (size_t)(c->p - raw)};
        item->string = (volts_json_slice){s, (size_t)(c->p - 1 - s)};
        return 0;
    }
    if (ch == '{') {
        item->kind = VOLTS_JSON_OBJECT;
        if (parse_object(c, 1) != 0) {
            return -1;
        }
        item->raw_value = (volts_json_slice){raw, (size_t)(c->p - raw)};
        return 0;
    }
    if (ch == '[') {
        item->kind = VOLTS_JSON_ARRAY;
        if (parse_array(c, 1) != 0) {
            return -1;
        }
        item->raw_value = (volts_json_slice){raw, (size_t)(c->p - raw)};
        return 0;
    }
    if (ch == '-' || (ch >= '0' && ch <= '9')) {
        const uint8_t *nstart = c->p;
        item->kind = VOLTS_JSON_NUMBER;
        if (parse_number(c) != 0) {
            return -1;
        }
        item->raw_value = (volts_json_slice){nstart, (size_t)(c->p - nstart)};
        if (classify_number_int(nstart, c->p, &item->int_value, &item->has_int) != 0) {
            return -1;
        }
        return 0;
    }
    if (ch == 't' && match_literal(c, (const uint8_t *)"true", 4) == 0) {
        item->kind = VOLTS_JSON_BOOL;
        item->int_value = 1;
        return 0;
    }
    if (ch == 'f' && match_literal(c, (const uint8_t *)"false", 5) == 0) {
        item->kind = VOLTS_JSON_BOOL;
        item->int_value = 0;
        return 0;
    }
    if (ch == 'n' && match_literal(c, (const uint8_t *)"null", 4) == 0) {
        item->kind = VOLTS_JSON_NULL;
        return 0;
    }
    return -1;
}

int volts_json_parse_toplevel_object(volts_json_slice doc, volts_json_object_view *out) {
    if (!out || volts_json_validate_document(doc) != 0) {
        return -1;
    }
    volts_json_object_view_free(out);
    cursor c = {doc.data, doc.data + doc.len};
    skip_ws(&c);
    if (at_end(&c) || *c.p != '{') {
        return -1;
    }
    c.p++;
    skip_ws(&c);
    if (!at_end(&c) && *c.p == '}') {
        return 0;
    }
    for (;;) {
        skip_ws(&c);
        if (at_end(&c) || *c.p != '"') {
            volts_json_object_view_free(out);
            return -1;
        }
        const uint8_t *kstart = ++c.p;
        while (!at_end(&c) && *c.p != '"') {
            if (*c.p == '\\') {
                volts_json_object_view_free(out);
                return -1;
            }
            c.p++;
        }
        if (at_end(&c)) {
            volts_json_object_view_free(out);
            return -1;
        }
        size_t klen = (size_t)(c.p - kstart);
        if (klen >= VOLTS_JSON_MAX_KEY_NAME) {
            volts_json_object_view_free(out);
            return -1;
        }
        if (out->count >= out->capacity) {
            size_t new_cap = out->capacity ? out->capacity * 2u : 16u;
            volts_json_toplevel *grown =
                realloc(out->items, new_cap * sizeof(volts_json_toplevel));
            if (!grown) {
                volts_json_object_view_free(out);
                return -1;
            }
            out->items = grown;
            out->capacity = new_cap;
        }
        memcpy(out->items[out->count].key, kstart, klen);
        out->items[out->count].key[klen] = '\0';
        for (size_t di = 0; di < out->count; ++di) {
            if (strcmp(out->items[di].key, out->items[out->count].key) == 0) {
                volts_json_object_view_free(out);
                return -1;
            }
        }
        c.p++;
        skip_ws(&c);
        if (at_end(&c) || *c.p != ':') {
            volts_json_object_view_free(out);
            return -1;
        }
        c.p++;
        if (classify_toplevel_value(&c, &out->items[out->count]) != 0) {
            volts_json_object_view_free(out);
            return -1;
        }
        out->count++;
        skip_ws(&c);
        if (at_end(&c)) {
            volts_json_object_view_free(out);
            return -1;
        }
        if (*c.p == '}') {
            c.p++;
            skip_ws(&c);
            if (!at_end(&c)) {
                volts_json_object_view_free(out);
                return -1;
            }
            return 0;
        }
        if (*c.p != ',') {
            volts_json_object_view_free(out);
            return -1;
        }
        c.p++;
    }
}

static int toplevel_values_equal(const volts_json_toplevel *a, const volts_json_toplevel *b) {
    if (a->kind != b->kind) {
        return 0;
    }
    switch (a->kind) {
    case VOLTS_JSON_NULL:
        return 1;
    case VOLTS_JSON_BOOL:
        return a->int_value == b->int_value;
    case VOLTS_JSON_NUMBER:
        if (a->has_int && b->has_int) {
            return a->int_value == b->int_value;
        }
        if (a->raw_value.len != b->raw_value.len) {
            return 0;
        }
        return memcmp(a->raw_value.data, b->raw_value.data, a->raw_value.len) == 0;
    case VOLTS_JSON_STRING: {
        char abuf[4096], bbuf[4096];
        size_t alen = 0, blen = 0;
        if (volts_json_unescape_into(a->string.data, a->string.len, abuf, sizeof(abuf), &alen) != 0) {
            return 0;
        }
        if (volts_json_unescape_into(b->string.data, b->string.len, bbuf, sizeof(bbuf), &blen) != 0) {
            return 0;
        }
        return alen == blen && memcmp(abuf, bbuf, alen) == 0;
    }
    case VOLTS_JSON_ARRAY:
        if (a->raw_value.len != b->raw_value.len) {
            return 0;
        }
        return memcmp(a->raw_value.data, b->raw_value.data, a->raw_value.len) == 0;
    case VOLTS_JSON_OBJECT:
        return volts_json_objects_equal(a->raw_value, b->raw_value);
    default:
        return 0;
    }
}

int volts_json_objects_equal(volts_json_slice a, volts_json_slice b) {
    if (a.len == b.len && (a.len == 0 || memcmp(a.data, b.data, a.len) == 0)) {
        return 1;
    }
    volts_json_object_view av;
    volts_json_object_view bv;
    memset(&av, 0, sizeof(av));
    memset(&bv, 0, sizeof(bv));
    int eq = 0;
    if (volts_json_parse_toplevel_object(a, &av) != 0) {
        goto done;
    }
    if (volts_json_parse_toplevel_object(b, &bv) != 0) {
        goto done;
    }
    if (av.count != bv.count) {
        goto done;
    }
    eq = 1;
    for (size_t i = 0; i < bv.count; ++i) {
        const volts_json_toplevel *bf = &bv.items[i];
        const volts_json_toplevel *af = NULL;
        for (size_t j = 0; j < av.count; ++j) {
            if (strcmp(av.items[j].key, bf->key) == 0) {
                af = &av.items[j];
                break;
            }
        }
        if (!af || !toplevel_values_equal(af, bf)) {
            eq = 0;
            break;
        }
    }
done:
    volts_json_object_view_free(&av);
    volts_json_object_view_free(&bv);
    return eq;
}