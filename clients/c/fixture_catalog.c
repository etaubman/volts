#include "fixture_expectations.h"
#include "volts_json.h"
#include "volts_wire.h"

#include <stdio.h>
#include <stdlib.h>
#include <string.h>

static char *read_file(const char *path, size_t *out_len) {
    FILE *f = fopen(path, "rb");
    if (!f) {
        return NULL;
    }
    if (fseek(f, 0, SEEK_END) != 0) {
        fclose(f);
        return NULL;
    }
    long sz = ftell(f);
    if (sz < 0) {
        fclose(f);
        return NULL;
    }
    rewind(f);
    char *buf = malloc((size_t)sz + 1);
    if (!buf) {
        fclose(f);
        return NULL;
    }
    size_t got = fread(buf, 1, (size_t)sz, f);
    fclose(f);
    if (got != (size_t)sz) {
        free(buf);
        return NULL;
    }
    buf[sz] = '\0';
    *out_len = (size_t)sz;
    return buf;
}

static int hex_nibble(char c) {
    if (c >= '0' && c <= '9') {
        return c - '0';
    }
    if (c >= 'a' && c <= 'f') {
        return c - 'a' + 10;
    }
    if (c >= 'A' && c <= 'F') {
        return c - 'A' + 10;
    }
    return -1;
}

static int decode_hex(const char *hex, uint8_t *out, size_t out_cap, size_t *out_len) {
    size_t n = strlen(hex);
    if (n % 2 != 0) {
        return -1;
    }
    size_t bytes = n / 2;
    if (bytes > out_cap) {
        return -1;
    }
    for (size_t i = 0; i < bytes; ++i) {
        int hi = hex_nibble(hex[i * 2]);
        int lo = hex_nibble(hex[i * 2 + 1]);
        if (hi < 0 || lo < 0) {
            return -1;
        }
        out[i] = (uint8_t)((hi << 4) | lo);
    }
    *out_len = bytes;
    return 0;
}

static int assert_frame(const volts_fixture_frame_expect *exp, const volts_wire_frame *frame) {
    if (exp->has_header) {
        if (frame->header.command != exp->command || frame->header.flags != exp->flags ||
            frame->header.topic_handle != exp->topic_handle ||
            frame->header.sub_handle != exp->sub_handle ||
            frame->header.source_offset != exp->source_offset ||
            frame->header.ingest_ns != exp->ingest_ns ||
            frame->header.correlation != exp->correlation) {
            return 0;
        }
    }
    if (exp->extension_count != frame->extension_count) {
        return 0;
    }
    for (uint8_t i = 0; i < exp->extension_count; ++i) {
        if (frame->extensions[i].type != exp->extensions[i].type) {
            return 0;
        }
        uint8_t buf[256];
        size_t blen = 0;
        if (decode_hex(exp->extensions[i].value_hex, buf, sizeof(buf), &blen) != 0) {
            return 0;
        }
        if (blen != frame->extensions[i].value_len ||
            memcmp(buf, frame->extensions[i].value, blen) != 0) {
            return 0;
        }
    }
    if (exp->payload_json && exp->payload_json[0]) {
        volts_json_slice actual = {frame->payload, frame->payload_len};
        volts_json_slice expect = {(const uint8_t *)exp->payload_json, strlen(exp->payload_json)};
        if (!volts_json_objects_equal(actual, expect)) {
            return 0;
        }
    }
    return 1;
}

/** Decode with a stack frame filled with 0xF1 (pattern-init regression). */
int fixture_wire_pattern_regression(void) {
    const char *path = "clients/fixtures/bin/valid/welcome_golden.bin";
    size_t len = 0;
    char *data = read_file(path, &len);
    if (!data) {
        fprintf(stderr, "FAIL pattern regression missing fixture\n");
        return 0;
    }
    volts_wire_frame poisoned;
    memset(&poisoned, 0xF1, sizeof(poisoned));
    volts_wire_error err = volts_wire_decode_exact((const uint8_t *)data, len, &poisoned);
    if (err != VOLTS_WIRE_ERR_NONE) {
        fprintf(stderr, "FAIL pattern regression decode %s\n", volts_wire_error_name(err));
        volts_wire_frame_release(&poisoned);
        free(data);
        return 0;
    }
    volts_wire_frame_release(&poisoned);
    memset(&poisoned, 0xF1, sizeof(poisoned));
    err = volts_wire_decode_exact((const uint8_t *)data, len, &poisoned);
    if (err != VOLTS_WIRE_ERR_NONE) {
        fprintf(stderr, "FAIL pattern regression second decode\n");
        volts_wire_frame_release(&poisoned);
        free(data);
        return 0;
    }
    volts_wire_frame_release(&poisoned);
    free(data);
    return 1;
}

int fixture_catalog_run_all(void) {
    int passed = 0;
    const char *root = "clients/fixtures/";
    for (size_t i = 0; i < VOLTS_FIXTURE_EXPECT_COUNT; ++i) {
        const volts_fixture_expect *tc = &VOLTS_FIXTURE_EXPECTS[i];
        char path[512];
        snprintf(path, sizeof(path), "%s%s", root, tc->file);
        size_t len = 0;
        char *data = read_file(path, &len);
        if (!data) {
            fprintf(stderr, "FAIL missing %s\n", path);
            return passed;
        }
        if (tc->expect_complete) {
            size_t offset = 0;
            for (uint8_t fi = 0; fi < tc->frame_count; ++fi) {
                volts_wire_frame frame;
                if (volts_wire_decode((const uint8_t *)data + offset, len - offset, &frame) !=
                        VOLTS_WIRE_OK ||
                    volts_wire_validate_payload(&frame) != VOLTS_WIRE_ERR_NONE) {
                    fprintf(stderr, "FAIL %s frame %u decode\n", tc->id, fi);
                    volts_wire_frame_release(&frame);
                    free(data);
                    return passed;
                }
                if (!assert_frame(&tc->frames[fi], &frame)) {
                    fprintf(stderr, "FAIL %s frame %u catalog\n", tc->id, fi);
                    volts_wire_frame_release(&frame);
                    free(data);
                    return passed;
                }
                offset += frame.consumed;
                volts_wire_frame_release(&frame);
            }
            if (offset != len) {
                fprintf(stderr, "FAIL %s trailing concat bytes\n", tc->id);
                free(data);
                return passed;
            }
        } else {
            volts_wire_frame frame;
            volts_wire_error err = volts_wire_decode_exact((const uint8_t *)data, len, &frame);
            if (err == VOLTS_WIRE_ERR_NONE ||
                strcmp(volts_wire_error_name(err), tc->error_code) != 0) {
                fprintf(stderr, "FAIL %s expected %s got %s\n", tc->id, tc->error_code,
                        volts_wire_error_name(err));
                volts_wire_frame_release(&frame);
                free(data);
                return passed;
            }
            volts_wire_frame_release(&frame);
        }
        free(data);
        passed++;
    }
    return passed;
}