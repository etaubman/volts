#include "fixture_registry.h"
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
    char *buf = malloc((size_t)sz);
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
    *out_len = (size_t)sz;
    return buf;
}

static int header_field_matches(const volts_wire_frame *frame, const char *meta_json) {
    char buf[32];
    snprintf(buf, sizeof(buf), "\"ingestNs\":\"%llu\"", (unsigned long long)frame->header.ingest_ns);
    if (strstr(meta_json, "\"ingestNs\"") && !strstr(meta_json, buf)) {
        return 0;
    }
    snprintf(buf, sizeof(buf), "\"correlation\":\"%llu\"", (unsigned long long)frame->header.correlation);
    if (strstr(meta_json, "\"correlation\"") && !strstr(meta_json, buf)) {
        return 0;
    }
    return 1;
}

int main(void) {
    int passed = 0;
    const char *root = "clients/fixtures/";
    for (size_t i = 0; i < VOLTS_FIXTURE_CASE_COUNT; ++i) {
        const volts_fixture_case *tc = &VOLTS_FIXTURE_CASES[i];
        char path[512];
        snprintf(path, sizeof(path), "%s%s", root, tc->file);

        size_t len = 0;
        char *data = read_file(path, &len);
        if (!data) {
            fprintf(stderr, "FAIL missing %s\n", path);
            return 1;
        }

        volts_wire_frame frame;
        if (strstr(tc->meta_json, "\"frames\":2")) {
            volts_wire_frame first;
            if (volts_wire_decode((const uint8_t *)data, len, &first) != VOLTS_WIRE_OK ||
                volts_wire_validate_payload(&first) != VOLTS_WIRE_ERR_NONE) {
                fprintf(stderr, "FAIL %s concat first frame\n", tc->id);
                volts_wire_frame_release(&first);
                free(data);
                return 1;
            }
            const size_t off = first.consumed;
            volts_wire_frame_release(&first);
            if (volts_wire_decode((const uint8_t *)data + off, len - off, &frame) != VOLTS_WIRE_OK ||
                volts_wire_validate_payload(&frame) != VOLTS_WIRE_ERR_NONE ||
                frame.consumed != len - off) {
                fprintf(stderr, "FAIL %s concat second frame\n", tc->id);
                volts_wire_frame_release(&frame);
                free(data);
                return 1;
            }
            volts_wire_frame_release(&frame);
        } else if (tc->expect_complete) {
            volts_wire_error err = volts_wire_decode_exact((const uint8_t *)data, len, &frame);
            if (err != VOLTS_WIRE_ERR_NONE) {
                fprintf(stderr, "FAIL %s expected complete got %s\n", tc->id, volts_wire_error_name(err));
                volts_wire_frame_release(&frame);
                free(data);
                return 1;
            }
            if (!header_field_matches(&frame, tc->meta_json)) {
                fprintf(stderr, "FAIL %s header fields\n", tc->id);
                volts_wire_frame_release(&frame);
                free(data);
                return 1;
            }
            volts_wire_frame_release(&frame);
        } else {
            volts_wire_error err = volts_wire_decode_exact((const uint8_t *)data, len, &frame);
            if (err == VOLTS_WIRE_ERR_NONE) {
                fprintf(stderr, "FAIL %s expected reject\n", tc->id);
                volts_wire_frame_release(&frame);
                free(data);
                return 1;
            }
            if (strcmp(volts_wire_error_name(err), tc->error_code) != 0) {
                fprintf(stderr, "FAIL %s expected %s got %s\n", tc->id, tc->error_code,
                        volts_wire_error_name(err));
                volts_wire_frame_release(&frame);
                free(data);
                return 1;
            }
            volts_wire_frame_release(&frame);
        }
        free(data);
        passed++;
    }
    printf("c_wire_fixture_tests_ok passed=%d\n", passed);
    return 0;
}