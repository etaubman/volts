#ifndef VOLTS_H
#define VOLTS_H

#include <stddef.h>
#include <stdint.h>

#ifdef __cplusplus
extern "C" {
#endif

const char *volts_version(void);
const char *volts_last_error(void);

/** Decode flux.bin.v1 frame. Returns payload length or negative error code. */
long volts_decode_frame(const uint8_t *data, size_t len, uint8_t *out_payload, size_t out_cap);

/** Copy golden WELCOME frame into out. Returns length or negative error. */
long volts_golden_welcome_frame(uint8_t *out, size_t out_cap);

/** Return 0 when payload JSON has op=WELCOME. */
int32_t volts_validate_welcome_json(const char *payload_utf8);

#ifdef __cplusplus
}
#endif

#endif /* VOLTS_H */