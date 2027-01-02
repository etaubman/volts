#define _POSIX_C_SOURCE 200809L
#include <stdio.h>
#include <stdlib.h>
#include "volts.h"

int main(int argc, char **argv) {
    if (argc != 3) return 2;
    volts_session *session = volts_session_open_streams(argv[1], *argv[2] ? argv[2] : NULL, 8000);
    if (!session) {
        puts(volts_last_error());
        return 1;
    }
    puts(volts_session_welcome(session));
    fflush(stdout);
    char *line = NULL;
    size_t cap = 0;
    while (getline(&line, &cap, stdin) >= 0) {
        if (line[0] != '\n' && volts_session_send(session, line) != 0) break;
        volts_frame frame;
        if (volts_session_next(session, &frame) != 1) break;
        puts(frame.json);
        fflush(stdout);
    }
    free(line);
    volts_session_close(session);
    return feof(stdin) ? 0 : 1;
}
