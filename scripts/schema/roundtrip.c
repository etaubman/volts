#include "topic.h"
#include <stdio.h>

int main(void) {
    if (strcmp(VTOPIC_NAME,"desk.orders") || strcmp(VTOPIC_VERSION,"1.0.0")) return 1;
    char line[16384];
    vtopic_record row;
    memset(&row,0,sizeof(row));
    while (fgets(line,sizeof(line),stdin)) {
        if (!vtopic_decode((const uint8_t*)line,strlen(line),"A",1,&row)) {
            puts("null");
            continue;
        }
        size_t length=0;
        char *output=vtopic_encode(&row,&length);
        if (!output || strlen(output)!=length) {
            free(output);
            vtopic_free(&row);
            return 1;
        }
        puts(output);
        free(output);
    }
    vtopic_free(&row);
    vtopic_free(&row);
    return ferror(stdin) ? 1 : 0;
}
