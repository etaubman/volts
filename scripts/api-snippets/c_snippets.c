#include "volts.h"

void snippets(volts_session* session) {
  volts_session_publish(session, "update", "sensors", "S-1048", "{\"status\":\"ONLINE\",\"value\":\"0\"}");
  volts_session_subscribe(session, "sub", "online", "sensors", "/status = 'ONLINE'");
  volts_session_get(session, "g1", "sensors", "S-1048");
}
