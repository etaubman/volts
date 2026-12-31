#include "volts.hpp"

void snippets(volts::Session& session) {
  session.publish("update", "sensors", "S-1048", R"({"status":"ONLINE","value":"0"})");
  session.subscribe("sub", "online", "sensors", "/status = 'ONLINE'");
  session.get("g1", "sensors", "S-1048");
  (void)session.supports("snapshot");
  (void)session.welcome();
  (void)session.next();
}
