#include "../host/android.h"

static ZxValue call(ZxRuntime *r, void *state, ZxValue request) {
  ZxValue reply = zx_java_call(r, state, request);
  return reply.type == ZX_VOID
             ? zx_utf8(r, "{\"state\":\"error\",\"error\":\"network\"}")
             : reply;
}

void zx_websocket_prepare(ZxRuntime *r, void *platform) {
  zx_register_service(r, "websocket", call,
                      zx_java_service(platform, "com/ziran/modules/WebSocket"),
                      zx_java_dispose);
}
