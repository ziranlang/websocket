#ifndef ZIRAN_WEBSOCKET_TRANSPORT_H
#define ZIRAN_WEBSOCKET_TRANSPORT_H
#include <curl/curl.h>

/* Configure a fresh RFC 6455 connection and fail before dispatch if a
 * required option is unavailable. Local devices never use system proxies. */
static inline CURLcode zx_ws_transport(CURL *easy, const char *url, int lan,
                                       struct curl_slist *headers) {
#define WS_SET(key, value)                                                             \
  do {                                                                                 \
    CURLcode rc = curl_easy_setopt(easy, key, value);                                  \
    if (rc != CURLE_OK)                                                                \
      return rc;                                                                       \
  } while (0)
  WS_SET(CURLOPT_URL, url);
  WS_SET(CURLOPT_PROTOCOLS_STR, "ws,wss");
  WS_SET(CURLOPT_CONNECT_ONLY, 2L);
  WS_SET(CURLOPT_SSL_VERIFYPEER, 1L);
  WS_SET(CURLOPT_SSL_VERIFYHOST, 2L);
  WS_SET(CURLOPT_FOLLOWLOCATION, 0L);
  WS_SET(CURLOPT_NOSIGNAL, 1L);
  if (lan) {
    WS_SET(CURLOPT_PROXY, "");
    WS_SET(CURLOPT_NOPROXY, "*");
    WS_SET(CURLOPT_CONNECTTIMEOUT, 10L);
  }
  if (headers) {
    WS_SET(CURLOPT_HTTPHEADER, headers);
  }
#undef WS_SET
  return CURLE_OK;
}
#endif
