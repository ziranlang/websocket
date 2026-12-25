#include "../host/services.h"
#include "../json/host.h"

#include <curl/curl.h>
#include <math.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <time.h>

#define WS_CONNECTIONS 8
#define WS_MESSAGE_MAX 8388608
#define WS_CHUNK 16384
#define WS_CLOSE_TIMEOUT 5
#define WS_LAN_CONNECT_TIMEOUT 10L
#define WS_POLL_MESSAGES 32

typedef struct {
  unsigned flags;
  char *data;
  size_t length, offset;
} Pending;

typedef struct {
  int id, connected, failed, close_sent, close_seen, close_code;
  time_t close_at;
  CURL *easy;
  struct curl_slist *headers;
  Pending pending[8];
  size_t pending_count;
  char *frame;
  size_t frame_length, frame_capacity;
  int frame_flags;
} Socket;

typedef struct {
  CURLM *multi;
  int next_id;
  Socket sockets[WS_CONNECTIONS];
} Websockets;

/* Replies are raw JSON data. A value with no RFC 8259 form is a defect in
 * this provider: fail with its name instead of dropping it. */
static ZxValue websocket_wire(ZxRuntime *r, ZxValue data) {
  ZiranJsonHostResult written = ziran_json_host_write(r, data);
  if (written.error) {
    zx_error("websocket JSON data: %s", written.error);
  }
  return written.value;
}

static ZxValue ws_error(ZxRuntime *r, const char *error) {
  ZxValue keys[] = {zx_utf8(r, "state"), zx_utf8(r, "error")};
  ZxValue values[] = {zx_utf8(r, "error"), zx_utf8(r, error)};
  return websocket_wire(r, zx_object(r, keys, values, 2));
}

static ZxValue ws_field(ZxRuntime *r, ZxValue value, const char *name) {
  return value.type == ZX_OBJECT ? zx_get(r, value, zx_utf8(r, name)) : zx_void();
}

static char *ws_text(ZxRuntime *r, ZxValue value, size_t max) {
  if (value.type != ZX_STRING || value.heap->length > max) {
    return NULL;
  }
  size_t length;
  char *s = zx_to_utf8_bytes(r, value, &length);
  if (length > max || memchr(s, 0, length)) {
    free(s);
    return NULL;
  }
  return s;
}

static int ws_integer(ZxValue value, double min, double max) {
  return value.type == ZX_NUMBER && value.number >= min && value.number <= max &&
         value.number == (double)(size_t)value.number;
}

static long ws_id_value(ZxRuntime *r, ZxValue request, const char *name, int *ok) {
  ZxValue value = ws_field(r, request, name);
  *ok = ws_integer(value, 1, 2147483647);
  return *ok ? (long)value.number : 0;
}

static int ws_utf8_valid(const char *s, size_t length) {
  for (size_t i = 0; i < length;) {
    unsigned char c = (unsigned char)s[i];
    if (c < 128) {
      i++;
      continue;
    }
    size_t follow = c >= 240 ? 3 : c >= 224 ? 2 : c >= 194 ? 1 : 0;
    if (!follow || i + follow >= length + 1) {
      return 0;
    }
    for (size_t k = 1; k <= follow; k++) {
      if (((unsigned char)s[i + k] & 192) != 128) {
        return 0;
      }
    }
    i += follow + 1;
  }
  return 1;
}

static int ws_hex_value(unsigned char c) {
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

static unsigned char *ws_hex_bytes(const char *s, size_t length, size_t *out) {
  if (length % 2) {
    return NULL;
  }
  unsigned char *bytes = malloc(length / 2 ? length / 2 : 1);
  if (!bytes) {
    zx_error("out of memory");
  }
  for (size_t i = 0; i < length; i += 2) {
    int high = ws_hex_value((unsigned char)s[i]);
    int low = ws_hex_value((unsigned char)s[i + 1]);
    if (high < 0 || low < 0) {
      free(bytes);
      return NULL;
    }
    bytes[i / 2] = (unsigned char)(high * 16 + low);
  }
  *out = length / 2;
  return bytes;
}

static int ws_token_char(unsigned char c) {
  return (c >= '0' && c <= '9') || (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') ||
         strchr("!#$%&'*+-.^_`|~", c) != NULL;
}

static void ws_clear(Websockets *ws, Socket *s) {
  if (s->easy) {
    curl_multi_remove_handle(ws->multi, s->easy);
    curl_easy_cleanup(s->easy);
  }
  curl_slist_free_all(s->headers);
  for (size_t i = 0; i < s->pending_count; i++) {
    free(s->pending[i].data);
  }
  free(s->frame);
  memset(s, 0, sizeof *s);
}

static Socket *ws_find(Websockets *ws, long id) {
  for (int i = 0; i < WS_CONNECTIONS; i++) {
    if (ws->sockets[i].id == id && ws->sockets[i].easy) {
      return &ws->sockets[i];
    }
  }
  return NULL;
}

/* Queue one outgoing frame for delivery, continuing partial sends with the
   websocket offset rule. Returns 0 ok, -1 on transport failure. */
static int ws_flush_pending(Websockets *ws, Socket *s) {
  (void)ws;
  while (s->pending_count) {
    Pending *first = &s->pending[0];
    size_t sent = 0;
    unsigned flags = first->flags;
    if (first->offset) {
      flags |= CURLWS_OFFSET;
    }
    CURLcode result = curl_ws_send(s->easy, first->data + first->offset,
                                   first->length - first->offset, &sent, 0, flags);
    if (result == CURLE_AGAIN) {
      return 0;
    }
    if (result != CURLE_OK) {
      return -1;
    }
    first->offset += sent;
    if (first->offset >= first->length) {
      free(first->data);
      memmove(&s->pending[0], &s->pending[1],
              (s->pending_count - 1) * sizeof *s->pending);
      s->pending_count--;
    }
  }
  return 1;
}

static int ws_queue(Websockets *ws, Socket *s, unsigned flags, const char *data,
                    size_t length) {
  if (s->pending_count == sizeof s->pending / sizeof s->pending[0]) {
    return -1;
  }
  Pending *slot = &s->pending[s->pending_count++];
  slot->flags = flags;
  slot->offset = 0;
  slot->data = malloc(length ? length : 1);
  if (!slot->data) {
    zx_error("out of memory");
  }
  memcpy(slot->data, data, length);
  slot->length = length;
  return ws_flush_pending(ws, s);
}

static void ws_frame_reserve(Socket *s, size_t needed) {
  if (needed <= s->frame_capacity) {
    return;
  }
  size_t grown = s->frame_capacity ? s->frame_capacity : 4096;
  while (grown < needed) {
    grown *= 2;
  }
  char *space = realloc(s->frame, grown);
  if (!space) {
    zx_error("out of memory");
  }
  s->frame = space;
  s->frame_capacity = grown;
}

/* Handle one complete frame: message events accumulate in messages, a close
   marks the socket and returns its code. */
static long ws_deliver(ZxRuntime *r, Socket *s, const char *data, size_t length,
                       ZxValue messages[], int *count) {
  unsigned kind = (unsigned)s->frame_flags & (CURLWS_TEXT | CURLWS_BINARY |
                                              CURLWS_CLOSE | CURLWS_PING | CURLWS_PONG);
  if (kind & CURLWS_CLOSE) {
    return length >= 2 ? (((unsigned char)data[0] << 8) | (unsigned char)data[1])
                       : 1005;
  }
  if (kind & (CURLWS_PING | CURLWS_PONG)) {
    return 0;
  }
  ZxValue keys[3], values[3];
  size_t pairs = 0;
  keys[pairs] = zx_utf8(r, "id");
  values[pairs++] = zx_number(s->id);
  if (kind & CURLWS_BINARY) {
    static const char hex[] = "0123456789abcdef";
    char *encoded = malloc(length * 2 + 1);
    if (!encoded) {
      zx_error("out of memory");
    }
    for (size_t i = 0; i < length; i++) {
      unsigned char byte = (unsigned char)data[i];
      encoded[i * 2] = hex[byte >> 4];
      encoded[i * 2 + 1] = hex[byte & 15];
    }
    encoded[length * 2] = 0;
    keys[pairs] = zx_utf8(r, "bytes");
    values[pairs++] = zx_utf8(r, encoded);
    free(encoded);
  } else {
    if (!ws_utf8_valid(data, length)) {
      return -2;
    }
    keys[pairs] = zx_utf8(r, "text");
    values[pairs++] = zx_utf8_bytes(r, data, length);
  }
  messages[(*count)++] = zx_object(r, keys, values, pairs);
  return 0;
}

/* Read frames until curl runs dry or messages is full; the next poll reads the
   rest. Returns 0 ok, -1 transport failure, and sets closed_code when the peer
   closed the connection. */
static int ws_receive(ZxRuntime *r, Websockets *ws, Socket *s, ZxValue messages[],
                      int *count, long *closed_code) {
  (void)ws;
  char chunk[WS_CHUNK];
  while (*count < WS_POLL_MESSAGES) {
    size_t got = 0;
    const struct curl_ws_frame *frame = NULL;
    CURLcode result = curl_ws_recv(s->easy, chunk, sizeof chunk, &got, &frame);
    if (result == CURLE_AGAIN) {
      return 0;
    }
    if (result != CURLE_OK) {
      return -1;
    }
    if (!got) {
      continue;
    }
    if (frame && frame->offset == 0) {
      s->frame_flags = (int)frame->flags & ~(unsigned)CURLWS_OFFSET;
      s->frame_length = 0;
    }
    if (!frame) {
      return -1;
    }
    ws_frame_reserve(s, s->frame_length + got);
    memcpy(s->frame + s->frame_length, chunk, got);
    s->frame_length += got;
    if (frame->bytesleft == 0) {
      long code = ws_deliver(r, s, s->frame, s->frame_length, messages, count);
      if (code == -2) {
        static const char reject[] = {(char)3, (char)239};
        ws_queue(ws, s, CURLWS_CLOSE, reject, 2);
        *closed_code = 1007;
        return 0;
      }
      if (code > 0) {
        *closed_code = code;
        return 0;
      }
      s->frame_length = 0;
      s->frame_flags = 0;
    }
  }
  return 0;
}

static int ws_perform(Websockets *ws) {
  int running = 0;
  if (curl_multi_perform(ws->multi, &running) != CURLM_OK) {
    return -1;
  }
  return 0;
}

static ZxValue ws_connect(ZxRuntime *r, Websockets *ws, ZxValue request) {
  ZxValue url_value = ws_field(r, request, "url"),
          headers = ws_field(r, request, "headers"),
          lan_only = ws_field(r, request, "lanOnly");
  char *url = ws_text(r, url_value, 8192);
  if (!url || (strncmp(url, "ws://", 5) && strncmp(url, "wss://", 6))) {
    free(url);
    return ws_error(r, "request");
  }
  size_t offset = url[4] == ':' ? 5 : 6;
  if (!url[offset]) {
    free(url);
    return ws_error(r, "request");
  }
  for (size_t i = 0; url[i]; i++) {
    unsigned char c = (unsigned char)url[i];
    if (c < 33 || c > 126 || c == '#') {
      free(url);
      return ws_error(r, "request");
    }
  }
  for (size_t i = offset; url[i] && url[i] != '/'; i++) {
    if (url[i] == '@' || url[i] == '?') {
      free(url);
      return ws_error(r, "request");
    }
  }
  Socket *slot = NULL;
  for (int i = 0; i < WS_CONNECTIONS && !slot; i++) {
    if (!ws->sockets[i].easy) {
      slot = &ws->sockets[i];
    }
  }
  if (!slot) {
    free(url);
    return ws_error(r, "busy");
  }
  if (headers.type != ZX_VOID) {
    if (headers.type != ZX_ARRAY || headers.heap->length > 32) {
      free(url);
      return ws_error(r, "request");
    }
    for (size_t i = 0; i < headers.heap->length; i++) {
      ZxValue header = headers.heap->items[i];
      char *name = ws_text(r, ws_field(r, header, "name"), 128);
      char *value = ws_text(r, ws_field(r, header, "value"), 8192);
      int valid = name && *name && value;
      for (size_t j = 0; valid && name[j]; j++) {
        valid = ws_token_char((unsigned char)name[j]);
      }
      for (size_t j = 0; valid && value[j]; j++) {
        unsigned char c = (unsigned char)value[j];
        valid = c == 9 || (c >= 32 && c <= 126);
      }
      char lower[129];
      size_t j = 0;
      for (; valid && name[j]; j++) {
        lower[j] = name[j] >= 'A' && name[j] <= 'Z' ? (char)(name[j] + 32) : name[j];
      }
      lower[j] = 0;
      if (valid && (!strcmp(lower, "host") || !strcmp(lower, "content-length") ||
                    !strcmp(lower, "connection") || !strcmp(lower, "upgrade") ||
                    !strcmp(lower, "transfer-encoding") ||
                    !strncmp(lower, "sec-websocket", 13))) {
        valid = 0;
      }
      free(name);
      free(value);
      if (!valid) {
        free(url);
        return ws_error(r, "request");
      }
    }
  }
  CURL *easy = curl_easy_init();
  struct curl_slist *list = NULL;
  if (!easy) {
    free(url);
    return ws_error(r, "network");
  }
  if (headers.type == ZX_ARRAY) {
    for (size_t i = 0; i < headers.heap->length; i++) {
      ZxValue header = headers.heap->items[i];
      char *name = ws_text(r, ws_field(r, header, "name"), 128);
      char *value = ws_text(r, ws_field(r, header, "value"), 8192);
      if (name && value) {
        size_t length = strlen(name) + strlen(value) + 3;
        char *line = malloc(length);
        if (line) {
          snprintf(line, length, "%s: %s", name, value);
          struct curl_slist *grown = curl_slist_append(list, line);
          if (!grown) {
            curl_slist_free_all(list);
            list = NULL;
          }
          list = grown;
          free(line);
        }
      }
      free(name);
      free(value);
    }
    if (!list && headers.heap->length) {
      curl_easy_cleanup(easy);
      free(url);
      return ws_error(r, "network");
    }
  }
  curl_easy_setopt(easy, CURLOPT_URL, url);
  curl_easy_setopt(easy, CURLOPT_CONNECT_ONLY, 2L);
  if (lan_only.type == ZX_BOOLEAN && lan_only.number) {
    /* Proxy settings of the environment never apply to a local device. */
    curl_easy_setopt(easy, CURLOPT_PROXY, "");
    curl_easy_setopt(easy, CURLOPT_NOPROXY, "*");
    curl_easy_setopt(easy, CURLOPT_CONNECTTIMEOUT, WS_LAN_CONNECT_TIMEOUT);
  }
  if (list) {
    curl_easy_setopt(easy, CURLOPT_HTTPHEADER, list);
  }
  free(url);
  if (curl_multi_add_handle(ws->multi, easy) != CURLM_OK) {
    curl_slist_free_all(list);
    curl_easy_cleanup(easy);
    return ws_error(r, "network");
  }
  if (ws_perform(ws) < 0) {
    curl_multi_remove_handle(ws->multi, easy);
    curl_slist_free_all(list);
    curl_easy_cleanup(easy);
    return ws_error(r, "network");
  }
  memset(slot, 0, sizeof *slot);
  slot->easy = easy;
  slot->headers = list;
  slot->id = ++ws->next_id;
  char reply[64];
  snprintf(reply, sizeof reply, "{\"state\":\"started\",\"id\":%d}", slot->id);
  return zx_utf8(r, reply);
}

static ZxValue ws_poll(ZxRuntime *r, Websockets *ws, Socket *s) {
  ZxValue held[WS_POLL_MESSAGES] = {{0}};
  ZxRoots guard = {r->roots, held, WS_POLL_MESSAGES};
  r->roots = &guard;
  int count = 0;
  long closed_code = 0;
  int failed = 0;
  if (!s->connected) {
    if (ws_perform(ws) < 0) {
      failed = 1;
    } else {
      CURLMsg *message;
      int remaining;
      while ((message = curl_multi_info_read(ws->multi, &remaining))) {
        if (message->msg != CURLMSG_DONE || message->easy_handle != s->easy) {
          continue;
        }
        if (message->data.result == CURLE_OK) {
          s->connected = 1;
        } else {
          failed = 1;
        }
      }
    }
    if (!failed && !s->connected) {
      r->roots = guard.parent;
      return zx_utf8(r, "{\"state\":\"pending\"}");
    }
    if (!failed) {
      r->roots = guard.parent;
      return zx_utf8(r, "{\"state\":\"open\"}");
    }
  } else {
    if (ws_flush_pending(ws, s) < 0) {
      failed = 1;
    }
    if (!failed && s->close_sent && time(NULL) > s->close_at) {
      closed_code = s->close_code;
    }
    if (!failed && !closed_code) {
      long code = 0;
      if (ws_receive(r, ws, s, held, &count, &code) < 0) {
        failed = 1;
      } else if (code > 0) {
        closed_code = code;
      }
    }
  }
  ZxValue reply;
  if (failed) {
    r->roots = guard.parent;
    ws_clear(ws, s);
    return ws_error(r, "network");
  }
  ZxValue keys[] = {zx_utf8(r, "state"), zx_utf8(r, "messages"), zx_utf8(r, "closed")};
  ZxValue values[] = {zx_utf8(r, "events"), zx_array(r, held, (size_t)count),
                      zx_number(closed_code)};
  reply = websocket_wire(r, zx_object(r, keys, values, 3));
  r->roots = guard.parent;
  if (closed_code) {
    ws_clear(ws, s);
  }
  return reply;
}

static ZxValue ws_send(ZxRuntime *r, Websockets *ws, ZxValue request) {
  int ok_id;
  long id = ws_id_value(r, request, "id", &ok_id);
  Socket *s = ok_id ? ws_find(ws, id) : NULL;
  if (!s || !s->connected || s->close_sent) {
    return ws_error(r, "state");
  }
  ZxValue text = ws_field(r, request, "text"), bytes = ws_field(r, request, "bytes");
  if (text.type == ZX_STRING) {
    size_t length;
    char *message = zx_to_utf8_bytes(r, text, &length);
    if (!ws_utf8_valid(message, length) || !length) {
      free(message);
      return ws_error(r, "request");
    }
    int result = ws_queue(ws, s, CURLWS_TEXT, message, length);
    free(message);
    if (result < 0) {
      return ws_error(r, "busy");
    }
  } else if (bytes.type == ZX_STRING) {
    char *hex = ws_text(r, bytes, WS_MESSAGE_MAX * 2 + 1);
    if (!hex) {
      return ws_error(r, "request");
    }
    size_t length;
    unsigned char *message = ws_hex_bytes(hex, strlen(hex), &length);
    free(hex);
    if (!message || !length) {
      free(message);
      return ws_error(r, "request");
    }
    int result = ws_queue(ws, s, CURLWS_BINARY, (const char *)message, length);
    free(message);
    if (result < 0) {
      return ws_error(r, "busy");
    }
  } else {
    return ws_error(r, "request");
  }
  if (ws_flush_pending(ws, s) < 0) {
    ws_clear(ws, s);
    return ws_error(r, "network");
  }
  return zx_utf8(r, "{\"state\":\"sent\"}");
}

static ZxValue ws_close(ZxRuntime *r, Websockets *ws, ZxValue request) {
  int ok_id;
  long id = ws_id_value(r, request, "id", &ok_id);
  Socket *s = ok_id ? ws_find(ws, id) : NULL;
  if (!s) {
    return ws_error(r, "unknown");
  }
  ZxValue code_value = ws_field(r, request, "code");
  long code = ws_integer(code_value, 1000, 4999) ? (long)code_value.number : 1000;
  if (!s->connected) {
    ws_clear(ws, s);
    return zx_utf8(r, "{\"state\":\"closed\"}");
  }
  if (!s->close_sent) {
    char payload[2] = {(char)(code >> 8), (char)(code & 255)};
    if (ws_queue(ws, s, CURLWS_CLOSE, payload, 2) < 0) {
      ws_clear(ws, s);
      return ws_error(r, "busy");
    }
    s->close_sent = 1;
    s->close_code = code;
    s->close_at = time(NULL) + WS_CLOSE_TIMEOUT;
  }
  return zx_utf8(r, "{\"state\":\"closed\"}");
}

static void dispose(void *state) {
  Websockets *ws = state;
  for (int i = 0; i < WS_CONNECTIONS; i++) {
    ws_clear(ws, &ws->sockets[i]);
  }
  curl_multi_cleanup(ws->multi);
  free(ws);
  curl_global_cleanup();
}

static ZxValue call(ZxRuntime *r, void *state, ZxValue request) {
  Websockets *ws = state;
  if (request.type != ZX_STRING || request.heap->length > 8388608) {
    return ws_error(r, "request");
  }
  ZiranJsonHostResult parsed = ziran_json_host_read(r, request);
  if (parsed.error) {
    return ws_error(r, "request");
  }
  ZxValue value = parsed.value;
  char *op = ws_text(r, ws_field(r, value, "op"), 16);
  if (!op) {
    return ws_error(r, "request");
  }
  ZxValue reply;
  if (!strcmp(op, "connect")) {
    reply = ws_connect(r, ws, value);
  } else if (!strcmp(op, "poll")) {
    int ok_id;
    long id = ws_id_value(r, value, "id", &ok_id);
    Socket *s = ok_id ? ws_find(ws, id) : NULL;
    reply = s ? ws_poll(r, ws, s) : ws_error(r, "unknown");
  } else if (!strcmp(op, "send")) {
    reply = ws_send(r, ws, value);
  } else if (!strcmp(op, "close")) {
    reply = ws_close(r, ws, value);
  } else {
    reply = ws_error(r, "request");
  }
  free(op);
  return reply;
}

void zx_websocket_prepare(ZxRuntime *r, void *platform) {
  (void)platform;
  if (curl_version_info(CURLVERSION_NOW)->version_num < 0x080b00) {
    zx_error("websocket requires libcurl with websocket support");
  }
  if (curl_global_init(CURL_GLOBAL_DEFAULT) != CURLE_OK) {
    zx_error("cannot initialize websockets");
  }
  CURLM *multi = curl_multi_init();
  Websockets *ws = calloc(1, sizeof *ws);
  if (!multi || !ws) {
    zx_error("cannot initialize websockets");
  }
  ws->multi = multi;
  zx_register_service(r, "websocket", call, ws, dispose);
}
