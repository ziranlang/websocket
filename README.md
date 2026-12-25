# WebSocket

Non-blocking WebSocket client. Import from
`ziran/websocket/websocket`. Like the HTTP client, calls return immediately:
`poll` drains text and binary messages that arrived since the last call.

```ts
import { connect, poll, send, close } from "ziran/websocket/websocket";

const opened = connect({ url: "ws://127.0.0.1:8080/chat" });
if (opened.state === "started") {
  send(opened.id, "hello");
  const events = poll(opened.id);
  if (events.state === "events") {
    for (let i = 0; i < events.messages.length; i++) {
      const message = events.messages[i];
      if (typeof message.text !== "string") {
        continue;
      }
      send(opened.id, message.text);
    }
  }
  close(opened.id, 1000);
}
```

`connect` takes a `ws://` or `wss://` URL and up to 32 extra headers;
`Host`, `Connection`, `Upgrade`, `Transfer-Encoding` and `Sec-WebSocket-*`
fields stay under protocol control. `poll` returns `{state: "pending"}` while
the handshake is in flight, `{state: "open"}` once the connection is
established, and `{state: "events"}` with `messages` (`{id, text}` strings or
`{id, bytes}` arrays) plus `closed` connection ids. `send` writes one text or
binary frame; large sends resume from their written offset across calls.
`close` performs the closing handshake and waits up to five seconds for the
peer's close frame. Pings are answered automatically and server-initiated
close frames surface through `poll`.

Set `lanOnly: true` to reach another device on the local network, such as a
`lanOnly` listener of `ziran/server`. The URL must then be
`ws://ADDRESS:PORT`, with an optional path, a private IPv4 address in dotted
form and an explicit port; anything else is the error `request`. The connection
never goes through a proxy and gives up after ten seconds if the device does not
answer. Browsers always apply their own proxy settings, so web builds return the
error `local_unsupported`. Traffic is not encrypted and the other device is not
identified: do both in the application. Run
`python3 modules/websocket/lan.test.py` from the SDK checkout to check this in a
private network namespace.

Native hosts implement the protocol with libcurl's connection-only WebSocket
API. Android hosts implement it in Java over the platform's sockets and TLS,
with one reader thread per connection. Browser builds use the standard
`WebSocket` API through the module's web host: text frames pass through
unchanged and binary frames travel as hex-encoded byte arrays. Frame size
limits follow the shared HTTP rules (8 MiB per frame).

On native and browser hosts nothing starts threads or background work: all
I/O happens inside the non-blocking `poll` call from the guest program's own
event loop.
