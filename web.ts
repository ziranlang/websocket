// Browser websocket provider. This file uses browser APIs, outside the checked guest.
const hex = "0123456789abcdef";

interface Socket {
  socket: WebSocket;
  messages: object[];
  closed: number;
  opened: boolean;
}

function encode(bytes: Uint8Array): string {
  let encoded = "";
  for (const byte of bytes) {
    encoded += hex[byte >> 4] + hex[byte & 15];
  }
  return encoded;
}

function decode(text: string): Uint8Array<ArrayBuffer> {
  const bytes = new Uint8Array(text.length / 2);
  for (let i = 0; i < bytes.length; i++) {
    bytes[i] = parseInt(text.slice(i * 2, i * 2 + 2), 16);
  }
  return bytes;
}

export function prepare() {
  let next = 0,
    disposed = false;
  const sockets = new Map<number, Socket>();
  const error = (error: string) => ({ state: "error", error });

  return {
    call(request: string): string {
      if (disposed) {
        return JSON.stringify(error("unavailable"));
      }
      let q: any;
      try {
        q = JSON.parse(request);
      } catch {
        return JSON.stringify(error("request"));
      }
      if (q?.op === "connect") {
        if (
          typeof q.url !== "string" ||
          !/^wss?:\/\//.test(q.url) ||
          q.url.length > 8192 ||
          (q.headers !== undefined && !Array.isArray(q.headers)) ||
          (Array.isArray(q.headers) &&
            q.headers.some(
              (h: any) =>
                !h ||
                h.name?.toLowerCase() !== "sec-websocket-protocol" ||
                typeof h.value !== "string"
            ))
        ) {
          return JSON.stringify(error("request"));
        }
        // A browser applies its own proxy settings to every socket.
        if (q.lanOnly) {
          return JSON.stringify(error("local_unsupported"));
        }
        if (sockets.size >= 8) {
          return JSON.stringify(error("busy"));
        }
        const protocols = Array.isArray(q.headers)
          ? q.headers.map((h: any) => h.value).join(",")
          : "";
        const id = ++next;
        const socket: Socket = {
          socket: protocols
            ? new WebSocket(q.url, protocols.split(","))
            : new WebSocket(q.url),
          messages: [],
          closed: 0,
          opened: false
        };
        socket.socket.binaryType = "arraybuffer";
        socket.socket.onmessage = (event) => {
          if (typeof event.data === "string") {
            socket.messages.push({ id, text: event.data });
          } else {
            socket.messages.push({
              id,
              bytes: encode(new Uint8Array(event.data as ArrayBuffer))
            });
          }
        };
        socket.socket.onclose = (event) => {
          socket.closed = event.code || 1006;
        };
        sockets.set(id, socket);
        return JSON.stringify({ state: "started", id });
      }
      if (
        !["poll", "send", "close"].includes(q?.op) ||
        !Number.isInteger(q.id) ||
        q.id < 1 ||
        q.id > 2147483647
      ) {
        return JSON.stringify(error("request"));
      }
      const socket = sockets.get(q.id);
      if (!socket) {
        return JSON.stringify(error("unknown"));
      }
      if (q.op === "poll") {
        if (socket.closed) {
          const result = {
            state: "events",
            messages: socket.messages.splice(0, socket.messages.length),
            closed: socket.closed
          };
          sockets.delete(q.id);
          return JSON.stringify(result);
        }
        if (socket.socket.readyState === WebSocket.CLOSED) {
          sockets.delete(q.id);
          return JSON.stringify({ state: "error", error: "network" });
        }
        if (!socket.opened && socket.socket.readyState === WebSocket.OPEN) {
          socket.opened = true;
          return JSON.stringify({ state: "open" });
        }
        if (socket.messages.length) {
          return JSON.stringify({
            state: "events",
            messages: socket.messages.splice(0, socket.messages.length),
            closed: 0
          });
        }
        return JSON.stringify({ state: "pending" });
      }
      if (socket.socket.readyState !== WebSocket.OPEN) {
        return JSON.stringify(error("state"));
      }
      if (q.op === "send") {
        if (typeof q.text === "string") {
          socket.socket.send(q.text);
        } else if (typeof q.bytes === "string") {
          socket.socket.send(decode(q.bytes));
        } else {
          return JSON.stringify(error("request"));
        }
        return JSON.stringify({ state: "sent" });
      }
      socket.socket.close(Number.isInteger(q.code) ? q.code : 1000);
      return JSON.stringify({ state: "closed" });
    },
    dispose() {
      disposed = true;
      for (const socket of sockets.values()) {
        socket.socket.close();
      }
      sockets.clear();
    }
  };
}
