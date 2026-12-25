import { service } from "ziran";
import { parseJson } from "ziran";
import { decodeHex, encodeHex } from "../bytes/hex";

export interface Header {
  name: string;
  value: string;
}

export type Message = { id: number; text: string } | { id: number; bytes: number[] };

export interface Events {
  state: "events";
  messages: Message[];
  closed: number;
}

export type Result =
  | { state: "started"; id: number }
  | { state: "pending" }
  | { state: "open" }
  | Events
  | { state: "sent" }
  | { state: "closed" }
  | { state: "error"; error: string };

const transport = service("websocket");

function integer(n: number, min: number, max: number): boolean {
  return n >= min && n <= max && Math.floor(n) === n;
}

function id(n: number): boolean {
  return integer(n, 1, 2147483647);
}

function lower(name: string): string {
  let out = "";
  for (let i = 0; i < name.length; i++) {
    const c = name.charCodeAt(i);
    if (c >= 65 && c <= 90) {
      out += String.fromCharCode(c + 32);
    } else {
      out += name.charAt(i);
    }
  }
  return out;
}

function invoke(request: string): Result {
  const response = transport(request);
  if (response === undefined) {
    return { state: "error", error: "unavailable" };
  }
  const parsed = parseJson(response);
  if (!parsed.ok || parsed.value === null || typeof parsed.value !== "object") {
    return { state: "error", error: "protocol" };
  }
  const v = parsed.value as {
    state?: unknown;
    id?: unknown;
    messages?: unknown;
    closed?: unknown;
    error?: unknown;
  };
  if (v.state === "error" && typeof v.error === "string") {
    return { state: "error", error: v.error };
  }
  if (v.state === "started" && id(v.id as number)) {
    return { state: "started", id: v.id as number };
  }
  if (v.state === "pending") {
    return { state: "pending" };
  }
  if (v.state === "open") {
    return { state: "open" };
  }
  if (v.state === "sent") {
    return { state: "sent" };
  }
  if (v.state === "closed") {
    return { state: "closed" };
  }
  if (
    v.state === "events" &&
    Array.isArray(v.messages) &&
    integer(v.closed as number, 0, 4999)
  ) {
    const messages: Message[] = [];
    for (let i = 0; i < (v.messages as unknown[]).length; i++) {
      const message = (v.messages as unknown[])[i] as {
        id?: unknown;
        text?: unknown;
        bytes?: unknown;
      };
      if (!id(message.id as number)) {
        return { state: "error", error: "protocol" };
      }
      if (typeof message.text === "string") {
        messages.push({ id: message.id as number, text: message.text });
      } else if (typeof message.bytes === "string" && message.bytes.length % 2 === 0) {
        const bytes = decodeHex(message.bytes);
        if (bytes === undefined) {
          return { state: "error", error: "protocol" };
        }
        messages.push({ id: message.id as number, bytes });
      } else {
        return { state: "error", error: "protocol" };
      }
    }
    return {
      state: "events",
      messages,
      closed: v.closed as number
    };
  }
  return { state: "error", error: "protocol" };
}

/** `lanOnly` connects without a proxy, only to `ws://ADDRESS:PORT` where the
 * address is a private IPv4 address in dotted form. */
export interface Options {
  url: string;
  headers?: Header[];
  lanOnly?: boolean;
}

function lanUrl(url: string): boolean {
  const numbers: number[] = [];
  let at = 5;
  for (let i = 0; i < 5; i++) {
    const start = at;
    let value = 0;
    while (at < url.length && at < start + 5) {
      const digit = url.charCodeAt(at) - 48;
      if (digit < 0 || digit > 9) {
        break;
      }
      value = value * 10 + digit;
      at++;
    }
    if (
      at === start ||
      (at > start + 1 && url.charAt(start) === "0") ||
      value > (i < 4 ? 255 : 65535) ||
      (i < 4 && url.charAt(at++) !== (i < 3 ? "." : ":"))
    ) {
      return false;
    }
    numbers.push(value);
  }
  const [a, b, , , port] = numbers as [number, number, number, number, number];
  return (
    url.slice(0, 5) === "ws://" &&
    (at === url.length || url.charAt(at) === "/") &&
    port > 0 &&
    (a === 10 || (a === 172 && b >= 16 && b <= 31) || (a === 192 && b === 168))
  );
}

function token(text: string, max: number): boolean {
  if (!text.length || text.length > max) {
    return false;
  }
  for (let i = 0; i < text.length; i++) {
    const c = text.charCodeAt(i);
    if (!(
      (c >= 48 && c <= 57) ||
      (c >= 65 && c <= 90) ||
      (c >= 97 && c <= 122) ||
      "!#$%&'*+-.^_`|~".includes(text.charAt(i))
    )) {
      return false;
    }
  }
  return true;
}

export function connect(options: Options): Result {
  if (
    !options ||
    typeof options.url !== "string" ||
    !(options.url.slice(0, 5) === "ws://" || options.url.slice(0, 6) === "wss://") ||
    options.url.length > 8192 ||
    (options.lanOnly !== undefined && typeof options.lanOnly !== "boolean") ||
    (options.lanOnly === true && !lanUrl(options.url)) ||
    (options.headers !== undefined && !Array.isArray(options.headers)) ||
    (options.headers ? options.headers.length > 32 : false)
  ) {
    return { state: "error", error: "request" };
  }
  const headers: Header[] = [];
  const entries: Header[] = options.headers === undefined ? [] : options.headers;
  for (let i = 0; i < entries.length; i++) {
    const header = entries[i] as Header;
    if (
      !header ||
      !token(header.name, 128) ||
      typeof header.value !== "string" ||
      !header.value.length ||
      header.value.length > 8192
    ) {
      return { state: "error", error: "request" };
    }
    const name = lower(header.name);
    if (
      name === "host" ||
      name === "content-length" ||
      name === "connection" ||
      name === "upgrade" ||
      name === "transfer-encoding" ||
      name.slice(0, 13) === "sec-websocket"
    ) {
      return { state: "error", error: "request" };
    }
    for (let j = 0; j < header.value.length; j++) {
      const c = header.value.charCodeAt(j);
      if (c !== 9 && (c < 32 || c > 126)) {
        return { state: "error", error: "request" };
      }
    }
    headers.push({ name: header.name, value: header.value });
  }
  const lanOnly = options.lanOnly === true;
  return invoke(JSON.stringify({ op: "connect", url: options.url, headers, lanOnly }));
}

export function poll(connection: number): Result {
  if (!id(connection)) {
    return { state: "error", error: "request" };
  }
  return invoke(JSON.stringify({ op: "poll", id: connection }));
}

export function send(connection: number, message: string | number[]): Result {
  if (!id(connection)) {
    return { state: "error", error: "request" };
  }
  if (typeof message === "string") {
    if (!message.length || message.length > 8388608) {
      return { state: "error", error: "request" };
    }
    return invoke(JSON.stringify({ op: "send", id: connection, text: message }));
  }
  if (!Array.isArray(message) || !message.length || message.length > 8388608) {
    return { state: "error", error: "request" };
  }
  for (let i = 0; i < message.length; i++) {
    if (!integer(message[i], 0, 255)) {
      return { state: "error", error: "request" };
    }
  }
  return invoke(
    JSON.stringify({ op: "send", id: connection, bytes: encodeHex(message) })
  );
}

export function close(connection: number, code?: number): Result {
  if (!id(connection) || (code !== undefined && !integer(code, 1000, 4999))) {
    return { state: "error", error: "request" };
  }
  return invoke(JSON.stringify({ op: "close", id: connection, code }));
}
