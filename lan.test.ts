import { print } from "ziran";
import { env, sleep } from "../process/process";
import * as server from "../server/server";
import type { Options, Result } from "./websocket";
import { close, connect, poll, send } from "./websocket";

function check(value: boolean, message: string): void {
  if (!value) {
    throw new Error(message);
  }
}

function refused(url: string, lanOnly: any = true): void {
  const result = connect({ url, lanOnly });
  check(result.state === "error" && result.error === "request", "refused: " + url);
}

/* This device talks to itself through its LAN address, with a dead proxy set. */
export function main(): void {
  const host = server.lanAddresses()[0] as string;
  const listener = server.listen({ host, port: 0, lanOnly: true });
  if (listener.state !== "listening") {
    throw new Error("listener starts");
  }
  let client = 0;
  const received: string[] = [];
  let bytes: number[] = [];
  const serve = () => {
    const events = server.poll(listener.id);
    if (events.state === "events") {
      for (const request of events.requests) {
        client = request.clientId;
        check(server.accept(listener.id, client).state === "accepted", "accepted");
      }
      for (const message of events.messages) {
        if ("text" in message) {
          received.push(message.text);
        } else {
          bytes = message.bytes;
        }
      }
    }
  };
  const opens = (options: Options): Result => {
    const started = connect(options);
    if (started.state !== "started") {
      return started;
    }
    let result = poll(started.id);
    for (let i = 0; i < 1000 && result.state === "pending"; i++) {
      serve();
      sleep(2);
      result = poll(started.id);
    }
    return result.state === "open" ? started : result;
  };
  const url = `ws://${host}:${listener.port}`;
  if (env("ZIRAN_LAN_PROXY") !== null) {
    check(opens({ url }).state === "error", "an ordinary connection uses the proxy");
  }
  const opened = opens({ url: url + "/pair", lanOnly: true });
  if (opened.state !== "started") {
    throw new Error("a LAN connection ignores the proxy: " + JSON.stringify(opened));
  }
  const text = "a".repeat(12288);
  check(send(opened.id, text).state === "sent", "a long message leaves");
  check(send(opened.id, [0, 128, 255]).state === "sent", "bytes leave");
  for (let i = 0; i < 1000 && !bytes.length; i++) {
    serve();
    sleep(2);
  }
  check(received[0] === text, "a long message arrives");
  check(bytes.join() === "0,128,255", "bytes arrive with it");
  // One poll returns a limited number of messages. The rest stay in order.
  const total = 500;
  for (let i = 0; i < total; i++) {
    check(server.send(listener.id, client, "m" + i).state === "sent", "burst " + i);
  }
  sleep(50);
  let next = 0;
  for (let i = 0; i < 1000 && next < total; i++) {
    const events = poll(opened.id);
    if (events.state !== "events") {
      throw new Error("burst: " + JSON.stringify(events));
    }
    for (const message of events.messages) {
      check("text" in message && message.text === "m" + next++, "burst in order");
    }
  }
  check(next === total, "burst complete");
  close(opened.id);

  // The poll of one connection notices that the others opened, too. None may miss it.
  const several = [0, 1, 2, 3].map(() => connect({ url, lanOnly: true }));
  for (let i = 0; i < 100; i++) {
    const first = several[0];
    serve();
    check(first.state === "started" && poll(first.id).state !== "error", "the first opens");
    sleep(2);
  }
  for (const one of several.slice(1)) {
    check(one.state === "started" && poll(one.id).state === "open", "the others open as well");
  }
  for (const one of several) {
    if (one.state === "started") {
      close(one.id);
    }
  }
  server.close(listener.id);

  for (const bad of [
    "wss://192.168.1.2:80",
    "ws://192.168.1.2",
    "ws://192.168.1.2:",
    "ws://192.168.1.2:0",
    "ws://192.168.1.2:65536",
    "ws://192.168.1.2:80a",
    "ws://192.168.1.2:80?a",
    "ws://192.168.1:80",
    "ws://192.168.1.256:80",
    "ws://192.168.01.2:80",
    "ws://192.168.1.2.3:80",
    "ws://user@192.168.1.2:80",
    "ws://127.0.0.1:80",
    "ws://172.15.0.1:80",
    "ws://172.32.0.1:80",
    "ws://169.254.1.1:80",
    "ws://8.8.8.8:80",
    "ws://[::1]:80",
    "ws://phone.local:80"
  ]) {
    refused(bad);
  }
  refused(url, "yes");
  refused(url, 1);
  print("PASS WebSocket lanOnly");
}
