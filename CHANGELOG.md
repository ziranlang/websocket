# Changelog

## [Unreleased]
- Open every connection when several connect at the same time on native hosts. One could wait forever.
- Fail a native connection if libcurl cannot apply required WebSocket or proxy settings.

- Connect to a device on the local network with `lanOnly`, never through a proxy.
- Receive more than 32 messages between two polls without crashing on native hosts.

- Refuse a libcurl older than 8.11 when building, not when the app starts.

- Read and write service JSON with the raw `ziran/json` host codec instead of
  the runner's JavaScript `JSON`. Malformed requests fail as before; a reply
  value with no JSON form is now a named error rather than silently omitted.

- Pin `host 48b66f11`.
