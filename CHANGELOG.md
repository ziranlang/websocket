# Changelog

## [Unreleased]

- Refuse a libcurl older than 8.11 when building, not when the app starts.

- Read and write service JSON with the raw `ziran/json` host codec instead of
  the runner's JavaScript `JSON`. Malformed requests fail as before; a reply
  value with no JSON form is now a named error rather than silently omitted.

- Pin `host 48b66f11`.
