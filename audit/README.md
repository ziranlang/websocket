# WebSocket source security audit

An internal authored source review of this module, kept separate from tests,
benchmarks and self-reporting. It records what was reviewed, the findings with
evidence, and the limits of the review. This is not an external independent
audit and makes no such claim.

## Scope and method

Reviewed files (SHA-256 in report.json): web.ts, websocket.c, websocket.ts,
service.json, zx-package.json at the module git HEAD
983d1c0430298285a942d7f2cc74e3c3fc62d884. The review covered the native
provider (libcurl CONNECT_ONLY 2L, multi interface, curl_ws_send/recv), URL
validation (ws/wss only, no credentials, no '?' in the authority, no
fragments, printable ASCII), transport-owned header rejection, frame queues
and partial-send offsets, inbound frame reassembly, UTF-8 text validation,
close-code handling and the wall-clock close deadline, browser provider guard
against use after dispose, and result validation in the TS entry.

Method: full line review of each file, then focused verification. A temporary
harness in /var/tmp drove a local echo server through connect, open, text,
binary, fragmented receives and close codes (14/14 checks) and exercised the
browser provider's guard in headless Chromium; both probes were deleted after
the review. websocket.c compiles clean with -Wall -Wextra. No exploit or
reproduction work was performed and none is needed here.

## Findings

See report.json for the machine-readable list with evidence. Summary:

- WS-1 (low, accepted): TLS verification follows libcurl defaults; no pinning
  and no opt-out knob exist.
- WS-2 (low, accepted): native forwards caller headers after rejecting
  transport-owned ones; browsers can only set subprotocols.
- WS-3 (low, accepted): the 5-second close deadline uses the wall clock; a
  clock jump shifts one socket's reap time.
- WS-4 (low, open): no standing test suite ships with the module; the review
  relied on temporary probes deleted after the audit.

## Exclusions

- libcurl's WebSocket implementation and browser WebSocket stacks were not
  line-audited; behavior is pinned at this module's boundary.
- TLS certificate verification, protocol version and cipher negotiation, and
  any post-quantum key exchange support are provider-owned and were not
  verified beyond boundary behavior.
- No side-channel, timing, fuzzing or penetration testing was performed; the
  owner scoped this audit to source review with safe boundary coverage.
