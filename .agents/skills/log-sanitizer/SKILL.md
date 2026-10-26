---
name: log-sanitizer
description: Production logging standard for Stratum V2 services — a healthy component is silent at default level; levels are assigned by whether an operator would care, with structured tracing fields and clean protocol formatting.
---

# Stratum V2 Logging Standard

Applies to every service and crate in `sv2-apps`. It governs log level, phrasing, `Display` vs `Debug`, and structured fields. It never alters error handling, return types, error conversions or control flow. `DEBUG` and `TRACE` are free-form developer output: the phrasing and conciseness rules below do not apply to them.

## 1. What an operator sees

At the default level a healthy component produces: started and ready, then silence, then a `WARN` when something needs attention, a fatal `ERROR` when the component cannot continue, and a clean shutdown line. Everything else is `DEBUG`.

## 2. Level Assignment

Walk the steps in order and stop at the first that applies.

0. **Would the operator care or need to act?** "Care" means it would change what they do or check; interesting is not enough. If not, `DEBUG`. This includes bad requests the pool already answered in-protocol, connection accepts and closes, per-message, per-share, per-job and loop-tick lines, benign races such as a stale tip, and teardown.
1. **Does the component abort, or is its state corrupt?** → `ERROR`. A failure that only drops one connection is not an `ERROR`.
2. **Is the component degraded, or does the operator have something to fix?** → `WARN`: a misconfiguration or unreachable dependency, an automatic fallback to reduced capacity, or a threshold about to be crossed. Peer misbehavior is a `WARN` only when the operator must act on it, such as share flooding that forces a disconnect.
3. **Is it a component milestone?** Started and ready, clean shutdown, or block found. → `INFO`.
4. Anything else → `DEBUG`.

Adjustments:
- **Retries**: non-final attempts are `DEBUG`; the final attempt takes the level above.
- **Propagated errors**: a site that returns the error to a handler that logs it is `DEBUG`. If the handler swallows the error, keep the site's level and report the missing handler log separately.
- **Ties** go to the lower level.

## 3. Formatting

Keep the message static and put variables in structured fields so aggregators can group lines:

```rust
// ❌ info!("DeclareMiningJob rejected on channel {} with request id {}", channel_id, request_id);
// ✅
warn!(channel_id, request_id, "DeclareMiningJob rejected by JDS: stale chain tip (ignoring)");
```

- **SV2 messages**: always `{}` (clean names, decoded UTF-8), never `{:?}` (raw byte arrays).
- **Errors**: `error = ?e` for kind and context, `error = %e` for a human description.
- **No emojis**, except block found (`💰 Block Found!!! 💰`).
- **Domain wording, not Rust internals**: "previous block hash not available", not `last_declare_job is None`.
- **Acronyms** `JDS`, `JDC`, `TP` are fine. Write `previous block hash` (not `prevhash`), `channel`/`channel_id` (not `ch`), `sequence_number` (not `seq`).

## 4. Phrasing of `INFO` and `WARN`

```text
"<Context> <outcome>: <plain reason> (<action>)"
```

- `warn!(downstream_id, channel_id, "Disconnecting downstream: standard channel share rate too high (check miner difficulty target)");`
- `warn!(host = %host, port, error = %e, "Failed to resolve upstream address (triggering fallback)");`
- `warn!("Waiting for initial template from Template Provider (check if Bitcoin node is undergoing IBD)");`
- `info!(listening_address = %addr, "Component ready: accepting downstream connections");`

## 5. Recipes

| Scenario | Pattern |
| :--- | :--- |
| Wire message receipt | `debug!("Received: {}", msg);` |
| Channel closed during teardown | `debug!(error = ?e, "Failed to forward message (channel closed)");` |
| Connection closed | `debug!(peer_addr = %addr, "Connection closed cleanly");` |
| Stale tip race, rejected request, valid share, share batch ack | `debug!` |
| Block found | `info!(channel_id, sequence_number, share_hash = %hash, "💰 Block Found!!! 💰 Forwarding solution to upstream");` |
| Clean shutdown signal | `info!("Shutdown signal received, shutting down");` |
| Fallback to reduced capacity | `warn!("Upstream initialization failed; falling back to solo mining mode");` |

## 6. Review Checklist

1. **Operator check**: would an operator care about each `info!`, `warn!` and `error!`? If not, `debug!`.
2. **Abort check**: does every `error!` sit on a path where the component aborts?
3. **Milestone check**: is every `info!` started and ready, clean shutdown, or block found?
4. **Tracing check**: variables in fields rather than interpolated, and `{}` for SV2 messages?
