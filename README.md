# juice-remote

A wire-compatible Rust remote client for OrangeQS Juice (the lab-automation
"operating system"). This is a learning project implementing the Juice Remote
Channel protocol incrementally, milestone by milestone.

## What it is

A remote service opens an **outbound** WebSocket to the Juice edge
(JupyterHub port 8888), presents an edge token in the upgrade request,
announces its declared name over the channel, and then serves **task pushes**:
the server sends JSON task envelopes, the remote runs the registered handler
for the task type, and replies with one result frame per task (`ok` or
`error`). Optionally the remote publishes and subscribes bus **events** over
two more WebSocket routes, carrying ZMQ-style multipart frames.

Juice never dials the remote; the connection is connection-scoped — if it
drops, the remote is gone server-side, and a reconnect re-announces and is
re-accepted.

## Build and Test

```bash
cargo build
cargo test
cargo clippy -- -D warnings
cargo fmt --check
```

## Quickstart

1. Declare your remote's name in `remote-services.toml` on the Juice server.
2. Create a JupyterHub user or service token.
3. Run an example, e.g. the Ping echo remote:

   ```sh
   JUICE_REMOTE_NAME=my-remote \
   JUICE_REMOTE_EDGE_URL=ws://127.0.0.1:8888 \
   JUICE_REMOTE_EDGE_TOKEN=<token> \
   cargo run --example instrument
   ```

4. From a Juice notebook: `await client.execute("my-remote", Ping(message="hello"))`
   returns `"hello"`.

## Protocol summary

| Route | Purpose | Frames |
|-------|---------|--------|
| `{edge_url}/hub/tasks` | Reverse Channel: announce, task pushes, results | text JSON |
| `{edge_url}/hub/pub` | publish one bus event | binary multipart |
| `{edge_url}/hub/sub` | bus event stream | binary multipart |

Auth is via the `X-Juice-Edge-Token` header on the WebSocket upgrade
(HTTP 403 for a bad token). The remote announces its name once per
connection and only after the server accepts it may tasks flow.

## Milestone map

| Milestone | Ships |
|-----------|-------|
| M0 | Workspace + toolchain |
| M1 | Multipart codec |
| M2 | Protocol frames |
| M3 | Task trait + registry |
| M4 | Error model |
| M5 | Async warm-up |
| M6 | Reverse Channel client |
| M7 | Reconnect + configuration |
| M8 | Events pub/sub |
| M9 | Example, docs, polish |
| M10 | Live conformance |

M3 is the intellectual center of the project; M5–M6 are where async Rust
clicks. See `SPEC_REVISED.md` for the full spec and `notes/mN.md` for each
milestone's learning notes.

## License

MIT. See `LICENSE` if present; otherwise this is an internal learning
project.
