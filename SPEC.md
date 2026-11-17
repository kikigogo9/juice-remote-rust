# Spec: `juice-remote` — a Rust learning project

Build a wire-compatible **remote client** for OrangeQS Juice (the lab-automation "operating
system") in Rust. The Python implementation (`orangeqs.juice.service.RemoteService`) is the
conformance reference; this spec is simultaneously the requirements document **and** a staged
learning plan. Each milestone ships a working slice and teaches a named set of Rust concepts.

- Target: any live Juice installation (Python server) — zero server-side changes.
- Pace: ~3–5 weeks part-time; every milestone is a clean commit.
- Platform: Windows-native toolchain is fine (no Unix-only APIs are required).

## 0. How to work through this spec

Per milestone:

1. **Read** the milestone + the referenced protocol appendix section.
2. **Skeleton first**: write the module with the exact signatures from this spec, `todo!()` bodies,
   make `cargo build` pass. Getting the compiler to accept the signatures *is* the first lesson.
3. **Implement** the bodies, then the tests listed.
4. **Gate**: `cargo fmt --check`, `cargo clippy -D warnings`, `cargo test` all green.
5. **Commit** with a conventional-commit message (e.g. `feat(core): multipart codec with golden-vector tests`).
6. **Answer the self-check questions in writing** (a `notes/` dir with one file per milestone is
   fine — the written answers are where the learning consolidates).

When stuck: read the compiler error top-down (Rust errors are pedagogical), use rust-analyzer
go-to-definition, `cargo expand` for serde-derived code, and reduce to a minimal repro before
asking.

## 1. What we are building (one paragraph)

A remote service opens an **outbound** WebSocket to the Juice edge (JupyterHub port 8888), presents
an edge token in the upgrade request, announces its declared name over the channel, and then serves
**task pushes**: the server sends JSON task envelopes, the remote runs the registered handler for
the task type, and replies with one result frame per task (`ok` or `error`). Optionally the remote
publishes and subscribes bus **events** over two more WebSocket routes, carrying ZMQ-style
multipart frames. Juice never dials the remote; the connection is connection-scoped — if it drops,
the remote is gone server-side, and a reconnect re-announces and is re-accepted.

### 1.1 The learning arc

| Milestone | Ships | Rust concepts you are learning |
|---|---|---|
| M0 | Workspace + toolchain | cargo, workspace, rustup, clippy/fmt, rust-analyzer |
| M1 | Multipart codec | **ownership, slices vs Vec, lifetimes, zero-copy, byte math** |
| M2 | Protocol frames | **serde, `Value`, enum design, `?`/`From`, reserved words** |
| M3 | Task trait + registry | **traits, generics, trait objects (`dyn`), async-in-dyn (`Pin<Box<dyn Future>>`), closures, `TypeId`, `Send`/`Sync`** |
| M4 | Error model | thiserror/anyhow layering, error composition |
| M5 | Async warm-up | **tokio, futures, `spawn`, channels, `select!`, cancellation** |
| M6 | Reverse Channel client | **state machines, stream/sink split, structured concurrency, graceful shutdown** |
| M7 | Reconnect + config | backoff, clap/env config, signals, builder pattern |
| M8 | Events pub/sub | `Stream`/`Sink` (futures-util), transparent reconnect, prefix filtering |
| M9 | Example, docs, polish | `cargo doc`, README, release |
| M10 | Live conformance | the real thing |

M3 is the intellectual center of the project (it's where Python "just works" and Rust makes you
design); M5–M6 are where async Rust clicks.

## 2. Milestones

### M0 — Workspace & tooling (half a day)

**Goal**: a boring, correct skeleton that enforces quality for the whole project.

Layout (exact):

```
juice-remote-rust/
├── Cargo.toml                     # [workspace] members = crates/*
├── rust-toolchain.toml            # stable; MSRV 1.85+, edition 2024
├── clippy.toml
├── .gitignore                     # /target
├── README.md                      # one paragraph + build/test commands
├── scripts/gen_fixtures.py        # (M1) golden-vector generator
└── crates/
    ├── juice-remote-core/         # protocol + data model; NO async runtime dep
    │   ├── Cargo.toml
    │   └── src/lib.rs
    └── juice-remote/              # tokio runtime + public API + examples
        ├── Cargo.toml
        ├── src/lib.rs
        └── examples/              # (M9)
```

Root `Cargo.toml` lint section (curated — pedantic is too noisy while learning):

```toml
[workspace.lints.rust]
unsafe_code = "deny"
unused = "deny"

[workspace.lints.clippy]
all = { level = "deny", priority = -100 }
unwrap_used = "deny"
expect_used = "deny"
missing_errors_doc = "warn"
missing_panics_doc = "warn"
```

Both `lib.rs` get `#![cfg_attr(not(test), deny(clippy::unwrap_used, clippy::expect_used))]`
(tests may unwrap; library code may not).

Dependencies to add now (only what's listed — no speculative deps):
- core: `serde`, `serde_json`, `thiserror`
- juice-remote: `tokio` (rt, macros, sync, time, signal), `tokio-tungstenite` (rustls feature),
  `http`, `futures`, `anyhow`, `clap` (derive), `dotenvy`, `tracing`, `tracing-subscriber`

Tests for M0: one trivial `#[test]` per crate proving the harness runs.

**Learn**: what cargo actually is (a build orchestrator + package registry client, not a compiler),
workspace vs crate, where `target/` goes, `cargo add`, the role of rustup. Read Rust Book ch. 1–2.
Optional warm-up: Rustlings, first 15 exercises.

**Exit**: `cargo build && cargo test && cargo clippy -D warnings && cargo fmt --check` green;
first commit.

---

### M1 — Multipart codec (1–2 days) · *ownership & lifetimes*

**Goal**: the byte codec used by the Events transport, built in two steps so that lifetimes are
learned as a *diff*, not a mystery. Pure functions, no I/O, no async — the most controlled ground
in the project.

File: `crates/juice-remote-core/src/multipart.rs`, exported from `lib.rs`.

#### The format, concretely

A frame is a sequence of parts; each part is a 4-byte **big-endian** length prefix followed by
that many bytes. Encoding parts `b"AB"` and `b"CDE"`:

```
offset   0    1    2    3   │  4    5   │  6    7    8    9   │ 10   11   12
byte   0x00 0x00 0x00 0x02  │ 0x41 0x42 │ 0x00 0x00 0x00 0x03 │ 0x43 0x44 0x45
        └───── length 2 ────┘  └── "AB" ┘  └───── length 3 ────┘  └──── "CDE" ────┘
```

Two edge cases to keep in mind: the empty frame (`b""`) means *zero parts*; the frame
`00 00 00 00` means *one empty part* — both valid, both must decode successfully.

Order: write the error enum, then `encode` (~6 lines), run a test, then `decode_owned` (~20
lines), run tests, then the borrowed `decode` (Step 2).

#### Step 1 — the easy version: `decode_owned`

Ignore zero-copy for now. Get a correct version that returns owned data:

```rust
/// Pack parts into one frame: for each part, u32_be(len) ++ part.
pub fn encode(parts: &[&[u8]]) -> Vec<u8> {
    // A &[&[u8]] is "a view over a list of views over bytes". The caller does
    // e.g. `let a = b"AB"; encode(&[a, b])` — nothing is copied.
    let total: usize = parts.iter().map(|p| p.len() + 4).sum();
    let mut out = Vec::with_capacity(total);
    for part in parts {
        // `as u32`: parts > 4 GiB are impossible here (max WS message is 50 MiB);
        // a comment is the right level of rigor.
        out.extend_from_slice(&(part.len() as u32).to_be_bytes());
        out.extend_from_slice(part);
    }
    out
}

/// Inverse of `encode`; each part is copied out.
pub fn decode_owned(frame: &[u8]) -> Result<Vec<Vec<u8>>, MultipartError> {
    let mut parts: Vec<Vec<u8>> = Vec::new();
    let mut offset: usize = 0;

    while offset < frame.len() {
        // (1) We need 4 bytes of prefix. checked_add instead of plain `+`:
        // the prefix is a u32 and can claim up to 4 GiB, and offset + that could
        // overflow the offset's type. checked_add turns that into a clean error
        // instead of a silent wraparound.
        let prefix_end = offset.checked_add(4).ok_or(MultipartError::TruncatedPrefix)?;
        if prefix_end > frame.len() {
            return Err(MultipartError::TruncatedPrefix); // fewer than 4 prefix bytes left
        }

        let len = u32::from_be_bytes([
            frame[offset],
            frame[offset + 1],
            frame[offset + 2],
            frame[offset + 3],
        ]) as usize; // safe: (1) proved these 4 bytes exist

        // (2) The prefix may claim more bytes than the frame has. On 64-bit,
        // `checked_add` rarely fires here (4 GiB fits in a usize); it is the
        // bounds check below that catches the 4-GiB-prefix case, and the
        // checked_add guards 32-bit targets.
        let part_end = prefix_end.checked_add(len).ok_or(MultipartError::PartOverrunsFrame)?;
        if part_end > frame.len() {
            return Err(MultipartError::PartOverrunsFrame);
        }

        parts.push(frame[prefix_end..part_end].to_vec()); // (3) the copy
        offset = part_end;
    }
    Ok(parts)
}
```

The discipline this function teaches: **every slice is preceded by a proof the range fits**
(steps (1) and (2)). `frame[a..b]` panics on bad bounds — so you never take a slice you haven't
checked.

#### Step 2 — the zero-copy version (the lifetimes lesson)

`decode_owned` copies every part (N allocations). On the wire path (M8) the frame already lives
in a buffer owned by the receiver; we can hand out **views** instead of copies:

```rust
/// Inverse of `encode`. Zero-copy: returned slices borrow from `frame`.
pub fn decode<'a>(frame: &'a [u8]) -> Result<Vec<&'a [u8]>, MultipartError>;
```

The *only* differences from Step 1: line (3) becomes `parts.push(frame[prefix_end..part_end]);`
(no `.to_vec()`), and the signature gains the lifetime `'a`. Read it as: *"for any lifetime `'a`,
give me a view over bytes that outlive `'a`, and I'll give you views that outlive at least as
long."* The compiler then makes it **impossible** to use the parts after the frame is dropped:

```rust
let parts = {
    let frame = vec![0, 0, 0, 2, b'A', b'B'];
    decode(&frame).unwrap() // parts borrows from frame
};                          // frame dropped here
let _x = parts[0];         // ✗ compile error — frame cannot outlive the parts
```

Write that snippet down, watch the error, and note in your `notes/` file what the compiler's
complaint literally says. That one error message is the whole safety guarantee.

Final public API:

```rust
pub fn encode(parts: &[&[u8]]) -> Vec<u8>;
pub fn decode<'a>(frame: &'a [u8]) -> Result<Vec<&'a [u8]>, MultipartError>;
pub fn decode_owned(frame: &[u8]) -> Result<Vec<Vec<u8>>, MultipartError>; // convenience

#[derive(Debug, thiserror::Error, PartialEq, Eq)]
pub enum MultipartError {
    #[error("truncated multipart frame: incomplete length prefix")]
    TruncatedPrefix,
    #[error("truncated multipart frame: part exceeds frame length")]
    PartOverrunsFrame,
}
```

The error strings match the Python implementation verbatim — they appear in server logs and
operators compare them.

#### Step 3 — tests

Two templates to get you started (`crates/juice-remote-core/tests/multipart.rs`):

```rust
#[test]
fn encode_two_parts() {
    let frame = encode(&[b"AB", b"CDE"]);
    assert_eq!(frame, [0, 0, 0, 2, b'A', b'B', 0, 0, 0, 3, b'C', b'D', b'E']);
}

#[test]
fn decode_round_trip() {
    let frame = encode(&[b"", b"hi there"]);
    assert_eq!(decode(&frame).unwrap(), [b"", b"hi there"]);
}
```

Then cover (test the error cases against `decode_owned` — same logic — and the happy path
against `decode`):

| Input | Expected |
|---|---|
| empty frame `b""` | `Ok([])` — zero parts |
| `00 00 00 00` | `Ok([b""])` — empty part, valid |
| 3-byte frame `00 00 02` | `Err(TruncatedPrefix)` |
| prefix claims 5 bytes, frame has 3 after it | `Err(PartOverrunsFrame)` |
| prefix `FF FF FF FF` (claims 4 GiB) | `Err(PartOverrunsFrame)` — exercises the `checked_add` path |
| round trip: one 5 MiB part | identical bytes in and out |

**Golden vectors** (the cross-language proof): `scripts/gen_fixtures.py` is a ~30-line standalone
script containing the *real* Python `encode_multipart`/`decode_multipart` copied verbatim (no
`pip install orangeqs`). It encodes a fixed set of parts (including an empty one and a 1 MiB one)
and writes `tests/data/multipart.fixture.bin` (the frame) plus
`tests/data/multipart.fixture.json` (the part list as hex strings). The Rust test decodes the
`.bin` and compares part count and hex of each part. This proves byte-compatibility with the
actual Python, not just self-consistency.

#### Pitfalls you will meet

| Symptom | Cause | Fix |
|---|---|---|
| runtime panic on garbage input | `frame[a..b]` sliced out of range | slice only *after* the bounds check |
| "attempt to subtract with overflow" (debug build) | `offset - 4` when `offset < 4` | never subtract; only advance via `checked_add` |
| "frame does not live long enough" in Step 2 | returned a view tied to a local | the view must borrow from the *parameter* — that is what `'a` means |
| clippy grumbles at `part.len() as u32` | cast-truncation lint | fine here (WS max message is 50 MiB); keep the comment, allow-lint if it bites |

#### Self-check (write answers in `notes/m1.md`)

1. What can `decode_owned` return that `decode` cannot? What does the compiler *forbid* you
   that the owned version permits?
2. Why is `encode`'s input `&[&[u8]]` rather than `&[Vec<u8>]`? (Hint: what would a caller with
   a `&[u8; 2]` array or a slice of a bigger buffer have to do for each? What does the view
   version cost?)
3. In the 4-GiB-prefix case, which error comes back, and which single line decides it?

**Exit**: all tests green (`cargo test -p juice-remote-core`); clippy clean; commit
`feat(core): multipart codec with golden-vector tests`. If you have nightly:
`cargo +nightly miri test` — a memory-safety audit for byte code.

---

### M2 — Protocol frames (1 day) · *serde*

**Goal**: the JSON message shapes of the Reverse Channel. Still pure data, still no runtime.

File: `crates/juice-remote-core/src/frame.rs`. Exact wire shapes in appendix §4.3.

```rust
/// Remote → server, first frame on the channel.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Announcement { pub name: String }

/// Server → remote, answer to the announcement.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Ack {
    pub accepted: bool,
    #[serde(skip_serializing_if = "Option::is_none", default)]
    pub error: Option<String>,
}

/// Server → remote: a task to execute.
#[derive(Debug, Clone, PartialEq, Deserialize)]
pub struct TaskEnvelope {
    pub id: String,
    #[serde(default)]
    pub target: Option<String>,
    #[serde(rename = "type")]
    pub task_type: String,          // `type` is a Rust reserved word → rename
    #[serde(default = "frame::empty_object")]
    pub metadata: serde_json::Value,
    #[serde(default = "frame::empty_object")]
    pub payload: serde_json::Value,
}

/// Remote → server results (both variants appear on the same channel).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(untagged)]
pub enum TaskResult {
    Ok {
        id: String,
        #[serde(rename = "status")]
        status: String,             // "ok"
        result: serde_json::Value,
    },
    Error {
        id: String,
        #[serde(rename = "status")]
        status: String,             // "error"
        ename: String,
        evalue: String,
        traceback: String,
    },
}

impl TaskResult {
    pub fn ok(id: impl Into<String>, result: serde_json::Value) -> Self;
    pub fn error(id: impl Into<String>, ename: impl Into<String>,
                 evalue: impl Into<String>, traceback: impl Into<String>) -> Self;
}
```

Design decisions to understand before coding:
- **Untagged enum**: one channel carries both shapes; the discriminator is a *field*, not a
  wrapper. Untagged tries variants in order — an `Error` frame has no `result` field so the
  `Ok` arm fails and the `Error` arm matches (and vice versa), so order is safe here; note why
  it would NOT be safe if both variants accepted all fields.
- `#[serde(default = "empty_object")]` replicates Python's `data.get("payload", {})` — serde's
  built-in `#[serde(default)]` gives `Value::Null`, not `{}`; parity matters because a task
  deserializer may expect an object.
- Unknown fields are ignored by serde by default — same as Pydantic v2. Add a test proving it.

**Tests** (`crates/juice-remote-core/tests/frames.rs`):
1. Round-trip every type; assert exact JSON for `Ack` (accepted vs rejected: `error` key present
   only when `Some`) and for `TaskResult::ok` / `::error`.
2. `TaskEnvelope` deserialization from golden fixtures: the exact JSON a Python
   `_serialize_task` produces (generate with `scripts/gen_fixtures.py` from the real function —
   copy it in, feed a `Ping` with one extra unknown metadata field and a nested payload).
3. Rejections: missing `id`, missing `type`, non-string `name` in `Announcement`, `id` as
   a number.
4. Tolerance: extra unknown fields at every level must NOT error.

**Learn**: how serde derives work under the hood (read `#[derive(Deserialize)]` output via
`cargo expand`); `Value` as the type for "any JSON"; `serde_json::json!` macro in tests.
Rust Book ch. 10.1 (traits, for the `DeserializeOwned` bound you'll hit in M3) + the serde book,
"Data (de)serialization with derived implementations".

**Self-check**: *Why is `status: String` with builder constructors a reasonable choice over
`status: &'static str`? What does untagged deserialization do when two variants could both
match a document?*

**Exit**: tests green; clippy clean; commit.

---

### M3 — Task trait + registry (2–3 days) · *traits, dyn, async-in-dyn* — the centerpiece

**Goal**: the mechanism that maps a task-type name on the wire to a user handler function, with
sync and async handlers, and correct error semantics. This milestone is where Python
"duck typing" meets Rust's type system; expect the most compiler iterations of the whole project.

Files: `crates/juice-remote-core/src/task.rs`, `.../registry.rs`.

```rust
/// A task type: JSON-deserializable payload with a stable wire name.
/// Wire name parity: Python `Task.type()` defaults to the class name;
/// all IPython tasks report "IPythonTask".
pub trait Task: serde::de::DeserializeOwned + Send + 'static {
    fn type_name() -> &'static str;
}

/// Error for one task. Mirrors the wire's error frame fields.
#[derive(Debug, Clone, PartialEq)]
pub struct TaskError {
    pub ename: String,      // e.g. "ValueError", "ValidationError", "Panic"
    pub evalue: String,
    pub traceback: String,  // "" on the remote side; Rust has no Python tracebacks
}

impl TaskError {
    /// Parity with Python `_handle_pushed_task` for unknown task types.
    pub fn unknown_task_type(name: &str) -> Self { /* ename "ValueError", evalue "Unknown task type: <name>" */ }
    /// Payload failed schema validation.
    pub fn validation<E: std::fmt::Display>(e: E) -> Self { /* ename "ValidationError" */ }
}

impl<E: std::error::Error + Send + Sync + 'static> From<E> for TaskError {
    // ename = last path segment of std::any::type_name::<E>()  (e.g. "InstrumentError")
    // evalue = Display; traceback = ""
}
```

```rust
/// A boxed, dispatchable handler. One entry per task type name in the registry.
pub trait TaskRunner: Send + Sync {
    fn run<'a>(&'a self, payload: &'a serde_json::Value)
        -> Pin<Box<dyn Future<Output = Result<serde_json::Value, TaskError>> + Send + 'a>>;
}
```

Concrete runners (in `registry.rs`):

```rust
struct SyncRun<T, F>  { f: F, _t: PhantomData<T> }
struct AsyncRun<T, F> { f: F, _t: PhantomData<T> }

// SyncRun: T::deserialize(payload) then (self.f)(task) — inline, wrap in a ready future.
// AsyncRun: T::deserialize(payload) then Box::pin((self.f)(task)).
// Both map deserialize errors to TaskError::validation.
```

```rust
#[derive(Default)]
pub struct Registry {
    // key = wire task-type name
    handlers: HashMap<String, (std::any::TypeId, Arc<dyn TaskRunner>)>,
}

impl Registry {
    pub fn register<T, F>(&mut self, handler: F) -> Result<(), RegistryError>
    where
        T: Task,
        F: Fn(T) -> Result<serde_json::Value, TaskError> + Send + Sync + 'static;

    pub fn register_async<T, F, Fut>(&mut self, handler: F) -> Result<(), RegistryError>
    where
        T: Task,
        F: Fn(T) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<serde_json::Value, TaskError>> + Send;

    pub fn dispatch<'a>(
        &'a self, id: &'a str, task_type: &'a str, payload: &'a serde_json::Value,
    ) -> Dispatch<'a>;

    pub fn registered_types(&self) -> Vec<&'static str>; // for tests/logging
}

pub enum Dispatch<'a> {
    /// Handler ready to run; `id` is attached when the result frame is built.
    Run(Pin<Box<dyn Future<Output = Result<serde_json::Value, TaskError>> + Send>>),
    /// Failed before running (unknown type, payload invalid) — already a complete error.
    Err(TaskError),
}
```

Registration rules (parity with Python `register_handler`):
- Same type name re-registered with the **same** task type (`TypeId` equal) → silently replaced.
- Same type name with a **different** type → `RegistryError::NameConflict { name, existing, new }`
  (use `std::any::type_name::<T>()` in the message; Python compares classes, we compare `TypeId`).

**Why the runner is shaped this way** (write this up in your notes — it's the milestone's point):
- A `HashMap` needs a uniform value type, so handlers are type-erased into `Arc<dyn TaskRunner>`.
- `dyn TaskRunner` can't return `impl Future` from `run` (that's not object-safe); the standard
  erasure is `Pin<Box<dyn Future + Send + 'a>>`. You're paying one allocation per task —
  correct and fine; note why `Pin` is required (futures can contain self-references).
- The `'a` tied to `&self` keeps the runner alive for the duration of the run without `Arc`
  churn; the returned future must not outlive the borrow — the channel loop respects this
  (M6: results are produced before the registry is dropped).
- `Send + Sync` bounds are what make M5's `tokio::spawn` compile.

**Tests** (`crates/juice-remote-core/tests/registry.rs`, plain `futures::executor::block_on` —
no tokio yet in core):
1. Sync handler round-trip: register an echo handler for a local test task, dispatch, assert
   result value.
2. Async handler: same, with an async handler that flips a string — proves the async path.
3. Unknown type → `Dispatch::Err` with exact `ename`/`evalue` parity strings.
4. Payload validation: task with a required field missing → `Err` with `ename "ValidationError"`;
   extra unknown field → `Ok` (tolerance, parity with Pydantic).
5. Re-registration: same type twice → last handler wins (assert behaviorally, not by pointer);
   conflicting type for same name → `NameConflict`.
6. Concurrency smoke: two async handlers each sleep 100 ms; `join!` them in
   `futures::executor` — total wall time < 150 ms (proves independent futures, not sequential).

**Learn**: Rust Book ch. 10 (generics), ch. 13 (closures — `Fn`/`FnMut`/`FnOnce`, capture
modes), the trait-object section of the book; Rustonomicon ch. 2 (pinned boxes) when the `Pin`
questions bite; `dyn` vs generics (static vs dynamic dispatch) — the registry is a deliberate
`dyn` site because the task set is open-ended at runtime, exactly like Python's dict.

**Self-check**: *Why can't `Registry` be `HashMap<String, Box<dyn Fn(Value) -> ...>>` directly —
what went wrong and how does the trait fix it?* *What would break in M5–M6 if `TaskRunner::run`
didn't have `Send` on the future?* *Where exactly does the one allocation per task happen, and
is it on the hot path?*

**Exit**: tests green; clippy clean; a written notes file answering the self-checks; commit.

---

### M4 — Error model (half a day, interleaved) · *error composition*

The error types above (`MultipartError`, `TaskError`, `RegistryError`) are the **library**
errors (precise, documented, `thiserror::Error`). The async crate adds the **operational** error:

File: `crates/juice-remote/src/error.rs`.

```rust
#[derive(Debug, thiserror::Error)]
pub enum RemoteError {
    #[error("Juice rejected the edge token (HTTP 403)")]
    Unauthorized,
    #[error("Juice rejected remote {name}: {reason}")]
    Rejected { name: String, reason: String },
    #[error("connection closed before acknowledgement")]
    ClosedBeforeAck,
    #[error("reverse channel closed: {0}")]
    Disconnected(String),
    #[error("websocket: {0}")]
    Websocket(#[from] tokio_tungstenite::tungstenite::Error),
    #[error("io: {0}")]
    Io(#[from] std::io::Error),
}
```

Rules for the whole project:
- Library crates (`core`): `thiserror` enums; no `anywhere` in `pub` APIs.
- Binary/example layer: `anyhow::Result` for composition; convert with `.context(...)`.
- Task failures (unknown type, validation, handler error) are **never** `RemoteError` — they are
  `TaskError` → error result frames. The channel stays up. (This distinction is a protocol
  invariant, not just style.)
- `panic!` only for true invariant violations; handlers that panic are caught at the M6 dispatch
  site and reported as `ename: "Panic"`, `evalue: <panic message>` (via
  `std::panic::catch_unwind` on an `AssertUnwindSafe` future poll loop — M6; note the cost).

**Learn**: `?` desugaring (check with `cargo expand`), `From` + `#[from]`, why layered errors
(precise inner, context outer) beat one giant enum, `std::error::Error` vs `thiserror`. Rust
"Error Handling" guide.

**Tests**: Display strings match the parity list; `From` conversions compile-check via small
asserts.

**Exit**: folded into the M3 commit or a small standalone commit.

---

### M5 — Async warm-up (1–2 days) · *tokio mental model*

**Goal**: before writing the client, build and throw away nothing — a small in-crate module that
becomes real infrastructure: a **task dispatcher** that takes task frames on an `mpsc` channel
and runs them concurrently through the `Registry`. The channel-loop shape from M6 reuses this
almost verbatim.

File: `crates/juice-remote/src/dispatch.rs`.

```rust
pub struct Dispatcher { registry: Registry, max_concurrent: Option<usize> /* None = unlimited */ }

impl Dispatcher {
    pub fn spawn_loop(
        registry: Registry,               // moved in; the loop owns it
        incoming: tokio::sync::mpsc::UnboundedReceiver<WorkItem>,
        results: tokio::sync::mpsc::UnboundedSender<ResultFrame>,
    ) -> tokio::task::JoinHandle<()>;     // runs until incoming closes
}

pub struct WorkItem { pub id: String, pub task_type: String, pub payload: Value }
pub struct ResultFrame { /* TaskResult + id already inside */ }
```

Behavior: per `WorkItem`, call `registry.dispatch`, match `Dispatch::Run(fut)` → run the future
(inline in the loop task is wrong for concurrency — spawn it, or hold the futures and
`select!` over a set), on completion send the `ResultFrame` (best effort: if the results sender
is gone, log and continue). `Dispatch::Err(e)` → send the error frame immediately.

**Why this module exists pedagogically**: it isolates the three async primitives — `spawn`
(concurrency), channels (handoff + backpressure), and cancellation (what happens when the
`JoinHandle` is dropped or the channel closes) — without WebSocket noise.

**Tests** (`crates/juice-remote/tests/dispatch.rs`, `#[tokio::test]`):
1. Echo task through the loop; assert result frame order-independence (send two, results may
   arrive in any order — resolve by `id`, exactly like the server does).
2. Concurrency: two handlers sleeping 300 ms each complete in < 400 ms total.
3. A handler that never completes (pending future) + closing `incoming` → loop exits and the
   pending task is cancelled (assert via `future::poll_fn` drop detection or a `Drop` log).
4. Results channel dropped (receiver gone) → dispatcher keeps running without panicking.

**Learn**: the tokio book (Getting Started + "The tokio::task module"); the async cookbook
(channels, task spawning). The core mental shift: `await` suspends, it does not block; a
`tokio::spawn` task is a *future the executor runs*, not a thread; dropping a `JoinHandle`
cancels the task. Write down what "structured concurrency" means in one sentence.

**Pitfalls**: `std::thread::sleep` inside async (blocks the whole runtime worker — you'll feel
it when test 2 stalls); forgetting that the loop task must own `registry` by value (a `&Registry`
across `await` points would fight the borrow checker — the "future is not `Send`" error you'll
read is the lesson); unbounded channels grow without limit (fine here — results are small and
short-lived; note the bounded alternative in a comment).

**Self-check**: *What happens to in-flight handler futures if `spawn_loop`'s `JoinHandle` is
dropped? How would you make that observable in a test?* *Why does the dispatcher take the
registry by value instead of `&Registry`?*

**Exit**: tests green; notes file; commit.

---

### M6 — Reverse Channel client (2–3 days) · *state machines & structured concurrency*

**Goal**: the product's core. `RemoteService::run()` connects, authenticates, announces, serves —
and the whole thing composes as structured concurrency: one top-level future owns child tasks and
cancels them on exit.

Files: `crates/juice-remote/src/channel.rs` (one connection's lifecycle), `.../remote.rs`
(`RemoteService` public API), `.../ws.rs` (connection helper).

```rust
pub struct RemoteService {
    name: String,
    edge_url: String,      // trailing "/" stripped, like Python
    api_token: String,
    config: RemoteConfig,  // M7; for now ping 30/30, max_msg 50 MiB
    registry: Registry,
}

impl RemoteService {
    pub fn new(name, edge_url, api_token) -> Self;
    pub fn register<T, F>(...) / register_async<T, F>(...)   // forward to Registry
    /// Connect + announce + serve, with auto-reconnect (M7 policy), until
    /// a terminal error or external shutdown. Returns the terminal error if any.
    pub async fn run(mut self, shutdown: CancellationToken-ish) -> Result<(), RemoteError>;
}
```

Connection (appendix §4.1–4.2):

```rust
// ws.rs — one helper used by channel, publisher, subscriber:
pub async fn connect(
    edge_url: &str, path: &str, token: &str, config: &RemoteConfig,
) -> Result<tokio_tungstenite::WebSocketStream<tokio::net::TcpStream>, RemoteError>;
```

Build the upgrade request with `http::Request::builder().method("GET").uri(format!("{edge}{path}"))`
+ header `X-Juice-Edge-Token`; TLS via `wss://` when the URL says so (rustls, system roots).
Map a failed upgrade with HTTP status 403 → `RemoteError::Unauthorized` (this is the *only*
retry-never error).

Channel lifecycle — one function per state, driven by a `select!` loop (state machine in
appendix §5):

```
connect → send text JSON Announcement → read next message:
  - text  → Ack { accepted: false, reason } → Err(RemoteError::Rejected { .. })
  - text  → Ack { accepted: true }          → serve()
  - close → Err(RemoteError::ClosedBeforeAck)
serve():
  split the stream → (writer, reader)
  spawn write_pump(writer, results_rx)          // owns the sink; one serialized writer
  loop {
      tokio::select! {
          msg = reader.recv() => match msg {
              Ok(Message::Text(t))  => { parse TaskEnvelope (bad JSON → log, skip frame,
                                            DO NOT break the channel; Python logs and drops)
                                        dispatch via Dispatcher::spawned_task;
                                        forward its ResultFrame into results_tx }
              Ok(Message::Binary(_)) => { /* unexpected on /hub/tasks: log + ignore */ }
              Ok(Message::Ping)     => { /* tungstenite auto-pongs; verify in test 11 */ }
              Ok(Message::Close) | Err(_) => break /* → reconnect state */ }
          _ = shutdown.cancelled() => break /* graceful */
      }
  }
  drop reader; await write_pump to flush/close; cancel in-flight handlers (M5's Dispatcher
  handles this by construction)
```

Dispatch wiring (ties M3 + M5 together): on a task frame, `registry.dispatch(id, type, payload)`:
- `Dispatch::Run(fut)` → spawn; on completion build `TaskResult::ok(id, v)` or
  `TaskResult::error(id, ename, evalue, "")` and send the frame through `results_tx`.
- `Dispatch::Err(e)` → build the error frame inline.
Handler panics: wrap the spawned future so a panic becomes
`TaskResult::error(id, "Panic", <message>, "")` instead of taking the process down
(`catch_unwind` + `AssertUnwindSafe`; document the small cost in a comment).

**Learn**: tokio book "Structured concurrency" (the 2024 tokio book's treatment — parent owns
children, cancellation propagates down); `futures::StreamExt::next` (or `recv()` on the
WebSocketStream); `select!` and its bias; why one serialized writer (two concurrent
`send()`s on one WebSocket are a data race — the sink is not `Clone`-shareable); graceful
close (send `Message::Close`, let the read side see it).

**Pitfalls**: awaiting the write pump before cancelling handlers (deadlock); a `&` to
`registry` across an `await` (you'll hit it; the fix from M5 — ownership — is the point);
writing results to a closed sink panicking the write pump (make it log-and-drop); the
`Message::Text` payload being huge (max message size is enforced at the protocol level —
`max_send_size`? verify the tokio-tungstenite knob and set 50 MiB parity, appendix §4.5).

**Tests**: the integration scenarios in §3 (mock edge) 1–8 and 11, implemented in
`crates/juice-remote/tests/remote_channel.rs` against `tests/mock_edge/mod.rs`:

```rust
pub struct MockEdge {
    // binds 127.0.0.1:0 (ephemeral port), exposes url()
    pub declared_remotes: Vec<String>,
    pub managed_services: Vec<String>,
    pub token: Option<String>,             // None = accept any; Some = enforce 403
    pub pushed: Vec<TaskEnvelope>,         // test feeds frames to push
    // frame recorder: (direction, Message) log for assertions
    // hooks: close_after_ack, drop_connection_after(n frames)
}
```

The mock implements the server's documented behavior (ack gate, result resolution by `id`,
deny-and-log for frames without `status`) — enough that the *same test suite would catch a real
server regression*.

Scenario list (one `#[tokio::test]` each, names from §3): happy path (Ping echo), 403
(`Unauthorized`, and assert **no** reconnect attempt), undeclared name (`Rejected`, reason
string parity), handler error (error frame, channel survives, next task ok), unknown task type
(parity `evalue`), missing required payload field (`ValidationError`, no panic), two concurrent
parallel tasks (both resolved by id, order-independent), mid-task drop (reconnect + re-announce
+ next task served), ping liveness (mock pings every 100 ms for 3 s; remote stays up).

**Self-check**: *Draw the ownership: who owns the socket, the writer, the registry, the in-flight
handler tasks? Who cancels whom when the channel drops?* *Why is one writer + mpsc better than
wrapping the sink in a `Mutex`?* (Performance is a minor reason; correctness-of-ordering and
`!Clone` are the main ones — argue it in notes.)

**Exit**: all listed scenarios green; example `instrument.rs` (M9's file, written early here —
it's the smoke test) connects to the mock edge manually and echoes; notes file; commit.

---

### M7 — Reconnect + configuration (1 day)

**Goal**: production behavior — the remote survives network blips, reads its config from the
operator's environment, and shuts down cleanly on Ctrl-C.

Files: `crates/juice-remote/src/reconnect.rs`, `.../config.rs`; `run()` reworked to the loop:

```
loop {
    match serve_once() {
        Ok(_)            => {}                       // clean shutdown via signal → break
        Err(Unauthorized) => return Err(..),         // token can't fix itself
        Err(Rejected{..}) => if config.reconnect.on_reject { backoff } else { return Err(..) },
        Err(other)        => backoff,                 // Disconnected, Io, Websocket, ClosedBeforeAck
    }
}
```

`ExponentialBackoff { base: 1 s, max: 30 s }`: delay = min(base · 2^n, max); reset to base after
a successful ack. Unit-test the delay sequence (pure function — no real sleeping in tests).

`RemoteConfig` (appendix §7.5 table): CLI > env > `remote.toml` > defaults. Use clap:

```
juice-remote [--name N] [--edge-url U] [--token T]
             [--ping-interval S] [--ping-timeout S] [--max-message-size BYTES]
             [--max-concurrent-tasks N] [--no-reconnect] [--reconnect-on-reject]
```

`--token`/`--edge-url`/`--name` also read `JUICE_REMOTE_EDGE_TOKEN` /
`JUICE_REMOTE_EDGE_URL` / `JUICE_REMOTE_NAME` (clap `value_env`); `.env` loaded via `dotenvy`
only if the file exists (parity with the documented Python workflow). Missing any of the three
required values → a single actionable error listing exactly what's missing (not three separate
panics).

Shutdown: `tokio::signal::ctrl_c()` (works on Windows; no Unix-only APIs — a constraint that
matters for lab boxes). On signal: stop reconnecting, close the channel with a close frame,
cancel in-flight handlers, exit code 0.

**Learn**: clap derive (arg structs, `value_env`, required groups), the builder/config pattern
(`RemoteConfig::resolve(cli, env, file)` as a pure, unit-tested function — config precedence is
easiest to get right when it's just a function), `tokio::signal`.

**Tests**: config precedence matrix (table-driven); backoff sequence; `Rejected` retry vs exit
behind the flag; Ctrl-C path: send SIGINT to a spawned child process running the example (one
integration test, 5 s budget) → assert clean exit 0 and a close frame recorded by the mock.

**Self-check**: *Why is "config resolution" a pure function instead of done in the clap
`FromArgMatches` impl?* *What's the difference between `#[command(value_env = ...)]` and
reading `env::var` yourself — which do you prefer for testability?*

**Exit**: scenarios still green + new tests green; commit.

---

### M8 — Events: publisher & subscriber (1–2 days) · *streams & transparent reconnect*

**Goal**: the two event routes (appendix §4.4). The subscriber is the second "stream that
reconnects" exercise, now with state (subscriptions + filter map) that must survive reconnects.

Files: `crates/juice-remote-core/src/topic.rs`, `crates/juice-remote/src/events.rs`.

```rust
// topic.rs (core — pure):
pub fn zmq_topic(name: &str, topic: Option<&str>) -> Vec<u8>;   // "name." or "name.topic."
pub fn topic_matches(zmq_topic: &[u8], name: &str) -> bool;      // longest-prefix semantics
pub fn check_subscription_ambiguity(existing: &[(Vec<u8>, &str)], name: &str) -> Result<(), AmbiguousPrefix>;
```

```rust
// events.rs (juice-remote):
pub struct Publisher { /* edge_url, token */ }
impl Publisher {
    /// One publish = one connection (parity with Python's per-publish WS):
    /// connect /hub/pub, send ONE binary multipart frame [topic, event_json], close.
    pub async fn publish(&self, topic_bytes: &[u8], event_json: &[u8]) -> Result<(), RemoteError>;
}

pub struct Subscriber {
    /* edge_url, token, subscriptions: HashMap<Vec<u8>(name), Option<String> topic filter>,
       conn: Option<WebSocketStream> */
}
impl Subscriber {
    /// Reject ambiguous name prefixes (parity with Python _store_msg_type),
    /// then record the (name, topic) filter.
    pub fn subscribe<T: Event>(&mut self) -> Result<(), SubError>
    where T: Event + 'static;

    /// Read /hub/sub until a frame matches a registered subscription.
    /// - text frames: ignore (bus frames are binary)
    /// - empty multipart: skip
    /// - unmatched topic: skip
    /// - connection dropped: transparently reconnect and keep waiting (subscriptions persist)
    pub async fn get<T: Event>(&mut self) -> Result<T, RemoteError>;

    pub fn close(&mut self);
}

pub trait Event: serde::Serialize + Send + 'static {
    fn name() -> &'static str;                    // wire name (Python Event.name())
    fn topic(&self) -> Option<String>;            // default None
    fn to_json(&self) -> String;                  // serde_json::to_string(self) (no name field)
}
```

**Learn**: `futures::StreamExt` (why the `Stream` trait exists separately from `Future`);
lazy reconnection as plain `Option` state instead of a background task (the Python reference
does exactly this — a reconnect is the *next* `get()` call; appreciate why a background reader
thread would complicate the API); prefix matching by splitting on `b"."` and re-accumulating
(parallel the Python `_find_msg_type`, but only for *your own* registered names).

**Tests** (mock edge, scenarios 9–10): publisher sends exactly one binary frame with the exact
multipart layout (assert decoded parts), then closes; subscriber receives a matching frame;
subscriber ignores (a) a frame for an un-subscribed topic, (b) a stray text frame, (c) an empty
frame; mock drops the sub connection → next `get()` reconnects and returns the next matching
frame; ambiguous subscription (`A` then `A.b`) → error before connecting.

**Self-check**: *The Python subscriber reopens on every `get()` after a drop. What are the
pros/cons of instead keeping a persistent background reader task that fills a `VecDeque`?
Which would you choose for a "hot" event producer and why does the reference not need it?*

**Exit**: scenarios green; commit.

---

### M9 — Example, docs, polish (1 day)

- `crates/juice-remote/examples/instrument.rs` — the Python doc example ported 1:1:
  `Ping` (echoes `message`), registered, run from env. Second example `heaters.rs` (hypothetical
  instrument: an async task that "reads a temperature" with an artificial delay) to show async
  handlers + error propagation end-to-end.
- `README.md`: what it is, the quickstart (declare name in `remote-services.toml`, create a
  JupyterHub token, run the example), the protocol summary, the milestone map, license note.
- `cargo doc` passes with all public items documented (the `missing_docs` clippy lint, enabled
  in this milestone only).
- Final gate: full `cargo test` (all crates), clippy with `missing_docs` on, `cargo fmt`, tag
  `v0.1.0`.

**Exit**: a fresh clone builds and runs the example against the mock edge per the README;
v0.1.0 tag.

---

### M10 — Live conformance (when a Juice installation is reachable)

Manual checklist (also the release gate for "it's real"):

1. Add the Rust remote's name to `remote-services.toml`; connect with a real token.
2. From a notebook: `await client.execute("<name>", Ping(message="hello"))` → returns `"hello"`.
3. Send a task that errors on the remote side → the dashboard/task table shows failed state and
   `ename`/`evalue` match the Rust error.
4. Publish an event from the Rust remote; an in-Juice subscriber receives it.
5. `subscribe` from the Rust remote; fire events from a notebook; `get()` returns them.
6. Drop the remote's network for ~30 s, restore; observe auto-reconnect in logs; a new task
   succeeds without reconfiguration.
7. Kill the remote with Ctrl-C mid-task; confirm the server fails the in-flight task (parity
   with a crashed Python remote).

## 3. Protocol reference (normative)

Grounded in the Python reference, main branch (`service/_remote.py`, `task_manager/_remote.py`,
`client/_task.py`, `schemas/remote.py`, `messaging/zmq/_pubsub.py`, `schemas/tasks.py`,
`schemas/task_manager.py`). When in doubt, the Python source wins; this section is a distilled
copy for the implementer.

### 3.1 Endpoints & auth

| Route | Purpose | Frames |
|---|---|---|
| `{edge_url}/hub/tasks` | Reverse Channel: announce, task pushes, results | text JSON |
| `{edge_url}/hub/pub` | publish one bus event (open → 1 binary frame → close) | binary multipart |
| `{edge_url}/hub/sub` | bus event stream (long-lived) | binary multipart |

- `edge_url` normalized: trailing `/` stripped. `ws://` or `wss://`.
- Auth: HTTP header `X-Juice-Edge-Token: <token>` on the WebSocket upgrade, all three routes.
  Token = JupyterHub user or service token. Bad/missing → **HTTP 403 at upgrade**.
- Name admission happens over the channel (server-side allowlist from `remote-services.toml`,
  read fresh on every connection; also rejects names colliding with managed services).

### 3.2 Reverse Channel frames

```
remote →  {"name": "<non-empty string>"}                    (exactly once per connection)
server →  {"accepted": true}
server →  {"accepted": false, "error": "<reason>"}  + close
           reasons (verbatim, for log parity):
             "remote '<name>' is not declared"
             "remote '<name>' collides with a managed service"
             "invalid metadata announcement: <exception>"
server →  task envelope (below), possibly several in flight
remote →  result frame (below), one per task id, order unconstrained
```

Task envelope (server → remote):

```json
{
  "id": "<uuid4, generated by the caller>",
  "target": "<remote's own name; informational only>",
  "type": "<task type name — class name by default; all IPython tasks report 'IPythonTask'>",
  "metadata": {"display_name": "...", "parallel": false, "show_in_dashboard": true},
  "payload": {"<task fields>": "..."}
}
```

Remote uses only `id`, `type`, `payload`. Pydantic v2 semantics on `payload`: unknown fields
ignored, missing required fields are a validation error.

Result frame (remote → server):

```json
{"id": "<verbatim>", "status": "ok", "result": <any JSON>}
{"id": "<verbatim>", "status": "error", "ename": "<type name>", "evalue": "<msg>", "traceback": "<string>"}
```

- Any failure — unknown type, payload validation, handler error/panic — becomes an **error
  frame**; the channel is never broken by a task failure.
- Unknown task type parity: `ename = "ValueError"`, `evalue = "Unknown task type: <type>"`.
- A frame from the remote without `status` after ack is denied + logged by the server
  (remotes cannot initiate tasks) — never send one.
- Mid-task disconnect: no result is sent (best effort); server fails the in-flight task itself.

### 3.3 Events: multipart + topics

- Multipart frame: `concat(u32_be(len(part)) ++ part)` per part (M1 codec). Truncated frames
  are errors.
- Topic (part 0): `name.` or `name.topic.` (UTF-8 bytes), `name` = event type name.
- Publish: one fresh WS to `/hub/pub`, exactly one binary frame `[topic, event_json]`, close.
  `event_json` = the event as one JSON string (no name field; name travels in the topic part).
- Subscribe: one long-lived WS on `/hub/sub`; server forwards **all** bus frames; the remote
  filters client-side: part 0 must match a registered event type by longest `b"."`-prefix, and
  if a topic filter was registered for that type, part 0 must start with `name.topic.`.
  Stray text frames ignored; empty frames skipped. On drop, the next `get()` reconnects.

### 3.4 WebSocket tuning (server defaults, matched on the client)

| Setting | Value |
|---|---|
| ping interval | 30 s |
| ping timeout | 30 s |
| max message size | 50 MiB |

### 3.5 State machine

```mermaid
stateDiagram-v2
    [*] --> Connecting
    Connecting --> Announcing: upgrade ok
    Connecting --> Backoff: transient fail
    Connecting --> [*]: 403 → Unauthorized (exit)
    Announcing --> Serving: accepted: true
    Announcing --> [*]: rejected / closed → Rejected (exit; or Backoff if --reconnect-on-reject)
    Serving --> Backoff: channel closed
    Serving --> [*]: shutdown signal (close frame, cancel handlers)
    Backoff --> Connecting: delay elapsed
```

Invariants: in-flight handlers are cancelled when the channel closes; writes to a dead socket are
best-effort and never poison the loop; announce happens exactly once per connection.

### 3.6 Reconnect policy (deliberate extension)

Python has `# TODO: Add reconnect logic here` and dies on channel close. This project
reconnects by default (safe: ack is connection-scoped; the server re-reads the allowlist per
connection). Retry-never: `Unauthorized`. `Rejected`: exit by default; `--reconnect-on-reject`
retries (for the operator-adding-the-name-while-down case). `--no-reconnect` reproduces exact
Python behavior. Backoff: `min(1 s · 2^n, 30 s)`, reset on ack.

## 4. Python → Rust mapping (vocabulary)

| Python reference | Rust |
|---|---|
| `class Ping(Task)` (pydantic) | `struct Ping { .. }` + `impl Task for Ping` + serde |
| `Task.type()` classmethod | `Task::type_name()` associated fn |
| `register_handler(Ping, self._on_ping)` | `svc.register::<Ping, _>(\|p\| Ok(p.message.into()))` |
| `async def _on_ping` | `register_async` (async handler) |
| `run()` (blocks) | `RemoteService::run()` (auto-reconnects per §3.6) |
| `RemoteAcknowledgementError` | `RemoteError::{Unauthorized, Rejected, ClosedBeforeAck}` |
| `TaskResultOk` / `TaskResultError::from_exception` | `TaskResult::ok(..)` / handler `Err(TaskError)` |
| `encode_multipart` / `decode_multipart` | `core::multipart::{encode, decode}` |
| `_name_and_topic_to_zmq_topic` | `core::topic::zmq_topic` |
| `RemotePublisherAsync.publish` | `Publisher::publish` |
| `RemoteSubscriberAsync.get` | `Subscriber::get` |
| `asyncio.Queue` | `tokio::sync::mpsc` |
| tornado WS + ping kwargs | `tokio-tungstenite` + `RemoteConfig` defaults |
| `inspect.isawaitable` | the `Future` trait (no runtime detection needed — it's static) |
| traceback strings | `""` (documented divergence, §M4) |

## 5. Conformance testing

- **M1/M2 golden vectors** are generated from the *real Python functions* (copied into
  `scripts/gen_fixtures.py`, run once, fixtures committed) — this is what makes "wire-compatible"
  a testable claim instead of an aspiration.
- **Mock edge** (`crates/juice-remote/tests/mock_edge/mod.rs`, §M6): ephemeral-port
  tokio-tungstenite server implementing the documented server behavior; the 11 scenarios of §M6
  + §M8 are the integration suite. Each scenario is one `#[tokio::test]`; frame expectations are
  asserted on the recorded wire frames, not on process logs.
- **M10 live conformance** closes the loop against a real installation (§M10 checklist).

## 6. Open questions / risks

| # | Item | Plan |
|---|---|---|
| Q1 | Retry-on-`Rejected` default: spec says exit-by-default + flag. Confirm with lab operators before v0.1 if feasible. | Flag exists; low risk either way. |
| Q2 | `/hub/*` → `/remote-*` server-proxy mapping is inferred from client code + docs (both agree). | M10 closes it empirically. |
| Q3 | Pydantic coercion edges (coerced numerics, enums) vs serde strictness. | Match common cases with golden vectors; document divergences in `notes/`. |
| Q4 | wss behind lab proxies: custom CAs. | Default system trust; `SSL_CERT_FILE` respected by rustls; document. |
| Q5 | Handler panics have no traceback. | `ename "Panic"`, `evalue` = message; documented divergence. |

## 7. Stretch goals (after v0.1, in rough order of value)

1. **`proptest` fuzz** on `multipart::decode` (property: `encode(decode(x)) == x` on valid inputs;
   never panics on arbitrary bytes).
2. **no_std** variant of the codec (`#![no_std]` + `alloc` only) — proves the core's purity.
3. **The server side in Rust** (the mock edge, grown up): now that you own the protocol
   end-to-end, build a small Rust edge — the mock edge already is 70% of it.
4. **`#[derive(Task)]`** proc macro (separate crate; `syn`/`quote`) — generates `type_name()`
   and the serde glue; teaches the macro ecosystem.
5. **criterion** benchmarks on the codec; revisit the borrowed-`decode` vs owned variant.
6. **ci**: GitHub Actions (fmt/clippy/test on stable + miri), PR template requiring the notes
   file for each milestone.

## 8. Definition of done (v0.1)

A Rust remote, declared in a live `remote-services.toml`, receives tasks from a Juice notebook
(`Client.execute`) and answers them; task errors surface with matching `ename`/`evalue`; events
publish/subscribe through the edge; the process survives a network blip via auto-reconnect and
shuts down cleanly on Ctrl-C — with `cargo test` green, clippy `-D warnings` clean, every public
item documented, and zero server-side changes.
