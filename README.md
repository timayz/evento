# Evento

[![crates.io](https://img.shields.io/crates/v/evento.svg)](https://crates.io/crates/evento)
[![docs.rs](https://img.shields.io/docsrs/evento)](https://docs.rs/evento)
[![CI](https://github.com/timayz/evento/actions/workflows/ci.yml/badge.svg)](https://github.com/timayz/evento/actions/workflows/ci.yml)
[![license](https://img.shields.io/badge/license-Apache--2.0-blue.svg)](LICENSE)

A collection of libraries and tools that help you build DDD, CQRS, and event sourcing
applications in Rust.

- **Event sourcing** — state changes stored as immutable events, with optimistic
  concurrency and a complete audit trail
- **CQRS** — commands, projections (read models), and continuous subscriptions
- **Macros** — `#[evento::aggregate]`, `#[evento::command]`, `#[evento::projection]`,
  `#[evento::snapshot]`, `#[evento::handler]`, `#[evento::subscription]`
- **Compact storage** — fast binary serialization with [bitcode](https://crates.io/crates/bitcode)

One `Executor` trait, many backends:

| Backend | Feature | Crate | Notes |
|---------|---------|-------|-------|
| SQLite / PostgreSQL / MySQL | `sqlite` / `postgres` / `mysql` | [evento-sql](evento-sql) | via sqlx, with [built-in migrations](evento-sql-migrator) |
| Fjall (embedded LSM-tree) | `fjall` | [evento-fjall](evento-fjall) | no external server; `Fjall::temporary()` for tests |
| Turso (embedded SQL, pure Rust) | `turso` | [evento-turso](evento-turso) | SQLite's schema in-process and async, no sqlx; `Turso::in_memory()` for tests |
| Remote (client/server TCP) | `remote` | [evento-remote](evento-remote) | serve any executor over framed TCP |
| Cluster (replicated, alpha) | `cluster` | [evento-cluster](evento-cluster) | leaderless replicated store over Accord consensus, strictly serializable ([design](evento-cluster/DESIGN.md)); journals on Fjall/SQL/Turso |

## Installation

Evento 2.x is currently in **alpha**; pin the exact pre-release version (a bare `"2"`
does not resolve pre-releases):

```toml
[dependencies]
evento = { version = "2.0.0-alpha.35", features = ["sqlite"] }
bitcode = "0.6"
anyhow = "1"
tracing-subscriber = "0.3"
```

Swap `sqlite` for `postgres`, `mysql`, `fjall`, `turso`, or `remote` as needed (see
[Feature flags](#feature-flags)).

Evento reports itself through [`tracing`](https://crates.io/crates/tracing), which does
nothing until the application installs a subscriber — so install one in `main` before
anything else:

```rust,no_run
fn main() {
    // Without this, every evento log — including the error a failing
    // subscription emits on its way out — is silently discarded.
    // `RUST_LOG=evento_core=debug` turns up the volume.
    tracing_subscriber::fmt::init();
}
```

The default level is `info`. Add `features = ["env-filter"]` and
`.with_env_filter(..)` when a dependency is chatty at that level — the embedded
Fjall store is, so every app under [`examples/`](#examples) does exactly that.

## Quick start

### 1. Define events with an aggregate enum

Each variant becomes an event struct with all required traits (bitcode serialization,
`Aggregate`, `AggregateEvent`):

```rust
#[evento::aggregate]
pub enum BankAccount {
    AccountOpened { owner: String, initial_balance: i64 },
    MoneyDeposited { amount: i64 },
}
```

The aggregate type defaults to `"{package_name}/{enum_name}"`. Pin it (and event
names) so refactors never orphan stored events:

```rust
#[evento::aggregate(name = "bank/BankAccount")]
pub enum BankAccount {
    #[evento(name = "AccountOpened")]
    AccountOpened { owner: String },
}
```

Additional derives are passed the same way and combine with `name =` in any
order. They land on every generated event struct, so putting an event on the
wire as JSON needs no hand-written DTO:

```rust
#[evento::aggregate(name = "bank/BankAccount", serde::Serialize, serde::Deserialize)]
pub enum BankAccount {
    AccountOpened { owner: String },
}
```

Each variant is also collected into a sibling `{Enum}Event` enum, so a stored
event can be matched exhaustively on the way back out — to SSE, webhooks, an
outbox table or an audit log — instead of laddering over `event.name`:

```rust
# use evento::Aggregate;
# #[evento::aggregate(name = "bank/BankAccount")]
# pub enum BankAccount {
#     AccountOpened { owner: String, initial_balance: i64 },
#     MoneyDeposited { amount: i64 },
# }
# let event = evento::Event {
#     aggregate_type: BankAccount::aggregate_type().to_owned(),
#     name: "MoneyDeposited".to_owned(),
#     data: bitcode::encode(&MoneyDeposited { amount: 100 }),
#     ..Default::default()
# };
match BankAccountEvent::try_from(&event)? {
    BankAccountEvent::AccountOpened(AccountOpened { owner, .. }) => println!("opened by {owner}"),
    BankAccountEvent::MoneyDeposited(d) => println!("deposit {}", d.amount),
}
# Ok::<(), evento::FromEventError>(())
```

Adding a variant now breaks every match site at compile time. Events decode
verbatim: `upcast_to` is not applied here, so an old stored event decodes to its
own variant. Derives passed to the attribute land on this enum too, so
`serde::Serialize` is enough to forward a whole decoded event.

### 2. Write events

`create()` starts a new aggregate; `append(id)` continues an existing one with
optimistic concurrency:

```rust,no_run
# #[evento::aggregate]
# pub enum BankAccount {
#     AccountOpened { owner: String, initial_balance: i64 },
#     MoneyDeposited { amount: i64 },
# }
# async fn run<E: evento::Executor>(executor: &E) -> anyhow::Result<()> {
let id = evento::create()
    .event(&AccountOpened { owner: "Alice".into(), initial_balance: 1000 })
    .routing_key("accounts")
    .commit(executor)
    .await?;

// Fails with WriteError::InvalidOriginalVersion if another writer raced ahead.
evento::append(&id)
    .original_version(1)
    .event(&MoneyDeposited { amount: 100 })
    .commit(executor)
    .await?;
# Ok(())
# }
```

### 3. Build read models with projections

Handlers are pure `(event, &mut view)` functions; `load(id)` replays the aggregate's
events through them:

```rust,no_run
use evento::{metadata::Event, projection::Projection};

# #[evento::aggregate]
# pub enum BankAccount {
#     AccountOpened { owner: String, initial_balance: i64 },
#     MoneyDeposited { amount: i64 },
# }
// bitcode derives make the view snapshottable through the executor.
#[evento::projection(bitcode::Encode, bitcode::Decode)]
pub struct AccountView {
    pub owner: String,
    pub balance: i64,
}

#[evento::handler]
async fn on_opened(event: Event<AccountOpened>, view: &mut AccountView) -> anyhow::Result<()> {
    view.owner = event.data.owner.clone();
    view.balance = event.data.initial_balance;
    Ok(())
}

#[evento::handler]
async fn on_deposited(event: Event<MoneyDeposited>, view: &mut AccountView) -> anyhow::Result<()> {
    view.balance += event.data.amount;
    Ok(())
}

# async fn run<E: evento::Executor>(executor: &E, id: &str) -> anyhow::Result<()> {
let view: Option<AccountView> = Projection::<_, AccountView>::new::<BankAccount>()
    .handler(on_opened())
    .handler(on_deposited())
    .load(id)
    .execute(executor)
    .await?;
# Ok(())
# }
```

### 4. Commands and the write gateway

The write side loads current state, guards invariants, then emits events through the
loaded projection's `write()` gateway — which continues the stream at the version the
load observed, so concurrent commands conflict instead of clobbering each other.
`#[evento::command]` generates routing-key variants from one method body:

```rust,no_run
use evento::{metadata::Event, Executor, Projection, ProjectionAggregate};

# #[evento::aggregate]
# pub enum BankAccount {
#     AccountOpened { initial_balance: i64 },
#     MoneyDeposited { amount: i64 },
# }
// The write model: `id = id` implements ProjectionAggregate (enables `write()`),
// `snapshot(memory)` keeps a process-local materialized row per aggregate.
#[evento::projection(id = id)]
#[evento::snapshot(memory)]
pub struct Account {
    pub id: String,
    pub balance: i64,
}

# #[evento::handler]
# async fn on_opened(event: Event<AccountOpened>, row: &mut Account) -> anyhow::Result<()> {
#     row.id = event.aggregate_id.to_owned();
#     row.balance = event.data.initial_balance;
#     Ok(())
# }
# #[evento::handler]
# async fn on_deposited(event: Event<MoneyDeposited>, row: &mut Account) -> anyhow::Result<()> {
#     row.balance += event.data.amount;
#     Ok(())
# }
fn account_projection<E: Executor>() -> Projection<E, Account> {
    Projection::new::<BankAccount>()
        .handler(on_opened())
        .handler(on_deposited())
        .strict() // fail on events nobody handles
}

pub struct Command<E: Executor>(pub E);

#[evento::command]
impl<E: Executor> Command<E> {
    /// Written once; the trailing `routing_key` parameter makes the macro
    /// generate `deposit_money(id, amount)`, `deposit_money_with_routing(id,
    /// amount, key)`, and `deposit_money_opt(id, amount, Option<String>)`.
    pub async fn deposit_money(
        &self,
        id: impl Into<String>,
        amount: i64,
        routing_key: Option<String>,
    ) -> anyhow::Result<()> {
        let Some(account) = account_projection().load(id).execute(&self.0).await? else {
            anyhow::bail!("account not found");
        };
        if amount <= 0 {
            anyhow::bail!("invalid amount");
        }

        account
            .write()?
            .routing_key_opt(routing_key)
            .event(&MoneyDeposited { amount })
            .commit(&self.0)
            .await?;
        Ok(())
    }
}

# async fn run<E: Executor>(cmd: Command<E>) -> anyhow::Result<()> {
cmd.deposit_money("account-1", 50).await?;
cmd.deposit_money_with_routing("account-1", 50, "eu-west").await?;
# Ok(())
# }
```

See [`examples/bank`](examples/bank) for the full pattern with domain errors and ten
commands.

### 5. Snapshots

Loading replays an aggregate's events; snapshots cut that short. Three modes:

- **Executor-backed** (default): derive `bitcode::Encode`/`bitcode::Decode` on the
  projection (`#[evento::projection(bitcode::Encode, bitcode::Decode)]`) and the
  snapshot is persisted in the event store, keyed by
  `(aggregate type, projection name, aggregate id)` — so an aggregate can have any
  number of snapshotted views. The projection name defaults to
  `"<module path>::<Struct>"`; pin it with `name = "..."` so that renaming or moving
  the struct does not orphan its snapshots.
- **`#[evento::snapshot(memory)]`**: a process-local table keyed by aggregate id, with
  a `snapshot_rows()` accessor for reading materialized rows.
- **`#[evento::snapshot(none)]`**: opt out — always replay from scratch.

```rust
#[evento::projection]
#[evento::snapshot(memory)]
pub struct MemView {
    pub id: String,
    pub balance: i64,
}

#[evento::projection]
#[evento::snapshot(none)]
pub struct StatusView {
    pub frozen: bool,
}

let rows = MemView::snapshot_rows().read().unwrap();
# drop(rows);

// Executor-backed, with a name that survives refactors:
#[evento::projection(name = "myapp/BalanceView", bitcode::Encode, bitcode::Decode)]
pub struct BalanceView {
    pub balance: i64,
}
```

Changing the shape of an executor-backed projection needs a `.revision(n)` bump on its
`Projection`, so snapshots taken with the old shape are dropped instead of mis-decoded.
A stored snapshot that no longer decodes is treated as a miss and rebuilt from events.

### 6. Subscriptions

Process events continuously (side effects allowed), with cursor tracking, retries, and
graceful shutdown:

```rust,no_run
use evento::{metadata::Event, subscription::{Context, SubscriptionBuilder}, Executor};

# #[evento::aggregate]
# pub enum BankAccount {
#     MoneyDeposited { amount: i64 },
# }
#[derive(Clone)]
pub struct Smtp { /* … */ }

#[evento::subscription]
async fn notify<E: Executor>(
    ctx: &Context<'_, E>,
    event: Event<MoneyDeposited>,
) -> anyhow::Result<()> {
    // Shared data comes back under the type it was registered with
    let _smtp: Smtp = ctx.extract();
    println!("deposited {}", event.data.amount);
    Ok(())
}

# async fn run<E: Executor + Clone>(executor: &E, smtp: Smtp) -> anyhow::Result<()> {
let subscription = SubscriptionBuilder::new("deposit-notifier")
    .data(smtp)
    .handler(notify())
    .routing_key("accounts")
    .chunk_size(100)
    .retry(5)
    .start(executor)
    .await?;

// A subscription can also stop on its own — supervise it.
tokio::select! {
    _ = tokio::signal::ctrl_c() => {}
    reason = subscription.stopped() => {
        tracing::error!(%reason, "subscription stopped, no longer processing events");
    }
}

// On application shutdown
subscription.shutdown().await?;
# Ok(())
# }
```

By default a subscription **stops on the first handler error** —
`.continue_on_error()` is opt-in — and a stopped worker never processes another event.
The handle is how you find out: `stopped()` resolves with a
[`StopReason`](https://docs.rs/evento/latest/evento/subscription/enum.StopReason.html)
(`Failed`, `LostOwnership`, `Shutdown`, `StoppedByHandler`, `Panicked`), `stop_reason()`
is the non-blocking peek, and `stop()` signals a worker held behind an `Arc`. Combined with
the subscriber above, a broken handler is visible in minute one instead of hour two.

An event whose payload does not decode as the handled event is not a handler error: the
handler never ran, and no retry will decode the bytes. By default it is logged with its id,
type, name and tenant, acknowledged and skipped, so one bad row (on a shared store, any
tenant's writer can append one under a handled type and name) does not stop the
subscription for every tenant. `.on_undecodable(Undecodable::Stop)` makes it stop instead.

Stopping is right when the store is at fault and wrong for an error about one event: a
subscription serving many tenants would hold all of them back for one order a provider
refuses. `.dead_letter()` retries such an event on its own (`.retry(n)`, with back-off),
then records it — id, type, name, tenant, error, attempts — as a
[`DeadLetter`](https://docs.rs/evento/latest/evento/struct.DeadLetter.html) beside the
cursor, acknowledges it and goes on. `.fault(|err| ...)` lets you say an error is the
store's (`Fault::Store`: fail the pass, never dead-letter) or the event's own
(`Fault::Event`: dead-letter at once). `executor.dead_letters(key, limit)` and
`dead_letter_count(key)` list and count them, and
`SubscriptionBuilder::redeliver(&executor, &letter)` runs one through its handler again,
removing it on success. The SQL, Turso and Fjall stores keep them (SQL: migration `M0011`);
on a cluster they are per node, like cursors; a bare remote client does not keep them — put
it behind a `Sidecar`.

`.supervised()` has the worker deal with the failures that are not one event's — the store
away, a handler that cannot work for a while, a handler that panics. Instead of stopping
with `Failed` after its retries, it waits and goes on from its cursor, at the event that
failed. The wait starts at one second and doubles up to five minutes while it fails again
soon after (`.restart_backoff(min, max)`), and `subscription.state()` says how it stands: a
[`State`](https://docs.rs/evento/latest/evento/subscription/enum.State.html) of `Running`,
`Restarting { error, since, attempts }` — one run of trouble however many restarts it
takes — or `Stopped(reason)`. It still stops on a shutdown (which cuts the wait short),
when a handler asks, and when another worker takes its key.

`subscription.lag().await?` says how far behind a subscription is, now: a
[`Lag`](https://docs.rs/evento/latest/evento/subscription/struct.Lag.html) with `behind`
(the seconds between the event its cursor is at and the newest event it follows) and
`pending_since` (when the oldest event it has not acknowledged was written; `waiting()` is
its age). The store is asked with the subscription's own filters, so an event it does not
follow never counts, and nothing has to be acknowledged for the answer to move: a handler
that never returns shows as an event waiting longer and longer. For a subscription that
stopped, or that another process runs, `builder.lag(&executor)` answers the same from the
stored cursor.

`lag()` reads the store each time, which suits a status page. What waits for a read model
to hold an event just written, before telling a page to read it again, asks
`subscription.handled_through(event.timestamp_micros()).await` instead: it returns once
every event the subscription follows stamped there or before was handled, and reads
nothing. The worker tells how far it got as it acknowledges
(`subscription.progress()`, a watch of a
[`Progress`](https://docs.rs/evento/latest/evento/subscription/struct.Progress.html)),
and a subscription that does not follow the event is past it as soon as nothing it follows
is left before it — at the stability watermark on a cluster node, at once on an embedded
store, at its next poll on a SQL or remote one. So it can be asked of every read model
without knowing which follow the event. It fails with the `StopReason` when the worker
stopped first, and waits for as long as a handler takes: bound it with a timeout.

`.data(v)` stores `v` under its own type; a handler reads it back with
`ctx.extract::<T>()`, or `ctx.try_extract::<T>()?` to get an error instead of a panic
when it was never registered. Extraction clones, so the type should be `Clone` and cheap
to clone — wrap anything else in `evento::context::Data` and extract it as `Data<T>`.

#### Live bridges (SSE, WebSocket, fanout)

Forwarding events to a connection inverts every default above. History is noise to a client
that just connected, the cursor is not worth a database write, and the handler — not a
supervisor — is often the first thing to learn the consumer is gone. Three opt-ins cover it:

```rust,no_run
# use evento::{Executor, metadata::Event, subscription::{Context, SubscriptionBuilder}};
# #[evento::aggregate]
# pub enum BankAccount { MoneyDeposited { amount: i64 } }
#[evento::subscription]
async fn fanout<E: Executor>(
    ctx: &Context<'_, E>,
    event: Event<MoneyDeposited>,
) -> anyhow::Result<()> {
    let tx: tokio::sync::broadcast::Sender<i64> = ctx.extract();
    // No receivers left: every client disconnected, so there is nothing to bridge to.
    if tx.send(event.data.amount).is_err() {
        ctx.stop();
    }
    Ok(())
}

# async fn run<E: Executor + Clone>(
#     executor: &E,
#     tx: tokio::sync::broadcast::Sender<i64>,
# ) -> anyhow::Result<()> {
let subscription = SubscriptionBuilder::new("sse")
    .handler(fanout())
    .data(tx)
    // `.ephemeral().start_from_latest().start(executor)` in one call
    .live(executor)
    .await?;
# subscription.shutdown().await?;
# Ok(())
# }
```

`.ephemeral()` keeps the cursor in memory, so the key stops being an identity: any number
of connections can share one, which is the whole point when there is a subscription per
connection. `.start_from_latest()` applies only when there is no cursor yet, so a *durable*
subscription still resumes on restart rather than jumping forward. `ctx.stop()` ends the
worker with `StopReason::StoppedByHandler` — a normal end, not a failure.

Reach past `.live()` for the combinations it does not cover: `.ephemeral()` on its own is a
throwaway in-memory index rebuilt from the whole stream on every boot, and
`.start_from_latest()` on its own is a durable subscription that skips history on its
*first* start and resumes normally after.

Each subscription is its own poller. One per connection earns its cost when each wants a
different slice (`.aggregate::<A>(id)`, `.routing_key(key)`); for an unfiltered global
feed run **one** of them fanning out over a broadcast channel, as above.
`examples/bank-axum-fjall` serves a per-account SSE feed this way.

**Tenants.** Every event belongs to a tenant (`event.tenant`, `""` by default), and a
stream is identified by its tenant, type and id — the same id in two tenants names two
streams. Writes, loads and reads act in the default tenant unless the builder names
another: `.tenant("acme")` on `create`/`append`, `Projection::load` and `evento::read`.
A subscription processes the events of every tenant, so **one** subscription serves every
tenant of a shared store: its handlers see `event.tenant` and write back with
`.tenant(&event.tenant)`, and a projection subscription loads each aggregate in its own
tenant. To confine an `evento-remote` client to one tenant, its server serves the
connection with `Session::new(store).tenant("acme")?`.

To drain currently-pending events once instead of running a background loop, use
`run_once(&executor)` (optionally after `no_retry()`). To keep a projection
auto-updated, use `projection.subscription("key").start(&executor)`. Handlers for all
events of an aggregate without deserializing go through `#[evento::subscription_all]`
with `RawEvent<A>`, whose `.decode()` yields the same `{Enum}Event` when you do
want it typed.

### 7. Evolving events

A stored event never changes: bitcode is positional, so its layout is frozen once a
database holds one. When an event needs a new shape, add a new variant and point the
old one at it. Older stored events are then converted **before** handlers see them, so
only the newest handler has to exist:

```rust
use evento::{metadata::Event, projection::Projection, Executor};

#[evento::aggregate(name = "myapp/Payment")]
pub enum Payment {
    // Still in old streams, no longer written. Keep it: it is the decode schema.
    #[evento(upcast_to = PaymentRefundedV2)]
    PaymentRefunded { amount: i64 },
    PaymentRefundedV2 { amount: i64, reason: String },
}

impl From<PaymentRefunded> for PaymentRefundedV2 {
    fn from(old: PaymentRefunded) -> Self {
        Self { amount: old.amount, reason: "unknown".to_owned() }
    }
}

#[evento::projection]
#[evento::snapshot(none)]
pub struct RefundsView {
    pub total: i64,
}

#[evento::handler]
async fn on_refunded(event: Event<PaymentRefundedV2>, view: &mut RefundsView) -> anyhow::Result<()> {
    view.total += event.data.amount;
    Ok(())
}

fn refunds<E: Executor>() -> Projection<E, RefundsView> {
    // The only handler: it receives `PaymentRefunded` events too, upcast.
    Projection::new::<Payment>().handler(on_refunded()).strict()
}
```

- It is declared once, on the aggregate. Every `Projection` and `SubscriptionBuilder`
  that registers a handler — or a `.skip::<New>()` — for the newer event picks it up;
  `tombstone::<New>()` and `has_event::<New>()` follow the older names as well.
- Chains work (`V1 -> V2 -> V3`) and are folded into one decode and one encode. With
  handlers for both `V2` and `V3`, a `V1` event goes to the nearest one.
- A handler registered for the older event itself wins over the upcast, so consumers
  can migrate one at a time.
- The handler sees the newer event: `event.name` and `event.data` are the newer ones,
  everything else (id, version, timestamp, metadata) is the stored event's.
  `#[evento::subscription_all]` handlers keep receiving stored events as they are.
- Snapshots hold folded state, not events: if the conversion yields different state
  than the handler you removed did, bump the projection's `.revision(n)`.

#### Locking persisted shapes

Nothing in the compiler stops someone from editing a variant, or `Money`, or a
snapshotted view. [`evento-lock`](evento-lock) does: it scans the workspace with
`syn`, writes every persisted shape to `events.lock`, and fails a test when a line
that is already there changes.

```text
event bank/BankAccount::MoneyDeposited { amount: i64, transaction_id: String, description: String }
type bank::value_object::AccountType enum { Checking, Savings, Business }
view bank::query::account_balance::AccountBalanceView rev=0 { balance: i64, …, cursor: String, aggregate_version: u16 }
```

- `event` lines (keyed by the stored name) and `type` lines (every `Encode` type an
  event reaches, enums included: appending a variant changes the packed discriminant)
  are **frozen**. A new variant, companion event or upcast target is a new line.
- `view` lines (projections snapshotted through the executor) **may change** when their
  projection's `.revision(n)` grows in the same commit.
- Write-side `#[evento::snapshot(none | memory)]` state and SQL read models are not
  persisted as bitcode, so they are not in the lock: they change freely.

```toml
[dev-dependencies]
evento = { version = "2.0.0-alpha.35", features = ["lock"] }
```

```rust,ignore
// tests/events_lock.rs
#[test]
fn persisted_shapes_only_grow() {
    evento::lock::check(env!("CARGO_MANIFEST_DIR")).unwrap();
}
```

Run `EVENTO_LOCK=update cargo test` after adding events (it refuses breaking changes),
and `EVENTO_LOCK=force` only for shapes no deployed database has ever stored.

### 8. Reading events directly

Projections fold events into state. When you want the events themselves — to feed an
SSE stream, a webhook, an outbox row or an audit log — read the stream directly:

```rust,no_run
# #[evento::aggregate]
# pub enum Account {
#     AccountOpened { owner: String },
#     MoneyDeposited { amount: i64 },
# }
# async fn run<E: evento::Executor>(executor: &E, id: &str) -> anyhow::Result<()> {
// The whole stream, oldest first. Pages are drained internally.
let events: Vec<evento::Event> = evento::read::<Account>(id).execute(executor).await?;

// Typed and exhaustively matchable — a new variant becomes a compile error.
for event in evento::read::<Account>(id).decode(executor).await? {
    match event {
        AccountEvent::AccountOpened(opened) => println!("opened by {}", opened.owner),
        AccountEvent::MoneyDeposited(d) => println!("+{}", d.amount),
    }
}

// The last 10 events, still oldest-first, and just the deposits.
let recent = evento::read::<Account>(id).backward().limit(10).execute(executor).await?;
let deposits = evento::read::<Account>(id).event::<MoneyDeposited>().execute(executor).await?;
# let _ = (events, recent, deposits);
# Ok(())
# }
```

`limit(n)` caps the **total** number of events, not a page size, so a plain `execute()`
never silently truncates a stream. When you want to drive pagination yourself — a
GraphQL connection, an infinite scroll — `page()` returns one page plus the cursors to
continue from:

```rust,no_run
# #[evento::aggregate]
# pub enum Account {
#     AccountOpened { owner: String },
# }
# async fn run<E: evento::Executor>(executor: &E, id: &str) -> anyhow::Result<()> {
let page = evento::read::<Account>(id).limit(50).page(executor).await?;
if let Some(cursor) = page.page_info.end_cursor {
    let next = evento::read::<Account>(id).limit(50).after(cursor).page(executor).await?;
    let _ = next;
}
# Ok(())
# }
```

Unlike a subscription, a reader with no `routing_key(..)` reads events under **every**
routing key; `no_routing_key()` narrows it to events committed without one. Use
`read_raw(type, id)` when the aggregate type is only known as a string, and drop to
`executor.read(..)` with hand-built `EventFilter`s for queries spanning several
aggregates.

## Wiring a backend

### Fjall (embedded, zero setup)

```rust,no_run
# fn run() -> anyhow::Result<()> {
let executor = evento::Fjall::open("./data")?;

// Tests, examples, experiments: a temp directory the executor owns and removes
// when its last clone drops — no path to pick, nothing to clean up.
let ephemeral = evento::Fjall::temporary()?;
# let _ = (executor, ephemeral);
# Ok(())
# }
```

### Turso (embedded SQL, migrations run on open)

```rust,no_run
# async fn run() -> anyhow::Result<()> {
let executor = evento::Turso::open("./events.db").await?;

// Tests and simulations: an in-memory database, gone with its last clone.
let ephemeral = evento::Turso::in_memory().await?;

// Several writers in one database (your read models, the cluster journal next to
// the events): Turso's MVCC mode, every write a `BEGIN CONCURRENT` transaction
// retried on conflict; your own writes go through `store.transaction(..)`.
let shared = evento::Turso::open_concurrent("./app.db").await?;
# let _ = (executor, ephemeral, shared);
# Ok(())
# }
```

### SQLite (or PostgreSQL/MySQL) with migrations

```rust,no_run
use evento::migrator::Plan;
use sqlx::sqlite::SqlitePoolOptions;

# async fn run() -> anyhow::Result<()> {
let pool = SqlitePoolOptions::new().connect("sqlite:events.db").await?;

// Run migrations (generic over the database type)
let mut conn = pool.acquire().await?;
evento::sql_migrator::new::<sqlx::Sqlite>()?
    .run(&mut *conn, &Plan::apply_all())
    .await?;
drop(conn);

let executor: evento::Sqlite = pool.into();
# let _ = executor;
# Ok(())
# }
```

### Remote (client/server split)

Serve any executor over framed TCP; the client implements `Executor`, so commands,
projections, and subscriptions work unchanged across the network:

```rust,no_run
# async fn run() -> anyhow::Result<()> {
// Server process
let executor = evento::Fjall::open("./data")?;
let listener = tokio::net::TcpListener::bind("0.0.0.0:4321").await?;
let handle = evento::remote::serve(listener, executor);

// Client process
let client = evento::RemoteClient::connect("127.0.0.1:4321").await?;
# let _ = (handle, client);
# Ok(())
# }
```

The address may be a host name (`"store.example.com:4321"`): it is looked up
again on every reconnect, so a client behind a load balancer or a DNS failover
follows it to whichever node answers.

An application that must open while the store is away builds its client with
`RemoteClient::builder(addr).connect_lazy()` instead of `connect`: the client
exists at once and connects in the background, its calls fail as not connected
until the server answers, `state()` says how it stands, and a `supervised()`
subscription started on it handles its first event when the server comes.

A client that runs subscriptions of its own (a replica of a web app following
the shared store) keeps its cursors and snapshots in a store it owns with
`Sidecar`: several replicas never fence each other out of one subscription key,
nothing accumulates on the shared store, and a restart resumes from the local
cursor.

```rust,no_run
# async fn run() -> anyhow::Result<()> {
let client = evento::RemoteClient::connect("127.0.0.1:4321").await?;
let local = evento::Fjall::open("./replica-state")?;
let executor = evento::Evento::new(evento::Sidecar::from((client, local)));
# let _ = executor;
# Ok(())
# }
```

### Cluster (replicated, alpha)

[evento-cluster](evento-cluster) replicates writes through the Accord consensus protocol
(Cassandra CEP-15): leaderless, strictly serializable, highly available, with any local
backend (Fjall/SQL/Turso) serving reads. Enable the `cluster` feature on `evento`: it
exposes the cluster as `evento::cluster` (the protocol's own types sit under
`evento::cluster::protocol`) and turns on the consensus journal of every
enabled local backend (`evento::fjall::FjallJournal`, `evento::sql::SqlJournal`,
`evento::turso::TursoJournal`), each of which then implements
`evento::cluster::ClusterBackend`. One node runs from the `[cluster]` section of a
configuration file: `evento::cluster::Cluster::builder(store).settings(..).open()`
binds the transport, opens the journal next to the store, recovers the node or copies
the store from a peer, and reports the node's health. See its [README](evento-cluster/README.md),
[DESIGN.md](evento-cluster/DESIGN.md), and [OPERATIONS.md](evento-cluster/OPERATIONS.md),
plus the [`bank-axum-cluster`](examples/bank-axum-cluster) 3-node demo.

## Core API at a glance

| Concern | Entry point |
|---------|-------------|
| Define events | `#[evento::aggregate] enum` |
| Decode a stored event | `{Enum}Event::try_from(&event)?` |
| Start a new aggregate | `evento::create()` → `WriteBuilder` |
| Append to an aggregate | `evento::append(id)` → `WriteBuilder` |
| Command with routing variants | `#[evento::command] impl Command<E>` |
| Read model | `#[evento::projection]` + `#[evento::handler]` fns |
| Emit events from loaded state | `#[evento::projection(id = ...)]` → `view.write()?` |
| Snapshot strategy | bitcode derives / `#[evento::snapshot(memory)]` / `#[evento::snapshot(none)]` |
| Load a read model | `Projection::new::<A>().handler(..).load(id).execute(exec)` |
| Co-keyed secondary aggregate | `.load(id).aggregate::<Other>(other_id)` |
| Read an aggregate's events | `evento::read::<A>(id).execute(exec)` |
| Read them typed | `evento::read::<A>(id).decode(exec)` |
| Paginate a read | `.limit(n)` / `.after(cursor)` / `.page(exec)` |
| Filter events when reading | `EventFilter::by_type::<A>() / by_id::<A>(id) / by_event::<Ev>() / exact::<Ev>(id)` |
| Continuous processing | `SubscriptionBuilder::new(key)...start(exec)` |
| One-shot processing | `SubscriptionBuilder::new(key)...run_once(exec)` |
| Keep a projection updated | `projection.subscription(key).start(exec)` |
| Fail on unhandled events | `.strict()` |
| One tenant's events only (shared store) | `.tenant("")` / `.tenant(t)` |
| Keep going after a handler error | `.continue_on_error()` |
| Record an event that keeps failing and go on | `.retry(n).dead_letter()` (+ `.fault(..)`) |
| List / retry the events given up on | `exec.dead_letters(key, limit)` / `builder.redeliver(exec, &letter)` |
| Stop on a payload that does not decode (default: skip it) | `.on_undecodable(Undecodable::Stop)` |
| Notice a stopped subscription | `subscription.stopped().await` → `StopReason` |
| Keep a subscription going after a failure | `.supervised()` (+ `.restart_backoff(min, max)`) |
| How a subscription stands (status page) | `subscription.state()` → `State::{Running, Restarting, Stopped}` |
| How far behind a subscription is, now | `subscription.lag().await?` / `builder.lag(exec).await?` → `Lag` |
| Wait until a subscription handled an event, at no read | `subscription.handled_through(event.timestamp_micros()).await` (`subscription.progress()` to watch) |
| Live bridge (SSE/WebSocket) | `.live(exec)` = `.ephemeral().start_from_latest().start(exec)` |
| Skip history on a new subscription | `.start_from_latest()` |
| Stop a subscription from inside a handler | `ctx.stop()` |

Full macro reference: [evento-macro/README.md](evento-macro/README.md).

## Feature flags

- `macro` *(default)* - Procedural macros for aggregates and handlers
- `sql` - Enable all SQL database backends
- `sqlite` / `postgres` / `mysql` - Individual SQL backends with migrations
- `fjall` - Embedded key-value storage with Fjall
- `turso` - Embedded SQL storage with Turso (in-process, async, pure Rust)
- `remote` - Client/server executor over framed TCP
- `lock` - `evento::lock`, the `events.lock` checker (enable it on a dev-dependency)
- `group` - Multi-executor support for querying across databases
- `rw` - Executor combinators: `Rw` (read-write split) and `Sidecar` (events on a shared store, subscription cursors and snapshots on a local one)

## Workspace crates

| Crate | Purpose |
|-------|---------|
| [evento](evento) | Facade: re-exports core + feature-gated backends |
| [evento-core](evento-core) | `Executor` trait, write path, projections, subscriptions |
| [evento-macro](evento-macro) | Procedural macros |
| [evento-sql](evento-sql) | SQLite/MySQL/PostgreSQL executor (sqlx) |
| [evento-sql-migrator](evento-sql-migrator) | Schema migrations for the SQL backend |
| [evento-fjall](evento-fjall) | Embedded LSM-tree executor |
| [evento-turso](evento-turso) | Embedded SQL executor on Turso, with migrations and the cluster journal |
| [evento-remote](evento-remote) | Client/server executor over framed TCP |
| [evento-cluster](evento-cluster) | Replicated executor over Accord consensus (alpha) |
| [evento-lock](evento-lock) | `events.lock`: test that persisted shapes only grow |

## Examples

Complete working examples in [`examples/`](examples):

- [`quickstart`](examples/quickstart) - Smallest end-to-end run (Fjall): `cargo run -p quickstart`
- [`bank`](examples/bank) - Bank domain: aggregates, ten commands, projections, snapshots
- [`bank-axum-sqlite`](examples/bank-axum-sqlite) - Axum + SQLite + migrations: `cargo run -p bank-axum-sqlite`
- [`bank-axum-fjall`](examples/bank-axum-fjall) - Axum + embedded Fjall, plus a live SSE feed per account: `cargo run -p bank-axum-fjall`
- [`bank-axum-remote`](examples/bank-axum-remote) - Two-process client/server split: `cargo run -p bank-axum-remote -- store` then `cargo run -p bank-axum-remote`
- [`bank-axum-cluster`](examples/bank-axum-cluster) - 1- or 3-node Accord cluster: `make cluster` or `make cluster.all`

## License

Licensed under the Apache License, Version 2.0.
