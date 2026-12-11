//! Continuous event subscriptions.
//!
//! This module provides infrastructure for processing events continuously
//! in the background with retry logic, routing key filtering, and graceful
//! shutdown support.
//!
//! # Key Types
//!
//! - [`SubscriptionBuilder`] - Builds and configures event subscriptions
//! - [`Subscription`] - Handle to a running subscription
//! - [`StopReason`] - Why a subscription's worker stopped
//! - [`State`] - How a subscription's worker stands: running, restarting, stopped
//! - [`Lag`] - How far a subscription is behind the events it follows
//! - [`Handler`] - Trait for event handlers
//! - [`Context`] - Handler context with executor access
//! - [`RoutingKey`] - Filter for event routing
//!
//! # Failure handling
//!
//! By default a subscription stops on the first handler error
//! ([`continue_on_error`](SubscriptionBuilder::continue_on_error) is opt-in),
//! and a stopped worker never processes another event. It is easy to miss:
//!
//! - the worker reports itself through `tracing`, which does nothing unless the
//!   application installs a subscriber (`tracing_subscriber::fmt::init()`);
//! - the store-side `running` flag is ownership state, not liveness — it stays
//!   set after the local worker dies.
//!
//! So supervise the handle: [`Subscription::stopped`] resolves with the
//! [`StopReason`], and [`Subscription::is_finished`] is the non-blocking check.
//!
//! Or have the worker supervise itself:
//! [`supervised`](SubscriptionBuilder::supervised) keeps it going after a
//! pass that failed past its retries, and after a handler's panic. It goes
//! on from its cursor after a delay that grows while it keeps failing, and
//! [`Subscription::state`] says how it stands meanwhile — running, restarting
//! (the error, since when, how many tries) or stopped.
//!
//! Stopping is right when the store is at fault, and wrong for an error about
//! one event: a subscription serving many tenants would hold all of them back
//! for one order a provider refuses.
//! [`dead_letter`](SubscriptionBuilder::dead_letter) retries such an event on
//! its own, then records it as a [`DeadLetter`](crate::DeadLetter) and goes
//! on; [`Executor::dead_letters`] lists them and
//! [`redeliver`](SubscriptionBuilder::redeliver) runs one again.
//!
//! A payload that does not decode as the handled event is not a handler
//! error: the handler never ran, and no retry will decode the bytes. Such an
//! event is poison — on a shared store, any writer confined to its own tenant
//! can append one under a handled aggregate type and event name — and a
//! subscription that stopped on it would stop for every tenant, on every
//! node, and again after each restart. So by default it is logged with its
//! id, type, name and tenant, acknowledged and skipped;
//! [`on_undecodable`](SubscriptionBuilder::on_undecodable) makes it stop the
//! subscription like a handler error instead.
//!
//! # How far behind
//!
//! Each acknowledgement records how far the event handled was behind the
//! newest, and between two of them nothing does: a subscription whose handler
//! never returns keeps the small figure it last wrote, and so does one that
//! stopped. Telling from outside, by the age of the store's newest event, is
//! wrong whenever that event is not one the subscription follows — most of
//! the time, for most subscriptions. [`Subscription::lag`] asks the store
//! with the subscription's own filters, at any moment, and
//! [`SubscriptionBuilder::lag`] answers for one that does not run here.
//!
//! # Starting position
//!
//! A subscription resumes from its stored cursor, and a key that has never
//! acknowledged an event starts at the beginning of history. For a live bridge
//! (SSE, a WebSocket, a broadcast fanout) where history is meaningless, opt out
//! with [`start_from_latest`](SubscriptionBuilder::start_from_latest): a
//! subscription with no cursor is seeded at the stream head instead. Once a
//! cursor exists it has no effect, so a restart always resumes rather than
//! jumping forward.
//!
//! # Live bridges
//!
//! Forwarding events to an SSE response, a WebSocket or a per-connection
//! channel inverts every default here. The consumer is the connection, so
//! history is noise, the cursor is not worth a database write, and the handler
//! — not a supervisor — is the first thing to learn the client is gone. Three
//! opt-ins cover it:
//!
//! - [`ephemeral`](SubscriptionBuilder::ephemeral) keeps the cursor in memory:
//!   no subscriber row, no ownership fence, no acknowledge. The key stops being
//!   an identity, so any number of connections can share one.
//! - [`start_from_latest`](SubscriptionBuilder::start_from_latest) begins at the
//!   head instead of replaying the store into a socket that just opened.
//! - [`Context::stop`] lets a handler end its own subscription when its send
//!   fails, reporting [`StopReason::StoppedByHandler`] rather than a failure.
//!
//! [`live`](SubscriptionBuilder::live) is the first two plus
//! [`start`](SubscriptionBuilder::start) in one call, which is how a bridge
//! usually reads:
//!
//! ```rust,no_run
//! # use evento::{Executor, metadata::Event, subscription::{Context, SubscriptionBuilder}};
//! # #[evento::aggregate]
//! # pub enum Account { MoneyDeposited { amount: i64 } }
//! # #[evento::subscription]
//! # async fn fanout<E: Executor>(
//! #     context: &Context<'_, E>,
//! #     event: Event<MoneyDeposited>,
//! # ) -> anyhow::Result<()> { Ok(()) }
//! # async fn run<E: Executor + Clone>(
//! #     executor: &E,
//! #     tx: tokio::sync::mpsc::Sender<i64>,
//! # ) -> anyhow::Result<()> {
//! let subscription = SubscriptionBuilder::new("sse")
//!     .handler(fanout())
//!     .data(tx)
//!     .live(executor)
//!     .await?;
//! # subscription.shutdown().await?;
//! # Ok(()) }
//! ```
//!
//! Each subscription is its own poller, so one per connection is worth its cost
//! when each connection wants a *different* slice
//! ([`aggregate`](SubscriptionBuilder::aggregate),
//! [`routing_key`](SubscriptionBuilder::routing_key)). For an unfiltered global
//! feed, run **one** such subscription pushing into a
//! `tokio::sync::broadcast::Sender` and give every response a `Receiver`: one
//! poller regardless of how many clients connect.
//!
//! # Example
//!
//! ```rust,no_run
//! use evento::metadata::Event;
//! use evento::subscription::{Context, SubscriptionBuilder};
//! use evento::Executor;
//!
//! # #[evento::aggregate]
//! # pub enum Account {
//! #     AccountOpened { owner: String },
//! #     MoneyDeposited { amount: i64 },
//! # }
//! # #[evento::subscription]
//! # async fn account_opened<E: Executor>(
//! #     _ctx: &Context<'_, E>,
//! #     _event: Event<AccountOpened>,
//! # ) -> anyhow::Result<()> {
//! #     Ok(())
//! # }
//! # #[evento::subscription]
//! # async fn money_deposited<E: Executor>(
//! #     _ctx: &Context<'_, E>,
//! #     _event: Event<MoneyDeposited>,
//! # ) -> anyhow::Result<()> {
//! #     Ok(())
//! # }
//! # async fn run<E: Executor + Clone>(executor: &E) -> anyhow::Result<()> {
//! // Build a subscription with handlers
//! let subscription = SubscriptionBuilder::new("my-subscription")
//!     .handler(account_opened())
//!     .handler(money_deposited())
//!     .routing_key("accounts")
//!     .chunk_size(100)
//!     .retry(5)
//!     .start(executor)
//!     .await?;
//!
//! // Later, gracefully shutdown
//! subscription.shutdown().await?;
//! # Ok(())
//! # }
//! ```

use backon::{BackoffBuilder, ExponentialBuilder, Retryable};
use std::{
    collections::HashMap,
    future::Future,
    marker::PhantomData,
    ops::Deref,
    pin::Pin,
    sync::{
        atomic::{AtomicBool, Ordering},
        Arc, Mutex,
    },
    time::Duration,
};
use tokio::time::{interval_at, Instant};
use tracing::field::Empty;
use tracing::Instrument;
use ulid::Ulid;

use crate::{
    context,
    cursor::{Args, Cursor, Value},
    upcast::{Alias, Aliases},
    Aggregate, AggregateEvent, DeadLetter, DecodeError, EventFilter, Executor, FromEventError,
    TenantFilter, MAX_DEAD_LETTER_ERROR_LEN,
};

/// How often a subscription polls its store when it is not told
/// ([`SubscriptionBuilder::poll_interval`]).
pub(crate) const DEFAULT_POLL_INTERVAL: Duration = Duration::from_secs(1);

/// How often it polls, when not told, a store whose write signal tells of
/// every event ([`Executor::hears_every_write`](crate::Executor::hears_every_write)):
/// a net under the signal, not what finds the events.
pub(crate) const HEARD_POLL_INTERVAL: Duration = Duration::from_secs(5);

/// The bounds a told poll interval is kept in: a timer takes no zero
/// period, and adds the period to an instant at each tick, which
/// [`Duration::MAX`] overflows.
const MIN_POLL_INTERVAL: Duration = Duration::from_millis(1);
const MAX_POLL_INTERVAL: Duration = Duration::from_secs(30 * 365 * 24 * 60 * 60);

/// The delay before the first restart of a supervised worker, and the most it
/// grows to (see [`SubscriptionBuilder::supervised`]).
pub(crate) const DEFAULT_RESTART_BACKOFF: (Duration, Duration) =
    (Duration::from_secs(1), Duration::from_secs(5 * 60));

/// Default bound on how long a shutdown waits for the pass in flight.
const DEFAULT_SHUTDOWN_GRACE: Duration = Duration::from_secs(30);

/// Bounds on the adaptive retry delay after a `Gated` pass. The lower bound
/// keeps a nearly-stable event from spinning the loop; the upper bound keeps
/// the subscription responsive while the watermark advances.
const GATED_RETRY_MIN: Duration = Duration::from_millis(5);
const GATED_RETRY_MAX: Duration = Duration::from_millis(250);

/// How long a cached `latest_timestamp` sample may feed the lag metric before
/// being refreshed. The metric has whole-second resolution, so a ≤1s-old
/// sample is as good as a fresh MAX() scan per acknowledge.
const LATEST_TS_TTL: Duration = Duration::from_secs(1);

/// Filter for events by routing key.
///
/// Routing keys allow partitioning events for parallel processing
/// or filtering subscriptions to specific event streams.
#[derive(Clone, Debug, serde::Serialize, serde::Deserialize)]
pub enum RoutingKey {
    /// Match all events regardless of routing key
    All,
    /// Match events with a specific routing key (or no key if `None`)
    Value(Option<String>),
}

/// Handler context providing access to executor and shared data.
///
/// `Context` wraps an [`RwContext`](crate::context::RwContext) for type-safe
/// data storage and provides access to the executor for database operations.
///
/// Shared data is registered with [`SubscriptionBuilder::data`] and read back in
/// a handler by the same type it was registered under. `extract` clones the
/// value, so that type must be `Clone` and cheap to clone; wrap anything else in
/// [`Data`](crate::context::Data) and extract it as `Data<T>`.
///
/// # Example
///
/// ```rust,no_run
/// use evento::cursor::Args;
/// use evento::metadata::Event;
/// use evento::subscription::{Context, SubscriptionBuilder};
/// use evento::{Executor, TenantFilter};
///
/// # #[evento::aggregate]
/// # pub enum Account {
/// #     MoneyDeposited { amount: i64 },
/// # }
/// #[derive(Clone)]
/// struct AppConfig {
///     webhook_url: String,
/// }
///
/// #[evento::subscription]
/// async fn my_handler<E: Executor>(
///     context: &Context<'_, E>,
///     event: Event<MoneyDeposited>,
/// ) -> anyhow::Result<()> {
///     // Access shared data (or `context.try_extract::<AppConfig>()?` to get an
///     // error instead of a panic when it was never registered)
///     let config: AppConfig = context.extract();
///
///     // Use executor for queries
///     let events = context
///         .executor
///         .read(None, None, TenantFilter::All, Args::forward(10, None), None)
///         .await?;
///     Ok(())
/// }
///
/// # async fn run<E: Executor + Clone>(executor: &E, config: AppConfig) -> anyhow::Result<()> {
/// // The other half: whatever a handler extracts must be registered here.
/// let subscription = SubscriptionBuilder::new("deposits")
///     .data(config)
///     .handler(my_handler())
///     .start(executor)
///     .await?;
/// # subscription.shutdown().await?;
/// # Ok(()) }
/// ```
#[derive(Clone)]
pub struct Context<'a, E: Executor> {
    context: context::RwContext,
    /// Reference to the executor for database operations
    pub executor: &'a E,
    /// Set by [`stop`](Self::stop), read by the worker between events. A
    /// borrow rather than an `Arc`: `&AtomicBool` is `Copy` (so this type
    /// stays `Clone` for free) and the flag lives in the builder, which the
    /// worker owns — a handler cannot smuggle it into a `'static` task.
    stop: &'a AtomicBool,
}

impl<'a, E: Executor> Context<'a, E> {
    /// Asks this subscription to stop after the current event.
    ///
    /// The event being handled is still acknowledged — it *was* processed —
    /// and no further event is delivered. The worker then exits with
    /// [`StopReason::StoppedByHandler`], which [`Subscription::stopped`]
    /// reports like any other reason. It is a normal end, not a failure:
    /// `is_failure()` is `false`.
    ///
    /// This is the handler's half of stopping; [`Subscription::stop`] is the
    /// supervisor's, and reports [`StopReason::Shutdown`]. Use it when the
    /// handler is the only thing that *can* know the bridge is finished. The
    /// clearest case is a shared fanout: one subscription serving every
    /// connected client over a broadcast channel, which should stop once the
    /// last of them has gone — a fact only the sending handler observes.
    ///
    /// ```rust,no_run
    /// # use evento::{Executor, metadata::Event, subscription::Context};
    /// # #[evento::aggregate]
    /// # pub enum Account { MoneyDeposited { amount: i64 } }
    /// #[evento::subscription]
    /// async fn fanout<E: Executor>(
    ///     context: &Context<'_, E>,
    ///     event: Event<MoneyDeposited>,
    /// ) -> anyhow::Result<()> {
    ///     let tx: tokio::sync::broadcast::Sender<i64> = context.extract();
    ///     // `send` fails only when there are no receivers left: every client
    ///     // has disconnected, so there is nothing left to bridge to.
    ///     if tx.send(event.data.amount).is_err() {
    ///         context.stop();
    ///     }
    ///     Ok(())
    /// }
    /// ```
    ///
    /// A handler can only notice on the *next* event, so where the consumer's
    /// departure is observable directly — one subscription per connection whose
    /// handle lives in the response body, for instance — dropping that handle
    /// stops the worker sooner and this is redundant.
    ///
    /// Returning `Err` *after* calling this still stops the worker with
    /// [`StopReason::Failed`]: the error wins, because it is what reaches the
    /// worker loop.
    pub fn stop(&self) {
        // `Relaxed` is sufficient: the only writer is a handler running inside
        // the same task as the `process` loop that reads it, so program order
        // already guarantees visibility. There is no cross-thread publication.
        self.stop.store(true, Ordering::Relaxed);
    }
}

impl<'a, E: Executor> Deref for Context<'a, E> {
    type Target = context::RwContext;

    fn deref(&self) -> &Self::Target {
        &self.context
    }
}

/// Trait for event handlers.
///
/// Handlers process events in two modes:
/// - `handle`: For subscriptions that perform side effects (send emails, update read models)
/// - `apply`: For loading aggregate state by replaying events
///
/// This trait is typically implemented via the `#[evento::handler]` macro.
pub trait Handler<E: Executor>: Sync + Send {
    /// Handles an event during subscription processing.
    ///
    /// This is called when processing events in a subscription context,
    /// where side effects like database updates or API calls are appropriate.
    fn handle<'a>(
        &'a self,
        context: &'a Context<'a, E>,
        event: &'a crate::Event,
    ) -> Pin<Box<dyn Future<Output = anyhow::Result<()>> + Send + 'a>>;

    /// Older stored events this handler also accepts, converted to its event
    /// first (see [`AggregateEvent::upcasters`]). The `#[evento::subscription]`
    /// macro returns its event's list; hand-written handlers default to none.
    fn upcasters(&self) -> &'static [crate::Upcaster] {
        &[]
    }

    /// Returns the aggregate type this handler processes.
    fn aggregate_type(&self) -> &'static str;
    /// Returns the event name this handler processes.
    fn event_name(&self) -> &'static str;
}

/// Whether `err` is the payload of `event` failing to decode: poison, not a
/// failure of the handler. Only the delivered event counts — a handler that
/// loads another stream and meets a bad payload there has failed on a good
/// event, which must not be skipped.
fn is_undecodable(err: &anyhow::Error, event: &crate::Event) -> bool {
    if let Some(decode) = err.downcast_ref::<DecodeError>() {
        return decode.id == event.id;
    }
    matches!(
        err.downcast_ref::<FromEventError>(),
        Some(FromEventError::Decode { id, .. }) if *id == event.id
    )
}

/// Builder for creating event subscriptions.
///
/// Created with [`SubscriptionBuilder::new`], this builder configures
/// a continuous event processing subscription with retry logic,
/// routing key filtering, and graceful shutdown support.
///
/// A subscription processes the events of every tenant unless
/// [`tenant`](SubscriptionBuilder::tenant) names one. Each event carries
/// its [`tenant`](crate::Event::tenant), and a handler that loads or writes
/// does so in that tenant (`.tenant(&event.tenant)` on the builder).
///
/// # Example
///
/// ```rust,no_run
/// # use std::time::Duration;
/// # use evento::subscription::SubscriptionBuilder;
/// # async fn run<E: evento::Executor + Clone>(executor: &E) -> anyhow::Result<()> {
/// let subscription = SubscriptionBuilder::new("my-subscription")
///     .routing_key("accounts")
///     .chunk_size(100)
///     .retry(5)
///     .delay(Duration::from_secs(10))
///     .start(executor)
///     .await?;
///
/// // Later, gracefully shutdown
/// subscription.shutdown().await?;
/// # Ok(())
/// # }
/// ```
pub struct SubscriptionBuilder<E: Executor> {
    key: String,
    handlers: HashMap<String, Box<dyn Handler<E>>>,
    /// Older event names routed to the handler of the event they upcast to.
    aliases: Aliases,
    context: context::RwContext,
    routing_key: Option<RoutingKey>,
    /// Which tenants the pass reads; every tenant unless
    /// [`tenant`](Self::tenant) named one.
    tenant: TenantFilter,
    prefix_key: Option<String>,
    /// The storage key with its routing-key prefix applied — computed once
    /// in `resolve_routing_key` so the hot paths never re-format it.
    resolved_key: String,
    delay: Option<Duration>,
    /// `None` until told: the default for the store then (see
    /// [`poll_interval`](Self::poll_interval)).
    poll_interval: Option<Duration>,
    /// Whether the worker polls a store whose signal tells of every write
    /// (see [`no_fallback_poll`](Self::no_fallback_poll)).
    fallback_poll: bool,
    /// The least time between the end of a pass and the start of the next
    /// (see [`coalesce`](Self::coalesce)).
    coalesce: Duration,
    chunk_size: u16,
    continue_on_error: bool,
    /// What to do with an event whose payload does not decode.
    undecodable: Undecodable,
    /// Whether an event still failing after its retries is recorded and
    /// passed over instead of failing the pass (see
    /// [`dead_letter`](Self::dead_letter)).
    dead_letter: bool,
    /// The host's word on whose failure an error is (see
    /// [`fault`](Self::fault)).
    fault: Option<FaultFn>,
    retry: Option<u8>,
    /// The least and the most delay before a worker whose pass failed past
    /// its retries goes on; `None` stops it there (see
    /// [`supervised`](Self::supervised)).
    restart: Option<(Duration, Duration)>,
    /// How long `shutdown` waits for the in-flight pass before abandoning
    /// it; `None` waits for as long as the pass takes.
    shutdown_grace: Option<Duration>,
    aggregators: HashMap<String, String>,
    safety_disabled: bool,
    shutdown_rx: Option<tokio::sync::watch::Receiver<bool>>,
    ack_every: Option<u16>,
    /// Where this subscription's cursor lives — see [`CursorStore`].
    cursor_store: CursorStore,
    /// The cursor of a persisted subscription as this worker knows it under
    /// its fence: what it last read from the store or had acknowledged
    /// there. `None` when it has to be read: before the first pass of a
    /// claim, and after a pass that did not end well.
    held_cursor: Mutex<Option<Option<Value>>>,
    /// Whether every chunk reads the cursor from the store (see
    /// [`reread_cursor`](Self::reread_cursor)).
    reread_cursor: bool,
    /// When set and this subscription has no cursor yet, the cursor is seeded
    /// at the stream's head before the first read, so history is never
    /// delivered.
    start_from_latest: bool,
    /// Raised by [`Context::stop`]; read by `process` between events. Owned by
    /// the builder, so it moves into the worker task and is never reachable
    /// from the [`Subscription`] handle — unlike the shutdown channel, whose
    /// sender must stay with the handle for a drop to stop the worker.
    stop_flag: AtomicBool,
    /// Cached `(sampled at, latest event timestamp in seconds)` feeding the
    /// lag metric, so acknowledges don't pay a MAX() scan each.
    latest_ts_cache: Mutex<Option<(Instant, u64)>>,
    /// How far the worker got, told as it acknowledges (see [`Progress`]).
    progress: tokio::sync::watch::Sender<Progress>,
}

/// Where a subscription's cursor lives.
enum CursorStore {
    /// The subscriber row: fenced by worker id, and it survives restarts, so
    /// the subscription resumes exactly where it left off.
    Persisted,
    /// This worker's memory, for a live bridge that owns nothing and resumes
    /// nothing (see [`SubscriptionBuilder::ephemeral`]). No row, no fence, and
    /// no write to the store at all. Shared with the handle, which reads
    /// it to say how far behind the worker is ([`Subscription::lag`]).
    Local(Arc<Mutex<Option<Value>>>),
}

impl CursorStore {
    fn is_ephemeral(&self) -> bool {
        matches!(self, Self::Local(_))
    }
}

/// Forgets the cursor a worker holds when dropped, unless told to
/// [`keep`](Self::keep) it: a pass that returns an error, panics or is
/// dropped before its end leaves none behind.
struct HeldCursor<'a> {
    cell: &'a Mutex<Option<Option<Value>>>,
    keep: bool,
}

impl HeldCursor<'_> {
    fn keep(mut self, keep: bool) {
        self.keep = keep;
    }
}

impl Drop for HeldCursor<'_> {
    fn drop(&mut self) {
        if !self.keep {
            // Not `expect`: this runs while a handler's panic unwinds.
            *self.cell.lock().unwrap_or_else(|e| e.into_inner()) = None;
        }
    }
}

/// Where the next read should start, plus whether this worker still owns the
/// subscription.
enum CursorRead {
    /// Read from here. Always this variant when ephemeral — there is no fence
    /// to lose.
    At(Option<Value>),
    /// Another worker claimed the key (or an operator disabled it).
    LostOwnership,
}

/// What a subscription does with an event whose payload does not decode as
/// the handled event (see [`SubscriptionBuilder::on_undecodable`]).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum Undecodable {
    /// Log the event with its id, type, name and tenant, acknowledge it and go
    /// on. The default: the bytes will not decode on a retry either.
    #[default]
    Skip,
    /// Treat it as a handler error: without
    /// [`continue_on_error`](SubscriptionBuilder::continue_on_error) the pass
    /// fails, is retried, and the subscription stops with
    /// [`StopReason::Failed`].
    Stop,
}

/// Whose failure a handler's error is, as the host tells a dead-lettering
/// subscription (see [`SubscriptionBuilder::fault`]).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Fault {
    /// The store's, or anything else no event is to blame for (a write
    /// refused as unavailable, a read that failed): the pass fails as it
    /// does without [`dead_letter`](SubscriptionBuilder::dead_letter), and
    /// the event is never dead-lettered for it.
    Store,
    /// The event's own, and permanent (a domain error on one order, a 4xx
    /// from a provider): dead-lettered at once, without the retries.
    Event,
}

/// See [`SubscriptionBuilder::fault`].
type FaultFn = Box<dyn Fn(&anyhow::Error) -> Option<Fault> + Send + Sync>;

/// How a handler's error on an event is treated by the pass.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Failure {
    /// The event's payload does not decode, and such an event is skipped.
    Poison,
    /// [`Fault::Store`], in dead-letter mode.
    Store,
    /// [`Fault::Event`], in dead-letter mode.
    Event,
    /// Anything else.
    Unclassified,
}

/// How far a subscription is behind the events it follows, at the time of
/// asking ([`Subscription::lag`], [`SubscriptionBuilder::lag`]).
///
/// Found from the store, with the filters the subscription reads with: an
/// event it does not follow never counts, however new, and no acknowledgement
/// has to happen for the figures to move. The default is a subscription whose
/// cursor is at the newest event it follows.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Lag {
    /// The seconds between the event the cursor is at and the newest event
    /// followed, as each acknowledgement records them: how much of the
    /// history is left to go through. `0` at the newest event — and, the
    /// timestamps being whole seconds, when what is left was written within
    /// the second of the cursor's event.
    pub behind: u64,
    /// When the oldest event followed and not acknowledged yet was written
    /// (Unix seconds); `None` when there is none. An event stays here while
    /// its handler runs, so one that never returns shows as a time that
    /// only gets older ([`waiting`](Self::waiting)).
    pub pending_since: Option<u64>,
}

impl Lag {
    /// Whether the cursor is at the newest event followed.
    pub fn is_caught_up(&self) -> bool {
        self.pending_since.is_none()
    }

    /// For how long the oldest event not acknowledged yet has been there;
    /// zero when there is none. Small on a subscription that keeps up, and
    /// growing on one that stopped or whose handler does not return, where
    /// [`behind`](Self::behind) stays as it was until something else is
    /// written.
    pub fn waiting(&self) -> Duration {
        let Some(since) = self.pending_since else {
            return Duration::ZERO;
        };
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map_or(0, |d| d.as_secs());
        Duration::from_secs(now.saturating_sub(since))
    }
}

/// What tells one subscription's read from another's, and so what its
/// [`Lag`] is found from.
#[derive(Clone)]
struct Followed {
    filters: Arc<[EventFilter]>,
    routing_key: RoutingKey,
    tenant: TenantFilter,
}

impl Followed {
    /// How far `cursor` is behind the newest of these events in `executor`.
    async fn lag<E: Executor>(&self, executor: &E, cursor: Option<Value>) -> anyhow::Result<Lag> {
        // Not bounded by the stability watermark: an event the worker may
        // not read yet is one it has not handled all the same.
        let next = executor
            .read(
                Some(self.filters.clone()),
                Some(self.routing_key.clone()),
                self.tenant.clone(),
                Args::forward(1, cursor.clone()),
                None,
            )
            .await?;
        let Some(next) = next.edges.first() else {
            return Ok(Lag::default());
        };
        // The newest event is read like the oldest, and not asked of
        // `latest_timestamp`: a backend may answer that one with the newest
        // event of the store, which bounds the lag an acknowledgement
        // records from above and would here be the very figure that has a
        // quiet subscription look behind.
        let newest = executor
            .read(
                Some(self.filters.clone()),
                Some(self.routing_key.clone()),
                self.tenant.clone(),
                Args::backward(1, None),
                None,
            )
            .await?;
        let newest = newest
            .edges
            .first()
            .map_or(next.node.timestamp, |edge| edge.node.timestamp);
        // A subscription that never acknowledged is behind by all there is.
        let at = match &cursor {
            Some(cursor) => crate::Event::deserialize_cursor(cursor)?.t,
            None => next.node.timestamp,
        };

        Ok(Lag {
            behind: newest.saturating_sub(at),
            pending_since: Some(next.node.timestamp),
        })
    }
}

/// Asks the store how far behind a running worker is (see
/// [`Subscription::lag`]): the handle is not generic over the executor, so
/// the question is kept as a closure over it.
#[derive(Clone)]
struct LagProbe(Arc<dyn Fn() -> LagFuture + Send + Sync>);

type LagFuture = Pin<Box<dyn Future<Output = anyhow::Result<Lag>> + Send>>;

impl std::fmt::Debug for LagProbe {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("LagProbe")
    }
}

/// How far a running subscription got, as its worker knows it
/// ([`Subscription::progress`]): told by the worker as it acknowledges, so
/// reading it costs no read of the store.
///
/// Stamps are [`Event::timestamp_micros`](crate::Event::timestamp_micros).
/// The default is a worker that said nothing yet.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Progress {
    /// The stamp of the event the cursor is at; `None` while the worker has
    /// not told of one. Other events of that stamp may be left to handle.
    pub acknowledged: Option<u64>,
    /// Every event the subscription follows that is stamped **before** this
    /// was handled and acknowledged, and no other such event will come.
    ///
    /// Each acknowledgement brings it to the stamp of its event. The end of
    /// a pass that left nothing readable brings it further: to the
    /// stability watermark the pass read under
    /// ([`Executor::stable_timestamp`](crate::Executor::stable_timestamp)),
    /// whether or not an event was there to handle, and on a store without
    /// one, where each write has a stamp of its own, past the cursor's
    /// event.
    pub handled_before: u64,
}

impl Progress {
    /// Whether every event followed and stamped at `micros` or before was
    /// handled: the event stamped `micros` itself, when the subscription
    /// follows it.
    pub fn is_past(&self, micros: u64) -> bool {
        self.handled_before > micros
    }
}

/// The stamp of the event `cursor` names, in microseconds; `None` for a
/// value that is no event's cursor.
fn cursor_micros(cursor: &Value) -> Option<u64> {
    let cursor = crate::Event::deserialize_cursor(cursor).ok()?;
    Some(
        cursor
            .t
            .saturating_mul(1_000_000)
            .saturating_add(u64::from(cursor.s) * 1_000),
    )
}

/// What tells, at no read, that a worker at rest has nothing left to handle
/// (see [`Subscription::handled_through`]). Only over a store whose signal
/// tells of every write
/// ([`Executor::hears_every_write`](crate::Executor::hears_every_write)).
struct AtRest {
    /// The signal the worker wakes on.
    writes: tokio::sync::watch::Receiver<u64>,
    /// Asks the executor for the stamp its signal is done with
    /// ([`Executor::heard_timestamp`](crate::Executor::heard_timestamp)):
    /// the handle is not generic over it.
    heard: Box<dyn Fn() -> StableFuture + Send + Sync>,
}

type StableFuture = Pin<Box<dyn Future<Output = anyhow::Result<Option<u64>>> + Send>>;

impl std::fmt::Debug for AtRest {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("AtRest")
    }
}

/// What a worker at rest says of a stamp (see [`Subscription::rest`]).
enum Rest {
    /// Nothing stamped there or before is left to handle.
    Past,
    /// Nothing is left below the watermark, which passes the stamp in about
    /// this long.
    Until(Duration),
    /// The worker is not at rest, or cannot be told to be.
    Busy,
}

/// What a single `process` pass concluded, beyond a hard error.
enum ProcessOutcome {
    /// Everything currently available was processed (or nothing was pending).
    Drained,
    /// Remaining events sit at/above the stability watermark; retry after
    /// roughly `wait`, by which time the watermark will have reached the next
    /// pending event.
    Gated { wait: Duration },
    /// Another worker took over this subscription key; this worker must stop.
    LostOwnership,
    /// A shutdown signal was observed mid-chunk.
    ShutdownRequested,
    /// A handler called [`Context::stop`].
    StoppedByHandler,
}

impl<E: Executor + 'static> SubscriptionBuilder<E> {
    /// Creates a new subscription builder with the given key.
    ///
    /// The key is used as the subscription identifier for cursor tracking.
    pub fn new(key: impl Into<String>) -> Self {
        let key = key.into();
        Self {
            resolved_key: key.clone(),
            key,
            handlers: HashMap::new(),
            aliases: Aliases::default(),
            safety_disabled: true,
            context: Default::default(),
            delay: None,
            poll_interval: None,
            fallback_poll: true,
            coalesce: Duration::ZERO,
            retry: Some(30),
            restart: None,
            shutdown_grace: Some(DEFAULT_SHUTDOWN_GRACE),
            chunk_size: 300,
            continue_on_error: false,
            undecodable: Undecodable::Skip,
            dead_letter: false,
            fault: None,
            routing_key: None,
            tenant: TenantFilter::All,
            prefix_key: None,
            aggregators: Default::default(),
            shutdown_rx: None,
            ack_every: None,
            cursor_store: CursorStore::Persisted,
            held_cursor: Mutex::new(None),
            reread_cursor: false,
            start_from_latest: false,
            stop_flag: AtomicBool::new(false),
            latest_ts_cache: Mutex::new(None),
            progress: tokio::sync::watch::Sender::new(Progress::default()),
        }
    }

    /// Enables safety checks for unhandled events.
    ///
    /// When enabled, processing fails if an event is encountered without a handler.
    pub fn strict(mut self) -> Self {
        self.safety_disabled = false;

        self
    }

    /// Registers an event handler with this subscription.
    ///
    /// Older events declared with `#[evento(upcast_to = ...)]` that lead to
    /// the handler's event are routed to it too, converted first — unless a
    /// handler is registered for the older event itself, which then wins.
    /// `#[evento::subscription_all]` handlers receive stored events as they
    /// are, never upcast.
    ///
    /// # Panics
    ///
    /// Panics if a handler for the same event type is already registered.
    pub fn handler<H: Handler<E> + 'static>(self, h: H) -> Self {
        self.register(h, true)
    }

    /// `convert` is `false` for skips: their payload is never read.
    fn register<H: Handler<E> + 'static>(mut self, h: H, convert: bool) -> Self {
        self.aliases
            .register(h.aggregate_type(), h.event_name(), h.upcasters(), convert);

        let key = format!("{}_{}", h.aggregate_type(), h.event_name());
        match self.handlers.entry(key) {
            std::collections::hash_map::Entry::Occupied(entry) => {
                panic!(
                    "Cannot register event handler: key {} already exists",
                    entry.key()
                );
            }
            std::collections::hash_map::Entry::Vacant(entry) => {
                entry.insert(Box::new(h));
            }
        }
        self
    }

    /// Registers a skip handler for an event type.
    ///
    /// Events of this type — and older events that upcast to it — will be
    /// acknowledged but not processed.
    ///
    /// # Panics
    ///
    /// Panics if a handler for the same event type is already registered.
    pub fn skip<EV: AggregateEvent + Send + Sync + 'static>(self) -> Self {
        self.register(SkipHandler::<EV>(PhantomData), false)
    }

    /// Adds shared data to the subscription context.
    ///
    /// The value is stored under its own type, and a handler reads it back with
    /// `context.extract::<D>()` (or [`try_extract`](crate::context::RwContext::try_extract)
    /// for a `Result`). Extraction clones the value out of a read lock, so `D`
    /// should be `Clone` and cheap to clone — a pool handle, an `Arc`, a small
    /// config.
    ///
    /// For a type that is not `Clone`, or is expensive to clone, register
    /// `Data::new(value)` and extract it as [`Data<D>`](crate::context::Data).
    /// The registered and extracted types must match exactly.
    ///
    /// ```rust,no_run
    /// # use evento::{subscription::{Context, SubscriptionBuilder}, metadata::Event, Executor};
    /// # #[evento::aggregate]
    /// # pub enum Account { MoneyDeposited { amount: i64 } }
    /// # #[derive(Clone)]
    /// # struct AppConfig { webhook_url: String }
    /// #[evento::subscription]
    /// async fn on_deposit<E: Executor>(
    ///     context: &Context<'_, E>,
    ///     event: Event<MoneyDeposited>,
    /// ) -> anyhow::Result<()> {
    ///     let config: AppConfig = context.extract();
    ///     println!("{} {}", config.webhook_url, event.data.amount);
    ///     Ok(())
    /// }
    ///
    /// # async fn run<E: Executor + Clone>(executor: &E, config: AppConfig) -> anyhow::Result<()> {
    /// let subscription = SubscriptionBuilder::new("deposits")
    ///     .data(config)
    ///     .handler(on_deposit())
    ///     .start(executor)
    ///     .await?;
    /// # subscription.shutdown().await?;
    /// # Ok(()) }
    /// ```
    pub fn data<D: Send + Sync + 'static>(self, v: D) -> Self {
        self.context.insert(v);

        self
    }

    /// Allows the subscription to continue after handler failures.
    ///
    /// By default, subscriptions stop on the first error. With this flag,
    /// errors are logged but processing continues.
    ///
    /// Without it, a failing handler stops the worker for good and the only
    /// signals are a `tracing::error!` (a no-op unless the application installs
    /// a subscriber) and [`Subscription::stopped`], which reports
    /// [`StopReason::Failed`].
    pub fn continue_on_error(mut self) -> Self {
        self.continue_on_error = true;

        self
    }

    /// What to do with an event whose payload does not decode as the handled
    /// event.
    ///
    /// The `#[evento::subscription]` and `#[evento::projection]` handlers
    /// decode before their body runs, and a failed upcast of an older event
    /// decodes too; such a failure is a [`DecodeError`] of the event being
    /// delivered (or a [`FromEventError::Decode`] of it, from a
    /// `#[evento::subscription_all]` handler's own `decode()`), and the pass
    /// tells it apart from the handler's own errors.
    ///
    /// Default is [`Undecodable::Skip`]: the event is logged at `error`, with
    /// its id, aggregate type, name and tenant, acknowledged and skipped. A
    /// handler error is retried because it may be transient; a payload that
    /// does not decode will not decode next time either, and on a shared
    /// store one such event, written by a writer confined to its own tenant,
    /// would otherwise stop the subscription for every tenant, on every node,
    /// and again after each restart. [`Undecodable::Stop`] treats it as a
    /// handler error instead.
    pub fn on_undecodable(mut self, v: Undecodable) -> Self {
        self.undecodable = v;

        self
    }

    /// Records an event that still fails after its retries and goes on,
    /// instead of stopping the worker.
    ///
    /// By default a handler error fails the pass, the pass is retried
    /// ([`retry`](Self::retry)), and the worker stops with
    /// [`StopReason::Failed`]. That is right when nothing else would progress
    /// either — the store is unreachable — and wrong for an error about one
    /// event: the cursor is shared by everything the subscription serves, so
    /// one order a provider refuses holds back every other tenant's until
    /// someone steps in. [`continue_on_error`](Self::continue_on_error) is
    /// the other extreme: skipped on the first failure, with nothing kept but
    /// a log line.
    ///
    /// With this mode, a handler error on an event is retried on that event,
    /// with the back-off of a retried pass, `retry` times; what came before
    /// the event is acknowledged first. If the last attempt fails too, the
    /// event is recorded as a [`DeadLetter`] — its id, type, name, tenant,
    /// the error and the number of attempts — through
    /// [`Executor::save_dead_letter`], logged at `error`, acknowledged, and
    /// the pass goes on with the next event. Each event has its own retries:
    /// several failing in a row are each given up on in turn, and none stops
    /// the worker.
    ///
    /// [`fault`](Self::fault) lets the host say that an error is the store's
    /// (never dead-lettered) or the event's own (dead-lettered at once). An
    /// event whose payload does not decode is recorded too, with zero
    /// attempts, when it is skipped ([`on_undecodable`](Self::on_undecodable)).
    ///
    /// Errors that are not a handler's — a read, an acknowledge, the dead
    /// letter's own write — still fail the pass. With
    /// [`no_retry`](Self::no_retry) an event is given up on at its first
    /// failure. For a handler's errors this mode replaces
    /// `continue_on_error`.
    ///
    /// The operator's side is on the executor: [`Executor::dead_letters`] and
    /// [`Executor::dead_letter_count`] list and count them, and
    /// [`redeliver`](Self::redeliver) runs one through the handlers again.
    /// What a dead letter means for the domain (an order marked as failed)
    /// stays the handler's to write, before it returns the error.
    ///
    /// The executor must keep dead letters, or [`start`](Self::start) and
    /// [`run_once`](Self::run_once) fail before anything is processed; an
    /// [`ephemeral`](Self::ephemeral) subscription, which writes nothing,
    /// cannot use the mode.
    ///
    /// ```rust,no_run
    /// # use evento::{Executor, metadata::Event};
    /// # use evento::subscription::{Context, Fault, SubscriptionBuilder};
    /// # #[evento::aggregate]
    /// # pub enum Order { OrderPaid { amount: i64 } }
    /// # #[derive(Debug, thiserror::Error)]
    /// # #[error("refused")]
    /// # struct Refused;
    /// # #[evento::subscription]
    /// # async fn invoice<E: Executor>(
    /// #     context: &Context<'_, E>,
    /// #     event: Event<OrderPaid>,
    /// # ) -> anyhow::Result<()> { Ok(()) }
    /// # async fn run<E: Executor + Clone>(executor: &E) -> anyhow::Result<()> {
    /// let subscription = SubscriptionBuilder::new("invoicing")
    ///     .handler(invoice())
    ///     .retry(5)
    ///     .dead_letter()
    ///     .fault(|err| {
    ///         if err.is::<evento::WriteError>() {
    ///             Some(Fault::Store)
    ///         } else if err.is::<Refused>() {
    ///             Some(Fault::Event)
    ///         } else {
    ///             None
    ///         }
    ///     })
    ///     .start(executor)
    ///     .await?;
    /// # subscription.shutdown().await?;
    /// # Ok(()) }
    /// ```
    pub fn dead_letter(mut self) -> Self {
        self.dead_letter = true;

        self
    }

    /// Tells a [dead-lettering](Self::dead_letter) subscription whose
    /// failure a handler's error is.
    ///
    /// Called with each error a handler returns: [`Fault::Store`] fails the
    /// pass and never dead-letters the event, [`Fault::Event`] dead-letters
    /// it without the retries, and `None` leaves the default — the retries,
    /// then the dead letter. Without this, every error is `None`.
    ///
    /// Has no effect without [`dead_letter`](Self::dead_letter).
    pub fn fault(
        mut self,
        f: impl Fn(&anyhow::Error) -> Option<Fault> + Send + Sync + 'static,
    ) -> Self {
        self.fault = Some(Box::new(f));

        self
    }

    /// Sets the number of events to process per batch.
    ///
    /// Default is 300. Values below 1 are clamped to 1 — a chunk size of 0
    /// would make the subscription silently read nothing forever.
    pub fn chunk_size(mut self, v: u16) -> Self {
        self.chunk_size = v.max(1);

        self
    }

    /// Sets how many events may be processed between cursor acknowledges.
    ///
    /// The cursor is flushed to the store every `v` events and at the end of
    /// every chunk, instead of once per event. Delivery stays at-least-once
    /// (handlers must already be idempotent); the trade-off is the fencing
    /// bound — a worker that has lost ownership stops within `v` events,
    /// at the acknowledge that is refused (see
    /// [`reread_cursor`](Self::reread_cursor)), and after a crash up to `v`
    /// events are redelivered. Defaults to the chunk size. Values below 1
    /// are clamped to 1 (ack per event, the pre-batching behavior).
    pub fn ack_every(mut self, v: u16) -> Self {
        self.ack_every = Some(v.max(1));

        self
    }

    /// Makes the worker read its cursor from the store before every chunk,
    /// and learn there whether it still owns the subscription.
    ///
    /// Left alone, a worker keeps the cursor it acknowledged and reads on
    /// from it: the acknowledge is fenced, so it is what refuses a worker
    /// another one replaced, and the read before each chunk was one more
    /// round trip to the store for what the worker knew already (issue
    /// #629). It reads the cursor from the store only where it cannot know
    /// it, or has to ask who owns the subscription:
    ///
    /// - on its first pass, and on the first after a pass that failed;
    /// - on a pass the [`poll_interval`](Self::poll_interval) started, so a
    ///   replaced worker with nothing to handle still stops within one
    ///   interval.
    ///
    /// The price is paid at a takeover. A replaced worker woken by a write
    /// handles the events it reads, up to [`ack_every`](Self::ack_every) of
    /// them, before its acknowledge is refused and it stops: the new worker
    /// handles them too. With the read, it stops before it handles any —
    /// unless the takeover lands while it is at a chunk, which no read
    /// rules out. Delivery is at-least-once either way; this is for the
    /// subscription whose handlers are costly to run twice, when its
    /// workers are replaced while events come in.
    ///
    /// A cursor moved in the store under a running worker — by hand, not
    /// through a claim — is likewise read at the next of the passes above
    /// only, and overwritten by an acknowledge before that.
    ///
    /// An [`ephemeral`](Self::ephemeral) subscription reads no cursor from
    /// the store either way.
    pub fn reread_cursor(mut self) -> Self {
        self.reread_cursor = true;

        self
    }

    /// Keeps this subscription's cursor in memory instead of in the store.
    ///
    /// An ephemeral subscription registers no subscriber row, takes no
    /// ownership fence and never acknowledges: its **only** store access is
    /// reads. The cursor lives for the life of the worker and is gone when it
    /// stops.
    ///
    /// This is for a live bridge — an SSE response, a WebSocket, a
    /// per-connection fanout — where the consumer is the connection. Where
    /// connection #4117 got to is not state worth writing to a database, and a
    /// durable subscription would leave a row behind per connection.
    ///
    /// Pair it with [`start_from_latest`](Self::start_from_latest), which is
    /// the other half of the live-bridge shape:
    ///
    /// ```rust,no_run
    /// # use evento::{Executor, metadata::Event, subscription::{Context, SubscriptionBuilder}};
    /// # #[evento::aggregate]
    /// # pub enum Account { MoneyDeposited { amount: i64 } }
    /// # #[evento::subscription]
    /// # async fn fanout<E: Executor>(
    /// #     context: &Context<'_, E>,
    /// #     event: Event<MoneyDeposited>,
    /// # ) -> anyhow::Result<()> { Ok(()) }
    /// # async fn run<E: Executor + Clone>(
    /// #     executor: &E,
    /// #     tx: tokio::sync::mpsc::Sender<i64>,
    /// # ) -> anyhow::Result<()> {
    /// let subscription = SubscriptionBuilder::new("sse")
    ///     .handler(fanout())
    ///     .data(tx)
    ///     .ephemeral()
    ///     .start_from_latest()
    ///     .start(executor)
    ///     .await?;
    /// # subscription.shutdown().await?;
    /// # Ok(()) }
    /// ```
    ///
    /// **On its own this does not skip history.** An ephemeral subscription
    /// has no stored cursor to resume from, so without
    /// `start_from_latest` every start replays the whole store — which for a
    /// bridge means replaying it into a socket that just opened. Ephemeral
    /// alone is for the other case: a throwaway in-memory index rebuilt from
    /// the full stream on every boot.
    ///
    /// # The key becomes a label
    ///
    /// Nothing is stored under the key, so it stops being an identity. Any
    /// number of ephemeral subscriptions may share one key concurrently
    /// without interfering — one key for every SSE connection is the expected
    /// shape, and a unique key per connection buys nothing but noisier logs.
    /// This is the one place the "keep subscription keys unique" rule does not
    /// apply. An ephemeral subscription cannot disturb a *persisted* one
    /// sharing its key either, but the two would be indistinguishable in
    /// `tracing`, so give them different names.
    ///
    /// # What else changes
    ///
    /// - [`StopReason::LostOwnership`] becomes unreachable: nothing can take
    ///   over a subscription that claimed nothing. An ephemeral worker can only
    ///   stop with [`Shutdown`](StopReason::Shutdown),
    ///   [`StoppedByHandler`](StopReason::StoppedByHandler),
    ///   [`Failed`](StopReason::Failed) or [`Panicked`](StopReason::Panicked).
    /// - [`Subscription::id`] still exists but fences nothing.
    /// - [`ack_every`](Self::ack_every)'s crash trade-off no longer applies —
    ///   there is no persisted position to lose. It now only controls how much
    ///   is redelivered when a failed pass is retried.
    /// - Repeated [`run_once`](Self::run_once) calls on the same builder resume
    ///   from the in-memory cursor rather than replaying.
    /// - The [`start_from_latest`](Self::start_from_latest) caveat about a
    ///   stale `Rw` replica reporting "no cursor" disappears: no cursor is ever
    ///   read from anywhere.
    ///
    /// Deliberately not offered on
    /// [`ProjectionSubscription`](crate::projection::ProjectionSubscription):
    /// a projection's cursor and its snapshots have to agree across restarts,
    /// and an in-memory cursor would make every boot re-fold from zero.
    pub fn ephemeral(mut self) -> Self {
        self.cursor_store = CursorStore::Local(Arc::new(Mutex::new(None)));

        self
    }

    /// Starts a subscription with no cursor at the stream's head instead of at
    /// the beginning of history.
    ///
    /// This applies **only when there is no cursor yet**. For a persisted
    /// subscription that means the first start of a key: the head is recorded
    /// as the cursor before the first event is read, and once a cursor exists —
    /// the first acknowledged event, or a restart — this has no effect, so a
    /// restart still picks up everything committed while the process was down.
    /// For an [`ephemeral`](Self::ephemeral) subscription there is never a
    /// stored cursor, so every start seeds at the head.
    ///
    /// The shape this exists for is a live bridge — SSE, a WebSocket, push
    /// notifications, an in-process broadcast channel — where replaying history
    /// pushes stale updates at clients that only care about what happens from
    /// now on:
    ///
    /// ```rust,no_run
    /// # use evento::{Executor, metadata::Event, subscription::{Context, SubscriptionBuilder}};
    /// # #[evento::aggregate]
    /// # pub enum Account { MoneyDeposited { amount: i64 } }
    /// #[evento::subscription]
    /// async fn fanout<E: Executor>(
    ///     context: &Context<'_, E>,
    ///     event: Event<MoneyDeposited>,
    /// ) -> anyhow::Result<()> {
    ///     let tx: tokio::sync::broadcast::Sender<i64> = context.extract();
    ///     let _ = tx.send(event.data.amount);
    ///     Ok(())
    /// }
    ///
    /// # async fn run<E: Executor + Clone>(
    /// #     executor: &E,
    /// #     tx: tokio::sync::broadcast::Sender<i64>,
    /// # ) -> anyhow::Result<()> {
    /// let subscription = SubscriptionBuilder::new("sse-fanout")
    ///     .handler(fanout())
    ///     .data(tx)
    ///     .start_from_latest()
    ///     .start(executor)
    ///     .await?;
    /// # subscription.shutdown().await?;
    /// # Ok(()) }
    /// ```
    ///
    /// Used without [`ephemeral`](Self::ephemeral), keep the key stable across
    /// restarts: that is what makes the resume half work. A fresh key per
    /// process re-seeds at the head every time, which is harmless for a pure
    /// fanout but leaves a subscriber row behind per process — which is the
    /// problem `ephemeral` solves.
    ///
    /// The head is sampled when [`start`](Self::start) or
    /// [`run_once`](Self::run_once) is called, not when the worker first polls,
    /// so events committed while a [`delay`](Self::delay) elapses are still
    /// delivered.
    ///
    /// # This skips history, not "everything before now"
    ///
    /// On a backend with a stability watermark (a shared SQL store, multi-node
    /// Accord) the head is the newest event *below* the watermark, so up to the
    /// backend's stability margin — default 1s for `Sql` — of very recent
    /// events can still be delivered on a first start. That is deliberate:
    /// seeding past the watermark could permanently skip an event committed
    /// moments after the subscription started, because the normal read path is
    /// forbidden to go there. On a single-writer backend the watermark does not
    /// exist and the head is exact.
    ///
    /// With the read/write split executor (`Rw`) a persisted cursor is read
    /// from the replica, so a stale replica can report "no cursor" and seed
    /// again. The subscription already trusts the replica for cursor state on
    /// every pass, so this adds no new hazard — and an `ephemeral` subscription
    /// reads no cursor at all.
    ///
    /// Deliberately not offered on
    /// [`ProjectionSubscription`](crate::projection::ProjectionSubscription):
    /// a read model started at the head would be missing the state its
    /// handlers exist to fold.
    pub fn start_from_latest(mut self) -> Self {
        self.start_from_latest = true;

        self
    }

    /// Sets a delay before starting the subscription.
    ///
    /// Useful for staggering subscription starts in multi-node deployments.
    pub fn delay(mut self, v: Duration) -> Self {
        self.delay = Some(v);

        self
    }

    /// Sets how often the subscription polls its store, besides being woken
    /// by the writes.
    ///
    /// When the executor supports [`write_watch`](crate::Executor::write_watch)
    /// (the default backends do), an in-process write of an event this
    /// subscription follows wakes it immediately and this interval only
    /// bounds latency for writes the signal cannot observe — cross-process
    /// writers or custom executors. Backlogs are drained at full speed
    /// regardless of this value.
    ///
    /// Left alone it is 1s, and 5s over a store whose signal tells of
    /// every event
    /// ([`Executor::hears_every_write`](crate::Executor::hears_every_write):
    /// an embedded store, a cluster node over one, a SQL database,
    /// whose executor polls it once for all, and a remote client of any of
    /// them): there a poll finds
    /// nothing a wake-up did not bring, and each one is a read of the store
    /// — with dozens of subscriptions at rest, most of what an idle process
    /// does (issue #610). A worker that lost its subscription to another
    /// notices at its next acknowledge or at the next pass this interval
    /// starts, so within it at the latest.
    ///
    /// Kept within what a timer holds: zero is 1ms, and
    /// [`Duration::MAX`] some thirty years. To poll such a store never, say
    /// [`no_fallback_poll`](Self::no_fallback_poll).
    pub fn poll_interval(mut self, v: Duration) -> Self {
        self.poll_interval = Some(v.clamp(MIN_POLL_INTERVAL, MAX_POLL_INTERVAL));

        self
    }

    /// Drops the poll over a store whose signal tells of every event
    /// ([`Executor::hears_every_write`](crate::Executor::hears_every_write)):
    /// after the pass of its start the worker reads the store only when a
    /// write it follows wakes it, and at rest it asks the store nothing.
    ///
    /// Over any other store the poll is what finds the events and stays as
    /// it is; so it does for a remote client until it has reached its
    /// server and knows. The waits of the worker's own stay too: after a
    /// pass the stability watermark held back, and after one that failed
    /// and that neither [`supervised`](Self::supervised) nor a stop
    /// follows, which is tried again one
    /// [`poll_interval`](Self::poll_interval) later.
    ///
    /// What is dropped is small — one read of the store per subscription
    /// every 5s: for 200 subscriptions at rest, 1% of a core over Turso and
    /// a tenth of that over Fjall (issue #630) — and it was a net:
    ///
    /// - an event whose signal was missed waits for the next write this
    ///   subscription follows, where the poll found it within one interval.
    ///   No executor of this workspace is known to miss one;
    /// - a worker that lost its subscription to another does not stop while
    ///   it is at rest. The next write it follows wakes it, it handles up
    ///   to [`ack_every`](Self::ack_every) events, its acknowledge is
    ///   refused and it stops then (with
    ///   [`reread_cursor`](Self::reread_cursor), before it handles any).
    ///   Until then it holds its task and its watch on the store, and
    ///   [`Subscription::stopped`] does not resolve.
    ///
    /// For the host with hundreds of subscriptions over an embedded store;
    /// a longer [`poll_interval`](Self::poll_interval) keeps the net at a
    /// fraction of the cost.
    pub fn no_fallback_poll(mut self) -> Self {
        self.fallback_poll = false;

        self
    }

    /// Makes the worker wait `v` after a pass before it starts the next one,
    /// so the writes of a burst are handled by one pass instead of one each.
    ///
    /// A pass costs a read of the store whatever it finds, and
    /// under a steady stream of writes a subscription runs one per write.
    /// With a window of 20 to 50 ms it runs at most one per window, each
    /// handling everything written meanwhile. The price is latency: an event
    /// written within `v` of the previous pass waits for the rest of the
    /// window. A write that finds the subscription idle for longer is handled
    /// at once, as without it.
    ///
    /// Default is zero: every wake starts a pass. A backlog is drained at
    /// full speed whatever the value, since one pass reads chunk after chunk
    /// until it has caught up.
    pub fn coalesce(mut self, v: Duration) -> Self {
        self.coalesce = v;

        self
    }

    /// Filters events by routing key.
    ///
    /// Only events with the matching routing key will be processed.
    /// Overrides any executor-level default.
    pub fn routing_key(mut self, v: impl Into<String>) -> Self {
        self.routing_key = Some(RoutingKey::Value(Some(v.into())));

        self
    }

    /// Filters on the events written with *no* routing key.
    ///
    /// What a builder left alone does on an executor without a default
    /// routing key; this says it on one that has a default, which it
    /// overrides. A stream keeps the key it was created with, even none, so
    /// an application that gave its executor a default key later follows the
    /// streams created before with this.
    ///
    /// The cursor is stored under the subscription's bare key, without a
    /// routing-key prefix: the row a builder left alone used on an executor
    /// without a default, so the subscription goes on from where that one
    /// stopped.
    pub fn no_routing_key(mut self) -> Self {
        self.routing_key = Some(RoutingKey::Value(None));

        self
    }

    /// Processes events with any routing key, instead of filtering by one.
    ///
    /// The counterpart to [`routing_key`](Self::routing_key). Overrides any
    /// executor-level default.
    pub fn any_routing_key(mut self) -> Self {
        self.routing_key = Some(RoutingKey::All);

        self
    }

    /// Filters events by tenant.
    ///
    /// Only the events of this tenant are read and delivered; `""` names the
    /// default tenant. By default a subscription processes the events of every
    /// tenant.
    ///
    /// On a store shared by many tenants, a subscription over aggregates that
    /// live in one tenant (a platform's own aggregates, in the default tenant)
    /// names it here: the pass then visits only that tenant's rows, and an
    /// event another tenant's writer appended under the same aggregate type
    /// and event name never reaches the handlers, so they need no
    /// `event.tenant` check of their own.
    ///
    /// The cursor key is not derived from the tenant: one subscription key is
    /// one filter, and changing the filter of an existing key resumes from
    /// the cursor it already holds.
    pub fn tenant(mut self, v: impl Into<String>) -> Self {
        self.tenant = TenantFilter::Only(v.into());

        self
    }

    /// Sets the maximum number of retries on failure.
    ///
    /// Uses exponential backoff. Default is 30.
    pub fn retry(mut self, v: u8) -> Self {
        self.retry = Some(v);

        self
    }

    /// Adds a related aggregate to process events from.
    pub fn aggregate<A: Aggregate>(mut self, id: impl Into<String>) -> Self {
        self.aggregators
            .insert(A::aggregate_type().to_owned(), id.into());

        self
    }

    /// Builds the read filters once per worker: handlers frequently collapse
    /// to identical filters (e.g. `by_type` once per handler), so they are
    /// deduplicated here, and the result is shared as an `Arc` — every poll
    /// clones the handle, not the filters.
    fn read_aggregators(&self) -> Arc<[EventFilter]> {
        let mut seen = std::collections::HashSet::new();
        // Older events that upcast to a handled one are read as well; in
        // strict mode every event of the type already is.
        let upcast_names = self
            .aliases
            .iter()
            .filter(|(key, _)| self.safety_disabled && !self.handlers.contains_key(*key))
            .map(|(_, alias)| (alias.aggregate_type, alias.from));

        self.handlers
            .values()
            .map(|h| (h.aggregate_type(), h.event_name()))
            .chain(upcast_names)
            .map(|(aggregate_type, event_name)| {
                // `#[subscription_all]` handlers report the sentinel name "all" and
                // match every event of the type, so they must read by type rather
                // than by a literal event name (which would match nothing).
                let by_name = self.safety_disabled && event_name != "all";
                match self.aggregators.get(aggregate_type) {
                    Some(id) => EventFilter {
                        aggregate_type: aggregate_type.to_owned(),
                        aggregate_id: Some(id.to_owned()),
                        name: by_name.then(|| event_name.to_owned()),
                    },
                    _ => {
                        if by_name {
                            EventFilter::by_event_raw(aggregate_type, event_name)
                        } else {
                            EventFilter::by_type_raw(aggregate_type)
                        }
                    }
                }
            })
            .filter(|filter| seen.insert(filter.clone()))
            .collect()
    }

    fn resolved_key(&self) -> &str {
        &self.resolved_key
    }

    /// The name this subscription's cursor is kept under in `executor`'s
    /// store: its key behind its routing-key prefix, as
    /// [`Executor::get_subscriber_cursor`] takes it. `None` for an
    /// [`ephemeral`](Self::ephemeral) subscription, which keeps no cursor
    /// there.
    ///
    /// For what manages a subscription's cursor from outside: reading how
    /// far it got, or placing it before the subscription starts.
    ///
    /// On an executor that has not learned its default routing key yet
    /// ([`Executor::resolve_default_routing_key`]) this names the cursor
    /// without it, and keeps doing so: ask the executor first.
    pub fn storage_key(&mut self, executor: &E) -> Option<String> {
        if self.cursor_store.is_ephemeral() {
            return None;
        }
        self.resolve_routing_key(executor);
        Some(self.resolved_key.clone())
    }

    /// How far this subscription is behind the newest event it follows in
    /// `executor`'s store, now: from the cursor kept there under its key, or
    /// from its own for an [`ephemeral`](Self::ephemeral) one.
    ///
    /// For a subscription that does not run here — one that stopped, or that
    /// another process runs: build it as its worker does, the handlers being
    /// what says which events it follows. A running one answers from its
    /// handle ([`Subscription::lag`]).
    pub async fn lag(&mut self, executor: &E) -> anyhow::Result<Lag> {
        self.settle_routing_key(executor).await?;
        let cursor = match &self.cursor_store {
            CursorStore::Local(cell) => cell.lock().expect("local cursor poisoned").clone(),
            CursorStore::Persisted => {
                executor
                    .get_subscriber_cursor(self.resolved_key().to_owned())
                    .await?
            }
        };
        self.followed(&self.read_aggregators())
            .lag(executor, cursor)
            .await
    }

    /// What this subscription reads, `filters` being its
    /// [`read_aggregators`](Self::read_aggregators).
    fn followed(&self, filters: &Arc<[EventFilter]>) -> Followed {
        Followed {
            filters: filters.clone(),
            routing_key: self.effective_routing_key(),
            tenant: self.tenant.clone(),
        }
    }

    /// The question [`Subscription::lag`] asks, kept for the handle before
    /// the worker takes the builder.
    fn lag_probe(&self, executor: &E, filters: &Arc<[EventFilter]>) -> LagProbe
    where
        E: Clone,
    {
        let followed = self.followed(filters);
        let executor = executor.clone();
        let key = self.resolved_key().to_owned();
        let local = match &self.cursor_store {
            CursorStore::Local(cell) => Some(cell.clone()),
            CursorStore::Persisted => None,
        };
        LagProbe(Arc::new(move || {
            let followed = followed.clone();
            let executor = executor.clone();
            let key = key.clone();
            let local = local.clone();
            Box::pin(async move {
                let cursor = match local {
                    Some(cell) => cell.lock().expect("local cursor poisoned").clone(),
                    None => executor.get_subscriber_cursor(key).await?,
                };
                followed.lag(&executor, cursor).await
            })
        }))
    }

    /// Resolves an unset routing key from the executor's default and captures
    /// the default as a storage-key prefix.
    ///
    /// Called once at the top of `start()` / `run_once()` before any other
    /// method reads `self.routing_key`. After this, `routing_key` is always
    /// `Some(_)`.
    ///
    /// `prefix_key` is captured from `executor.default_routing_key()` even
    /// when the user has already called `.any_routing_key()`, so the storage key
    /// remains scoped to the executor's default routing key — otherwise two
    /// executors with different defaults would share one row in the subscriber
    /// table.
    fn resolve_routing_key(&mut self, executor: &E) {
        if self.prefix_key.is_none() {
            self.prefix_key = executor.default_routing_key().map(|s| s.to_owned());
        }
        if self.routing_key.is_none() {
            self.routing_key = Some(match executor.default_routing_key() {
                Some(k) => RoutingKey::Value(Some(k.to_owned())),
                None => RoutingKey::Value(None),
            });
        }
        let prefix = match &self.routing_key {
            Some(RoutingKey::Value(Some(k))) => Some(k.as_str()),
            Some(RoutingKey::All) => self.prefix_key.as_deref(),
            _ => None,
        };
        self.resolved_key = match prefix {
            Some(p) => format!("{p}.{}", self.key),
            None => self.key.clone(),
        };
    }

    /// [`resolve_routing_key`](Self::resolve_routing_key), once the executor
    /// knows its default: one that has not learned it yet fails here, and
    /// nothing is resolved under a key it does not have.
    async fn settle_routing_key(&mut self, executor: &E) -> anyhow::Result<()> {
        executor.resolve_default_routing_key().await?;
        self.resolve_routing_key(executor);
        Ok(())
    }

    /// What a worker does before its first pass: resolves its routing key,
    /// claims the subscription in the store and seeds its cursor. Returns
    /// the filters its passes read with. It can be done again after a
    /// failure part of the way.
    async fn claim(&mut self, executor: &E, id: &Ulid) -> anyhow::Result<Arc<[EventFilter]>> {
        // A cursor held from an earlier claim was held under its fence.
        *self.held_cursor.lock().expect("held cursor poisoned") = None;
        self.settle_routing_key(executor).await?;
        self.check_dead_letters(executor).await?;

        // An ephemeral subscription claims nothing: no row, no fence.
        if !self.cursor_store.is_ephemeral() {
            executor
                .upsert_subscriber(self.resolved_key().to_owned(), id.to_owned())
                .await?;
        }

        // Seeded under the fence claimed just above and before the worker
        // can read anything, which makes "after `start()` returns, history
        // will not be replayed" observable rather than eventual.
        let read_aggregators = self.read_aggregators();
        self.seed_latest_cursor(executor, id, &read_aggregators)
            .await?;

        Ok(read_aggregators)
    }

    fn effective_routing_key(&self) -> RoutingKey {
        self.routing_key.clone().unwrap_or(RoutingKey::Value(None))
    }

    /// One pass. `polled` says the poll interval started it, and not a
    /// write or a wait of the worker's own: such a pass reads the cursor
    /// from the store, and learns there whether the worker still owns the
    /// subscription, where the others go on from the cursor held in memory.
    #[tracing::instrument(skip_all, fields(subscription = Empty))]
    async fn process(
        &self,
        executor: &E,
        id: &Ulid,
        aggregators: &Arc<[EventFilter]>,
        polled: bool,
    ) -> anyhow::Result<ProcessOutcome> {
        // A pass that fails, panics or is abandoned leaves the held cursor
        // forgotten, and the next one reads it from the store: an
        // acknowledge that failed may have been applied all the same.
        let held = HeldCursor {
            cell: &self.held_cursor,
            keep: false,
        };
        let outcome = self.pass(executor, id, aggregators, polled).await;
        held.keep(outcome.is_ok());
        outcome
    }

    async fn pass(
        &self,
        executor: &E,
        id: &Ulid,
        aggregators: &Arc<[EventFilter]>,
        polled: bool,
    ) -> anyhow::Result<ProcessOutcome> {
        // Drains all currently-available events back-to-back and returns as soon
        // as it catches up. The caller (`start`'s loop) owns all waiting — poll
        // interval, write signal, and shutdown — so there is no pacing here: this
        // keeps both fresh-event latency and backlog drain at full speed.
        tracing::Span::current().record("subscription", self.resolved_key());

        let ack_every = usize::from(self.ack_every.unwrap_or(self.chunk_size).max(1));
        // Only the first chunk of a polled pass asks the store: the ones
        // after it each follow an acknowledge the store accepted.
        let mut reread = polled;

        loop {
            // Checked here as well as after each handler: a handler that calls
            // `stop()` and *then* returns an error makes the retry re-invoke
            // `process`, and without this the already-stopped subscription
            // would re-read and redeliver before the per-event check fires.
            if self.stop_flag.load(Ordering::Relaxed) {
                return Ok(ProcessOutcome::StoppedByHandler);
            }

            let cursor = match self
                .next_cursor(executor, id, std::mem::take(&mut reread))
                .await?
            {
                CursorRead::At(cursor) => cursor,
                CursorRead::LostOwnership => return Ok(ProcessOutcome::LostOwnership),
            };

            // Stability watermark (microseconds since epoch): on a backend where
            // independent writers can commit out of cursor order, the
            // subscription must not advance past it, or a late lower-cursor event
            // would be skipped. `None` (single-writer backends) means no gating.
            // Fetched *before* the read so the read is bounded by it and a gated
            // pass fetches nothing instead of a chunk it would discard.
            let stable = executor.stable_timestamp().await?;

            let res = executor
                .read(
                    Some(aggregators.clone()),
                    Some(self.effective_routing_key()),
                    self.tenant.clone(),
                    Args::forward(self.chunk_size, cursor.clone()),
                    stable,
                )
                .await?;

            // A partial chunk means everything below the watermark has been
            // read; a full chunk likely has more pending, so loop and read the
            // next one immediately.
            let full_chunk = res.edges.len() >= self.chunk_size as usize;

            if res.edges.is_empty() {
                return self
                    .drained_or_gated(executor, aggregators, cursor, stable)
                    .await;
            }

            let context = Context {
                context: self.context.clone(),
                executor,
                stop: &self.stop_flag,
            };

            // Cursor + timestamp of the last processed-but-unacknowledged
            // event; flushed every `ack_every` events and on every exit path,
            // so cursor persistence costs one round trip per batch instead of
            // one per event.
            let mut pending_ack: Option<(Value, u64)> = None;
            let mut since_ack = 0usize;
            let mut last_seen = cursor;

            for event in res.edges {
                // Defensive backstop: the read was already bounded by the
                // watermark, so this only fires for a backend that ignores
                // `read`'s `to_micros` bound. Edges arrive in ascending cursor
                // order, so everything from here on is gated too.
                if let Some(w) = stable {
                    let event_micros = event.node.timestamp_micros();
                    if event_micros >= w {
                        if !self
                            .flush_ack(executor, id, aggregators, &mut pending_ack, &mut since_ack)
                            .await?
                        {
                            return Ok(ProcessOutcome::LostOwnership);
                        }
                        let wait = Duration::from_micros(event_micros - w)
                            .clamp(GATED_RETRY_MIN, GATED_RETRY_MAX);
                        return Ok(ProcessOutcome::Gated { wait });
                    }
                }

                if self.shutdown_rx.as_ref().is_some_and(shutdown_requested) {
                    tracing::info!(
                        key = self.resolved_key(),
                        "Subscription received shutdown signal, stopping gracefully"
                    );

                    self.flush_ack(executor, id, aggregators, &mut pending_ack, &mut since_ack)
                        .await?;
                    return Ok(ProcessOutcome::ShutdownRequested);
                }

                // One DEBUG span per event, entered for the handler call and the
                // lines about it, rather than `record`ing the event onto the
                // pass-long `process` span: `tracing_subscriber::fmt` appends
                // every `record` to a span's formatted fields, so recording
                // there made each log line carry every event the pass (or a
                // `start` worker, for its whole life) had handled so far. The
                // lines are emitted in its scope, not with it as `parent:`, so
                // that under an `info` filter, where this span is disabled,
                // they still nest under `process` and keep `subscription`. The
                // ERROR lines repeat the three fields themselves, so a failure
                // names its event at any filter level.
                let span = tracing::debug_span!(
                    "event",
                    aggregate_type = event.node.aggregate_type.as_str(),
                    aggregate_id = event.node.aggregate_id.as_str(),
                    event = event.node.name.as_str(),
                );

                // A specific handler takes precedence over an upcast to a newer
                // event's handler (so consumers migrate one at a time), which
                // takes precedence over a `subscription_all` catch-all for the
                // same aggregate type; the catch-all key is only built on a miss.
                let (key, alias, handler) = self.route(&event.node);
                let handler = match handler {
                    Some(handler) => Some(handler),
                    None if !self.safety_disabled && !self.continue_on_error => {
                        self.flush_ack(executor, id, aggregators, &mut pending_ack, &mut since_ack)
                            .await?;
                        anyhow::bail!("no handler s={} k={key}", self.resolved_key())
                    }
                    None if !self.safety_disabled => {
                        // Strict mode with continue_on_error: skip the poison
                        // event (acknowledged below) instead of re-reading and
                        // re-failing the same batch forever.
                        span.in_scope(|| {
                            tracing::error!(
                                key = key,
                                aggregate_type = event.node.aggregate_type,
                                aggregate_id = event.node.aggregate_id,
                                event = event.node.name,
                                "no handler, skipping event"
                            )
                        });
                        None
                    }
                    None => None,
                };

                if let Some(handler) = handler {
                    let mut result = self
                        .deliver(handler, alias, &context, &event.node)
                        .instrument(span.clone())
                        .await;
                    let mut attempts = 1u32;

                    // Dead-letter mode retries the event where it stands, so
                    // each event has the whole of `retry` to itself: retrying
                    // the pass instead would have a second failing event
                    // inherit what the first left of the budget.
                    if self.dead_letter {
                        let mut delays = self.retry_delays();
                        while let Err(err) = &result {
                            if self.classify(err, &event.node) != Failure::Unclassified {
                                break;
                            }
                            let Some(delay) = delays.next() else {
                                break;
                            };
                            span.in_scope(|| {
                                tracing::error!(
                                    error = %err,
                                    key = self.resolved_key(),
                                    event_id = %event.node.id,
                                    aggregate_type = event.node.aggregate_type,
                                    aggregate_id = event.node.aggregate_id,
                                    event = event.node.name,
                                    attempt = attempts,
                                    duration = ?delay,
                                    "failed, retrying the event"
                                )
                            });
                            // What came before is acknowledged first: the
                            // back-off can span minutes, and a worker stopped
                            // or replaced during it resumes at this event.
                            if !self
                                .flush_ack(
                                    executor,
                                    id,
                                    aggregators,
                                    &mut pending_ack,
                                    &mut since_ack,
                                )
                                .await?
                            {
                                return Ok(ProcessOutcome::LostOwnership);
                            }
                            if self.backoff(delay).await {
                                tracing::info!(
                                    key = self.resolved_key(),
                                    "Subscription received shutdown signal, stopping gracefully"
                                );
                                return Ok(ProcessOutcome::ShutdownRequested);
                            }
                            // The handler stopped the subscription and then
                            // failed: the event is not acknowledged, and
                            // nothing more is delivered.
                            if self.stop_flag.load(Ordering::Relaxed) {
                                return Ok(ProcessOutcome::StoppedByHandler);
                            }
                            // Another worker may have claimed the key during
                            // the back-off, and will meet the event itself.
                            if let CursorRead::LostOwnership =
                                self.current_cursor(executor, id).await?
                            {
                                return Ok(ProcessOutcome::LostOwnership);
                            }
                            result = self
                                .deliver(handler, alias, &context, &event.node)
                                .instrument(span.clone())
                                .await;
                            attempts += 1;
                        }
                    }

                    if let Err(err) = result {
                        match self.classify(&err, &event.node) {
                            Failure::Poison => {
                                // Poison, not a failure: the handler did not
                                // run, and a retry would not decode the bytes
                                // either. Acknowledged below like a handled
                                // event.
                                span.in_scope(|| {
                                    tracing::error!(
                                        error = %err,
                                        key = self.resolved_key(),
                                        event_id = %event.node.id,
                                        aggregate_type = event.node.aggregate_type,
                                        aggregate_id = event.node.aggregate_id,
                                        event = event.node.name,
                                        tenant = event.node.tenant,
                                        "undecodable payload, skipping event"
                                    )
                                });
                                // Listed with the events given up on, so an
                                // operator has one place to look.
                                if self.dead_letter {
                                    if let Err(store) =
                                        self.save_dead_letter(executor, &event.node, &err, 0).await
                                    {
                                        self.flush_ack(
                                            executor,
                                            id,
                                            aggregators,
                                            &mut pending_ack,
                                            &mut since_ack,
                                        )
                                        .await?;
                                        return Err(store);
                                    }
                                }
                            }
                            Failure::Event | Failure::Unclassified if self.dead_letter => {
                                // Given up on: recorded, then acknowledged
                                // below like a handled event. The row is
                                // written first, so a crash in between
                                // redelivers the event instead of losing it.
                                if let Err(store) = self
                                    .save_dead_letter(executor, &event.node, &err, attempts)
                                    .await
                                {
                                    self.flush_ack(
                                        executor,
                                        id,
                                        aggregators,
                                        &mut pending_ack,
                                        &mut since_ack,
                                    )
                                    .await?;
                                    return Err(store);
                                }
                                span.in_scope(|| {
                                    tracing::error!(
                                        error = %err,
                                        key = self.resolved_key(),
                                        event_id = %event.node.id,
                                        aggregate_type = event.node.aggregate_type,
                                        aggregate_id = event.node.aggregate_id,
                                        event = event.node.name,
                                        tenant = event.node.tenant,
                                        attempts,
                                        "failed, dead-lettering event"
                                    )
                                });
                            }
                            // A store fault is never the event's: it fails the
                            // pass whatever `continue_on_error` says.
                            failure if failure == Failure::Store || !self.continue_on_error => {
                                span.in_scope(|| {
                                    tracing::error!(
                                        error = %err,
                                        key = self.resolved_key(),
                                        aggregate_type = event.node.aggregate_type,
                                        aggregate_id = event.node.aggregate_id,
                                        event = event.node.name,
                                        "failed"
                                    )
                                });
                                // Persist the successfully processed prefix
                                // before surfacing the error, so a retry
                                // resumes at the failing event instead of
                                // re-running the chunk.
                                self.flush_ack(
                                    executor,
                                    id,
                                    aggregators,
                                    &mut pending_ack,
                                    &mut since_ack,
                                )
                                .await?;
                                return Err(err);
                            }
                            _ => {
                                // continue_on_error: log and acknowledge so
                                // the subscription makes progress past the
                                // failing event rather than retrying it
                                // forever.
                                span.in_scope(|| {
                                    tracing::error!(
                                        error = %err,
                                        aggregate_type = event.node.aggregate_type,
                                        aggregate_id = event.node.aggregate_id,
                                        event = event.node.name,
                                        "failed, skipping event"
                                    )
                                });
                            }
                        }
                    } else {
                        span.in_scope(|| tracing::debug!("completed"));
                    }
                }

                last_seen = Some(event.cursor.clone());
                pending_ack = Some((event.cursor, event.node.timestamp));
                since_ack += 1;
                if since_ack >= ack_every
                    && !self
                        .flush_ack(executor, id, aggregators, &mut pending_ack, &mut since_ack)
                        .await?
                {
                    // Another worker took over mid-chunk; stop so we do not
                    // process events the new owner will also handle.
                    return Ok(ProcessOutcome::LostOwnership);
                }

                // A handler asked to stop — its SSE client disconnected, its
                // channel closed. Checked *after* the handler rather than
                // before the next event, so a handler that stops on the last
                // event of a chunk stops the worker now: the `for` would
                // otherwise exit normally, report `Drained`, and leave the
                // worker waiting for an event that may never come.
                if self.stop_flag.load(Ordering::Relaxed) {
                    if !self
                        .flush_ack(executor, id, aggregators, &mut pending_ack, &mut since_ack)
                        .await?
                    {
                        return Ok(ProcessOutcome::LostOwnership);
                    }
                    return Ok(ProcessOutcome::StoppedByHandler);
                }
            }

            if !self
                .flush_ack(executor, id, aggregators, &mut pending_ack, &mut since_ack)
                .await?
            {
                return Ok(ProcessOutcome::LostOwnership);
            }

            if !full_chunk {
                return self
                    .drained_or_gated(executor, aggregators, last_seen, stable)
                    .await;
            }
        }
    }

    /// The handler of `event`, with the upcast that leads to it when the
    /// event is an older one, and the handler-map key of the event itself.
    ///
    /// A specific handler takes precedence over an upcast to a newer event's
    /// handler (so consumers migrate one at a time), which takes precedence
    /// over a `subscription_all` catch-all for the same aggregate type; the
    /// catch-all key is only built on a miss.
    fn route(&self, event: &crate::Event) -> (String, Option<&Alias>, Option<&dyn Handler<E>>) {
        let key = format!("{}_{}", event.aggregate_type, event.name);
        let alias = match self.handlers.contains_key(&key) {
            true => None,
            false => self.aliases.get(&key),
        };
        let handler = self
            .handlers
            .get(alias.map_or(&key, |alias| &alias.target_key))
            .or_else(|| self.handlers.get(&format!("{}_all", event.aggregate_type)))
            .map(|handler| handler.as_ref());
        (key, alias, handler)
    }

    /// Runs `handler` on `event`, upcast first when it came through `alias`.
    /// A failed upcast is handled like a failed handler.
    async fn deliver(
        &self,
        handler: &dyn Handler<E>,
        alias: Option<&Alias>,
        context: &Context<'_, E>,
        event: &crate::Event,
    ) -> anyhow::Result<()> {
        match alias.map(|alias| alias.apply(event)) {
            Some(Ok(upcast)) => handler.handle(context, &upcast).await,
            Some(Err(err)) => Err(err),
            None => handler.handle(context, event).await,
        }
    }

    /// Whose failure `err`, returned for `event`, is.
    fn classify(&self, err: &anyhow::Error, event: &crate::Event) -> Failure {
        if self.undecodable == Undecodable::Skip && is_undecodable(err, event) {
            return Failure::Poison;
        }
        if !self.dead_letter {
            return Failure::Unclassified;
        }
        match self.fault.as_ref().and_then(|fault| fault(err)) {
            Some(Fault::Store) => Failure::Store,
            Some(Fault::Event) => Failure::Event,
            None => Failure::Unclassified,
        }
    }

    /// The delays between the attempts on one event in dead-letter mode: the
    /// back-off of a retried pass, [`retry`](Self::retry) of them.
    fn retry_delays(&self) -> impl Iterator<Item = Duration> {
        ExponentialBuilder::default()
            .with_jitter()
            .with_max_times(self.retry.map_or(0, usize::from))
            .build()
    }

    /// Waits out `delay` between two attempts on an event. `true` when a
    /// shutdown was requested meanwhile — a dropped handle included, as in
    /// the per-event check.
    async fn backoff(&self, delay: Duration) -> bool {
        match self.shutdown_rx.clone() {
            Some(mut rx) => tokio::select! {
                _ = tokio::time::sleep(delay) => false,
                _ = rx.wait_for(|stop| *stop) => true,
            },
            None => {
                tokio::time::sleep(delay).await;
                false
            }
        }
    }

    /// Records `event` as given up on after `attempts` runs of its handler.
    async fn save_dead_letter(
        &self,
        executor: &E,
        event: &crate::Event,
        err: &anyhow::Error,
        attempts: u32,
    ) -> anyhow::Result<()> {
        // `{:#}` keeps the whole `anyhow` context chain on one line.
        let mut error = format!("{err:#}");
        if error.len() > MAX_DEAD_LETTER_ERROR_LEN {
            let mut end = MAX_DEAD_LETTER_ERROR_LEN;
            while !error.is_char_boundary(end) {
                end -= 1;
            }
            error.truncate(end);
        }
        let timestamp = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map_or(0, |d| d.as_secs());

        executor
            .save_dead_letter(DeadLetter {
                subscription: self.resolved_key().to_owned(),
                event_id: event.id,
                aggregate_type: event.aggregate_type.clone(),
                aggregate_id: event.aggregate_id.clone(),
                name: event.name.clone(),
                tenant: event.tenant.clone(),
                routing_key: event.routing_key.clone(),
                version: event.version,
                error,
                attempts,
                timestamp,
            })
            .await
            .map_err(|err| {
                err.context(format!(
                    "failed to record the dead letter of event {}",
                    event.id
                ))
            })
    }

    /// Fails a dead-lettering subscription that could not record a dead
    /// letter, before it processes anything: on its first poisoned event it
    /// would otherwise stop like a subscription without the mode.
    async fn check_dead_letters(&self, executor: &E) -> anyhow::Result<()> {
        if !self.dead_letter {
            return Ok(());
        }
        anyhow::ensure!(
            !self.cursor_store.is_ephemeral(),
            "subscription {} is ephemeral and writes nothing to the store: it cannot dead-letter",
            self.resolved_key()
        );
        executor
            .dead_letter_count(self.resolved_key().to_owned())
            .await
            .map_err(|err| {
                err.context(format!(
                    "subscription {} cannot dead-letter on this executor",
                    self.resolved_key()
                ))
            })?;
        Ok(())
    }

    /// Where the next chunk starts: the cursor this worker holds, or the
    /// store's when it holds none, when `reread` asks or when every chunk
    /// is to ask ([`reread_cursor`](Self::reread_cursor)) — and with the
    /// store's, whether this worker still owns the subscription.
    async fn next_cursor(
        &self,
        executor: &E,
        id: &Ulid,
        reread: bool,
    ) -> anyhow::Result<CursorRead> {
        if !reread && !self.reread_cursor {
            let held = self.held_cursor.lock().expect("held cursor poisoned");
            if let Some(cursor) = held.clone() {
                return Ok(CursorRead::At(cursor));
            }
        }
        let read = self.current_cursor(executor, id).await?;
        // An ephemeral subscription's cursor is in its cell already.
        if !self.cursor_store.is_ephemeral() {
            *self.held_cursor.lock().expect("held cursor poisoned") = match &read {
                CursorRead::At(cursor) => Some(cursor.clone()),
                CursorRead::LostOwnership => None,
            };
        }
        Ok(read)
    }

    /// The cursor in the store, and whether this worker still owns the
    /// subscription.
    ///
    /// The one place the two cursor stores are told apart on the read side;
    /// `next_cursor` and `seed_latest_cursor` both go through it.
    async fn current_cursor(&self, executor: &E, id: &Ulid) -> anyhow::Result<CursorRead> {
        match &self.cursor_store {
            // Bound out of the guard in one statement: holding it across the
            // caller's `await` would make this future non-`Send`.
            CursorStore::Local(cell) => Ok(CursorRead::At(
                cell.lock().expect("local cursor poisoned").clone(),
            )),
            CursorStore::Persisted => {
                let status = executor
                    .subscriber_status(self.resolved_key().to_owned(), *id)
                    .await?;
                Ok(match status.running {
                    true => CursorRead::At(status.cursor),
                    false => CursorRead::LostOwnership,
                })
            }
        }
    }

    /// Flushes the pending cursor: a fenced acknowledge for a persisted
    /// subscription, a store into the local cell for an ephemeral one. Returns
    /// `false` when ownership was lost (the fenced update did not apply);
    /// `true` when nothing was pending or the cursor was recorded.
    async fn flush_ack(
        &self,
        executor: &E,
        id: &Ulid,
        aggregators: &Arc<[EventFilter]>,
        pending: &mut Option<(Value, u64)>,
        since_ack: &mut usize,
    ) -> anyhow::Result<bool> {
        let Some((cursor, event_ts)) = pending.take() else {
            return Ok(true);
        };
        *since_ack = 0;

        // The ephemeral path returns before any store access — including
        // `cached_latest_timestamp`, whose only consumer is the `lag` argument
        // below. An ephemeral subscription therefore never writes to the store
        // and never pays the MAX() scan.
        //
        // It must still go through this function rather than a parallel path:
        // `process` flushes the successfully-processed prefix before
        // propagating a handler error, and that is what makes a retry resume at
        // the failing event instead of replaying the chunk. An in-memory cursor
        // that skipped this would silently reintroduce replay-on-retry.
        let at = cursor_micros(&cursor);
        if let CursorStore::Local(cell) = &self.cursor_store {
            *cell.lock().expect("local cursor poisoned") = Some(cursor);
            self.advance(at, at.unwrap_or(0));
            return Ok(true);
        }

        let latest = self.cached_latest_timestamp(executor, aggregators).await?;
        let acknowledged = executor
            .acknowledge(
                self.resolved_key().to_owned(),
                *id,
                cursor.clone(),
                latest.saturating_sub(event_ts),
            )
            .await?;
        // The store took it under this worker's fence: the next chunk reads
        // on from it without asking.
        *self.held_cursor.lock().expect("held cursor poisoned") =
            acknowledged.then_some(Some(cursor));
        if acknowledged {
            self.advance(at, at.unwrap_or(0));
        }
        Ok(acknowledged)
    }

    /// Tells how far the worker got (see [`Progress`]): the cursor is at an
    /// event stamped `acknowledged`, and nothing followed is left before
    /// `handled_before`. Neither figure goes back.
    fn advance(&self, acknowledged: Option<u64>, handled_before: u64) {
        self.progress.send_if_modified(|progress| {
            let next = Progress {
                acknowledged: progress.acknowledged.max(acknowledged),
                handled_before: progress.handled_before.max(handled_before),
            };
            std::mem::replace(progress, next) != next
        });
    }

    /// The latest matching event timestamp (whole seconds), refreshed at most
    /// once per [`LATEST_TS_TTL`]. Feeds the lag metric only, so a slightly
    /// stale sample is fine and saves a MAX() scan per acknowledge.
    async fn cached_latest_timestamp(
        &self,
        executor: &E,
        aggregators: &Arc<[EventFilter]>,
    ) -> anyhow::Result<u64> {
        {
            let guard = self.latest_ts_cache.lock().expect("latest_ts poisoned");
            if let Some((at, v)) = *guard {
                if at.elapsed() < LATEST_TS_TTL {
                    return Ok(v);
                }
            }
        }

        let v = executor
            .latest_timestamp(
                Some(aggregators.clone()),
                Some(self.effective_routing_key()),
                self.tenant.clone(),
            )
            .await?;
        *self.latest_ts_cache.lock().expect("latest_ts poisoned") = Some((Instant::now(), v));
        Ok(v)
    }

    /// A bounded read returned less than a full chunk: distinguish "nothing
    /// further exists" from "the next event sits at/above the watermark" with
    /// a single-row unbounded probe, and derive how long until that event
    /// becomes stable (the watermark advances in real time).
    async fn drained_or_gated(
        &self,
        executor: &E,
        aggregators: &Arc<[EventFilter]>,
        after: Option<Value>,
        stable: Option<u64>,
    ) -> anyhow::Result<ProcessOutcome> {
        // Everything read was acknowledged by now, so `after` is the cursor.
        let at = after.as_ref().and_then(cursor_micros);
        let Some(stable) = stable else {
            // No watermark means the read was unbounded: a non-full chunk is a
            // genuine drain. Such a store stamps each write apart, in commit
            // order, so no event to come is stamped as the cursor's or
            // before.
            if let Some(at) = at {
                self.advance(Some(at), at.saturating_add(1));
            }
            return Ok(ProcessOutcome::Drained);
        };
        // The read was bounded by the watermark and left nothing below it.
        self.advance(at, stable);

        let probe = executor
            .read(
                Some(aggregators.clone()),
                Some(self.effective_routing_key()),
                self.tenant.clone(),
                Args::forward(1, after),
                None,
            )
            .await?;
        let Some(edge) = probe.edges.first() else {
            return Ok(ProcessOutcome::Drained);
        };

        let wait = Duration::from_micros(edge.node.timestamp_micros().saturating_sub(stable))
            .clamp(GATED_RETRY_MIN, GATED_RETRY_MAX);
        Ok(ProcessOutcome::Gated { wait })
    }

    /// Seeds the cursor at the stream's head when
    /// [`start_from_latest`](Self::start_from_latest) is set and there is no
    /// cursor yet. A no-op otherwise.
    ///
    /// For a persisted subscription this must be called *after*
    /// `upsert_subscriber`: the fence claimed there is what makes
    /// check-then-seed safe. A worker that loses the fence in between fails the
    /// fenced acknowledge, seeds nothing, and stops on its first `process` pass
    /// with [`StopReason::LostOwnership`] — so it can never replay the history
    /// it was told to skip. An ephemeral subscription has no fence and nothing
    /// to race with: the cell it writes is private to this worker.
    async fn seed_latest_cursor(
        &self,
        executor: &E,
        id: &Ulid,
        aggregators: &Arc<[EventFilter]>,
    ) -> anyhow::Result<()> {
        if !self.start_from_latest {
            return Ok(());
        }

        // A cursor already here means "resume", which this never overrides, and
        // a lost fence means there is nothing to seed for. The resume arm is
        // not dead for an ephemeral subscription either: it is what makes a
        // second `run_once` on the same builder continue rather than re-seed.
        match self.current_cursor(executor, id).await? {
            CursorRead::At(None) => {}
            CursorRead::At(Some(_)) | CursorRead::LostOwnership => return Ok(()),
        }

        // Bounded by the watermark, which is the non-obvious part. `process`
        // reads with the same bound, so the seeded position is one the normal
        // read path could itself have reached — it inherits the watermark's
        // no-skip guarantee instead of adding an assumption. An unbounded head
        // would sit where `process` is forbidden to go: a writer that stamps an
        // earlier timestamp but commits later would have its event, committed
        // *after* the subscription started, skipped forever.
        let stable = executor.stable_timestamp().await?;

        // Scoped to *this* subscription's stream by the same filters and
        // routing key the worker reads with, so `.strict()`,
        // `.aggregate::<A>(id)` and `.routing_key(..)` all apply. A global head
        // could sit above a matching event.
        let head = executor
            .read(
                Some(aggregators.clone()),
                Some(self.effective_routing_key()),
                self.tenant.clone(),
                Args::backward(1, None),
                stable,
            )
            .await?;

        // No matching event means no seed: cursor zero already skips nothing.
        let Some(edge) = head.edges.first() else {
            return Ok(());
        };

        // Through `flush_ack`, so the persisted path computes `lag` like every
        // other acknowledge and the ephemeral path fills its cell.
        let mut pending = Some((edge.cursor.clone(), edge.node.timestamp));
        let mut since_ack = 0usize;
        if self
            .flush_ack(executor, id, aggregators, &mut pending, &mut since_ack)
            .await?
        {
            tracing::info!(
                key = self.resolved_key(),
                "Subscription seeded at the stream head, skipping history"
            );
        } else {
            tracing::debug!(
                key = self.resolved_key(),
                "Lost ownership before the head cursor could be stored"
            );
        }

        Ok(())
    }

    /// Disables retry-on-failure for this subscription.
    ///
    /// By default failed batches are retried with exponential backoff (see
    /// [`retry`](Self::retry)). Combine this with [`start`](Self::start) or
    /// [`run_once`](Self::run_once) to process without retries.
    pub fn no_retry(mut self) -> Self {
        self.retry = None;

        self
    }

    /// Keeps the worker of [`start`](Self::start) going after a failure
    /// that would stop it for good.
    ///
    /// A pass that still fails after its [`retry`](Self::retry) ends an
    /// unsupervised worker with [`StopReason::Failed`], and what it feeds
    /// goes stale until something starts it again. Supervised, the worker
    /// waits and goes on from its cursor — at the event that failed, a
    /// cursor being acknowledged only past the handlers that ran:
    ///
    /// - the wait is one second at first and doubles up to five minutes
    ///   while the worker fails again soon after
    ///   ([`restart_backoff`](Self::restart_backoff) sets both);
    /// - [`Subscription::state`] says how it stands meanwhile:
    ///   [`State::Restarting`] with the error, since when and how many
    ///   restarts so far, back to [`State::Running`] once a pass went
    ///   through;
    /// - failures that follow one another are one run of trouble — an event
    ///   still poison after ten restarts is one `since` and `attempts: 10`,
    ///   not ten incidents. The run, and the delay it grew, are forgotten
    ///   once the worker went on for the longest delay without failing;
    /// - a panic in a handler is such a failure too, instead of the end of
    ///   the worker ([`StopReason::Panicked`]), under
    ///   [`continue_on_error`](Self::continue_on_error) as well. The pass
    ///   is lost with it, so the events it handled since its last
    ///   acknowledge ([`ack_every`](Self::ack_every)) are delivered again;
    /// - a store that cannot be reached when the worker starts is such a
    ///   failure as well, where it is an error of an unsupervised
    ///   [`start`](Self::start): the worker starts, claims the subscription
    ///   once the store answers and handles its first event then. This is
    ///   what a subscription started on a remote client built before its
    ///   server answered needs. [`Subscription::lag`] fails until then;
    /// - [`Subscription::shutdown`] cuts the wait short, and waits for the
    ///   event in hand as it does on any worker.
    ///
    /// The worker still stops when it is told to, when a handler asks
    /// ([`Context::stop`]) and when another worker takes its key over
    /// ([`StopReason::LostOwnership`]): none of these is a failure.
    ///
    /// This is for the failures that are not one event's — the store away, a
    /// handler that cannot work for a while. An event that is the trouble
    /// itself is better taken out of the way where
    /// [`dead_letter`](Self::dead_letter) is set, or it holds every event
    /// behind it for as long as it fails. [`run_once`](Self::run_once) is
    /// not supervised: it returns its error.
    ///
    /// ```rust,no_run
    /// # use evento::subscription::{State, SubscriptionBuilder};
    /// # async fn run<E: evento::Executor + Clone>(executor: &E) -> anyhow::Result<()> {
    /// let subscription = SubscriptionBuilder::new("mails")
    ///     .supervised()
    ///     .start(executor)
    ///     .await?;
    ///
    /// // On a status page, or a health check:
    /// match subscription.state() {
    ///     State::Running => {}
    ///     State::Restarting { error, since, attempts } => {
    ///         tracing::warn!(%error, since, attempts, "mails are held up");
    ///     }
    ///     State::Stopped(reason) => tracing::error!(%reason, "mails stopped"),
    ///     _ => {}
    /// }
    /// # Ok(())
    /// # }
    /// ```
    pub fn supervised(mut self) -> Self {
        self.restart.get_or_insert(DEFAULT_RESTART_BACKOFF);

        self
    }

    /// [`supervised`](Self::supervised), with the delay before the first
    /// restart of a run of trouble and the most it doubles up to. Defaults
    /// are one second and five minutes. `max` is also how long the worker
    /// has to go on without failing for the run to be forgotten.
    pub fn restart_backoff(mut self, min: Duration, max: Duration) -> Self {
        self.restart = Some((min, max.max(min)));

        self
    }

    /// Sets how long [`Subscription::shutdown`] waits for the pass in flight
    /// before abandoning it. Default is 30 seconds.
    ///
    /// A shutdown that lands mid-pass lets the pass run on, so the handlers
    /// that already ran in it get their cursor acknowledged: the pass stops
    /// at the next event boundary. This bounds that wait for the case where
    /// the pass cannot reach a boundary — a store call that never returns
    /// (a peer that vanished without closing the connection), or a handler
    /// that hangs. Once the grace elapses the pass is dropped: the events it
    /// handled since its last acknowledge are redelivered on the next start,
    /// which at-least-once delivery already allows for.
    ///
    /// [`no_shutdown_grace`](Self::no_shutdown_grace) waits for as long as
    /// the pass takes.
    pub fn shutdown_grace(mut self, v: Duration) -> Self {
        self.shutdown_grace = Some(v);

        self
    }

    /// Makes [`Subscription::shutdown`] wait for the pass in flight for as
    /// long as it takes, with no bound.
    ///
    /// Only sound when every store call and every handler is bounded on its
    /// own; otherwise a shutdown can hang the process. See
    /// [`shutdown_grace`](Self::shutdown_grace).
    pub fn no_shutdown_grace(mut self) -> Self {
        self.shutdown_grace = None;

        self
    }

    /// Starts a continuous background subscription.
    ///
    /// Returns a [`Subscription`] handle that can be used for graceful shutdown.
    /// The subscription runs in a spawned tokio task and polls for new events.
    ///
    /// The worker can also stop on its own — a handler error without
    /// [`continue_on_error`](Self::continue_on_error), or another worker taking
    /// over the key — and the returned handle is the only way to find out:
    /// see [`Subscription::stopped`] and [`StopReason`].
    ///
    /// Before it returns the subscription is claimed in the store and its
    /// cursor seeded, and a store that cannot be reached fails it — unless
    /// the worker is [`supervised`](Self::supervised), which starts all the
    /// same and claims once the store answers.
    #[tracing::instrument(skip_all, fields(subscription = Empty))]
    pub async fn start(mut self, executor: &E) -> anyhow::Result<Subscription>
    where
        E: Clone,
    {
        let executor = executor.clone();
        let id = Ulid::generate();
        let subscription_id = id;
        let (shutdown_tx, shutdown_rx) = tokio::sync::watch::channel(false);
        self.shutdown_rx = Some(shutdown_rx.clone());
        let mut shutdown_rx = shutdown_rx;
        // Records why the worker stopped. The sender is owned by the spawned
        // task below and dropped with it, so a closed channel that never
        // received a value means the task died without recording one —
        // a panic, an abort, or a runtime shutdown.
        let (stop_tx, stop_rx) = tokio::sync::watch::channel(None::<StopReason>);
        // How a supervised worker stands while it runs: `Running`, or
        // `Restarting` from a pass that failed until one goes through.
        let (state_tx, state_rx) = tokio::sync::watch::channel(State::Running);
        let progress_rx = self.progress.subscribe();
        // The write generation the worker's last pass began at, while that
        // pass found nothing left in the store and no other began: `None`
        // otherwise.
        let (rest_tx, rest_rx) = tokio::sync::watch::channel(None::<u64>);

        // No store has a say in this one: it fails a supervised start too.
        anyhow::ensure!(
            !(self.dead_letter && self.cursor_store.is_ephemeral()),
            "subscription {} is ephemeral and writes nothing to the store: it cannot dead-letter",
            self.key
        );

        // Claimed before the spawn, so that the worker of a `start` that
        // returned holds the subscription and has seeded its cursor. Where
        // the store cannot be reached a supervised worker starts all the
        // same: the failure is its first, and it claims once the store
        // answers, before its first pass.
        let mut unclaimed = None;
        let mut claimed = match self.claim(&executor, &id).await {
            Ok(read_aggregators) => Some(read_aggregators),
            Err(err) if self.restart.is_none() => return Err(err),
            Err(err) => {
                unclaimed = Some(err);
                None
            }
        };
        tracing::Span::current().record("subscription", self.resolved_key());

        // What follows a claim: the write signal the worker wakes on, the
        // question `Subscription::lag` asks and what
        // `Subscription::handled_through` tells a worker at rest by, all by
        // the routing key the claim resolved.
        let follow = |builder: &Self, executor: &E, read_aggregators: &Arc<[EventFilter]>| {
            // Watched with the filter the passes read with: a write that
            // holds no event of this subscription does not wake it.
            let write_watch = executor.write_watch_for(&crate::WriteInterest {
                filters: Some(read_aggregators.clone()),
                routing_key: Some(builder.effective_routing_key()),
                tenant: builder.tenant.clone(),
            });
            let at_rest = write_watch
                .clone()
                .filter(|_| executor.hears_every_write())
                .map(|writes| {
                    let executor = executor.clone();
                    AtRest {
                        writes,
                        heard: Box::new(move || {
                            let executor = executor.clone();
                            Box::pin(async move { executor.heard_timestamp().await })
                        }),
                    }
                });
            (
                write_watch,
                builder.lag_probe(executor, read_aggregators),
                at_rest,
            )
        };
        let lag_probe = Arc::new(std::sync::OnceLock::new());
        let at_rest = Arc::new(std::sync::OnceLock::new());
        let mut write_watch = None;
        if let Some(read_aggregators) = &claimed {
            let (watch, probe, rest) = follow(&self, &executor, read_aggregators);
            write_watch = watch;
            let _ = lag_probe.set(probe);
            if let Some(rest) = rest {
                let _ = at_rest.set(rest);
            }
        }
        let worker_at_rest = at_rest.clone();
        let lag = LagProbe(Arc::new({
            let lag_probe = lag_probe.clone();
            move || match lag_probe.get() {
                Some(LagProbe(probe)) => probe(),
                None => Box::pin(async {
                    anyhow::bail!("the subscription has not reached its store yet")
                }),
            }
        }));

        let task_handle = tokio::spawn(async move {
            let start = self
                .delay
                .map(|d| Instant::now() + d)
                .unwrap_or_else(Instant::now);

            // First tick fires at `start` (immediately when no delay is set), so
            // an existing backlog is processed right away. Thereafter this paces
            // the fallback re-poll; the write signal (when available) wakes the
            // loop sooner.
            let poll_interval = self.poll_interval.unwrap_or_else(|| {
                if executor.hears_every_write() {
                    HEARD_POLL_INTERVAL
                } else {
                    DEFAULT_POLL_INTERVAL
                }
            });
            let mut interval = interval_at(start, poll_interval);
            // Told not to poll a store that hears every write, the worker
            // waits on the interval for the pass of its start only, and for
            // the next try after a failed pass that nothing else follows.
            let mut tick_owed = true;
            let mut gated: Option<Duration> = None;
            // When the last pass ended, for `coalesce`.
            let mut last_pass: Option<Instant> = None;
            // The run of trouble of a supervised worker: failures that
            // follow one another before a restart held up.
            let mut trouble = Trouble::default();

            // Every exit from this loop names a `StopReason`, so the worker can
            // never die without saying why: adding a new terminal path is a
            // compile error until it does.
            let reason = loop {
                // The rest of the `coalesce` window is waited out first: the
                // writes landing in it stay pending on the signal and are
                // handled by the one pass that follows.
                if let Some(ended) = last_pass.filter(|_| !self.coalesce.is_zero()) {
                    tokio::select! {
                        _ = tokio::time::sleep_until(ended + self.coalesce) => {}
                        _ = shutdown_rx.changed() => break StopReason::Shutdown,
                    }
                }

                // Wake on whichever comes first: an in-process write (when the
                // executor exposes a signal), the fallback poll tick, or a
                // shutdown signal. Selecting on shutdown here keeps shutdown
                // immediate even with a long poll interval. `changed()` only
                // resolves for write generations newer than the last seen, so it
                // never busy-loops. A closed shutdown channel (handle dropped
                // without calling `shutdown`) also stops the worker.
                //
                // Watermark-gated events become processable as the watermark
                // advances on its own — no write signal will fire for them — so
                // after a `Gated` pass, re-check on a short cadence instead of
                // waiting out the full poll interval.
                //
                // A worker that waited to go on after a failure waited
                // enough: its pass starts at once.
                //
                // Neither does a worker whose claim failed in `start`: that
                // failure is counted first.
                let mut polled = false;
                if std::mem::take(&mut trouble.resuming) || unclaimed.is_some() {
                } else if let Some(wait) = gated {
                    tokio::select! {
                        _ = tokio::time::sleep(wait) => {}
                        _ = shutdown_rx.changed() => break StopReason::Shutdown,
                    }
                } else {
                    let quiet = !self.fallback_poll
                        && !tick_owed
                        && write_watch.is_some()
                        && executor.hears_every_write();
                    let tick = async {
                        if quiet {
                            std::future::pending::<()>().await;
                        }
                        interval.tick().await;
                    };
                    match write_watch.as_mut() {
                        Some(rx) => tokio::select! {
                            _ = tick => polled = true,
                            res = rx.changed() => {
                                if res.is_ok() {
                                    rx.borrow_and_update();
                                }
                            }
                            _ = shutdown_rx.changed() => break StopReason::Shutdown,
                        },
                        None => tokio::select! {
                            _ = tick => polled = true,
                            _ = shutdown_rx.changed() => break StopReason::Shutdown,
                        },
                    }
                }

                // The retry backoff can span minutes, so the sleep between
                // attempts ends early on shutdown and no further attempt is
                // made once it was requested: `Subscription::shutdown` stays
                // responsive even while a failing pass is backing off.
                //
                // A dropped handle closes the channel without ever sending
                // `true`, and that must count as a shutdown here as much as
                // in the per-event check inside `process`: the sleep below
                // returns at once on a closed channel, so a `when` that only
                // read the value would turn the backoff into back-to-back
                // attempts against a store that is already failing.
                let sleep_rx = shutdown_rx.clone();
                let when_rx = shutdown_rx.clone();
                let pass_started = Instant::now();

                // A worker started while its store was away claims here,
                // and its pass follows at once. A claim that fails is the
                // failure of the pass.
                let mut unclaimed = unclaimed.take();
                if claimed.is_none() && unclaimed.is_none() {
                    let claim = tokio::select! {
                        claim = self.claim(&executor, &id) => claim,
                        _ = shutdown_rx.changed() => break StopReason::Shutdown,
                    };
                    match claim {
                        Ok(read_aggregators) => {
                            let (watch, probe, rest) = follow(&self, &executor, &read_aggregators);
                            write_watch = watch;
                            let _ = lag_probe.set(probe);
                            if let Some(rest) = rest {
                                let _ = worker_at_rest.set(rest);
                            }
                            // A store reached only now may not have known
                            // before that it hears every write.
                            if self.poll_interval.is_none()
                                && interval.period() != HEARD_POLL_INTERVAL
                                && executor.hears_every_write()
                            {
                                interval = interval_at(
                                    Instant::now() + HEARD_POLL_INTERVAL,
                                    HEARD_POLL_INTERVAL,
                                );
                            }
                            claimed = Some(read_aggregators);
                        }
                        Err(err) => unclaimed = Some(err),
                    }
                }
                let read_aggregators = claimed.clone().unwrap_or_default();

                // The writes signalled so far are the pass's to read: marked
                // seen before it reads, so that a pass that finds nothing
                // left says from which write on that holds.
                let seen = write_watch.as_mut().map(|rx| *rx.borrow_and_update());
                rest_tx.send_if_modified(|rest| rest.take().is_some());

                let process_fut = async {
                    if let Some(err) = unclaimed {
                        return Err(err);
                    }
                    match self.retry {
                        Some(retry) => {
                            (|| async {
                                self.process(&executor, &id, &read_aggregators, polled)
                                    .await
                            })
                            .retry(
                                ExponentialBuilder::default()
                                    .with_jitter()
                                    .with_max_times(retry.into()),
                            )
                            .sleep(move |dur| {
                                let mut rx = sleep_rx.clone();
                                async move {
                                    tokio::select! {
                                        _ = tokio::time::sleep(dur) => {}
                                        _ = rx.wait_for(|stop| *stop) => {}
                                    }
                                }
                            })
                            .when(move |_| !shutdown_requested(&when_rx))
                            .notify(|err, dur| {
                                tracing::error!(
                                    error = %err,
                                    duration = ?dur,
                                    "Failed to process event"
                                );
                            })
                            .await
                        }
                        _ => {
                            self.process(&executor, &id, &read_aggregators, polled)
                                .await
                        }
                    }
                };
                tokio::pin!(process_fut);
                // A panic of a handler comes back as a value: a supervised
                // worker goes on from it like from any failed pass.
                let mut process_fut = CatchPanic(process_fut);

                // A shutdown that lands mid-pass must not drop the pass: the
                // handlers that already ran in it have a cursor pending in
                // `process`, flushed only when the pass sees the signal (it
                // checks before every event) or ends. Dropping the future here
                // would lose that acknowledge and replay those events after a
                // restart — with a remote store, where every read is a network
                // await, almost every shutdown would land there.
                //
                // The wait is bounded by the grace, though: a pass stuck in a
                // store call that never returns, or in a handler that hangs,
                // never reaches the boundary where it would see the signal,
                // and an unbounded wait would hang `shutdown()` and with it
                // the process. Past the grace the pass is abandoned and its
                // unacknowledged events are redelivered on the next start.
                //
                // `shutdown` records that the signal landed while the pass
                // was running: the pass's own outcome then decides only when
                // it is terminal on its own.
                let (result, shutdown) = tokio::select! {
                    res = &mut process_fut => (res, false),
                    _ = shutdown_rx.changed() => {
                        let res = match self.shutdown_grace {
                            None => (&mut process_fut).await,
                            Some(grace) => match tokio::time::timeout(grace, &mut process_fut).await {
                                Ok(res) => res,
                                Err(_) => {
                                    tracing::warn!(
                                        key = self.resolved_key(),
                                        grace = ?grace,
                                        "Subscription shutdown grace elapsed: the pass in \
                                         flight was abandoned, and the events it handled \
                                         since its last acknowledge will be redelivered"
                                    );
                                    break StopReason::Shutdown;
                                }
                            },
                        };
                        (res, true)
                    }
                };

                last_pass = Some(Instant::now());

                let (result, panicked) = match result {
                    Ok(result) => (result, false),
                    // Unsupervised, the panic ends the worker as it always
                    // did, and the handle reports `Panicked`.
                    Err(panic) if self.restart.is_none() => std::panic::resume_unwind(panic),
                    Err(panic) => (
                        Err(anyhow::anyhow!(
                            "a handler panicked: {}",
                            panic_message(panic.as_ref())
                        )),
                        true,
                    ),
                };

                if let Err(err) = &result {
                    tracing::error!(error = %err, "Failed to process event");
                }
                match result {
                    // A shutdown that landed mid-pass wins over a pass that
                    // would otherwise go on — and over one that failed:
                    // `process` flushed the successfully-processed prefix
                    // before propagating, so there is nothing left to lose,
                    // and a worker asked to stop is not reported as `Failed`.
                    Ok(ProcessOutcome::Drained | ProcessOutcome::Gated { .. }) | Err(_)
                        if shutdown =>
                    {
                        break StopReason::Shutdown
                    }
                    Ok(outcome @ (ProcessOutcome::Drained | ProcessOutcome::Gated { .. })) => {
                        gated = match outcome {
                            ProcessOutcome::Gated { wait } => Some(wait),
                            _ => None,
                        };
                        if gated.is_none() && seen.is_some() {
                            rest_tx.send_replace(seen);
                        }
                        tick_owed = false;
                        // The pass went through: whatever held the worker
                        // up is past.
                        if !state_tx.borrow().is_running() {
                            tracing::info!(
                                key = self.resolved_key(),
                                attempts = trouble.attempts,
                                "Subscription is running again"
                            );
                            state_tx.send_replace(State::Running);
                        }
                    }
                    Ok(ProcessOutcome::ShutdownRequested) => break StopReason::Shutdown,
                    Ok(ProcessOutcome::LostOwnership) => break StopReason::LostOwnership,
                    Ok(ProcessOutcome::StoppedByHandler) => break StopReason::StoppedByHandler,
                    // A worker that could not claim has no event to go
                    // past: `continue_on_error` does not apply.
                    Err(err) if !self.continue_on_error || panicked || claimed.is_none() => {
                        let Some((min, max)) = self.restart else {
                            break StopReason::Failed(Arc::new(err));
                        };
                        let error = Arc::new(err);
                        let delay = trouble.failed(pass_started, min, max);
                        tracing::error!(
                            key = self.resolved_key(),
                            error = %format!("{error:#}"),
                            attempts = trouble.attempts,
                            delay = ?delay,
                            "Subscription failed: it goes on from its cursor after the delay"
                        );
                        state_tx.send_replace(State::Restarting {
                            error,
                            since: trouble.since,
                            attempts: trouble.attempts,
                        });
                        tokio::select! {
                            _ = tokio::time::sleep(delay) => {}
                            _ = shutdown_rx.changed() => break StopReason::Shutdown,
                        }
                        trouble.resumed();
                        gated = None;
                    }
                    // Left to the next pass, and to the interval to start
                    // it when the worker does not poll: one period from
                    // now, the ticks it sat out being long past.
                    Err(_) => {
                        if !self.fallback_poll && !tick_owed {
                            interval.reset();
                        }
                        tick_owed = true;
                    }
                }
            };

            // The one record that says the worker is gone. Without it a stopped
            // subscription is invisible: the per-pass error above does not say
            // whether processing continues, and nothing else ever fires again.
            match &reason {
                StopReason::Failed(err) => tracing::error!(
                    key = self.resolved_key(),
                    error = %err,
                    "Subscription stopped: a pass failed and continue_on_error is not set"
                ),
                reason => tracing::info!(
                    key = self.resolved_key(),
                    reason = %reason,
                    "Subscription stopped"
                ),
            }

            let _ = stop_tx.send(Some(reason));
        });

        Ok(Subscription {
            id: subscription_id,
            task_handle,
            shutdown_tx,
            stop_rx,
            state_rx,
            lag,
            progress_rx,
            rest_rx,
            at_rest,
        })
    }

    /// Starts this subscription as a live bridge — the one-call form of
    /// [`ephemeral`](Self::ephemeral) + [`start_from_latest`](Self::start_from_latest)
    /// + [`start`](Self::start).
    ///
    /// This is the shape an SSE response, a WebSocket or a per-connection
    /// fanout wants: begin at the stream head, keep the cursor in memory, and
    /// write nothing to the store. The returned [`Subscription`] behaves like
    /// any other — drop it or [`shutdown`](Subscription::shutdown) it to stop
    /// the worker, and [`stopped`](Subscription::stopped) to learn why it did.
    ///
    /// ```rust,no_run
    /// # use evento::{Executor, metadata::Event, subscription::{Context, SubscriptionBuilder}};
    /// # #[evento::aggregate]
    /// # pub enum Account { MoneyDeposited { amount: i64 } }
    /// # #[evento::subscription]
    /// # async fn fanout<E: Executor>(
    /// #     context: &Context<'_, E>,
    /// #     event: Event<MoneyDeposited>,
    /// # ) -> anyhow::Result<()> { Ok(()) }
    /// # async fn run<E: Executor + Clone>(
    /// #     executor: &E,
    /// #     tx: tokio::sync::mpsc::Sender<i64>,
    /// # ) -> anyhow::Result<()> {
    /// let subscription = SubscriptionBuilder::new("sse")
    ///     .handler(fanout())
    ///     .data(tx)
    ///     .live(executor)
    ///     .await?;
    /// # subscription.shutdown().await?;
    /// # Ok(()) }
    /// ```
    ///
    /// Reach past it for the combinations it does not cover: `ephemeral()`
    /// alone (a throwaway in-memory index rebuilt from the whole stream on
    /// every boot), or `start_from_latest()` alone (a durable subscription that
    /// skips history on its *first* start and resumes normally after). Both
    /// remain callable, and calling either before this is harmless.
    pub async fn live(self, executor: &E) -> anyhow::Result<Subscription>
    where
        E: Clone,
    {
        self.ephemeral().start_from_latest().start(executor).await
    }

    /// Processes all currently pending events once, then returns.
    ///
    /// Unlike [`start`](Self::start), this does not run continuously or spawn a
    /// background task — it drains the events available now and returns. On a
    /// backend with a stability watermark it waits (briefly, in 25ms steps) for
    /// the watermark to pass the events that were pending at entry, so a
    /// completed `run_once` really has processed everything that was committed
    /// before it was called. Pair with [`no_retry`](Self::no_retry) to run a
    /// single pass without retries.
    #[tracing::instrument(skip_all, fields(subscription = Empty))]
    pub async fn run_once(&mut self, executor: &E) -> anyhow::Result<()> {
        let id = Ulid::generate();
        let read_aggregators = self.claim(executor, &id).await?;
        tracing::Span::current().record("subscription", self.resolved_key());

        // Exclusive upper bound (µs) covering every event committed before
        // entry: `latest_timestamp` has whole-second resolution, so cover the
        // entire latest second.
        let target_micros = executor
            .latest_timestamp(
                Some(read_aggregators.clone()),
                Some(self.effective_routing_key()),
                self.tenant.clone(),
            )
            .await?
            .saturating_add(1)
            .saturating_mul(1_000_000);

        // Set once the watermark has passed `target_micros`; one further pass
        // is still required (a `Gated` outcome may rest on a watermark fetched
        // before it advanced), after which anything still gated is post-entry.
        let mut watermark_passed = false;

        loop {
            let outcome = match self.retry {
                Some(retry) => {
                    (|| async { self.process(executor, &id, &read_aggregators, false).await })
                        .retry(
                            ExponentialBuilder::default()
                                .with_jitter()
                                .with_max_times(retry.into()),
                        )
                        .sleep(tokio::time::sleep)
                        .notify(|err, dur| {
                            tracing::error!(
                                error = %err,
                                duration = ?dur,
                                "Failed to process event"
                            );
                        })
                        .await
                }
                _ => self.process(executor, &id, &read_aggregators, false).await,
            }?;

            match outcome {
                ProcessOutcome::Drained
                | ProcessOutcome::ShutdownRequested
                | ProcessOutcome::StoppedByHandler => return Ok(()),
                ProcessOutcome::LostOwnership => {
                    anyhow::bail!(
                        "subscription {} was taken over by another worker during run_once",
                        self.resolved_key()
                    )
                }
                ProcessOutcome::Gated { wait } => {
                    // Wait for the watermark to pass everything that was
                    // pending at entry, then run one final pass: this `Gated`
                    // may rest on a watermark `process` fetched before it
                    // advanced, so returning immediately could strand
                    // pre-entry events between the stale watermark and the
                    // target. After that pass, anything still gated has a
                    // timestamp at/above the target — it arrived later and is
                    // out of scope for this pass.
                    match executor.stable_timestamp().await? {
                        Some(w) if w < target_micros => {
                            tokio::time::sleep(wait).await;
                        }
                        _ if watermark_passed => return Ok(()),
                        _ => watermark_passed = true,
                    }
                }
            }
        }
    }

    /// Runs the event of a dead letter through its handler again, once, and
    /// removes the dead letter when the handler succeeds.
    ///
    /// For an operator who fixed what the event failed on: build the
    /// subscription as the worker does — same key, handlers and data — and
    /// hand it a row of [`Executor::dead_letters`]. The event is read back
    /// from its stream and delivered like any other, upcast included, outside
    /// the subscription's cursor: the running worker is not disturbed, and
    /// needs no restart. When the handler fails again its error is returned
    /// and the dead letter stays as it was.
    ///
    /// Delivery was at-least-once already, and this is one more: the handler
    /// may have gone part of the way on an earlier attempt.
    pub async fn redeliver(&mut self, executor: &E, letter: &DeadLetter) -> anyhow::Result<()> {
        self.settle_routing_key(executor).await?;
        anyhow::ensure!(
            letter.subscription == self.resolved_key(),
            "the dead letter of event {} belongs to subscription {}, not {}",
            letter.event_id,
            letter.subscription,
            self.resolved_key()
        );

        // A stream is read by its cursor, so the event is looked for a page
        // at a time: a stream holds 65535 events at most.
        const PAGE_SIZE: u16 = 4096;
        let filters: Arc<[EventFilter]> = Arc::from([EventFilter::by_id_raw(
            letter.aggregate_type.as_str(),
            letter.aggregate_id.as_str(),
        )]);
        let mut after = None;
        let event = loop {
            let page = executor
                .read(
                    Some(filters.clone()),
                    None,
                    TenantFilter::Only(letter.tenant.clone()),
                    Args::forward(PAGE_SIZE, after),
                    None,
                )
                .await?;
            let more = page.page_info.has_next_page;
            after = page.page_info.end_cursor;
            if let Some(edge) = page
                .edges
                .into_iter()
                .find(|edge| edge.node.id == letter.event_id)
            {
                break edge.node;
            }
            anyhow::ensure!(
                more && after.is_some(),
                "event {} of {} {} is no longer in the store",
                letter.event_id,
                letter.aggregate_type,
                letter.aggregate_id
            );
        };

        let (key, alias, handler) = self.route(&event);
        let Some(handler) = handler else {
            anyhow::bail!("no handler s={} k={key}", self.resolved_key())
        };
        let context = Context {
            context: self.context.clone(),
            executor,
            stop: &self.stop_flag,
        };
        self.deliver(handler, alias, &context, &event).await?;

        executor
            .delete_dead_letter(letter.subscription.clone(), letter.event_id)
            .await
    }
}

/// How a [`Subscription`]'s worker stands ([`Subscription::state`]).
#[derive(Clone, Debug)]
#[non_exhaustive]
pub enum State {
    /// The worker handles the events it follows as they come.
    Running,
    /// A pass failed past its retries and the worker, being
    /// [`supervised`](SubscriptionBuilder::supervised), goes on from its
    /// cursor after a delay. It stays so until a pass goes through: while it
    /// waits, and while the pass that follows is still failing.
    Restarting {
        /// The failure of the last pass.
        error: Arc<anyhow::Error>,
        /// When the first failure of this run of trouble happened (Unix
        /// seconds): failures that follow one another, before the worker
        /// went on for long enough without one, are one run.
        since: u64,
        /// How many restarts this run of trouble took so far, the one being
        /// waited for included.
        attempts: u32,
    },
    /// The worker ended and handles nothing any more.
    Stopped(StopReason),
}

impl State {
    /// Whether the worker handles events as they come: neither held up nor
    /// stopped.
    pub fn is_running(&self) -> bool {
        matches!(self, State::Running)
    }
}

impl std::fmt::Display for State {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            State::Running => f.write_str("running"),
            State::Restarting {
                error, attempts, ..
            } => write!(f, "restarting (attempt {attempts}): {error:#}"),
            State::Stopped(reason) => write!(f, "stopped: {reason}"),
        }
    }
}

/// The run of trouble of a supervised worker: the failures that follow one
/// another, and the delay they grew.
#[derive(Default)]
struct Trouble {
    /// When the first failure of the run happened (Unix seconds).
    since: u64,
    /// The restarts of the run so far.
    attempts: u32,
    /// The delay before the next restart of the run.
    delay: Duration,
    /// When the worker last went on after a failure.
    resumed_at: Option<Instant>,
    /// Set from the end of a delay to the start of the pass that follows.
    resuming: bool,
}

impl Trouble {
    /// Counts the failure of a pass started at `pass_started`, and returns
    /// the delay before the worker goes on.
    ///
    /// The failure belongs to the run in progress unless the worker went on
    /// for `max` without failing: measured up to the start of the pass, a
    /// pass that fails after minutes of retries having held up for none of
    /// them.
    fn failed(&mut self, pass_started: Instant, min: Duration, max: Duration) -> Duration {
        let held_up = self
            .resumed_at
            .is_none_or(|at| pass_started.saturating_duration_since(at) >= max);
        if held_up {
            self.since = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map_or(0, |d| d.as_secs());
            self.attempts = 0;
            self.delay = min;
        }
        self.attempts += 1;
        let delay = self.delay;
        self.delay = (delay * 2).min(max);
        delay
    }

    /// The delay is over and the worker goes on.
    fn resumed(&mut self) {
        self.resumed_at = Some(Instant::now());
        self.resuming = true;
    }
}

/// Polls a pass and hands a panic back as a value instead of unwinding
/// through the worker.
struct CatchPanic<'a, F>(Pin<&'a mut F>);

impl<F: Future> Future for CatchPanic<'_, F> {
    type Output = std::thread::Result<F::Output>;

    fn poll(
        mut self: Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Self::Output> {
        let pass = self.0.as_mut();
        // The pass is not polled again once it panicked, so what it left
        // half-done is only ever dropped.
        match std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| pass.poll(cx))) {
            Ok(poll) => poll.map(Ok),
            Err(panic) => std::task::Poll::Ready(Err(panic)),
        }
    }
}

/// What a panic said, when it said it in words.
fn panic_message(panic: &(dyn std::any::Any + Send)) -> &str {
    panic
        .downcast_ref::<&str>()
        .copied()
        .or_else(|| panic.downcast_ref::<String>().map(String::as_str))
        .unwrap_or("no message")
}

/// Why a [`Subscription`]'s worker stopped.
///
/// The worker records this as it exits. Read it without blocking through
/// [`Subscription::stop_reason`], or wait for it with
/// [`Subscription::stopped`].
///
/// [`Failed`](Self::Failed) and [`Panicked`](Self::Panicked) are the abnormal
/// ones — the others are the worker doing what it was told.
#[derive(Clone, Debug)]
#[non_exhaustive]
pub enum StopReason {
    /// [`Subscription::shutdown`] or [`Subscription::stop`] was called, or the
    /// handle was dropped (which also signals the worker).
    Shutdown,
    /// A handler called [`Context::stop`] — the supervisor's
    /// [`Shutdown`](Self::Shutdown) seen from the other side. Normal, not a
    /// failure: a live bridge whose consumer went away ends here.
    StoppedByHandler,
    /// Another worker claimed this subscription key, so this one stepped aside.
    /// Unreachable for an [`ephemeral`](SubscriptionBuilder::ephemeral)
    /// subscription, which claims nothing.
    LostOwnership,
    /// A pass failed after exhausting [`retry`](SubscriptionBuilder::retry),
    /// and the subscription was not built with
    /// [`continue_on_error`](SubscriptionBuilder::continue_on_error). Never
    /// the end of a [`supervised`](SubscriptionBuilder::supervised) worker,
    /// which goes on from its cursor instead.
    Failed(Arc<anyhow::Error>),
    /// The worker ended without recording a reason: it panicked, was aborted,
    /// or the runtime shut down under it. A
    /// [`supervised`](SubscriptionBuilder::supervised) worker goes on from a
    /// handler's panic.
    Panicked,
}

impl StopReason {
    /// The error that stopped the subscription, if it stopped because of one.
    pub fn error(&self) -> Option<&anyhow::Error> {
        match self {
            StopReason::Failed(err) => Some(err),
            _ => None,
        }
    }

    /// Whether the subscription stopped abnormally instead of on request.
    pub fn is_failure(&self) -> bool {
        matches!(self, StopReason::Failed(_) | StopReason::Panicked)
    }
}

impl std::fmt::Display for StopReason {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            StopReason::Shutdown => f.write_str("shutdown requested"),
            StopReason::StoppedByHandler => f.write_str("stopped by a handler"),
            StopReason::LostOwnership => f.write_str("taken over by another worker"),
            // `{:#}` keeps the whole `anyhow` context chain on one line —
            // without it a `%reason` log drops everything a handler added.
            StopReason::Failed(err) => write!(f, "failed: {err:#}"),
            StopReason::Panicked => f.write_str("worker task panicked or was aborted"),
        }
    }
}

/// Handle to a running event subscription.
///
/// Returned by [`SubscriptionBuilder::start`], this handle carries the
/// subscription ID, graceful shutdown, and — because a worker can also stop on
/// its own — the reason it stopped.
///
/// # Example
///
/// ```rust,no_run
/// # use evento::subscription::SubscriptionBuilder;
/// # async fn run<E: evento::Executor + Clone>(executor: &E) -> anyhow::Result<()> {
/// let subscription = SubscriptionBuilder::new("my-subscription")
///     .start(executor)
///     .await?;
///
/// println!("Started subscription: {}", subscription.id);
///
/// // Supervise it: a failing handler stops the worker for good, and this
/// // handle is the only way to find out.
/// tokio::select! {
///     _ = tokio::signal::ctrl_c() => {}
///     reason = subscription.stopped() => {
///         tracing::error!(%reason, "subscription stopped on its own");
///     }
/// }
///
/// subscription.shutdown().await?;
/// # Ok(())
/// # }
/// ```
#[derive(Debug)]
pub struct Subscription {
    /// Unique ID for this subscription instance
    pub id: Ulid,
    task_handle: tokio::task::JoinHandle<()>,
    shutdown_tx: tokio::sync::watch::Sender<bool>,
    stop_rx: tokio::sync::watch::Receiver<Option<StopReason>>,
    state_rx: tokio::sync::watch::Receiver<State>,
    lag: LagProbe,
    progress_rx: tokio::sync::watch::Receiver<Progress>,
    /// The write generation the worker rests at (see `start`).
    rest_rx: tokio::sync::watch::Receiver<Option<u64>>,
    /// Set once the worker claimed, over a store that tells of every write.
    at_rest: Arc<std::sync::OnceLock<AtRest>>,
}

impl Subscription {
    /// Gracefully shuts down the subscription.
    ///
    /// Signals the subscription to stop and waits for it to finish
    /// processing the current event before returning. The signal also
    /// interrupts a retry backoff in progress, so shutdown stays prompt even
    /// while the subscription is failing.
    ///
    /// The wait is bounded by the builder's
    /// [`shutdown_grace`](SubscriptionBuilder::shutdown_grace): a pass that
    /// is stuck past it is abandoned rather than waited on forever.
    pub async fn shutdown(self) -> Result<(), tokio::task::JoinError> {
        self.stop();

        self.task_handle.await
    }

    /// Signals the worker to stop, without waiting for it.
    ///
    /// Unlike [`shutdown`](Self::shutdown) this takes `&self`, so a supervisor
    /// holding an `Arc<Subscription>` can stop it. Pair it with
    /// [`stopped`](Self::stopped) to wait for the worker to actually exit.
    pub fn stop(&self) {
        let _ = self.shutdown_tx.send(true);
    }

    /// Whether the worker has stopped — `true` means no further events will be
    /// processed, whatever the reason.
    ///
    /// Equivalent to `self.stop_reason().is_some()`. The task itself may still
    /// be unwinding; [`shutdown`](Self::shutdown) joins it.
    pub fn is_finished(&self) -> bool {
        self.stop_reason().is_some()
    }

    /// Why the worker stopped, or `None` while it is still running.
    ///
    /// A non-blocking snapshot; [`stopped`](Self::stopped) waits for it.
    pub fn stop_reason(&self) -> Option<StopReason> {
        peek_stop_reason(&self.stop_rx)
    }

    /// How the worker stands: running, held up by a failure it goes on from
    /// ([`supervised`](SubscriptionBuilder::supervised) only), or stopped.
    ///
    /// A non-blocking snapshot, for a status page or a health check. It
    /// does not see a handler that never returns — that worker is running;
    /// [`lag`](Self::lag) does.
    pub fn state(&self) -> State {
        match self.stop_reason() {
            Some(reason) => State::Stopped(reason),
            None => self.state_rx.borrow().clone(),
        }
    }

    /// How far the subscription is behind the newest event it follows, now.
    ///
    /// Asked of the store each time, so it says the truth between two
    /// acknowledgements too, where the lag an acknowledgement records keeps
    /// the last figure written: while a handler does not return, and after
    /// the worker stopped. Its cursor and two reads of one event each: meant
    /// for a status page or a health check, not for a hot path. What waits
    /// for the subscription to get past an event asks
    /// [`handled_through`](Self::handled_through), which reads nothing.
    ///
    /// ```rust,no_run
    /// # use std::time::Duration;
    /// # use evento::subscription::SubscriptionBuilder;
    /// # async fn run<E: evento::Executor + Clone>(executor: &E) -> anyhow::Result<()> {
    /// # let subscription = SubscriptionBuilder::new("my-subscription").start(executor).await?;
    /// let lag = subscription.lag().await?;
    /// if lag.waiting() > Duration::from_secs(60) {
    ///     tracing::warn!(behind = lag.behind, "an event has been waiting for a minute");
    /// }
    /// # Ok(())
    /// # }
    /// ```
    pub async fn lag(&self) -> anyhow::Result<Lag> {
        (self.lag.0)().await
    }

    /// How far the worker got, as it tells it: a watch that moves with each
    /// acknowledgement and at the end of each pass, at no read of the store
    /// (see [`Progress`]).
    ///
    /// A worker at rest tells nothing: over a store with a stability
    /// watermark, the figure of a subscription whose events stopped coming
    /// stays where its last pass left it until it polls again.
    /// [`handled_through`](Self::handled_through) sees through that.
    pub fn progress(&self) -> tokio::sync::watch::Receiver<Progress> {
        self.progress_rx.clone()
    }

    /// Waits until every event the subscription follows that is stamped at
    /// `micros` ([`Event::timestamp_micros`](crate::Event::timestamp_micros))
    /// or before was handled and acknowledged, reading nothing from the
    /// store. Fails with the reason when the worker stopped first.
    ///
    /// For what shows a read model once it holds an event just written:
    /// wait here with the event's stamp, on as many subscriptions as there
    /// are, in place of asking each for its [`lag`](Self::lag) again and
    /// again. A subscription that does not follow the event is past it as
    /// soon as nothing it follows is left before it, so the caller need not
    /// know which do.
    ///
    /// ```rust,no_run
    /// # use std::time::Duration;
    /// # use evento::subscription::{StopReason, Subscription};
    /// # async fn run(read_models: &[Subscription], event: &evento::Event) {
    /// let stamp = event.timestamp_micros();
    /// let all = async {
    ///     for read_model in read_models {
    ///         read_model.handled_through(stamp).await?;
    ///     }
    ///     Ok::<_, StopReason>(())
    /// };
    /// if let Ok(Ok(())) = tokio::time::timeout(Duration::from_secs(2), all).await {
    ///     // Every read model holds the event.
    /// }
    /// # }
    /// ```
    ///
    /// It returns:
    ///
    /// - once the worker told as much ([`Progress::is_past`]): it
    ///   acknowledged an event stamped later, or ended a pass that left
    ///   nothing at or before `micros`;
    /// - over a store whose signal tells of every write
    ///   ([`Executor::hears_every_write`](crate::Executor::hears_every_write):
    ///   an embedded store, a cluster node, a SQL database, a remote client
    ///   of one of them), while the
    ///   worker rests on a pass that found nothing left and no write it
    ///   follows was signalled since: once the signal is done with the
    ///   stamps up to `micros`
    ///   ([`Executor::heard_timestamp`](crate::Executor::heard_timestamp):
    ///   the stability watermark, or what the poll of a SQL database read
    ///   up to), or at once where there is no such bound. The event must be
    ///   in the store by then, as one whose write returned is; a stamp that
    ///   names an event not written yet is passed as soon as the store is
    ///   quiet.
    ///
    /// Over another store a subscription
    /// whose events stopped coming passes `micros` at its next poll. It
    /// waits for as long as it takes — on a handler that does not return,
    /// for good: bound it with a timeout.
    pub async fn handled_through(&self, micros: u64) -> Result<(), StopReason> {
        let mut progress = self.progress_rx.clone();
        let mut rest = self.rest_rx.clone();
        loop {
            if progress.borrow_and_update().is_past(micros) {
                return Ok(());
            }
            if let Some(reason) = self.stop_reason() {
                return Err(reason);
            }
            rest.borrow_and_update();
            let wait = match self.rest(micros).await {
                Rest::Past => return Ok(()),
                Rest::Until(wait) => Some(wait),
                Rest::Busy => None,
            };
            tokio::select! {
                changed = progress.changed() => {
                    // The worker is gone, and told all it had to.
                    if changed.is_err() && !progress.borrow().is_past(micros) {
                        return Err(self.stopped().await);
                    }
                }
                _ = rest.changed() => {}
                _ = tokio::time::sleep(wait.unwrap_or_default()), if wait.is_some() => {}
                reason = self.stopped() => {
                    if !progress.borrow().is_past(micros) {
                        return Err(reason);
                    }
                }
            }
        }
    }

    /// What the worker, at rest, says of `micros`, at no read of the store.
    ///
    /// A worker rests on a pass that found nothing left to handle in the
    /// store. While no write it follows was signalled since that pass
    /// began, over a store whose signal tells of every write, that still
    /// holds of every event in the store: of each one below the stamp the
    /// signal is done with, under which no other will come untold.
    async fn rest(&self, micros: u64) -> Rest {
        let Some(at_rest) = self.at_rest.get() else {
            return Rest::Busy;
        };
        let Some(seen) = *self.rest_rx.borrow() else {
            return Rest::Busy;
        };
        let quiet = || *self.rest_rx.borrow() == Some(seen) && *at_rest.writes.borrow() == seen;
        if !quiet() {
            return Rest::Busy;
        }
        let Ok(heard) = (at_rest.heard)().await else {
            return Rest::Busy;
        };
        // A write signalled while the bound was asked for may be one below
        // it.
        if !quiet() {
            return Rest::Busy;
        }
        match heard {
            Some(heard) if heard <= micros => Rest::Until(
                Duration::from_micros(micros - heard).clamp(GATED_RETRY_MIN, GATED_RETRY_MAX),
            ),
            _ => Rest::Past,
        }
    }

    /// Waits until the worker stops, and reports why.
    ///
    /// Resolves immediately if it has already stopped. Cancel-safe: the reason
    /// lives in a watch channel, so this can be dropped inside a
    /// [`tokio::select!`] and awaited again later without losing it.
    ///
    /// # Example
    ///
    /// ```rust,no_run
    /// # use evento::subscription::{StopReason, SubscriptionBuilder};
    /// # async fn run<E: evento::Executor + Clone>(executor: &E) -> anyhow::Result<()> {
    /// # let subscription = SubscriptionBuilder::new("my-subscription").start(executor).await?;
    /// match subscription.stopped().await {
    ///     StopReason::Failed(err) => tracing::error!(%err, "restarting"),
    ///     reason => tracing::info!(%reason, "worker stopped"),
    /// }
    /// # Ok(())
    /// # }
    /// ```
    pub async fn stopped(&self) -> StopReason {
        // `wait_for` needs `&mut`; cloning the receiver is an `Arc` bump and
        // keeps this `&self`, so an `Arc<Subscription>` supervisor can await it.
        await_stop_reason(self.stop_rx.clone()).await
    }
}

/// Whether the worker should stop: `shutdown()` sent `true`, or the
/// `Subscription` handle was dropped and the channel closed without a value.
///
/// Every shutdown check that reads the channel's value rather than awaiting
/// `changed()` goes through here, so the two ways of stopping a worker are
/// never told apart by one check and not another.
fn shutdown_requested(rx: &tokio::sync::watch::Receiver<bool>) -> bool {
    *rx.borrow() || rx.has_changed().is_err()
}

/// Reads a recorded stop reason without blocking.
///
/// Shared with the unit tests, which exercise it without a live worker.
fn peek_stop_reason(rx: &tokio::sync::watch::Receiver<Option<StopReason>>) -> Option<StopReason> {
    // Sample "closed" *before* the value: if the channel is already closed then
    // any send happened before the sender dropped, so the borrow below sees it.
    // The other order can read a stale `None`, then observe the close, and
    // report `Panicked` for a worker that did record a reason.
    let closed = rx.has_changed().is_err();
    let recorded = rx.borrow().as_ref().cloned();

    match recorded {
        Some(reason) => Some(reason),
        // Closed with nothing recorded: the task ended without setting one.
        None if closed => Some(StopReason::Panicked),
        None => None,
    }
}

/// Waits for a stop reason to be recorded.
///
/// Shared with the unit tests, which exercise it without a live worker.
async fn await_stop_reason(mut rx: tokio::sync::watch::Receiver<Option<StopReason>>) -> StopReason {
    // `wait_for` re-checks the current value after observing a close, so a
    // reason sent just before the sender dropped still comes back as `Ok`.
    match rx.wait_for(|reason| reason.is_some()).await {
        Ok(reason) => reason.as_ref().cloned().unwrap_or(StopReason::Panicked),
        // All senders dropped without a reason: the task panicked or was aborted.
        Err(_) => StopReason::Panicked,
    }
}

struct SkipHandler<E: AggregateEvent>(PhantomData<E>);

impl<E: Executor, EV: AggregateEvent + Send + Sync> Handler<E> for SkipHandler<EV> {
    fn handle<'a>(
        &'a self,
        _context: &'a Context<'a, E>,
        _event: &'a crate::Event,
    ) -> Pin<Box<dyn Future<Output = anyhow::Result<()>> + Send + 'a>> {
        Box::pin(async { Ok(()) })
    }

    fn aggregate_type(&self) -> &'static str {
        EV::aggregate_type()
    }

    fn event_name(&self) -> &'static str {
        EV::event_name()
    }

    fn upcasters(&self) -> &'static [crate::Upcaster] {
        EV::upcasters()
    }
}

#[cfg(test)]
mod tests {
    use super::{
        await_stop_reason, context, peek_stop_reason, shutdown_requested, AtomicBool, Context,
        CursorStore, Fault, Handler, Lag, Ordering, Progress, Rest, State, StopReason,
        SubscriptionBuilder, Value,
    };
    use crate::cursor::{Args, ReadResult};
    use crate::{
        DeadLetter, DecodeError, Event, EventFilter, Executor, FromEventError, RoutingKey,
        TenantFilter, WriteError,
    };
    use std::future::Future;
    use std::pin::Pin;
    use std::sync::atomic::AtomicUsize;
    use std::sync::{Arc, Mutex};
    use std::time::Duration;
    use ulid::Ulid;

    fn channel() -> (
        tokio::sync::watch::Sender<Option<StopReason>>,
        tokio::sync::watch::Receiver<Option<StopReason>>,
    ) {
        tokio::sync::watch::channel(None)
    }

    #[test]
    fn shutdown_is_requested_by_a_sent_true_or_a_dropped_sender() {
        let (tx, rx) = tokio::sync::watch::channel(false);
        assert!(!shutdown_requested(&rx));

        tx.send(true).unwrap();
        assert!(shutdown_requested(&rx));

        let (tx, rx) = tokio::sync::watch::channel(false);
        drop(tx);
        assert!(shutdown_requested(&rx), "a dropped handle is a shutdown");
    }

    /// A store whose every read fails, after reporting that it was entered and
    /// waiting to be released, so a test can drop the `Subscription` handle
    /// while a pass is inside the read.
    #[derive(Clone)]
    struct FailingReads(Arc<FailingReadsInner>);

    struct FailingReadsInner {
        reads: AtomicUsize,
        entered: tokio::sync::Notify,
        released: tokio::sync::watch::Sender<bool>,
    }

    impl FailingReads {
        fn new() -> Self {
            Self(Arc::new(FailingReadsInner {
                reads: AtomicUsize::new(0),
                entered: tokio::sync::Notify::new(),
                released: tokio::sync::watch::Sender::new(false),
            }))
        }

        fn reads(&self) -> usize {
            self.0.reads.load(Ordering::SeqCst)
        }

        /// Resolves once the worker task has ended: the task owns the only
        /// other clone of this executor, and drops it on the way out.
        async fn worker_gone(&self) {
            while Arc::strong_count(&self.0) > 1 {
                tokio::task::yield_now().await;
            }
        }
    }

    #[async_trait::async_trait]
    impl Executor for FailingReads {
        async fn write(&self, _events: Vec<Event>) -> Result<(), WriteError> {
            unreachable!()
        }
        async fn get_subscriber_cursor(&self, _key: String) -> anyhow::Result<Option<Value>> {
            unreachable!()
        }
        async fn is_subscriber_running(
            &self,
            _key: String,
            _worker_id: Ulid,
        ) -> anyhow::Result<bool> {
            unreachable!()
        }
        async fn upsert_subscriber(&self, _key: String, _worker_id: Ulid) -> anyhow::Result<()> {
            unreachable!()
        }
        async fn acknowledge(
            &self,
            _key: String,
            _worker_id: Ulid,
            _cursor: Value,
            _lag: u64,
        ) -> anyhow::Result<bool> {
            unreachable!()
        }
        async fn read(
            &self,
            _aggregators: Option<Arc<[EventFilter]>>,
            _routing_key: Option<RoutingKey>,
            _tenant: TenantFilter,
            _args: Args,
            _to_micros: Option<u64>,
        ) -> anyhow::Result<ReadResult<Event>> {
            self.0.reads.fetch_add(1, Ordering::SeqCst);
            self.0.entered.notify_one();
            let mut released = self.0.released.subscribe();
            released
                .wait_for(|released| *released)
                .await
                .expect("the test holds the sender");
            Err(anyhow::anyhow!("store unreachable"))
        }
        async fn latest_timestamp(
            &self,
            _aggregators: Option<Arc<[EventFilter]>>,
            _routing_key: Option<RoutingKey>,
            _tenant: TenantFilter,
        ) -> anyhow::Result<u64> {
            unreachable!()
        }
        async fn get_snapshot(
            &self,
            _tenant: String,
            _aggregate_type: String,
            _projection: String,
            _aggregate_revision: String,
            _id: String,
        ) -> anyhow::Result<Option<(Vec<u8>, Value)>> {
            unreachable!()
        }
        async fn save_snapshot(
            &self,
            _tenant: String,
            _aggregate_type: String,
            _projection: String,
            _aggregate_revision: String,
            _id: String,
            _data: Vec<u8>,
            _cursor: Value,
        ) -> anyhow::Result<()> {
            unreachable!()
        }
        async fn delete_snapshot(
            &self,
            _tenant: String,
            _aggregate_type: String,
            _projection: String,
            _id: String,
        ) -> anyhow::Result<()> {
            unreachable!()
        }
    }

    /// Dropping the handle mid-pass closes the shutdown channel without a
    /// value. The retry guard must read that as "stop", like the per-event
    /// check does: the backoff sleep returns at once on a closed channel, so a
    /// guard that let the retry through would re-read a failing store
    /// `retry` times back to back, with no delay between attempts.
    #[tokio::test]
    async fn a_dropped_handle_does_not_retry_a_failing_pass() {
        let executor = FailingReads::new();
        let subscription = SubscriptionBuilder::<FailingReads>::new("dropped")
            .ephemeral()
            .retry(5)
            .start(&executor)
            .await
            .unwrap();

        // The first pass is inside its read when the handle goes away.
        executor.0.entered.notified().await;
        drop(subscription);
        executor.0.released.send(true).unwrap();

        tokio::time::timeout(Duration::from_secs(5), executor.worker_gone())
            .await
            .expect("the worker stops after the failed pass");
        assert_eq!(
            executor.reads(),
            1,
            "the failed read is not retried once the handle is gone"
        );
    }

    /// A pass stuck in a store call never reaches the event boundary where it
    /// would see the shutdown signal. The grace bounds the wait: once it has
    /// elapsed the pass is abandoned and `shutdown()` resolves, instead of
    /// hanging the process behind a read that never returns.
    #[tokio::test]
    async fn shutdown_abandons_a_stuck_pass_after_the_grace() {
        let executor = FailingReads::new();
        let subscription = SubscriptionBuilder::<FailingReads>::new("stuck")
            .ephemeral()
            .shutdown_grace(Duration::from_millis(50))
            .start(&executor)
            .await
            .unwrap();

        // The read is never released: the pass is stuck inside it.
        executor.0.entered.notified().await;
        let reason = subscription.stop_reason();
        assert!(reason.is_none(), "{reason:?}");

        tokio::time::timeout(Duration::from_secs(5), subscription.shutdown())
            .await
            .expect("shutdown resolves once the grace has elapsed")
            .unwrap();
        executor.worker_gone().await;
        assert_eq!(executor.reads(), 1);
    }

    /// Without a grace the worker waits for the pass however long it takes:
    /// the behaviour a caller opts into with `no_shutdown_grace`.
    #[tokio::test]
    async fn without_a_grace_shutdown_waits_for_the_pass() {
        let executor = FailingReads::new();
        let subscription = SubscriptionBuilder::<FailingReads>::new("unbounded")
            .ephemeral()
            .no_retry()
            .no_shutdown_grace()
            .start(&executor)
            .await
            .unwrap();

        executor.0.entered.notified().await;
        subscription.stop();
        tokio::time::sleep(Duration::from_millis(100)).await;
        assert!(
            !subscription.is_finished(),
            "the worker keeps waiting on the pass in flight"
        );

        executor.0.released.send(true).unwrap();
        let reason = tokio::time::timeout(Duration::from_secs(5), subscription.stopped())
            .await
            .expect("the worker ends once the pass returns");
        assert!(matches!(reason, StopReason::Shutdown), "{reason:?}");
    }

    #[test]
    fn peek_is_none_while_the_worker_runs() {
        let (_tx, rx) = channel();

        assert!(peek_stop_reason(&rx).is_none());
    }

    /// A reason recorded before the worker task ended must survive the sender
    /// being dropped — reading the value before the closed flag would report a
    /// spurious `Panicked` here.
    #[test]
    fn peek_prefers_a_recorded_reason_over_the_closed_channel() {
        let (tx, rx) = channel();
        tx.send(Some(StopReason::Failed(Arc::new(anyhow::anyhow!("boom")))))
            .unwrap();
        drop(tx);

        let reason = peek_stop_reason(&rx).expect("a reason was recorded");
        assert!(matches!(reason, StopReason::Failed(_)), "{reason}");
    }

    #[test]
    fn peek_reports_panicked_when_nothing_was_recorded() {
        let (tx, rx) = channel();
        drop(tx);

        assert!(matches!(peek_stop_reason(&rx), Some(StopReason::Panicked)));
    }

    #[tokio::test]
    async fn await_resolves_with_a_reason_recorded_earlier() {
        let (tx, rx) = channel();
        tx.send(Some(StopReason::LostOwnership)).unwrap();

        assert!(matches!(
            await_stop_reason(rx).await,
            StopReason::LostOwnership
        ));
    }

    #[tokio::test]
    async fn await_resolves_when_the_worker_records_later() {
        let (tx, rx) = channel();
        let waiting = tokio::spawn(await_stop_reason(rx));

        tokio::task::yield_now().await;
        tx.send(Some(StopReason::Shutdown)).unwrap();

        assert!(matches!(waiting.await.unwrap(), StopReason::Shutdown));
    }

    #[tokio::test]
    async fn await_reports_panicked_when_the_sender_drops_empty() {
        let (tx, rx) = channel();
        let waiting = tokio::spawn(await_stop_reason(rx));

        tokio::task::yield_now().await;
        drop(tx);

        assert!(matches!(waiting.await.unwrap(), StopReason::Panicked));
    }

    /// `Display` must flatten the whole `anyhow` context chain: a `%reason` log
    /// that only carried the outermost message would lose the diagnosis.
    /// The ephemeral cursor is read back exactly as written, and starts unset —
    /// the property `process` relies on to skip an already-processed prefix
    /// when a failed pass is retried.
    #[test]
    fn the_local_cursor_round_trips() {
        let store = CursorStore::Local(Arc::new(Mutex::new(None)));
        assert!(store.is_ephemeral());

        let CursorStore::Local(cell) = &store else {
            panic!("built as Local");
        };
        assert_eq!(*cell.lock().unwrap(), None, "a fresh cell has no cursor");

        *cell.lock().unwrap() = Some(Value("c1".to_owned()));
        assert_eq!(cell.lock().unwrap().clone(), Some(Value("c1".to_owned())));

        *cell.lock().unwrap() = Some(Value("c2".to_owned()));
        assert_eq!(cell.lock().unwrap().clone(), Some(Value("c2".to_owned())));
    }

    #[test]
    fn a_persisted_store_is_not_ephemeral() {
        assert!(!CursorStore::Persisted.is_ephemeral());
    }

    /// The name a cursor is kept under is the subscription's key behind its
    /// routing key; an ephemeral subscription keeps none.
    #[test]
    fn the_storage_key_is_the_key_behind_its_routing_key() {
        let executor = FailingReads::new();
        let mut plain = SubscriptionBuilder::<FailingReads>::new("orders");
        assert_eq!(plain.storage_key(&executor).as_deref(), Some("orders"));
        let mut routed = SubscriptionBuilder::<FailingReads>::new("orders").routing_key("eu");
        assert_eq!(routed.storage_key(&executor).as_deref(), Some("eu.orders"));
        let mut ephemeral = SubscriptionBuilder::<FailingReads>::new("orders")
            .routing_key("eu")
            .ephemeral();
        assert_eq!(ephemeral.storage_key(&executor), None);
    }

    /// `Context::stop` is the only writer, and `process` reads the same flag.
    #[test]
    fn stop_raises_the_flag_the_worker_reads() {
        let flag = AtomicBool::new(false);
        let context = Context {
            context: context::RwContext::new(),
            executor: &crate::aggregator::tests::UnreachableExecutor,
            stop: &flag,
        };

        assert!(!flag.load(Ordering::Relaxed));
        context.stop();
        assert!(flag.load(Ordering::Relaxed));

        // Idempotent: a handler may stop on every remaining event of a chunk.
        context.stop();
        assert!(flag.load(Ordering::Relaxed));
    }

    #[test]
    fn display_keeps_the_error_context_chain() {
        let err = anyhow::anyhow!("boom").context("while handling MoneyDeposited");
        let reason = StopReason::Failed(Arc::new(err));

        let rendered = reason.to_string();
        assert!(
            rendered.contains("while handling MoneyDeposited"),
            "{rendered}"
        );
        assert!(rendered.contains("boom"), "{rendered}");
    }

    #[test]
    fn only_abnormal_reasons_are_failures() {
        assert!(!StopReason::Shutdown.is_failure());
        assert!(!StopReason::LostOwnership.is_failure());
        // A live bridge whose client disconnected ended normally: reporting it
        // as a failure would page someone every time a browser tab closed.
        assert!(!StopReason::StoppedByHandler.is_failure());
        assert!(StopReason::StoppedByHandler.error().is_none());
        assert!(StopReason::Panicked.is_failure());

        let failed = StopReason::Failed(Arc::new(anyhow::anyhow!("boom")));
        assert!(failed.is_failure());
        assert!(failed.error().is_some());
        assert!(StopReason::Shutdown.error().is_none());
    }

    /// A bitcode failure, from bytes no payload decodes as.
    fn bitcode_failure() -> bitcode::Error {
        bitcode::decode::<String>(&[0xFF, 0xFF, 0xFF]).expect_err("not a bitcode string")
    }

    #[test]
    fn a_decode_error_of_the_delivered_event_is_undecodable() {
        let event = Event {
            id: Ulid::generate(),
            name: "Opened".to_owned(),
            ..Default::default()
        };
        let other = Event {
            id: Ulid::generate(),
            ..event.clone()
        };

        let typed = anyhow::Error::new(DecodeError::new(&event, bitcode_failure()));
        assert!(super::is_undecodable(&typed, &event));
        assert!(
            !super::is_undecodable(&typed, &other),
            "another event's bad payload is this handler's failure, not this event's"
        );

        // Through a context layer, as a failed upcast reports it.
        let upcast = anyhow::Error::new(DecodeError::new(&event, bitcode_failure()))
            .context("failed to upcast `Opened` to `OpenedV2`");
        assert!(super::is_undecodable(&upcast, &event));

        // A `subscription_all` handler's own `decode()`.
        let enum_decode = anyhow::Error::new(FromEventError::Decode {
            id: event.id,
            name: event.name.clone(),
            source: bitcode_failure(),
        });
        assert!(super::is_undecodable(&enum_decode, &event));
        assert!(!super::is_undecodable(&enum_decode, &other));

        let unknown = anyhow::Error::new(FromEventError::UnknownEvent {
            aggregate_type: "Account",
            name: event.name.clone(),
        });
        assert!(!super::is_undecodable(&unknown, &event));
        assert!(!super::is_undecodable(&anyhow::anyhow!("boom"), &event));
    }

    /// A store holding a fixed, pre-written history, so a pass can be run over
    /// real events without a backend. Ephemeral subscriptions only.
    #[derive(Clone)]
    struct History(Arc<Vec<Event>>);

    impl History {
        fn of(count: usize) -> Self {
            Self(Arc::new(
                (0..count)
                    .map(|i| Event {
                        id: Ulid::generate(),
                        aggregate_id: format!("thing-{i}"),
                        aggregate_type: "test/Thing".to_owned(),
                        version: 1,
                        name: "Happened".to_owned(),
                        timestamp: 1,
                        ..Event::default()
                    })
                    .collect(),
            ))
        }
    }

    #[async_trait::async_trait]
    impl Executor for History {
        async fn write(&self, _events: Vec<Event>) -> Result<(), WriteError> {
            unreachable!()
        }
        async fn get_subscriber_cursor(&self, _key: String) -> anyhow::Result<Option<Value>> {
            unreachable!()
        }
        async fn is_subscriber_running(
            &self,
            _key: String,
            _worker_id: Ulid,
        ) -> anyhow::Result<bool> {
            unreachable!()
        }
        async fn upsert_subscriber(&self, _key: String, _worker_id: Ulid) -> anyhow::Result<()> {
            unreachable!()
        }
        async fn acknowledge(
            &self,
            _key: String,
            _worker_id: Ulid,
            _cursor: Value,
            _lag: u64,
        ) -> anyhow::Result<bool> {
            unreachable!()
        }
        async fn read(
            &self,
            _aggregators: Option<Arc<[EventFilter]>>,
            _routing_key: Option<RoutingKey>,
            _tenant: TenantFilter,
            args: Args,
            _to_micros: Option<u64>,
        ) -> anyhow::Result<ReadResult<Event>> {
            Ok(crate::cursor::Reader::new(self.0.as_ref().clone())
                .args(args)
                .execute()?)
        }
        async fn latest_timestamp(
            &self,
            _aggregators: Option<Arc<[EventFilter]>>,
            _routing_key: Option<RoutingKey>,
            _tenant: TenantFilter,
        ) -> anyhow::Result<u64> {
            Ok(self.0.iter().map(|e| e.timestamp).max().unwrap_or(0))
        }
        async fn get_snapshot(
            &self,
            _tenant: String,
            _aggregate_type: String,
            _projection: String,
            _aggregate_revision: String,
            _id: String,
        ) -> anyhow::Result<Option<(Vec<u8>, Value)>> {
            unreachable!()
        }
        async fn save_snapshot(
            &self,
            _tenant: String,
            _aggregate_type: String,
            _projection: String,
            _aggregate_revision: String,
            _id: String,
            _data: Vec<u8>,
            _cursor: Value,
        ) -> anyhow::Result<()> {
            unreachable!()
        }
        async fn delete_snapshot(
            &self,
            _tenant: String,
            _aggregate_type: String,
            _projection: String,
            _id: String,
        ) -> anyhow::Result<()> {
            unreachable!()
        }
    }

    /// Handles `test/Thing`'s `Happened` by logging a line, the way a real
    /// handler's store or index would, so the test sees what a line emitted
    /// from inside a handler carries. Fails the aggregate named in `failing`.
    struct LogsALine {
        failing: Option<&'static str>,
    }

    impl Handler<History> for LogsALine {
        fn handle<'a>(
            &'a self,
            _context: &'a Context<'a, History>,
            event: &'a Event,
        ) -> Pin<Box<dyn Future<Output = anyhow::Result<()>> + Send + 'a>> {
            Box::pin(async move {
                if self.failing == Some(event.aggregate_id.as_str()) {
                    anyhow::bail!("boom");
                }
                tracing::info!("handled");
                Ok(())
            })
        }

        fn aggregate_type(&self) -> &'static str {
            "test/Thing"
        }

        fn event_name(&self) -> &'static str {
            "Happened"
        }
    }

    /// Everything `tracing_subscriber::fmt` writes while the guard lives, as
    /// one string.
    #[derive(Clone, Default)]
    struct Captured(Arc<Mutex<Vec<u8>>>);

    impl std::io::Write for Captured {
        fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
            self.0.lock().unwrap().extend_from_slice(buf);
            Ok(buf.len())
        }
        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }

    impl Captured {
        fn text(&self) -> String {
            String::from_utf8(self.0.lock().unwrap().clone()).unwrap()
        }
    }

    /// Keeps the tests that read a pass's log lines apart from the tests that
    /// run a pass under no subscriber. While a single subscriber is alive,
    /// `tracing` asks the calling thread's dispatcher whether a callsite is
    /// of interest when it registers: a pass on another thread, which has
    /// none, would register the pass's spans as never enabled, and the lines
    /// captured here would lose them.
    static PASS_LOGS: tokio::sync::RwLock<()> = tokio::sync::RwLock::const_new(());

    /// Runs one ephemeral pass over `count` events with [`LogsALine`] under a
    /// `fmt` subscriber filtering at `level`, and returns everything it wrote.
    async fn logged_pass_over(count: usize, level: tracing::Level) -> String {
        logged_pass(count, level, LogsALine { failing: None }, false).await
    }

    async fn logged_pass(
        count: usize,
        level: tracing::Level,
        handler: LogsALine,
        continue_on_error: bool,
    ) -> String {
        let _alone = PASS_LOGS.write().await;
        let captured = Captured::default();
        let writer = captured.clone();
        let subscriber = tracing_subscriber::fmt()
            .with_max_level(level)
            .with_ansi(false)
            .with_writer(move || writer.clone())
            .finish();
        let _guard = tracing::subscriber::set_default(subscriber);

        let mut builder = SubscriptionBuilder::<History>::new("logs")
            .ephemeral()
            .no_retry()
            .handler(handler);
        if continue_on_error {
            builder = builder.continue_on_error();
        }
        builder.run_once(&History::of(count)).await.unwrap();
        captured.text()
    }

    /// A handler failure is reported at ERROR with the event's identity on the
    /// line itself, so under an `info` filter, where the DEBUG event span is
    /// gone, the line still says which event failed.
    #[tokio::test]
    async fn under_an_info_filter_a_failure_still_names_its_event() {
        let handler = LogsALine {
            failing: Some("thing-1"),
        };
        let text = logged_pass(3, tracing::Level::INFO, handler, true).await;
        let failed: Vec<&str> = text
            .lines()
            .filter(|l| l.contains("skipping event"))
            .collect();
        assert_eq!(failed.len(), 1, "{text}");
        let line = failed[0];
        assert!(line.contains("ERROR"), "{line}");
        assert!(line.contains("process{subscription=\"logs\"}"), "{line}");
        assert!(line.contains("aggregate_type=\"test/Thing\""), "{line}");
        assert!(line.contains("aggregate_id=\"thing-1\""), "{line}");
        assert!(line.contains("event=\"Happened\""), "{line}");
        assert!(line.contains("error=boom"), "{line}");
        assert_eq!(
            text.lines().filter(|l| l.contains("handled")).count(),
            2,
            "the other two events were handled:\n{text}"
        );
    }

    /// The event span is DEBUG, so an `info` filter drops it: a line emitted
    /// inside the handler names no event, but still nests under the pass and
    /// carries the subscription, rather than becoming a root event.
    #[tokio::test]
    async fn under_an_info_filter_a_line_keeps_the_subscription_and_names_no_event() {
        let text = logged_pass_over(3, tracing::Level::INFO).await;
        let handled: Vec<&str> = text.lines().filter(|l| l.contains("handled")).collect();
        assert_eq!(handled.len(), 3, "{text}");
        for line in handled {
            assert!(line.contains("process{subscription=\"logs\"}"), "{line}");
            assert!(!line.contains("aggregate_id="), "{line}");
        }
    }

    /// The event being handled is a span of its own, not fields `record`ed
    /// onto the pass-long `process` span: `fmt` appends every `record` to a
    /// span's rendered fields, so the old shape made each line emitted inside
    /// the pass carry every event handled so far, and a `start` worker's lines
    /// grew for as long as it ran. Each line names at most one event, and the
    /// event it names is the one being handled.
    #[tokio::test]
    async fn a_log_line_inside_the_pass_names_only_its_own_event() {
        let text = logged_pass_over(40, tracing::Level::DEBUG).await;
        let handled: Vec<&str> = text.lines().filter(|l| l.contains("handled")).collect();
        assert_eq!(handled.len(), 40, "one line per handled event:\n{text}");
        let mut named = std::collections::BTreeSet::new();
        for line in &handled {
            assert_eq!(
                line.matches("aggregate_id=").count(),
                1,
                "a line names exactly one event: {line}"
            );
            assert!(line.contains("subscription=\"logs\""), "{line}");
            let (_, rest) = line.split_once("aggregate_id=\"").unwrap();
            named.insert(rest.split('"').next().unwrap().to_owned());
        }
        // Reads come back in cursor order, not insertion order, so compare as a
        // set: every event is named by its own line, none twice.
        let expected: std::collections::BTreeSet<String> =
            (0..40).map(|i| format!("thing-{i}")).collect();
        assert_eq!(named, expected, "each line names the event being handled");
        for line in text.lines().filter(|l| l.contains("completed")) {
            assert_eq!(line.matches("aggregate_id=").count(), 1, "{line}");
        }
    }

    /// A store with a history, one subscriber cursor and the dead letters, so
    /// a persisted pass can be run without a backend.
    #[derive(Clone)]
    struct Ledger(Arc<LedgerInner>);

    struct LedgerInner {
        events: Vec<Event>,
        cursor: Mutex<Option<Value>>,
        /// The worker that claimed last: the fence of the acknowledges.
        owner: Mutex<Option<Ulid>>,
        /// How many times a worker asked whether it owns the subscription,
        /// which is once per read of its cursor.
        asked: AtomicUsize,
        dead_letters: Mutex<Vec<DeadLetter>>,
        /// Fired by a test in place of a write (see [`Ledger::wrote`]).
        signal: crate::WriteSignal,
        /// Whether the signal tells of every write (see [`Ledger::heard`]).
        heard: AtomicBool,
        reads: AtomicUsize,
        /// While set, every read fails (see [`Ledger::away`]).
        away: AtomicBool,
        /// While set, the default routing key is not known (see
        /// [`Ledger::unreached`]).
        unreached: AtomicBool,
        /// The stability watermark, in milliseconds; none while zero (see
        /// [`Ledger::stable`]).
        stable: std::sync::atomic::AtomicU64,
        /// The stamp the signal is done with, in milliseconds; the
        /// watermark while zero (see [`Ledger::polled`]).
        polled: std::sync::atomic::AtomicU64,
    }

    impl Ledger {
        /// `count` events of `test/Thing`, `thing-0` first.
        fn of(count: usize) -> Self {
            Self(Arc::new(LedgerInner {
                events: (0..count)
                    .map(|i| Event {
                        id: Ulid::generate(),
                        aggregate_id: format!("thing-{i}"),
                        aggregate_type: "test/Thing".to_owned(),
                        version: 1,
                        name: "Happened".to_owned(),
                        tenant: "acme".to_owned(),
                        timestamp: 1 + i as u64,
                        ..Event::default()
                    })
                    .collect(),
                cursor: Mutex::new(None),
                owner: Mutex::new(None),
                asked: AtomicUsize::new(0),
                dead_letters: Mutex::new(Vec::new()),
                signal: crate::WriteSignal::new(),
                heard: AtomicBool::new(false),
                reads: AtomicUsize::new(0),
                away: AtomicBool::new(false),
                unreached: AtomicBool::new(false),
                stable: Default::default(),
                polled: Default::default(),
            }))
        }

        /// Signals a write of one `name` event of `aggregate_type`, as a
        /// backend does once it committed one.
        fn wrote(&self, aggregate_type: &str, name: &str) {
            let event = Event {
                aggregate_type: aggregate_type.to_owned(),
                name: name.to_owned(),
                ..Event::default()
            };
            self.0.signal.prepare(&[event]).fire();
        }

        fn reads(&self) -> usize {
            self.0.reads.load(Ordering::SeqCst)
        }

        /// How many times a worker read its cursor from the store.
        fn asked(&self) -> usize {
            self.0.asked.load(Ordering::SeqCst)
        }

        /// Another worker claims the subscription.
        fn taken_over(&self) {
            *self.0.owner.lock().unwrap() = Some(Ulid::generate());
        }

        /// Takes the store away, or brings it back: away, its reads fail.
        fn away(&self, away: bool) {
            self.0.away.store(away, Ordering::SeqCst);
        }

        /// Makes the store one that was never reached, as a remote client
        /// built before its server answered: it does not know its default
        /// routing key, `eu` once it does.
        fn unreached(&self, unreached: bool) {
            self.0.unreached.store(unreached, Ordering::SeqCst);
        }

        fn letters(&self) -> Vec<DeadLetter> {
            self.0.dead_letters.lock().unwrap().clone()
        }

        /// The events `filters` let through, by type and id.
        fn matching<'a>(
            &'a self,
            filters: Option<&'a [EventFilter]>,
        ) -> impl Iterator<Item = &'a Event> {
            self.0.events.iter().filter(move |event| {
                filters.is_none_or(|filters| {
                    filters.iter().any(|f| {
                        f.aggregate_type == event.aggregate_type
                            && f.aggregate_id
                                .as_ref()
                                .is_none_or(|id| *id == event.aggregate_id)
                    })
                })
            })
        }

        /// A store whose signal tells of every write.
        fn heard(self) -> Self {
            self.0.heard.store(true, Ordering::SeqCst);
            self
        }

        /// Gives the store a stability watermark, or moves it.
        fn stable(&self, millis: u64) {
            self.0.stable.store(millis, Ordering::SeqCst);
        }

        /// Makes the signal tell of the writes after the fact, as a store
        /// polled for those of other processes does: it is done with the
        /// stamps below `millis`.
        fn polled(&self, millis: u64) {
            self.0.polled.store(millis, Ordering::SeqCst);
        }

        /// Whether the cursor is past every event.
        async fn drained(&self) -> bool {
            let after = self.0.cursor.lock().unwrap().clone();
            self.read(None, None, TenantFilter::All, Args::forward(1, after), None)
                .await
                .unwrap()
                .edges
                .is_empty()
        }
    }

    #[async_trait::async_trait]
    impl Executor for Ledger {
        async fn resolve_default_routing_key(&self) -> anyhow::Result<Option<String>> {
            anyhow::ensure!(
                !self.0.unreached.load(Ordering::SeqCst),
                "the store has not answered yet"
            );
            Ok(None)
        }
        async fn write(&self, _events: Vec<Event>) -> Result<(), WriteError> {
            unreachable!()
        }
        fn write_watch(&self) -> Option<tokio::sync::watch::Receiver<u64>> {
            Some(self.0.signal.subscribe())
        }
        fn hears_every_write(&self) -> bool {
            self.0.heard.load(Ordering::SeqCst)
        }
        async fn stable_timestamp(&self) -> anyhow::Result<Option<u64>> {
            let millis = self.0.stable.load(Ordering::SeqCst);
            Ok((millis > 0).then_some(millis * 1_000))
        }
        async fn heard_timestamp(&self) -> anyhow::Result<Option<u64>> {
            match self.0.polled.load(Ordering::SeqCst) {
                0 => self.stable_timestamp().await,
                millis => Ok(Some(millis * 1_000)),
            }
        }
        fn write_watch_for(
            &self,
            interest: &crate::WriteInterest,
        ) -> Option<tokio::sync::watch::Receiver<u64>> {
            Some(self.0.signal.subscribe_to(interest.clone()))
        }
        async fn get_subscriber_cursor(&self, _key: String) -> anyhow::Result<Option<Value>> {
            Ok(self.0.cursor.lock().unwrap().clone())
        }
        async fn is_subscriber_running(
            &self,
            _key: String,
            worker_id: Ulid,
        ) -> anyhow::Result<bool> {
            self.0.asked.fetch_add(1, Ordering::SeqCst);
            Ok(*self.0.owner.lock().unwrap() == Some(worker_id))
        }
        async fn upsert_subscriber(&self, _key: String, worker_id: Ulid) -> anyhow::Result<()> {
            *self.0.owner.lock().unwrap() = Some(worker_id);
            Ok(())
        }
        async fn acknowledge(
            &self,
            _key: String,
            worker_id: Ulid,
            cursor: Value,
            _lag: u64,
        ) -> anyhow::Result<bool> {
            if *self.0.owner.lock().unwrap() != Some(worker_id) {
                return Ok(false);
            }
            *self.0.cursor.lock().unwrap() = Some(cursor);
            Ok(true)
        }
        async fn read(
            &self,
            aggregators: Option<Arc<[EventFilter]>>,
            _routing_key: Option<RoutingKey>,
            _tenant: TenantFilter,
            args: Args,
            to_micros: Option<u64>,
        ) -> anyhow::Result<ReadResult<Event>> {
            self.0.reads.fetch_add(1, Ordering::SeqCst);
            anyhow::ensure!(!self.0.away.load(Ordering::SeqCst), "the store is away");
            let events = self
                .matching(aggregators.as_deref())
                .filter(|event| to_micros.is_none_or(|bound| event.timestamp_micros() < bound))
                .cloned()
                .collect();
            Ok(crate::cursor::Reader::new(events).args(args).execute()?)
        }
        async fn latest_timestamp(
            &self,
            aggregators: Option<Arc<[EventFilter]>>,
            _routing_key: Option<RoutingKey>,
            _tenant: TenantFilter,
        ) -> anyhow::Result<u64> {
            Ok(self
                .matching(aggregators.as_deref())
                .map(|e| e.timestamp)
                .max()
                .unwrap_or(0))
        }
        async fn get_snapshot(
            &self,
            _tenant: String,
            _aggregate_type: String,
            _projection: String,
            _aggregate_revision: String,
            _id: String,
        ) -> anyhow::Result<Option<(Vec<u8>, Value)>> {
            unreachable!()
        }
        async fn save_snapshot(
            &self,
            _tenant: String,
            _aggregate_type: String,
            _projection: String,
            _aggregate_revision: String,
            _id: String,
            _data: Vec<u8>,
            _cursor: Value,
        ) -> anyhow::Result<()> {
            unreachable!()
        }
        async fn delete_snapshot(
            &self,
            _tenant: String,
            _aggregate_type: String,
            _projection: String,
            _id: String,
        ) -> anyhow::Result<()> {
            unreachable!()
        }
        async fn save_dead_letter(&self, letter: DeadLetter) -> anyhow::Result<()> {
            let mut letters = self.0.dead_letters.lock().unwrap();
            letters.retain(|l| {
                (&l.subscription, l.event_id) != (&letter.subscription, letter.event_id)
            });
            letters.push(letter);
            Ok(())
        }
        async fn dead_letters(&self, key: String, limit: u16) -> anyhow::Result<Vec<DeadLetter>> {
            let letters = self.0.dead_letters.lock().unwrap();
            Ok(letters
                .iter()
                .filter(|l| l.subscription == key)
                .take(limit.into())
                .cloned()
                .collect())
        }
        async fn dead_letter_count(&self, key: String) -> anyhow::Result<u64> {
            let letters = self.0.dead_letters.lock().unwrap();
            Ok(letters.iter().filter(|l| l.subscription == key).count() as u64)
        }
        async fn delete_dead_letter(&self, key: String, event_id: Ulid) -> anyhow::Result<()> {
            let mut letters = self.0.dead_letters.lock().unwrap();
            letters.retain(|l| (&l.subscription, l.event_id) != (&key, event_id));
            Ok(())
        }
    }

    /// Held by a test that runs a pass under no subscriber (see
    /// [`PASS_LOGS`]).
    async fn unlogged() -> tokio::sync::RwLockReadGuard<'static, ()> {
        PASS_LOGS.read().await
    }

    /// The error a [`Flaky`] handler fails with.
    #[derive(Debug, thiserror::Error)]
    #[error("provider refused {0}")]
    struct Refused(String);

    /// Handles `test/Thing`'s `Happened`, failing each aggregate of `failing`
    /// for its first so-many runs, and counting the runs of each.
    #[derive(Clone, Default)]
    struct Flaky {
        failing: Arc<Mutex<std::collections::HashMap<&'static str, u32>>>,
        runs: Arc<Mutex<Vec<String>>>,
    }

    impl Flaky {
        /// `id` fails its first `times` runs.
        fn failing(self, id: &'static str, times: u32) -> Self {
            self.failing.lock().unwrap().insert(id, times);
            self
        }

        fn runs_of(&self, id: &str) -> usize {
            self.runs
                .lock()
                .unwrap()
                .iter()
                .filter(|r| *r == id)
                .count()
        }

        fn builder(&self, key: &str) -> SubscriptionBuilder<Ledger> {
            SubscriptionBuilder::new(key).handler(self.clone())
        }
    }

    impl Handler<Ledger> for Flaky {
        fn handle<'a>(
            &'a self,
            _context: &'a Context<'a, Ledger>,
            event: &'a Event,
        ) -> Pin<Box<dyn Future<Output = anyhow::Result<()>> + Send + 'a>> {
            Box::pin(async move {
                self.runs.lock().unwrap().push(event.aggregate_id.clone());
                let mut failing = self.failing.lock().unwrap();
                if let Some(left) = failing.get_mut(event.aggregate_id.as_str()) {
                    if *left > 0 {
                        *left -= 1;
                        return Err(Refused(event.aggregate_id.clone()).into());
                    }
                }
                Ok(())
            })
        }

        fn aggregate_type(&self) -> &'static str {
            "test/Thing"
        }

        fn event_name(&self) -> &'static str {
            "Happened"
        }
    }

    /// Issue #509: after its retries the event is recorded and passed, and
    /// the events behind it are handled instead of waiting on it.
    #[tokio::test(start_paused = true)]
    async fn an_event_failing_after_its_retries_is_dead_lettered_and_passed() {
        let _unlogged = unlogged().await;
        let store = Ledger::of(3);
        let handler = Flaky::default().failing("thing-1", u32::MAX);
        handler
            .builder("sagas")
            .retry(2)
            .dead_letter()
            .run_once(&store)
            .await
            .expect("the pass goes on past the event");

        assert_eq!(handler.runs_of("thing-1"), 3, "one run and two retries");
        assert_eq!(handler.runs_of("thing-0"), 1);
        assert_eq!(handler.runs_of("thing-2"), 1, "the event behind it ran");
        assert!(store.drained().await, "the event was acknowledged");

        let letters = store.letters();
        assert_eq!(letters.len(), 1);
        let letter = &letters[0];
        let event = &store.0.events[1];
        assert_eq!(letter.subscription, "sagas");
        assert_eq!(letter.event_id, event.id);
        assert_eq!(letter.aggregate_type, "test/Thing");
        assert_eq!(letter.aggregate_id, "thing-1");
        assert_eq!(letter.name, "Happened");
        assert_eq!(letter.tenant, "acme");
        assert_eq!(letter.version, 1);
        assert_eq!(letter.attempts, 3);
        assert_eq!(letter.error, "provider refused thing-1");
        assert_eq!(
            store.dead_letter_count("sagas".to_owned()).await.unwrap(),
            1
        );
    }

    /// Each event has the retries to itself: two failing in a row are both
    /// given up on, where a retried pass would have stopped on the second
    /// with what the first left of the budget.
    #[tokio::test(start_paused = true)]
    async fn events_failing_in_a_row_each_get_their_retries() {
        let _unlogged = unlogged().await;
        let store = Ledger::of(4);
        let handler = Flaky::default()
            .failing("thing-1", u32::MAX)
            .failing("thing-2", u32::MAX);
        handler
            .builder("sagas")
            .retry(2)
            .dead_letter()
            .run_once(&store)
            .await
            .unwrap();

        assert_eq!(handler.runs_of("thing-1"), 3);
        assert_eq!(handler.runs_of("thing-2"), 3);
        assert_eq!(handler.runs_of("thing-3"), 1);
        assert_eq!(store.letters().len(), 2);
        assert!(store.drained().await);
    }

    /// A fault that passes within the retries leaves no dead letter.
    #[tokio::test(start_paused = true)]
    async fn an_event_that_succeeds_on_a_retry_is_not_dead_lettered() {
        let _unlogged = unlogged().await;
        let store = Ledger::of(2);
        let handler = Flaky::default().failing("thing-0", 2);
        handler
            .builder("sagas")
            .retry(2)
            .dead_letter()
            .run_once(&store)
            .await
            .unwrap();

        assert_eq!(handler.runs_of("thing-0"), 3);
        assert!(store.letters().is_empty());
        assert!(store.drained().await);
    }

    /// `Fault::Event`: the error is the event's own, so the retries are
    /// skipped. `Fault::Store`: no event is to blame, so the pass fails as it
    /// does without the mode and nothing is recorded or acknowledged.
    #[tokio::test(start_paused = true)]
    async fn the_fault_hook_short_circuits_the_retries() {
        let _unlogged = unlogged().await;
        let store = Ledger::of(2);
        let handler = Flaky::default().failing("thing-0", u32::MAX);
        handler
            .builder("sagas")
            .retry(5)
            .dead_letter()
            .fault(|err| err.is::<Refused>().then_some(Fault::Event))
            .run_once(&store)
            .await
            .unwrap();
        assert_eq!(handler.runs_of("thing-0"), 1, "no retry");
        assert_eq!(store.letters()[0].attempts, 1);
        assert!(store.drained().await);

        let store = Ledger::of(2);
        let handler = Flaky::default().failing("thing-0", u32::MAX);
        let err = handler
            .builder("sagas")
            .no_retry()
            .dead_letter()
            .fault(|_| Some(Fault::Store))
            // The store's fault fails the pass whatever this says.
            .continue_on_error()
            .run_once(&store)
            .await
            .expect_err("a store fault fails the pass");
        assert!(err.is::<Refused>(), "{err:#}");
        assert!(store.letters().is_empty(), "never dead-lettered");
        assert!(!store.drained().await, "the event is not acknowledged");
        assert_eq!(handler.runs_of("thing-1"), 0);
    }

    /// Without retries the first failure gives the event up.
    #[tokio::test]
    async fn without_retries_the_first_failure_is_dead_lettered() {
        let _unlogged = unlogged().await;
        let store = Ledger::of(1);
        let handler = Flaky::default().failing("thing-0", u32::MAX);
        handler
            .builder("sagas")
            .no_retry()
            .dead_letter()
            .run_once(&store)
            .await
            .unwrap();
        assert_eq!(handler.runs_of("thing-0"), 1);
        assert_eq!(store.letters()[0].attempts, 1);
    }

    /// A shutdown during the back-off stops the worker at the failing event:
    /// not acknowledged, not dead-lettered, and reported as a shutdown.
    #[tokio::test(start_paused = true)]
    async fn a_shutdown_during_the_back_off_leaves_the_event_in_place() {
        let _unlogged = unlogged().await;
        let store = Ledger::of(2);
        let handler = Flaky::default().failing("thing-1", u32::MAX);
        let subscription = handler
            .builder("sagas")
            .retry(30)
            .dead_letter()
            .start(&store)
            .await
            .unwrap();
        while handler.runs_of("thing-1") < 2 {
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        subscription.stop();
        let reason = subscription.stopped().await;
        assert!(matches!(reason, StopReason::Shutdown), "{reason}");
        assert!(store.letters().is_empty());
        assert!(!store.drained().await, "the failing event is still ahead");
        let after = store.0.cursor.lock().unwrap().clone();
        assert!(after.is_some(), "the event before it was acknowledged");
    }

    /// Redelivery runs the one event again: a failure leaves the dead letter,
    /// a success removes it.
    #[tokio::test(start_paused = true)]
    async fn redeliver_runs_the_event_again_and_removes_the_dead_letter() {
        let _unlogged = unlogged().await;
        let store = Ledger::of(3);
        // One run in the pass, one in the first redelivery.
        let handler = Flaky::default().failing("thing-1", 2);
        handler
            .builder("sagas")
            .no_retry()
            .dead_letter()
            .run_once(&store)
            .await
            .unwrap();
        let letters = store.dead_letters("sagas".to_owned(), 10).await.unwrap();
        assert_eq!(letters.len(), 1);

        let err = handler
            .builder("sagas")
            .redeliver(&store, &letters[0])
            .await
            .expect_err("the handler still fails");
        assert!(err.is::<Refused>(), "{err:#}");
        assert_eq!(store.letters().len(), 1, "the dead letter stays");

        handler
            .builder("sagas")
            .redeliver(&store, &letters[0])
            .await
            .expect("the handler succeeds now");
        assert!(store.letters().is_empty());
        assert_eq!(handler.runs_of("thing-1"), 3);
        assert_eq!(handler.runs_of("thing-0"), 1, "no other event ran again");

        // Another subscription's dead letter is refused.
        let err = handler
            .builder("other")
            .redeliver(&store, &letters[0])
            .await
            .expect_err("not this subscription's");
        assert!(err.to_string().contains("belongs to subscription sagas"));
    }

    /// The mode is refused up front where it could not record anything: an
    /// ephemeral subscription, and an executor that keeps no dead letters.
    #[tokio::test]
    async fn dead_lettering_is_refused_where_nothing_can_be_recorded() {
        let _unlogged = unlogged().await;
        let err = Flaky::default()
            .builder("sagas")
            .ephemeral()
            .dead_letter()
            .run_once(&Ledger::of(1))
            .await
            .expect_err("an ephemeral subscription writes nothing");
        assert!(err.to_string().contains("ephemeral"), "{err:#}");

        let err = SubscriptionBuilder::<History>::new("sagas")
            .dead_letter()
            .run_once(&History::of(1))
            .await
            .expect_err("History keeps no dead letters");
        assert!(
            format!("{err:#}").contains("dead letters are not supported"),
            "{err:#}"
        );
    }

    /// A long error chain is cut at a character boundary.
    #[tokio::test]
    async fn a_dead_letter_error_is_truncated() {
        let store = Ledger::of(1);
        let builder = SubscriptionBuilder::<Ledger>::new("sagas");
        let err = anyhow::anyhow!("é".repeat(super::MAX_DEAD_LETTER_ERROR_LEN));
        builder
            .save_dead_letter(&store, &store.0.events[0], &err, 1)
            .await
            .unwrap();
        let error = &store.letters()[0].error;
        assert!(error.len() <= super::MAX_DEAD_LETTER_ERROR_LEN);
        assert!(error.len() >= super::MAX_DEAD_LETTER_ERROR_LEN - 1);
        assert!(error.chars().all(|c| c == 'é'));
    }

    /// Issue #531: a write wakes the subscriptions that follow one of its
    /// events, and no other.
    #[tokio::test(start_paused = true)]
    async fn a_write_the_subscription_does_not_follow_starts_no_pass() {
        let _unlogged = unlogged().await;
        let store = Ledger::of(0);
        let subscription = Flaky::default()
            .builder("sagas")
            .poll_interval(Duration::from_secs(3600))
            .start(&store)
            .await
            .unwrap();
        tokio::time::sleep(Duration::from_millis(10)).await;
        assert_eq!(store.reads(), 1, "the pass of the start");

        store.wrote("test/Other", "Happened");
        store.wrote("test/Thing", "Renamed");
        tokio::time::sleep(Duration::from_millis(10)).await;
        assert_eq!(store.reads(), 1, "neither write holds a followed event");

        store.wrote("test/Thing", "Happened");
        tokio::time::sleep(Duration::from_millis(10)).await;
        assert_eq!(store.reads(), 2, "a followed event starts a pass");

        subscription.shutdown().await.unwrap();
    }

    /// Issue #610: a subscription left to its default polls a store whose
    /// signal tells of every write far less often, is woken by a write all
    /// the same, and polls as often as it is told when it is told.
    #[tokio::test(start_paused = true)]
    async fn a_store_that_hears_every_write_is_polled_far_less_often() {
        let _unlogged = unlogged().await;
        const QUIET: Duration = Duration::from_secs(20);
        let cases = [
            (Ledger::of(0), None, 20),
            (Ledger::of(0).heard(), None, 4),
            (Ledger::of(0).heard(), Some(Duration::from_secs(2)), 10),
        ];
        for (store, told, polls) in cases {
            let mut builder = Flaky::default().builder("sagas");
            if let Some(interval) = told {
                builder = builder.poll_interval(interval);
            }
            let subscription = builder.start(&store).await.unwrap();
            tokio::time::sleep(Duration::from_millis(10)).await;
            assert_eq!(store.reads(), 1, "the pass of the start");

            tokio::time::sleep(QUIET).await;
            assert_eq!(store.reads(), 1 + polls, "told {told:?}");

            store.wrote("test/Thing", "Happened");
            tokio::time::sleep(Duration::from_millis(10)).await;
            assert_eq!(store.reads(), 2 + polls, "a write starts a pass at once");

            subscription.shutdown().await.unwrap();
        }
    }

    /// Issue #629: a pass reads its cursor from the store once and goes on
    /// from the one it acknowledged, chunk after chunk; told to, it reads
    /// it before every chunk as it did.
    #[tokio::test]
    async fn a_backlog_is_drained_at_one_read_of_the_cursor() {
        let _unlogged = unlogged().await;
        // Five chunks of two, and the read that finds nothing left.
        for (reread, asked) in [(false, 1), (true, 6)] {
            let store = Ledger::of(10);
            let handler = Flaky::default();
            let mut builder = handler.builder("sagas").chunk_size(2);
            if reread {
                builder = builder.reread_cursor();
            }
            builder.run_once(&store).await.unwrap();

            assert_eq!(handler.runs.lock().unwrap().len(), 10);
            assert!(store.drained().await);
            assert_eq!(store.asked(), asked, "reread {reread}");
        }
    }

    /// Issue #629: a pass a write started reads no cursor from the store,
    /// one the poll interval started does.
    #[tokio::test(start_paused = true)]
    async fn only_a_polled_pass_reads_the_cursor_from_the_store() {
        let _unlogged = unlogged().await;
        let store = Ledger::of(3).heard();
        let subscription = Flaky::default()
            .builder("sagas")
            .poll_interval(Duration::from_secs(60))
            .start(&store)
            .await
            .unwrap();
        tokio::time::sleep(Duration::from_millis(10)).await;
        assert_eq!((store.asked(), store.reads()), (1, 1), "the first pass");

        store.wrote("test/Thing", "Happened");
        tokio::time::sleep(Duration::from_millis(10)).await;
        assert_eq!((store.asked(), store.reads()), (1, 2), "a write's pass");

        tokio::time::sleep(Duration::from_secs(60)).await;
        assert_eq!((store.asked(), store.reads()), (2, 3), "a polled pass");

        subscription.shutdown().await.unwrap();
    }

    /// Issue #629: the pass after a failed one reads the cursor from the
    /// store again.
    #[tokio::test(start_paused = true)]
    async fn a_failed_pass_forgets_the_cursor_it_held() {
        let _unlogged = unlogged().await;
        let store = Ledger::of(3);
        let handler = Flaky::default().failing("thing-1", 1);
        handler
            .builder("sagas")
            .ack_every(1)
            .run_once(&store)
            .await
            .unwrap();

        assert_eq!(handler.runs_of("thing-0"), 1, "acknowledged before");
        assert_eq!(handler.runs_of("thing-1"), 2);
        assert_eq!(store.asked(), 2, "the pass and its retry");
    }

    /// Issue #629: a replaced worker that goes on from the cursor it holds
    /// handles what it reads until its acknowledge is refused; one that
    /// reads its cursor before every chunk handles nothing.
    #[tokio::test(start_paused = true)]
    async fn a_replaced_worker_stops_at_the_acknowledge_that_is_refused() {
        let _unlogged = unlogged().await;
        for (reread, handled) in [(false, 2), (true, 0)] {
            // Nothing is stable yet: the worker claims, reads nothing and
            // looks again by itself.
            let store = Ledger::of(5).heard();
            store.stable(1);
            let handler = Flaky::default();
            let mut builder = handler
                .builder("sagas")
                .ack_every(2)
                .poll_interval(Duration::from_secs(3600));
            if reread {
                builder = builder.reread_cursor();
            }
            let subscription = builder.start(&store).await.unwrap();
            tokio::time::sleep(Duration::from_millis(10)).await;

            store.taken_over();
            store.stable(60_000);

            assert!(matches!(
                subscription.stopped().await,
                StopReason::LostOwnership
            ));
            assert_eq!(
                handler.runs.lock().unwrap().len(),
                handled,
                "reread {reread}"
            );
            assert!(
                store.0.cursor.lock().unwrap().is_none(),
                "nothing is acknowledged over the new worker"
            );
        }
    }

    /// Issue #629: a replaced worker with nothing to handle learns it at
    /// the next pass its poll interval starts.
    #[tokio::test(start_paused = true)]
    async fn a_replaced_worker_at_rest_stops_within_a_poll_interval() {
        let _unlogged = unlogged().await;
        let store = Ledger::of(0).heard();
        let subscription = Flaky::default()
            .builder("sagas")
            .start(&store)
            .await
            .unwrap();
        tokio::time::sleep(Duration::from_millis(10)).await;

        store.taken_over();
        // A wake that brings nothing asks nothing.
        store.wrote("test/Thing", "Happened");
        tokio::time::sleep(Duration::from_millis(10)).await;
        assert!(subscription.stop_reason().is_none());

        tokio::time::sleep(super::HEARD_POLL_INTERVAL).await;
        assert!(matches!(
            subscription.stop_reason(),
            Some(StopReason::LostOwnership)
        ));
    }

    /// Issue #630: told not to, a worker polls a store whose signal tells
    /// of every write never, and any other store as it did.
    #[tokio::test(start_paused = true)]
    async fn a_store_that_hears_every_write_is_not_polled_when_told_not_to() {
        let _unlogged = unlogged().await;
        const QUIET: Duration = Duration::from_secs(3600);
        for (store, polls) in [(Ledger::of(0).heard(), 0), (Ledger::of(0), 3600)] {
            let subscription = Flaky::default()
                .builder("sagas")
                .no_fallback_poll()
                .start(&store)
                .await
                .unwrap();
            tokio::time::sleep(Duration::from_millis(10)).await;
            assert_eq!(store.reads(), 1, "the pass of the start");

            tokio::time::sleep(QUIET).await;
            assert_eq!(store.reads(), 1 + polls);

            store.wrote("test/Thing", "Happened");
            tokio::time::sleep(Duration::from_millis(10)).await;
            assert_eq!(store.reads(), 2 + polls, "a write starts a pass at once");

            // The price: at rest, a replaced worker is not told.
            store.taken_over();
            tokio::time::sleep(Duration::from_secs(60)).await;
            assert_eq!(subscription.stop_reason().is_none(), polls == 0);
        }
    }

    /// Issue #630: a pass that failed and that nothing else follows is
    /// tried again one interval later, by a worker that does not poll too.
    #[tokio::test(start_paused = true)]
    async fn a_failed_pass_is_tried_again_by_a_worker_that_does_not_poll() {
        let _unlogged = unlogged().await;
        let store = Ledger::of(0).heard();
        let subscription = Flaky::default()
            .builder("sagas")
            .no_retry()
            .continue_on_error()
            .no_fallback_poll()
            .start(&store)
            .await
            .unwrap();
        tokio::time::sleep(Duration::from_secs(60)).await;
        assert_eq!(store.reads(), 1, "the pass of the start");

        store.away(true);
        store.wrote("test/Thing", "Happened");
        tokio::time::sleep(Duration::from_millis(10)).await;
        assert_eq!(store.reads(), 2, "the pass of the write, which failed");
        // One try an interval, not one for each tick sat out.
        tokio::time::sleep(super::HEARD_POLL_INTERVAL * 3).await;
        assert_eq!(store.reads(), 5);

        store.away(false);
        tokio::time::sleep(super::HEARD_POLL_INTERVAL).await;
        let back = store.reads();
        tokio::time::sleep(Duration::from_secs(3600)).await;
        assert_eq!(store.reads(), back, "at rest again");
        assert!(subscription.stop_reason().is_none());
        subscription.shutdown().await.unwrap();
    }

    /// Issue #630: no interval a caller can name panics the worker's timer.
    #[tokio::test(start_paused = true)]
    async fn a_poll_interval_out_of_a_timer_s_range_is_kept_within_it() {
        let _unlogged = unlogged().await;
        for interval in [Duration::ZERO, Duration::MAX] {
            let store = Ledger::of(0);
            let subscription = Flaky::default()
                .builder("sagas")
                .poll_interval(interval)
                .start(&store)
                .await
                .unwrap();
            tokio::time::sleep(Duration::from_millis(10)).await;
            assert!(store.reads() >= 1);
            assert!(subscription.stop_reason().is_none(), "{interval:?}");
            subscription.shutdown().await.unwrap();
        }
    }

    /// Issue #531: with a `coalesce` window the writes of a burst are
    /// handled by one pass, and a write after a quiet time by one at once.
    #[tokio::test(start_paused = true)]
    async fn a_burst_of_writes_within_the_coalesce_window_is_one_pass() {
        let _unlogged = unlogged().await;
        let store = Ledger::of(0);
        let subscription = Flaky::default()
            .builder("sagas")
            .poll_interval(Duration::from_secs(3600))
            .coalesce(Duration::from_millis(50))
            .start(&store)
            .await
            .unwrap();
        tokio::time::sleep(Duration::from_millis(1)).await;
        assert_eq!(store.reads(), 1, "the pass of the start");

        for _ in 0..5 {
            store.wrote("test/Thing", "Happened");
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        assert_eq!(store.reads(), 1, "the window is not over");
        tokio::time::sleep(Duration::from_millis(30)).await;
        assert_eq!(store.reads(), 2, "one pass for the five writes");

        tokio::time::sleep(Duration::from_millis(200)).await;
        assert_eq!(store.reads(), 2);
        store.wrote("test/Thing", "Happened");
        tokio::time::sleep(Duration::from_millis(1)).await;
        assert_eq!(store.reads(), 3, "an idle subscription is woken at once");

        // The window does not hold a shutdown back.
        store.wrote("test/Thing", "Happened");
        subscription.shutdown().await.unwrap();
    }

    /// Handles `test/Thing`'s `Happened` and never returns from `on`.
    struct Stuck {
        on: &'static str,
        entered: Arc<tokio::sync::Notify>,
    }

    impl Handler<Ledger> for Stuck {
        fn handle<'a>(
            &'a self,
            _context: &'a Context<'a, Ledger>,
            event: &'a Event,
        ) -> Pin<Box<dyn Future<Output = anyhow::Result<()>> + Send + 'a>> {
            Box::pin(async move {
                if event.aggregate_id == self.on {
                    self.entered.notify_one();
                    std::future::pending::<()>().await;
                }
                Ok(())
            })
        }

        fn aggregate_type(&self) -> &'static str {
            "test/Thing"
        }

        fn event_name(&self) -> &'static str {
            "Happened"
        }
    }

    /// Issue #583: the newest event of the store is not one the subscription
    /// follows, most of the time. It must not count: a subscription at the
    /// newest event it follows is not behind.
    #[tokio::test]
    async fn an_event_the_subscription_does_not_follow_puts_it_behind_nothing() {
        let _unlogged = unlogged().await;
        let store = Ledger::of(2);
        let mut events = store.0.events.clone();
        events.push(Event {
            id: Ulid::generate(),
            aggregate_id: "other-0".to_owned(),
            aggregate_type: "test/Other".to_owned(),
            version: 1,
            name: "Happened".to_owned(),
            timestamp: 5_000,
            ..Event::default()
        });
        let store = Ledger(Arc::new(LedgerInner {
            events,
            cursor: Mutex::new(None),
            owner: Mutex::new(None),
            asked: AtomicUsize::new(0),
            dead_letters: Mutex::new(Vec::new()),
            signal: crate::WriteSignal::new(),
            heard: AtomicBool::new(false),
            reads: AtomicUsize::new(0),
            away: AtomicBool::new(false),
            unreached: AtomicBool::new(false),
            stable: Default::default(),
            polled: Default::default(),
        }));
        let mut builder = Flaky::default().builder("sagas");

        let lag = builder.lag(&store).await.unwrap();
        assert_eq!(
            lag,
            Lag {
                behind: 1,
                pending_since: Some(1)
            },
            "nothing acknowledged: behind by the two events it follows"
        );

        builder.run_once(&store).await.unwrap();
        let lag = builder.lag(&store).await.unwrap();
        assert_eq!(lag, Lag::default());
        assert!(lag.is_caught_up());
        assert_eq!(lag.waiting(), Duration::ZERO);
    }

    /// Issue #583: a handler that never returns acknowledges nothing, so the
    /// lag of the last acknowledgement stays small for good. Asked of the
    /// handle, the event in hand shows as waiting.
    #[tokio::test(start_paused = true)]
    async fn the_handle_says_how_far_behind_a_stuck_handler_is() {
        let _unlogged = unlogged().await;
        let store = Ledger::of(4);
        let entered = Arc::new(tokio::sync::Notify::new());
        let subscription = SubscriptionBuilder::new("sagas")
            .handler(Stuck {
                on: "thing-1",
                entered: entered.clone(),
            })
            .ack_every(1)
            .shutdown_grace(Duration::from_millis(10))
            .start(&store)
            .await
            .unwrap();
        entered.notified().await;

        let lag = subscription.lag().await.unwrap();
        assert_eq!(
            lag,
            Lag {
                behind: 3,
                pending_since: Some(2)
            },
            "the cursor is at thing-0 (1 s), thing-1 (2 s) waits, the newest is at 4 s"
        );
        assert!(!lag.is_caught_up());
        assert!(lag.waiting() > Duration::from_secs(3600), "written in 1970");

        subscription.shutdown().await.unwrap();
    }

    /// Issue #583: a subscription that stopped says nothing any more; built
    /// again, it is asked how far behind it was left.
    #[tokio::test]
    async fn a_stopped_subscription_is_asked_from_its_builder() {
        let _unlogged = unlogged().await;
        let store = Ledger::of(3);
        let handler = Flaky::default().failing("thing-1", 1);
        let mut builder = handler.builder("sagas").no_retry();
        builder.run_once(&store).await.expect_err("thing-1 fails");

        assert_eq!(
            builder.lag(&store).await.unwrap(),
            Lag {
                behind: 2,
                pending_since: Some(2)
            }
        );

        builder.run_once(&store).await.unwrap();
        assert_eq!(builder.lag(&store).await.unwrap(), Lag::default());
    }

    /// An ephemeral subscription keeps its cursor to itself, and its handle
    /// reads it there.
    #[tokio::test(start_paused = true)]
    async fn an_ephemeral_subscription_is_asked_from_its_own_cursor() {
        let _unlogged = unlogged().await;
        let store = Ledger::of(3);
        let entered = Arc::new(tokio::sync::Notify::new());
        let subscription = SubscriptionBuilder::new("bridge")
            .handler(Stuck {
                on: "thing-2",
                entered: entered.clone(),
            })
            .ack_every(1)
            .ephemeral()
            .shutdown_grace(Duration::from_millis(10))
            .start(&store)
            .await
            .unwrap();
        entered.notified().await;

        assert!(store.0.cursor.lock().unwrap().is_none(), "nothing stored");
        assert_eq!(
            subscription.lag().await.unwrap(),
            Lag {
                behind: 1,
                pending_since: Some(3)
            }
        );

        subscription.shutdown().await.unwrap();
    }

    /// Issue #626: the worker tells how far it got as it acknowledges, and
    /// what waits for it to pass an event reads nothing.
    #[tokio::test(start_paused = true)]
    async fn a_worker_tells_how_far_it_got_without_a_read() {
        let _unlogged = unlogged().await;
        let store = Ledger::of(4);
        let entered = Arc::new(tokio::sync::Notify::new());
        let subscription = SubscriptionBuilder::new("sagas")
            .handler(Stuck {
                on: "thing-2",
                entered: entered.clone(),
            })
            .ack_every(1)
            .shutdown_grace(Duration::from_millis(10))
            .start(&store)
            .await
            .unwrap();
        entered.notified().await;
        let reads = store.reads();

        assert_eq!(
            *subscription.progress().borrow(),
            Progress {
                acknowledged: Some(2_000_000),
                handled_before: 2_000_000,
            },
            "thing-1 (2 s) is acknowledged, and another event of its stamp could follow"
        );
        subscription.handled_through(1_000_000).await.unwrap();
        tokio::time::timeout(
            Duration::from_secs(60),
            subscription.handled_through(2_000_000),
        )
        .await
        .expect_err("thing-2 never returns");
        assert_eq!(store.reads(), reads, "asking reads nothing");

        subscription.stop();
        let reason = subscription.handled_through(3_000_000).await.unwrap_err();
        assert!(matches!(reason, StopReason::Shutdown), "{reason}");
    }

    /// Issue #626: on a store that stamps each write apart, the end of a
    /// pass that left nothing puts the worker past its cursor's event.
    #[tokio::test(start_paused = true)]
    async fn a_drained_pass_is_past_the_event_of_its_cursor() {
        let _unlogged = unlogged().await;
        let store = Ledger::of(3);
        let subscription = Flaky::default()
            .builder("sagas")
            .start(&store)
            .await
            .unwrap();

        subscription.handled_through(3_000_000).await.unwrap();
        assert_eq!(
            *subscription.progress().borrow(),
            Progress {
                acknowledged: Some(3_000_000),
                handled_before: 3_000_001,
            }
        );
        // Nothing says the store holds no event stamped later.
        tokio::time::timeout(
            Duration::from_secs(60),
            subscription.handled_through(4_000_000),
        )
        .await
        .expect_err("no event past 3 s was handled");

        subscription.shutdown().await.unwrap();
    }

    /// Issue #626: under a stability watermark a pass that left nothing
    /// below it says so, whether or not it found an event, and the events
    /// held back are passed once the watermark lets them through.
    #[tokio::test(start_paused = true)]
    async fn a_pass_under_a_watermark_is_past_all_below_it() {
        let _unlogged = unlogged().await;
        let store = Ledger::of(3);
        store.stable(2_500);
        let subscription = Flaky::default()
            .builder("sagas")
            .start(&store)
            .await
            .unwrap();

        subscription.handled_through(2_499_000).await.unwrap();
        assert_eq!(
            *subscription.progress().borrow(),
            Progress {
                acknowledged: Some(2_000_000),
                handled_before: 2_500_000,
            }
        );
        {
            let waiting = subscription.handled_through(3_000_000);
            tokio::pin!(waiting);
            tokio::time::timeout(Duration::from_secs(1), &mut waiting)
                .await
                .expect_err("thing-2 (3 s) is above the watermark");

            store.stable(10_000);
            waiting.await.unwrap();
        }
        subscription.handled_through(9_999_000).await.unwrap();

        subscription.shutdown().await.unwrap();
    }

    /// Issue #626: a subscription whose events stopped coming is asked
    /// about an event it does not follow. Over a store that tells of every
    /// write, its worker at rest is past it as soon as the watermark is,
    /// with no pass and no read.
    #[tokio::test(start_paused = true)]
    async fn a_worker_at_rest_is_past_what_it_does_not_follow() {
        let _unlogged = unlogged().await;
        let store = Ledger::of(2).heard();
        store.stable(5_000);
        let subscription = Flaky::default()
            .builder("sagas")
            .poll_interval(Duration::from_secs(3600))
            .start(&store)
            .await
            .unwrap();
        settle().await;
        let reads = store.reads();

        // An event of another aggregate lands at 7 s: no pass follows.
        store.wrote("test/Other", "Happened");
        {
            let waiting = subscription.handled_through(7_000_000);
            tokio::pin!(waiting);
            tokio::time::timeout(Duration::from_secs(1), &mut waiting)
                .await
                .expect_err("the watermark is at 5 s");
            store.stable(7_001);
            waiting.await.unwrap();
        }
        assert_eq!(store.reads(), reads, "no pass and no read");
        assert_eq!(
            subscription.progress().borrow().handled_before,
            5_000_000,
            "the worker told nothing more"
        );

        // A write it follows ends the rest until its pass is over.
        store.stable(20_000);
        store.wrote("test/Thing", "Happened");
        assert!(matches!(subscription.rest(8_000_000).await, Rest::Busy));
        subscription.handled_through(8_000_000).await.unwrap();
        assert_eq!(subscription.progress().borrow().handled_before, 20_000_000);

        subscription.shutdown().await.unwrap();
    }

    /// Issue #627: a store polled for the writes of other processes tells
    /// of an event after it is stable. A worker at rest is past a stamp
    /// once the poll read up to it, not once the watermark is: an event
    /// between the two may be one it follows and was not woken for yet.
    #[tokio::test(start_paused = true)]
    async fn a_worker_at_rest_waits_for_what_the_signal_is_done_with() {
        let _unlogged = unlogged().await;
        let store = Ledger::of(2).heard();
        store.stable(5_000);
        store.polled(5_000);
        let subscription = Flaky::default()
            .builder("sagas")
            .poll_interval(Duration::from_secs(3600))
            .start(&store)
            .await
            .unwrap();
        settle().await;
        let reads = store.reads();

        // The watermark goes on, the poll has yet to.
        store.stable(9_000);
        {
            let waiting = subscription.handled_through(7_000_000);
            tokio::pin!(waiting);
            tokio::time::timeout(Duration::from_secs(1), &mut waiting)
                .await
                .expect_err("the poll read up to 5 s");
            store.polled(7_001);
            waiting.await.unwrap();
        }
        assert_eq!(store.reads(), reads, "no pass and no read");

        subscription.shutdown().await.unwrap();
    }

    /// Issue #626: without a watermark, a worker at rest over a store that
    /// tells of every write has handled all there is.
    #[tokio::test(start_paused = true)]
    async fn a_worker_at_rest_over_an_embedded_store_is_past_all_of_it() {
        let _unlogged = unlogged().await;
        let heard = Ledger::of(2).heard();
        let subscription = Flaky::default()
            .builder("sagas")
            .start(&heard)
            .await
            .unwrap();
        settle().await;
        subscription.handled_through(60_000_000).await.unwrap();
        subscription.shutdown().await.unwrap();

        // A store another process may write to is not known to be quiet.
        let shared = Ledger::of(2);
        let subscription = Flaky::default()
            .builder("sagas")
            .start(&shared)
            .await
            .unwrap();
        settle().await;
        assert!(matches!(subscription.rest(60_000_000).await, Rest::Busy));
        subscription.shutdown().await.unwrap();
    }

    /// Lets the worker run up to its next wait.
    async fn settle() {
        tokio::time::sleep(Duration::from_millis(10)).await;
    }

    /// The tries of the run of trouble `state` shows, `None` when running.
    fn attempts(state: &State) -> Option<u32> {
        match state {
            State::Running => None,
            State::Restarting { attempts, .. } => Some(*attempts),
            State::Stopped(reason) => panic!("stopped: {reason}"),
        }
    }

    /// Issue #583: a pass that fails past its retries ends an unsupervised
    /// worker. Supervised, it goes on at the event that failed: nothing is
    /// skipped, nothing handled twice, and the state says it meanwhile.
    #[tokio::test(start_paused = true)]
    async fn a_supervised_worker_goes_on_at_the_event_that_failed() {
        let _unlogged = unlogged().await;
        let store = Ledger::of(3);
        let handler = Flaky::default().failing("thing-1", 1);
        let subscription = handler
            .builder("sagas")
            .no_retry()
            .supervised()
            .start(&store)
            .await
            .unwrap();
        assert!(subscription.state().is_running());

        settle().await;
        let State::Restarting {
            error,
            since,
            attempts,
        } = subscription.state()
        else {
            panic!("{}", subscription.state())
        };
        assert_eq!(error.to_string(), "provider refused thing-1");
        assert!(since > 0);
        assert_eq!(attempts, 1);
        assert!(subscription.stop_reason().is_none(), "it did not stop");

        tokio::time::sleep(Duration::from_secs(1)).await;
        assert!(subscription.state().is_running());
        assert!(store.drained().await);
        assert_eq!(handler.runs_of("thing-0"), 1);
        assert_eq!(handler.runs_of("thing-1"), 2);
        assert_eq!(handler.runs_of("thing-2"), 1);

        subscription.stop();
        subscription.stopped().await;
        assert!(matches!(
            subscription.state(),
            State::Stopped(StopReason::Shutdown)
        ));
    }

    /// Issue #600: a store that was never reached fails the start of a
    /// worker. Supervised, the worker starts all the same, says so, and
    /// handles its first event once the store answers.
    #[tokio::test(start_paused = true)]
    async fn a_supervised_worker_starts_before_its_store_answers() {
        let _unlogged = unlogged().await;
        let store = Ledger::of(2);
        store.unreached(true);
        let handler = Flaky::default();
        let Err(err) = handler.builder("sagas").no_retry().start(&store).await else {
            panic!("an unsupervised worker does not start")
        };
        assert_eq!(err.to_string(), "the store has not answered yet");

        let subscription = handler
            .builder("sagas")
            .no_retry()
            .continue_on_error()
            .supervised()
            .start(&store)
            .await
            .unwrap();
        settle().await;
        let State::Restarting { error, .. } = subscription.state() else {
            panic!("{}", subscription.state())
        };
        assert_eq!(error.to_string(), "the store has not answered yet");
        assert_eq!(attempts(&subscription.state()), Some(1));
        subscription.lag().await.expect_err("nothing to ask yet");
        assert_eq!(store.reads(), 0);

        tokio::time::sleep(Duration::from_secs(1)).await;
        assert_eq!(attempts(&subscription.state()), Some(2), "still away");

        store.unreached(false);
        tokio::time::sleep(Duration::from_secs(2)).await;
        assert!(subscription.state().is_running());
        assert!(store.drained().await);
        assert_eq!(handler.runs_of("thing-0"), 1);
        assert_eq!(handler.runs_of("thing-1"), 1);
        assert_eq!(subscription.lag().await.unwrap(), Lag::default());

        subscription.shutdown().await.unwrap();
    }

    /// Issue #628: a store that was never reached does not know yet that it
    /// hears every write (a remote client learns it from its server). The
    /// worker started meanwhile polls it far less often once it answers.
    #[tokio::test(start_paused = true)]
    async fn a_worker_started_before_its_store_answers_learns_that_it_hears() {
        let _unlogged = unlogged().await;
        let store = Ledger::of(0);
        store.unreached(true);
        let subscription = Flaky::default()
            .builder("sagas")
            .no_retry()
            .supervised()
            .start(&store)
            .await
            .unwrap();
        settle().await;
        assert!(!subscription.state().is_running());

        store.0.heard.store(true, Ordering::SeqCst);
        store.unreached(false);
        tokio::time::sleep(Duration::from_secs(2)).await;
        assert!(subscription.state().is_running());
        let reads = store.reads();

        tokio::time::sleep(Duration::from_secs(20)).await;
        assert_eq!(store.reads() - reads, 4, "a poll every 5 s");

        store.wrote("test/Thing", "Happened");
        tokio::time::sleep(Duration::from_millis(10)).await;
        assert_eq!(store.reads() - reads, 5, "a write starts a pass at once");

        subscription.shutdown().await.unwrap();
    }

    /// Issue #583: an event still poison after a restart is the same run of
    /// trouble, waited for longer each time, not a new one at each restart.
    #[tokio::test(start_paused = true)]
    async fn a_worker_failing_again_at_once_waits_longer_and_counts_on() {
        let _unlogged = unlogged().await;
        let store = Ledger::of(1);
        let handler = Flaky::default().failing("thing-0", 3);
        let subscription = handler
            .builder("sagas")
            .no_retry()
            .supervised()
            .start(&store)
            .await
            .unwrap();

        // Fails at 0 s, 1 s and 3 s; passes at 7 s.
        settle().await;
        assert_eq!(attempts(&subscription.state()), Some(1));
        tokio::time::sleep(Duration::from_secs(1)).await;
        assert_eq!(attempts(&subscription.state()), Some(2));
        tokio::time::sleep(Duration::from_millis(1500)).await;
        assert_eq!(attempts(&subscription.state()), Some(2), "2 s, not 1 s");
        tokio::time::sleep(Duration::from_millis(500)).await;
        assert_eq!(attempts(&subscription.state()), Some(3));
        tokio::time::sleep(Duration::from_millis(3500)).await;
        assert_eq!(attempts(&subscription.state()), Some(3), "4 s");
        assert_eq!(handler.runs_of("thing-0"), 3);
        tokio::time::sleep(Duration::from_millis(500)).await;
        assert!(subscription.state().is_running());
        assert_eq!(handler.runs_of("thing-0"), 4);
        assert!(store.drained().await);

        subscription.shutdown().await.unwrap();
    }

    /// Issue #583: trouble that comes back soon after a restart counts on,
    /// with the delay it grew; once the worker went on for the longest
    /// delay without failing, the next failure is a new run.
    #[tokio::test(start_paused = true)]
    async fn a_run_of_trouble_is_forgotten_once_a_restart_held_up() {
        let _unlogged = unlogged().await;
        let store = Ledger::of(0);
        let subscription = Flaky::default()
            .builder("sagas")
            .no_retry()
            .restart_backoff(Duration::from_secs(1), Duration::from_secs(8))
            .poll_interval(Duration::from_millis(100))
            .start(&store)
            .await
            .unwrap();
        settle().await;
        assert!(subscription.state().is_running());

        // The store goes away for a moment: one restart, and it runs again.
        store.away(true);
        tokio::time::sleep(Duration::from_millis(200)).await;
        assert_eq!(attempts(&subscription.state()), Some(1));
        store.away(false);
        tokio::time::sleep(Duration::from_secs(1)).await;
        assert!(subscription.state().is_running());

        // Away again two seconds later: the same run, and 2 s to wait.
        tokio::time::sleep(Duration::from_secs(2)).await;
        store.away(true);
        tokio::time::sleep(Duration::from_millis(200)).await;
        assert_eq!(attempts(&subscription.state()), Some(2));
        store.away(false);
        tokio::time::sleep(Duration::from_millis(1500)).await;
        assert_eq!(attempts(&subscription.state()), Some(2), "still waiting");
        tokio::time::sleep(Duration::from_millis(500)).await;
        assert!(subscription.state().is_running());

        // Away after more than the longest delay: a run of its own.
        tokio::time::sleep(Duration::from_secs(9)).await;
        store.away(true);
        tokio::time::sleep(Duration::from_millis(200)).await;
        assert_eq!(attempts(&subscription.state()), Some(1));
        store.away(false);
        tokio::time::sleep(Duration::from_secs(1)).await;
        assert!(subscription.state().is_running());

        subscription.shutdown().await.unwrap();
    }

    /// Handles `test/Thing`'s `Happened`, panicking the first time it meets
    /// `on`.
    struct Panicky {
        on: &'static str,
        panicked: AtomicBool,
        handled: Arc<AtomicUsize>,
    }

    impl Handler<Ledger> for Panicky {
        fn handle<'a>(
            &'a self,
            _context: &'a Context<'a, Ledger>,
            event: &'a Event,
        ) -> Pin<Box<dyn Future<Output = anyhow::Result<()>> + Send + 'a>> {
            Box::pin(async move {
                if event.aggregate_id == self.on && !self.panicked.swap(true, Ordering::SeqCst) {
                    panic!("cannot deal with {}", event.aggregate_id);
                }
                self.handled.fetch_add(1, Ordering::SeqCst);
                Ok(())
            })
        }

        fn aggregate_type(&self) -> &'static str {
            "test/Thing"
        }

        fn event_name(&self) -> &'static str {
            "Happened"
        }
    }

    fn panicky(handled: &Arc<AtomicUsize>) -> SubscriptionBuilder<Ledger> {
        SubscriptionBuilder::new("sagas").handler(Panicky {
            on: "thing-1",
            panicked: AtomicBool::new(false),
            handled: handled.clone(),
        })
    }

    /// Issue #583: a handler's panic ends an unsupervised worker with
    /// nothing recorded. Supervised, it is a failure like another, and the
    /// worker goes on at the event — under `continue_on_error` as well,
    /// which would otherwise meet the event again at every poll.
    #[tokio::test(start_paused = true)]
    async fn a_supervised_worker_goes_on_from_a_panic() {
        let _unlogged = unlogged().await;
        for continue_on_error in [false, true] {
            let store = Ledger::of(3);
            let handled = Arc::new(AtomicUsize::new(0));
            let mut builder = panicky(&handled).ack_every(1).supervised();
            if continue_on_error {
                builder = builder.continue_on_error();
            }
            let subscription = builder.start(&store).await.unwrap();

            settle().await;
            let State::Restarting { error, .. } = subscription.state() else {
                panic!("{}", subscription.state())
            };
            assert_eq!(
                error.to_string(),
                "a handler panicked: cannot deal with thing-1"
            );

            tokio::time::sleep(Duration::from_secs(1)).await;
            assert!(subscription.state().is_running());
            assert!(store.drained().await);
            assert_eq!(handled.load(Ordering::SeqCst), 3);

            subscription.shutdown().await.unwrap();
        }
    }

    /// Unsupervised, a panic is what it was: the end of the worker.
    #[tokio::test(start_paused = true)]
    async fn an_unsupervised_worker_still_ends_on_a_panic() {
        let _unlogged = unlogged().await;
        let store = Ledger::of(3);
        let handled = Arc::new(AtomicUsize::new(0));
        let subscription = panicky(&handled).start(&store).await.unwrap();

        assert!(matches!(subscription.stopped().await, StopReason::Panicked));
        assert!(matches!(
            subscription.state(),
            State::Stopped(StopReason::Panicked)
        ));
    }

    /// Issue #583: a stop does not wait out the delay of a restart.
    #[tokio::test(start_paused = true)]
    async fn a_shutdown_while_waiting_to_go_on_is_prompt() {
        let _unlogged = unlogged().await;
        let store = Ledger::of(1);
        let handler = Flaky::default().failing("thing-0", u32::MAX);
        let subscription = handler
            .builder("sagas")
            .no_retry()
            .restart_backoff(Duration::from_secs(3600), Duration::from_secs(3600))
            .start(&store)
            .await
            .unwrap();
        settle().await;
        assert_eq!(attempts(&subscription.state()), Some(1));

        let asked = tokio::time::Instant::now();
        subscription.stop();
        assert!(matches!(subscription.stopped().await, StopReason::Shutdown));
        assert!(asked.elapsed() < Duration::from_secs(1));
        assert_eq!(handler.runs_of("thing-0"), 1, "no further try");
    }

    /// Unsupervised, a pass that fails past its retries is what it was: the
    /// end of the worker, and the state says why.
    #[tokio::test(start_paused = true)]
    async fn an_unsupervised_worker_still_stops_on_a_failure() {
        let _unlogged = unlogged().await;
        let store = Ledger::of(1);
        let handler = Flaky::default().failing("thing-0", u32::MAX);
        let subscription = handler
            .builder("sagas")
            .no_retry()
            .start(&store)
            .await
            .unwrap();

        let reason = subscription.stopped().await;
        assert!(matches!(reason, StopReason::Failed(_)), "{reason}");
        assert_eq!(
            subscription.state().to_string(),
            "stopped: failed: provider refused thing-0"
        );
    }
}
