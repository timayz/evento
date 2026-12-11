//! The [`Turso`] executor.

use std::{
    path::Path,
    sync::{
        atomic::{AtomicU64, Ordering},
        Arc,
    },
};

use sea_query::{Alias, Expr, ExprTrait, Func, OnConflict, Query, SelectStatement, UnionType};
use tokio::sync::{watch, Mutex};
use ulid::Ulid;

use evento_core::{
    cursor::{Args, ReadResult, Value},
    Event, EventFilter, Executor, RoutingKey, SubscriberStatus, TenantFilter, WriteError,
    WriteInterest, WriteSignal,
};

use crate::query::{
    self, filter_conditions, DeadLetterTable, EventRow, EventTable, MetaTable, Prepared,
    SnapshotTable, SubscriberTable, EVENT_COLUMNS,
};
use crate::readers::{ReadConnection, Readers};
use crate::write::{self, Body, WriteMode};
use crate::Reader;

/// The `meta` key of the monotonic commit clock.
const LAST_STAMP_KEY: &str = "last_stamp";

/// Rows per `INSERT` into the event table: eleven bound values each keeps a
/// statement well under SQLite's bound-value cap (32766).
const INSERT_CHUNK: usize = 1000;

/// How many connections [`Turso::transaction`] keeps for the next calls.
const APP_CONNECTIONS: usize = 16;

/// How long a write connection of the store, and a connection from
/// [`Turso::connect`], lets Turso retry a statement that finds the database
/// locked before it reports `Busy`: enough for two of the store's own
/// connections to take turns; what is locked longer comes back as `Busy` and
/// is retried by the store itself ([`transaction`](crate::transaction)),
/// whose pauses stay short.
///
/// Turso does not sleep through that wait: the statement is polled again and
/// again until the lock is gone or the time is up, a worker thread busy all
/// the while. The connections the store reads with
/// ([`Turso::connect_read`]) therefore do not wait at all: a read that finds
/// the database locked (an MVCC checkpoint stops the world for a moment, and
/// a store under writes checkpoints often) comes back `Busy` at once and is
/// run again after a pause that is slept (issue #536).
pub const BUSY_TIMEOUT: std::time::Duration = std::time::Duration::from_millis(50);

/// How much a store in [`WriteMode::Concurrent`] lets Turso's logical log
/// grow, in bytes, before a commit checkpoints it into the database file
/// (see [`Turso::checkpoint_every`]): 256 KiB, where Turso's own default is
/// about 4 MB.
///
/// A checkpoint stops the world: until it ends no transaction begins, a
/// read included, and it lasts in proportion to the log it moves — about
/// 170 ms a megabyte, some 20 ms more on a file (issue #544). Under a burst
/// of writes the store is closed for the same share of the time whatever
/// the threshold; what the threshold sets is how long at once. At Turso's
/// default that is 0.7 s every 7,000 events or so; at this one, 40 to 70 ms
/// every 450.
pub const CHECKPOINT_BYTES: u64 = 256 * 1024;

/// Which write connection a statement goes through.
#[derive(Clone, Copy)]
enum Durability {
    /// `synchronous = FULL`: the events.
    Durable,
    /// `synchronous = NORMAL`: the subscription cursors and the snapshots.
    Relaxed,
}

/// The clock a [`Turso`] stamps its writes with: unix time in milliseconds.
pub type Clock = Arc<dyn Fn() -> u64 + Send + Sync>;

/// Unix time in milliseconds from the system clock.
fn system_millis() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis().min(u128::from(u64::MAX)) as u64)
        .unwrap_or(0)
}

/// An [`Executor`] over a [Turso](https://github.com/tursodatabase/turso)
/// database: SQLite's schema and queries (the same tables as `evento-sql`'s
/// SQLite backend), in-process, async, pure Rust.
///
/// # Ordering
///
/// Like the fjall backend, a `Turso` is the **single writer** of its database
/// (Turso does not share a file between processes): writes are serialized on
/// one write connection and stamped with a monotonic millisecond clock,
/// `max(now, last_stamp + 1)`, persisted with the batch, so cursor order is
/// commit order and never runs backwards across restarts. Nothing can commit
/// below an already-visible stamp, so [`stable_timestamp`](Executor::stable_timestamp)
/// stays `None` and subscriptions see a write as soon as it commits.
/// `replicate` stores the caller's stamps verbatim.
///
/// The clock defaults to the system clock; [`with_clock`](Self::with_clock)
/// injects another (a simulation's virtual time).
///
/// # Connections
///
/// Reads open a connection per call (cheap: connections share the database's
/// pager); every write goes through the one write connection, under a lock, so
/// two write statements never race on a connection (Turso returns `Busy` for
/// the second).
///
/// # Durability
///
/// Events are written with `synchronous = FULL`: an acknowledged write is on
/// disk. Subscription cursors and snapshots go through a second connection
/// with `synchronous = NORMAL`: a power cut may lose the last of them, never
/// corrupt the file, and a subscription then takes a few events again (it
/// delivers at least once) while a snapshot is rebuilt from the events. Every
/// subscription acknowledges each event it takes; an fsync apiece would make
/// the store's event writes queue behind them.
///
/// # Sharing the database
///
/// Opened with [`open`](Self::open), the store expects to be the only writer
/// of its database ([`WriteMode::Serial`]): another connection writing at
/// the same time — the application's own tables, a
/// [`TursoJournal`](crate::TursoJournal) in the same file — gets `Busy`.
/// Opened with [`open_concurrent`](Self::open_concurrent) the database is in
/// Turso's MVCC mode ([`WriteMode::Concurrent`]): the store's writes are
/// `BEGIN CONCURRENT` transactions that run alongside other writers, retried
/// on a conflict (see [`transaction`](crate::transaction)), and the
/// application writes its tables the same way through
/// [`transaction`](Self::transaction). The mode is recorded in the file;
/// [`from_database`](Self::from_database) reads it back.
///
/// # Example
///
/// ```rust,no_run
/// # async fn run() -> anyhow::Result<()> {
/// let executor = evento_turso::Turso::open("./events.db").await?; // runs the migrations
/// let in_memory = evento_turso::Turso::in_memory().await?;        // tests
/// # let _ = (executor, in_memory);
/// # Ok(())
/// # }
/// ```
pub struct Turso {
    db: turso::Database,
    /// How the database takes its writes; read from the file when opened.
    mode: WriteMode,
    /// The single writer of events; holds `BEGIN … COMMIT`.
    write: Arc<Mutex<turso::Connection>>,
    /// The writer of subscription cursors and snapshots, `synchronous =
    /// NORMAL` (see "Durability" above).
    relaxed: Arc<Mutex<turso::Connection>>,
    /// The monotonic commit clock, in milliseconds; only ever written under
    /// `write`, persisted under [`LAST_STAMP_KEY`] with each stamped batch.
    last_stamp: Arc<AtomicU64>,
    clock: Clock,
    /// Fired after every in-process write (`write_watch`); clones share it.
    write_watch: WriteSignal,
    /// Connections [`transaction`](Self::transaction) ran on, kept for the
    /// next: a connection's first `BEGIN CONCURRENT` costs milliseconds
    /// (Turso sets its MVCC state up), the next ones microseconds.
    app: Arc<std::sync::Mutex<Vec<turso::Connection>>>,
    /// The connections the store's own reads run on, kept with the
    /// statements they prepared.
    readers: Readers,
    /// Keeps a [`temporary`](Self::temporary) database's directory alive.
    _temp: Option<Arc<tempfile::TempDir>>,
}

impl std::fmt::Debug for Turso {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Turso")
            .field("mode", &self.mode)
            .field("last_stamp", &self.last_stamp.load(Ordering::Relaxed))
            .finish_non_exhaustive()
    }
}

impl Clone for Turso {
    fn clone(&self) -> Self {
        // Clones share the writer, the clock and the wake channel, so every
        // clone notifies the same subscriptions and stamps the same sequence.
        Self {
            db: self.db.clone(),
            mode: self.mode,
            write: Arc::clone(&self.write),
            relaxed: Arc::clone(&self.relaxed),
            last_stamp: Arc::clone(&self.last_stamp),
            clock: Arc::clone(&self.clock),
            write_watch: self.write_watch.clone(),
            app: Arc::clone(&self.app),
            readers: self.readers.clone(),
            _temp: self._temp.clone(),
        }
    }
}

impl Turso {
    /// A Turso [`Builder`](turso::Builder) for the database at `path`
    /// (`":memory:"` for an in-memory one) with this crate's defaults: with
    /// the `fts` feature, Turso's index-method support (which its full-text
    /// indexes need) is switched on. [`open`](Self::open) and
    /// [`in_memory`](Self::in_memory) use it; call it yourself to set more
    /// Turso options before [`from_database`](Self::from_database).
    pub fn builder(path: &str) -> turso::Builder {
        let builder = turso::Builder::new_local(path);
        #[cfg(feature = "fts")]
        let builder = builder.experimental_index_method(true);
        builder
    }

    /// Opens (creating if absent) the database at `path` and applies the
    /// pending [`MIGRATIONS`](crate::MIGRATIONS). The database stays in the
    /// mode it is in: Turso's default for a new file ([`WriteMode::Serial`]),
    /// MVCC for one [`open_concurrent`](Self::open_concurrent) created.
    pub async fn open(path: impl AsRef<Path>) -> anyhow::Result<Self> {
        let db = Self::builder(path_str(path.as_ref())?).build().await?;
        Self::migrated(db).await
    }

    /// Opens (creating if absent) the database at `path` for several writers
    /// ([`WriteMode::Concurrent`], see [`enable_concurrent_writes`](crate::enable_concurrent_writes))
    /// and applies the pending [`MIGRATIONS`](crate::MIGRATIONS).
    pub async fn open_concurrent(path: impl AsRef<Path>) -> anyhow::Result<Self> {
        let db = Self::builder(path_str(path.as_ref())?).build().await?;
        write::enable_concurrent_writes(&db).await?;
        Self::migrated(db).await
    }

    /// A fresh in-memory database, migrated: for tests and simulations. Every
    /// clone (and every [`TursoJournal`](crate::TursoJournal) built over
    /// [`database`](Self::database)) sees the same data; the data goes when
    /// the last handle does.
    pub async fn in_memory() -> anyhow::Result<Self> {
        let db = Self::builder(":memory:").build().await?;
        Self::migrated(db).await
    }

    /// [`in_memory`](Self::in_memory) for several writers
    /// ([`WriteMode::Concurrent`]).
    pub async fn in_memory_concurrent() -> anyhow::Result<Self> {
        let db = Self::builder(":memory:").build().await?;
        write::enable_concurrent_writes(&db).await?;
        Self::migrated(db).await
    }

    /// A migrated database in a temporary directory, deleted with the last
    /// clone: for tests that need a file (a close/reopen).
    pub async fn temporary() -> anyhow::Result<Self> {
        let dir = tempfile::Builder::new().prefix("evento-turso-").tempdir()?;
        let mut turso = Self::open(dir.path().join("events.db")).await?;
        turso._temp = Some(Arc::new(dir));
        Ok(turso)
    }

    /// [`temporary`](Self::temporary) for several writers
    /// ([`WriteMode::Concurrent`]).
    pub async fn temporary_concurrent() -> anyhow::Result<Self> {
        let dir = tempfile::Builder::new().prefix("evento-turso-").tempdir()?;
        let mut turso = Self::open_concurrent(dir.path().join("events.db")).await?;
        turso._temp = Some(Arc::new(dir));
        Ok(turso)
    }

    /// Applies the pending [`MIGRATIONS`](crate::MIGRATIONS) to `db`, then
    /// wraps it.
    async fn migrated(db: turso::Database) -> anyhow::Result<Self> {
        let mut conn = db.connect()?;
        crate::MIGRATIONS
            .to_latest(&mut conn)
            .await
            .map_err(|(applied, err)| {
                anyhow::anyhow!("migration failed after {applied} applied: {err}")
            })?;
        Self::from_database(db).await
    }

    /// Wraps a database whose schema the caller already migrated (see
    /// [`MIGRATIONS`](crate::MIGRATIONS)); loads the commit clock and reads
    /// the [`WriteMode`] the database is in.
    pub async fn from_database(db: turso::Database) -> anyhow::Result<Self> {
        let write = connect(&db)?;
        let mode = write::write_mode_of(&write).await?;
        if mode == WriteMode::Concurrent {
            // Not recorded in the file: set at every open.
            write
                .pragma_update("mvcc_checkpoint_threshold", CHECKPOINT_BYTES as i64)
                .await?;
        }
        let relaxed = connect(&db)?;
        relaxed.pragma_update("synchronous", "NORMAL").await?;
        let q = query::prepare(
            &Query::select()
                .column(MetaTable::V)
                .from(MetaTable::Table)
                .and_where(Expr::col(MetaTable::K).eq(LAST_STAMP_KEY))
                .to_owned(),
        );
        let last_stamp = match query::fetch_optional_prepared(&write, q).await? {
            Some(row) => {
                let bytes = query::blob(&row, 0)?;
                let bytes: [u8; 8] = bytes
                    .as_slice()
                    .try_into()
                    .map_err(|_| anyhow::anyhow!("corrupt last_stamp meta row"))?;
                u64::from_be_bytes(bytes)
            }
            None => 0,
        };
        Ok(Self {
            readers: Readers::new(db.clone()),
            db,
            mode,
            write: Arc::new(Mutex::new(write)),
            relaxed: Arc::new(Mutex::new(relaxed)),
            last_stamp: Arc::new(AtomicU64::new(last_stamp)),
            clock: Arc::new(system_millis),
            write_watch: WriteSignal::new(),
            app: Arc::new(std::sync::Mutex::new(Vec::new())),
            _temp: None,
        })
    }

    /// Stamps writes from `clock` (unix milliseconds) instead of the system
    /// clock. Shared by every clone made afterwards.
    pub fn with_clock(mut self, clock: impl Fn() -> u64 + Send + Sync + 'static) -> Self {
        self.clock = Arc::new(clock);
        self
    }

    /// The underlying database, to share with a
    /// [`TursoJournal`](crate::TursoJournal) or for ad-hoc queries.
    pub fn database(&self) -> &turso::Database {
        &self.db
    }

    /// How the database takes its writes: what the store's writes run as,
    /// and what the application's should (see [`transaction`](Self::transaction)).
    pub fn write_mode(&self) -> WriteMode {
        self.mode
    }

    /// Sets how much the logical log of a store in
    /// [`WriteMode::Concurrent`] grows before a commit checkpoints it:
    /// `bytes` of log ([`CHECKPOINT_BYTES`] unless set), or never by itself
    /// with `None`. For the database, whichever handle sets it; not recorded
    /// in the file, so set it again after each open.
    ///
    /// A checkpoint stops the world for about 170 ms a megabyte of log, so a
    /// lower threshold makes the waits shorter and more frequent, a higher
    /// one rarer and longer, and neither changes their sum. A larger log
    /// also keeps more row versions in memory and takes longer to replay at
    /// the next open (about 50 ms a megabyte). With `None` the log is only
    /// checkpointed by [`checkpoint`](Self::checkpoint): for a store that
    /// cannot afford a wait under load and has a quiet hour to pay it in.
    ///
    /// An error on a store in [`WriteMode::Serial`], which has no such log.
    pub async fn checkpoint_every(&self, bytes: Option<u64>) -> anyhow::Result<()> {
        anyhow::ensure!(
            self.mode == WriteMode::Concurrent,
            "only a store in concurrent mode checkpoints a logical log"
        );
        let threshold = match bytes {
            Some(bytes) => i64::try_from(bytes).unwrap_or(i64::MAX),
            None => -1,
        };
        self.write
            .lock()
            .await
            .pragma_update("mvcc_checkpoint_threshold", threshold)
            .await?;
        Ok(())
    }

    /// Checkpoints the database now: what was written since the last
    /// checkpoint moves into the database file. In
    /// [`WriteMode::Concurrent`] nothing else begins until it ends (see
    /// [`checkpoint_every`](Self::checkpoint_every)); run again by the
    /// caller if the database is busy.
    pub async fn checkpoint(&self) -> anyhow::Result<()> {
        let conn = self.write.lock().await;
        let mut rows = conn.query("PRAGMA wal_checkpoint(TRUNCATE)", ()).await?;
        while rows.next().await?.is_some() {}
        Ok(())
    }

    /// Runs `body` over `env` as one transaction of the application's own,
    /// committed, in the store's [`write_mode`](Self::write_mode):
    /// `BEGIN CONCURRENT` and a retry on conflict when the database is shared
    /// ([`WriteMode::Concurrent`]), a plain transaction otherwise. What a
    /// subscription handler writes its read-model rows through. See
    /// [`transaction`](crate::transaction) for the body's contract.
    ///
    /// Runs on a connection of the store's own, kept from one call to the
    /// next (a connection's first concurrent transaction is slow, the next
    /// ones are not); calls at the same time each get one.
    pub async fn transaction<T, E, F>(&self, env: &E, body: F) -> anyhow::Result<T>
    where
        E: ?Sized + Sync,
        F: for<'c> FnMut(&'c turso::Connection, &'c E) -> Body<'c, T>,
    {
        let pooled = self.app.lock().expect("connection pool poisoned").pop();
        let mut conn = match pooled {
            Some(conn) => conn,
            None => self.connect()?,
        };
        let outcome = write::transaction(&mut conn, self.mode, env, body).await;
        // Only a connection left outside any transaction goes back.
        if conn.is_autocommit().unwrap_or(false) {
            let mut pool = self.app.lock().expect("connection pool poisoned");
            if pool.len() < APP_CONNECTIONS {
                pool.push(conn);
            }
        }
        outcome
    }

    /// The commit clock as the store last stamped it, in milliseconds.
    pub fn last_stamp(&self) -> u64 {
        self.last_stamp.load(Ordering::Acquire)
    }

    /// A connection for reads of your own — a read model's queries through
    /// [`Reader`], [`fetch_all`](crate::fetch_all) and friends. Cheap:
    /// connections share the database's pager. Writes of your own may use it
    /// too, serialized by you; the store's writes go through its own
    /// connection. Waits [`BUSY_TIMEOUT`] on a lock; for a connection that
    /// only reads, prefer [`connect_read`](Self::connect_read).
    pub fn connect(&self) -> anyhow::Result<turso::Connection> {
        connect(&self.db)
    }

    /// A connection for reads only, through [`Reader`],
    /// [`fetch_all`](crate::fetch_all) and friends: what the store itself
    /// reads with. It does not wait on a lock inside Turso (see
    /// [`BUSY_TIMEOUT`]): a statement that finds the database locked returns
    /// `Busy` at once, which those helpers answer by running it again after
    /// a pause. A statement run on it directly has to do the same.
    pub fn connect_read(&self) -> anyhow::Result<turso::Connection> {
        connect_read(&self.db)
    }

    /// A connection for a read of the store's own, kept for the next.
    fn reader(&self) -> anyhow::Result<ReadConnection> {
        self.readers.take()
    }

    /// The clock's time in whole seconds (for `created_at` / `updated_at`).
    fn now_secs(&self) -> i64 {
        i64::try_from((self.clock)() / 1000).unwrap_or(i64::MAX)
    }

    /// Runs one statement on a write connection — the durable one, or the
    /// relaxed one for cursors and snapshots: on its own in
    /// [`WriteMode::Serial`], as a concurrent transaction (retried on a
    /// conflict) in [`WriteMode::Concurrent`]. The rows affected.
    async fn write_one(&self, durability: Durability, q: Prepared) -> anyhow::Result<u64> {
        let mut write = match durability {
            Durability::Durable => self.write.lock().await,
            Durability::Relaxed => self.relaxed.lock().await,
        };
        match self.mode {
            WriteMode::Serial => Ok(query::execute_prepared(&write, &q).await?),
            WriteMode::Concurrent => {
                write::transaction(&mut write, self.mode, &q, |tx, q| {
                    Box::pin(async move { Ok(query::execute_prepared(tx, q).await?) })
                })
                .await
            }
        }
    }

    /// Inserts a batch of events in one transaction; with `restamp`,
    /// `timestamp`/`timestamp_subsec` are replaced by the commit clock so
    /// cursor order matches commit order regardless of writer clocks.
    async fn insert_events(&self, mut events: Vec<Event>, restamp: bool) -> Result<(), WriteError> {
        let mut write = self.write.lock().await;

        let stamp = restamp.then(|| {
            // Only ever written under the write lock, so load-then-store is
            // race-free; the atomic exists for lock-free readers.
            let now = (self.clock)();
            let stamp = Ord::max(
                now,
                self.last_stamp.load(Ordering::Acquire).saturating_add(1),
            );
            for event in &mut events {
                event.timestamp = stamp / 1000;
                event.timestamp_subsec = (stamp % 1000) as u32;
            }
            stamp
        });

        // One statement binds eleven values per row and SQLite caps the bound
        // values of a statement: a large batch — a joining replica's snapshot
        // — goes in chunks, inside one transaction so it stays all-or-nothing.
        let mut statements = Vec::new();
        let mut events = events.into_iter().peekable();
        while events.peek().is_some() {
            let mut statement = Query::insert()
                .into_table(EventTable::Table)
                .columns(EVENT_COLUMNS)
                .to_owned();
            for event in events.by_ref().take(INSERT_CHUNK) {
                let metadata = bitcode::encode(&event.metadata);
                statement.values_panic([
                    event.id.to_string().into(),
                    event.name.into(),
                    event.aggregate_type.into(),
                    event.aggregate_id.into(),
                    event.version.into(),
                    event.data.into(),
                    metadata.into(),
                    event.routing_key.into(),
                    event.tenant.into(),
                    event.timestamp.into(),
                    event.timestamp_subsec.into(),
                ]);
            }
            statements.push(query::prepare(&statement));
        }

        let stamp_statement = stamp.map(|stamp| {
            query::prepare(
                &Query::insert()
                    .into_table(MetaTable::Table)
                    .columns([MetaTable::K, MetaTable::V])
                    .values_panic([LAST_STAMP_KEY.into(), stamp.to_be_bytes().to_vec().into()])
                    .on_conflict(
                        OnConflict::column(MetaTable::K)
                            .update_column(MetaTable::V)
                            .to_owned(),
                    )
                    .to_owned(),
            )
        });

        // One transaction, run again as a whole if another writer's commit
        // conflicts with it (only possible in a shared database); the unique
        // index still reports a version conflict as a constraint error.
        let env = (statements, stamp_statement);
        write::transaction(&mut write, self.mode, &env, |tx, (statements, stamp)| {
            Box::pin(async move {
                for q in statements {
                    query::execute_prepared(tx, q).await?;
                }
                if let Some(q) = stamp {
                    query::execute_prepared(tx, q).await?;
                }
                Ok(())
            })
        })
        .await
        .map_err(|err| match err.downcast::<turso::Error>() {
            Ok(err) => insert_error(err),
            Err(err) => WriteError::Unknown(err),
        })?;

        if let Some(stamp) = stamp {
            // After the commit: a failed batch leaves the clock where it was.
            self.last_stamp.store(stamp, Ordering::Release);
        }
        Ok(())
    }
}

/// Structured detection of a version conflict. The only unique constraints on
/// `event` are the primary key (random ULID, collision-free in practice) and
/// the `(type, id, tenant, version)` index, so a unique violation means a
/// version conflict. Turso reports it as `Constraint("UNIQUE constraint
/// failed: …")`; other constraint kinds (`NOT NULL`, `CHECK`) are not
/// conflicts.
fn insert_error(err: turso::Error) -> WriteError {
    match err {
        turso::Error::Constraint(ref msg) if msg.starts_with("UNIQUE constraint failed") => {
            WriteError::InvalidOriginalVersion
        }
        err => WriteError::Unknown(err.into()),
    }
}

/// The reader of a filtered read: one arm per condition of
/// [`filter_conditions`], each the event columns under its condition and the
/// exclusive `to_micros` bound — see [`Reader::arms`] —, paged by `args`.
///
/// A read from no cursor has no keyset predicate, and with nothing said of
/// the timestamp Turso's planner does not look for the index that carries
/// the order: it takes the first one that serves the filter and sorts what
/// it finds. For a read by type that is every event of the type, read and
/// sorted for the one or two rows of the page (#631) — the newest event a
/// subscription follows, as `lag()` asks it, and the first pass of a
/// subscription that never acknowledged. So each arm of such a read says
/// `timestamp >= 0`, which every event meets: the bound the keyset leads
/// with when there is a cursor, and the planner's choice with it.
fn read_reader(
    aggregators: Option<&[EventFilter]>,
    routing_key: Option<&RoutingKey>,
    tenant: &TenantFilter,
    to_micros: Option<u64>,
    args: Args,
) -> Reader {
    let from_cursor = args.after.is_some() || args.before.is_some();
    let arms = filter_conditions(aggregators, routing_key, tenant)
        .into_iter()
        .map(|cond| {
            let mut statement = Query::select()
                .columns(EVENT_COLUMNS)
                .from(EventTable::Table)
                .cond_where(cond)
                .to_owned();
            if !from_cursor {
                statement.and_where(Expr::col(EventTable::Timestamp).gte(0));
            }
            if let Some(bound) = to_micros {
                // Exclusive bound on the event stamp (`ts` seconds + `subsec`
                // milliseconds): stamp < bound ⇔ ts < bound_secs, or ts =
                // bound_secs and subsec·1000 < bound_rem_micros — the latter as
                // an integer comparison (subsec < ceil(rem / 1000)). The leading
                // `timestamp <` term keeps the predicate sargable.
                let secs = (bound / 1_000_000) as i64;
                let subsec_bound = ((bound % 1_000_000).div_ceil(1_000)) as i64;
                statement.and_where(
                    Expr::col(EventTable::Timestamp)
                        .lt(secs)
                        .or(Expr::col(EventTable::Timestamp)
                            .eq(secs)
                            .and(Expr::col(EventTable::TimestampSubsec).lt(subsec_bound))),
                );
            }
            statement
        })
        .collect();
    let mut reader = Reader::arms(arms);
    reader.args(args);
    reader
}

/// The `MAX(timestamp)` of the events under the filters: one `MAX` per arm of
/// [`filter_conditions`] (each an index seek), the greatest of them when
/// there are several — `MAX` over a `UNION ALL` of the arms, which ignores
/// the `NULL` of an arm without events.
fn latest_timestamp_statement(
    aggregators: Option<&[EventFilter]>,
    routing_key: Option<&RoutingKey>,
    tenant: &TenantFilter,
) -> SelectStatement {
    let latest = Alias::new("latest");
    let mut arms = filter_conditions(aggregators, routing_key, tenant)
        .into_iter()
        .map(|cond| {
            Query::select()
                .expr_as(Func::max(Expr::col(EventTable::Timestamp)), latest.clone())
                .from(EventTable::Table)
                .cond_where(cond)
                .to_owned()
        });
    let mut first = arms.next().expect("filter_conditions yields a condition");
    let Some(second) = arms.next() else {
        return first;
    };
    first.union(UnionType::All, second);
    for arm in arms {
        first.union(UnionType::All, arm);
    }
    Query::select()
        .expr(Func::max(Expr::col(latest)))
        .from_subquery(first, Alias::new("arms"))
        .to_owned()
}

#[async_trait::async_trait]
impl Executor for Turso {
    async fn read(
        &self,
        aggregators: Option<Arc<[EventFilter]>>,
        routing_key: Option<RoutingKey>,
        tenant: TenantFilter,
        args: Args,
        to_micros: Option<u64>,
    ) -> anyhow::Result<ReadResult<Event>> {
        let reader = read_reader(
            aggregators.as_deref(),
            routing_key.as_ref(),
            &tenant,
            to_micros,
            args,
        );
        Ok(reader
            .execute_on::<EventRow, _>(&self.reader()?)
            .await?
            .map(|row| row.0))
    }

    async fn latest_timestamp(
        &self,
        aggregators: Option<Arc<[EventFilter]>>,
        routing_key: Option<RoutingKey>,
        tenant: TenantFilter,
    ) -> anyhow::Result<u64> {
        let q = query::prepare(&latest_timestamp_statement(
            aggregators.as_deref(),
            routing_key.as_ref(),
            &tenant,
        ));
        let row = query::fetch_optional_prepared(&self.reader()?, q).await?;
        let ts = match row {
            Some(row) => query::opt_int(&row, 0)?,
            None => None,
        };
        Ok(ts.map(|v| u64::try_from(v).unwrap_or(0)).unwrap_or(0))
    }

    async fn latest_version(
        &self,
        tenant: String,
        aggregate_type: String,
        aggregate_id: String,
    ) -> anyhow::Result<u16> {
        let q = query::prepare(
            &Query::select()
                .expr(Func::max(Expr::col(EventTable::Version)))
                .from(EventTable::Table)
                .and_where(Expr::col(EventTable::AggregatorType).eq(aggregate_type))
                .and_where(Expr::col(EventTable::AggregatorId).eq(aggregate_id))
                .and_where(Expr::col(EventTable::Tenant).eq(tenant))
                .to_owned(),
        );
        let row = query::fetch_optional_prepared(&self.reader()?, q).await?;
        let last = match row {
            Some(row) => query::opt_int(&row, 0)?,
            None => None,
        };
        Ok(last
            .map(|v| u16::try_from(v).unwrap_or(u16::MAX))
            .unwrap_or(0))
    }

    async fn stream_routing_key(
        &self,
        tenant: String,
        aggregate_type: String,
        aggregate_id: String,
    ) -> anyhow::Result<Option<Option<String>>> {
        // Seek on the unique `(type, id, tenant, version)` index: version 1
        // is the stream's first event and carries the routing key the stream
        // was created with.
        let q = query::prepare(
            &Query::select()
                .column(EventTable::RoutingKey)
                .from(EventTable::Table)
                .and_where(Expr::col(EventTable::AggregatorType).eq(aggregate_type))
                .and_where(Expr::col(EventTable::AggregatorId).eq(aggregate_id))
                .and_where(Expr::col(EventTable::Tenant).eq(tenant))
                .and_where(Expr::col(EventTable::Version).eq(1))
                .limit(1)
                .to_owned(),
        );
        match query::fetch_optional_prepared(&self.reader()?, q).await? {
            Some(row) => Ok(Some(query::opt_text(&row, 0)?)),
            None => Ok(None),
        }
    }

    async fn write(&self, events: Vec<Event>) -> Result<(), WriteError> {
        if events.is_empty() {
            return Ok(());
        }

        // Contiguity check, per event: the unique `(type, id, tenant, version)`
        // index only catches duplicate versions, not a gap (writing version 11
        // when the aggregate is at 5), and a batch may carry several events of
        // one stream or several streams at once. `seen` carries the version
        // assigned earlier in THIS batch, so each stream costs one
        // `latest_version` round trip. A concurrent writer that advances a
        // version after its check can only make the batch collide on the
        // unique index — never create a gap — so check + index together
        // enforce contiguity. A brand-new stream (version 1) needs no lookup.
        let mut seen: std::collections::HashMap<(&str, &str, &str), u16> =
            std::collections::HashMap::new();
        for event in &events {
            let stream = (
                event.tenant.as_str(),
                event.aggregate_type.as_str(),
                event.aggregate_id.as_str(),
            );
            let last = match seen.get(&stream) {
                Some(last) => *last,
                None if event.version == 1 => 0,
                None => self
                    .latest_version(
                        event.tenant.clone(),
                        event.aggregate_type.clone(),
                        event.aggregate_id.clone(),
                    )
                    .await
                    .map_err(WriteError::Unknown)?,
            };
            if u64::from(event.version) != u64::from(last) + 1 {
                return Err(WriteError::InvalidOriginalVersion);
            }
            seen.insert(stream, event.version);
        }

        let wake = self.write_watch.prepare(&events);
        self.insert_events(events, true).await?;

        // Wake the in-process subscriptions that follow these events
        // immediately instead of waiting for their next poll tick.
        wake.fire();
        Ok(())
    }

    async fn replicate(&self, events: Vec<Event>) -> Result<(), WriteError> {
        if events.is_empty() {
            return Ok(());
        }
        // Replication layers own ordering and versioning: persist the
        // caller's timestamps verbatim and skip the contiguity pre-check.
        let wake = self.write_watch.prepare(&events);
        self.insert_events(events, false).await?;
        wake.fire();
        Ok(())
    }

    /// The file is locked to this process, and every event written to it
    /// goes through the store or a clone of it. A second store opened apart
    /// over the same file in this process is not heard: clone the store, or
    /// tell its subscriptions how often to poll.
    fn hears_every_write(&self) -> bool {
        true
    }

    fn write_watch(&self) -> Option<watch::Receiver<u64>> {
        Some(self.write_watch.subscribe())
    }

    fn write_watch_for(&self, interest: &WriteInterest) -> Option<watch::Receiver<u64>> {
        Some(self.write_watch.subscribe_to(interest.clone()))
    }

    async fn get_subscriber_cursor(&self, key: String) -> anyhow::Result<Option<Value>> {
        let q = query::prepare(
            &Query::select()
                .column(SubscriberTable::Cursor)
                .from(SubscriberTable::Table)
                .and_where(Expr::col(SubscriberTable::Key).eq(key))
                .limit(1)
                .to_owned(),
        );
        match query::fetch_optional_prepared(&self.reader()?, q).await? {
            Some(row) => Ok(query::opt_text(&row, 0)?.map(query::cursor_value)),
            None => Ok(None),
        }
    }

    async fn is_subscriber_running(&self, key: String, worker_id: Ulid) -> anyhow::Result<bool> {
        Ok(self.subscriber_status(key, worker_id).await?.running)
    }

    async fn subscriber_status(
        &self,
        key: String,
        worker_id: Ulid,
    ) -> anyhow::Result<SubscriberStatus> {
        let q = query::prepare(
            &Query::select()
                .columns([
                    SubscriberTable::WorkerId,
                    SubscriberTable::Enabled,
                    SubscriberTable::Cursor,
                ])
                .from(SubscriberTable::Table)
                .and_where(Expr::col(SubscriberTable::Key).eq(key))
                .limit(1)
                .to_owned(),
        );
        // A missing row (an operator deleted the subscriber to stop it) means
        // "not running", not an error.
        let Some(row) = query::fetch_optional_prepared(&self.reader()?, q).await? else {
            return Ok(SubscriberStatus::default());
        };
        let id = query::text(&row, 0)?;
        let enabled = query::int(&row, 1)? != 0;
        let cursor = query::opt_text(&row, 2)?.map(query::cursor_value);
        Ok(SubscriberStatus {
            running: worker_id.to_string() == id && enabled,
            cursor,
        })
    }

    async fn upsert_subscriber(&self, key: String, worker_id: Ulid) -> anyhow::Result<()> {
        let now = self.now_secs();
        let q = query::prepare(
            &Query::insert()
                .into_table(SubscriberTable::Table)
                .columns([
                    SubscriberTable::Key,
                    SubscriberTable::WorkerId,
                    SubscriberTable::Lag,
                    SubscriberTable::CreatedAt,
                ])
                .values_panic([
                    key.into(),
                    worker_id.to_string().into(),
                    0.into(),
                    now.into(),
                ])
                // Cursor, lag and enabled survive a takeover.
                .on_conflict(
                    OnConflict::column(SubscriberTable::Key)
                        .update_columns([SubscriberTable::WorkerId])
                        .value(SubscriberTable::UpdatedAt, now)
                        .to_owned(),
                )
                .to_owned(),
        );
        self.write_one(Durability::Relaxed, q).await?;
        Ok(())
    }

    async fn acknowledge(
        &self,
        key: String,
        worker_id: Ulid,
        cursor: Value,
        lag: u64,
    ) -> anyhow::Result<bool> {
        let q = query::prepare(
            &Query::update()
                .table(SubscriberTable::Table)
                .values([
                    (SubscriberTable::Cursor, query::cursor_text(&cursor).into()),
                    (SubscriberTable::Lag, lag.into()),
                    (SubscriberTable::UpdatedAt, self.now_secs().into()),
                ])
                .and_where(Expr::col(SubscriberTable::Key).eq(key))
                // Fenced on the worker id: a superseded worker's ack must not
                // rewind the cursor the new owner is advancing. The enabled
                // condition makes a disabled subscriber read as "lost" too,
                // matching `is_subscriber_running`.
                .and_where(Expr::col(SubscriberTable::WorkerId).eq(worker_id.to_string()))
                .and_where(Expr::col(SubscriberTable::Enabled).eq(1))
                .to_owned(),
        );
        // Zero matched rows means the fenced update was a no-op: the key is
        // owned by another worker, disabled, or gone.
        let affected = self.write_one(Durability::Relaxed, q).await?;
        Ok(affected > 0)
    }

    async fn get_snapshot(
        &self,
        tenant: String,
        aggregate_type: String,
        projection: String,
        aggregate_revision: String,
        id: String,
    ) -> anyhow::Result<Option<(Vec<u8>, Value)>> {
        let q = query::prepare(
            &Query::select()
                .columns([SnapshotTable::Data, SnapshotTable::Cursor])
                .from(SnapshotTable::Table)
                .and_where(Expr::col(SnapshotTable::Tenant).eq(tenant))
                .and_where(Expr::col(SnapshotTable::Type).eq(aggregate_type))
                .and_where(Expr::col(SnapshotTable::Projection).eq(projection))
                .and_where(Expr::col(SnapshotTable::Id).eq(id))
                // A revision mismatch is a miss.
                .and_where(Expr::col(SnapshotTable::Revision).eq(aggregate_revision))
                .limit(1)
                .to_owned(),
        );
        match query::fetch_optional_prepared(&self.reader()?, q).await? {
            Some(row) => Ok(Some((
                query::blob(&row, 0)?,
                query::cursor_value(query::text(&row, 1)?),
            ))),
            None => Ok(None),
        }
    }

    async fn save_snapshot(
        &self,
        tenant: String,
        aggregate_type: String,
        projection: String,
        aggregate_revision: String,
        id: String,
        data: Vec<u8>,
        cursor: Value,
    ) -> anyhow::Result<()> {
        let now = self.now_secs();
        let q = query::prepare(
            &Query::insert()
                .into_table(SnapshotTable::Table)
                .columns([
                    SnapshotTable::Tenant,
                    SnapshotTable::Type,
                    SnapshotTable::Projection,
                    SnapshotTable::Id,
                    SnapshotTable::Cursor,
                    SnapshotTable::Revision,
                    SnapshotTable::Data,
                    SnapshotTable::CreatedAt,
                ])
                .values_panic([
                    tenant.into(),
                    aggregate_type.into(),
                    projection.into(),
                    id.into(),
                    query::cursor_text(&cursor).into(),
                    aggregate_revision.into(),
                    data.into(),
                    now.into(),
                ])
                .on_conflict(
                    OnConflict::columns([
                        SnapshotTable::Tenant,
                        SnapshotTable::Type,
                        SnapshotTable::Projection,
                        SnapshotTable::Id,
                    ])
                    .update_columns([
                        SnapshotTable::Data,
                        SnapshotTable::Cursor,
                        SnapshotTable::Revision,
                    ])
                    .value(SnapshotTable::UpdatedAt, now)
                    .to_owned(),
                )
                .to_owned(),
        );
        self.write_one(Durability::Relaxed, q).await?;
        Ok(())
    }

    async fn delete_snapshot(
        &self,
        tenant: String,
        aggregate_type: String,
        projection: String,
        id: String,
    ) -> anyhow::Result<()> {
        let q = query::prepare(
            &Query::delete()
                .from_table(SnapshotTable::Table)
                .and_where(Expr::col(SnapshotTable::Tenant).eq(tenant))
                .and_where(Expr::col(SnapshotTable::Type).eq(aggregate_type))
                .and_where(Expr::col(SnapshotTable::Projection).eq(projection))
                .and_where(Expr::col(SnapshotTable::Id).eq(id))
                .to_owned(),
        );
        self.write_one(Durability::Relaxed, q).await?;
        Ok(())
    }

    async fn delete_stream(
        &self,
        tenant: String,
        aggregate_type: String,
        aggregate_id: String,
    ) -> anyhow::Result<()> {
        let q = query::prepare(
            &Query::delete()
                .from_table(EventTable::Table)
                .and_where(Expr::col(EventTable::Tenant).eq(tenant))
                .and_where(Expr::col(EventTable::AggregatorType).eq(aggregate_type))
                .and_where(Expr::col(EventTable::AggregatorId).eq(aggregate_id))
                .to_owned(),
        );
        self.write_one(Durability::Durable, q).await?;
        Ok(())
    }

    async fn save_dead_letter(&self, letter: evento_core::DeadLetter) -> anyhow::Result<()> {
        let q = query::prepare(
            &Query::insert()
                .into_table(DeadLetterTable::Table)
                .columns([
                    DeadLetterTable::Subscriber,
                    DeadLetterTable::EventId,
                    DeadLetterTable::AggregatorType,
                    DeadLetterTable::AggregatorId,
                    DeadLetterTable::Name,
                    DeadLetterTable::Tenant,
                    DeadLetterTable::RoutingKey,
                    DeadLetterTable::Version,
                    DeadLetterTable::Error,
                    DeadLetterTable::Attempts,
                    DeadLetterTable::Timestamp,
                ])
                .values_panic([
                    letter.subscription.into(),
                    letter.event_id.to_string().into(),
                    letter.aggregate_type.into(),
                    letter.aggregate_id.into(),
                    letter.name.into(),
                    letter.tenant.into(),
                    letter.routing_key.into(),
                    i64::from(letter.version).into(),
                    letter.error.into(),
                    i64::from(letter.attempts).into(),
                    i64::try_from(letter.timestamp)?.into(),
                ])
                // The event is the same; what was learnt since replaces the
                // rest.
                .on_conflict(
                    OnConflict::columns([DeadLetterTable::Subscriber, DeadLetterTable::EventId])
                        .update_columns([
                            DeadLetterTable::Error,
                            DeadLetterTable::Attempts,
                            DeadLetterTable::Timestamp,
                        ])
                        .to_owned(),
                )
                .to_owned(),
        );
        // On the cursors' connection, ahead of the acknowledge that passes
        // the event: a crash that loses this row loses that acknowledge too,
        // and the event is delivered again.
        self.write_one(Durability::Relaxed, q).await?;
        Ok(())
    }

    async fn dead_letters(
        &self,
        key: String,
        limit: u16,
    ) -> anyhow::Result<Vec<evento_core::DeadLetter>> {
        let q = query::prepare(
            &Query::select()
                .columns([
                    DeadLetterTable::Subscriber,
                    DeadLetterTable::EventId,
                    DeadLetterTable::AggregatorType,
                    DeadLetterTable::AggregatorId,
                    DeadLetterTable::Name,
                    DeadLetterTable::Tenant,
                    DeadLetterTable::RoutingKey,
                    DeadLetterTable::Version,
                    DeadLetterTable::Error,
                    DeadLetterTable::Attempts,
                    DeadLetterTable::Timestamp,
                ])
                .from(DeadLetterTable::Table)
                .and_where(Expr::col(DeadLetterTable::Subscriber).eq(key))
                // In event-id order: ULIDs, so the oldest event first.
                .order_by(DeadLetterTable::EventId, sea_query::Order::Asc)
                .limit(limit.into())
                .to_owned(),
        );
        query::fetch_rows_only(&self.reader()?, q)
            .await?
            .iter()
            .map(|row| {
                Ok(evento_core::DeadLetter {
                    subscription: query::text(row, 0)?,
                    event_id: Ulid::from_string(&query::text(row, 1)?)?,
                    aggregate_type: query::text(row, 2)?,
                    aggregate_id: query::text(row, 3)?,
                    name: query::text(row, 4)?,
                    tenant: query::text(row, 5)?,
                    routing_key: query::opt_text(row, 6)?,
                    version: u16::try_from(query::int(row, 7)?)?,
                    error: query::text(row, 8)?,
                    attempts: u32::try_from(query::int(row, 9)?)?,
                    timestamp: u64::try_from(query::int(row, 10)?)?,
                })
            })
            .collect()
    }

    async fn dead_letter_count(&self, key: String) -> anyhow::Result<u64> {
        let q = query::prepare(
            &Query::select()
                .expr(Expr::col(DeadLetterTable::EventId).count())
                .from(DeadLetterTable::Table)
                .and_where(Expr::col(DeadLetterTable::Subscriber).eq(key))
                .to_owned(),
        );
        let row = query::fetch_optional_prepared(&self.reader()?, q).await?;
        let count = row.map_or(Ok(0), |row| query::int(&row, 0))?;
        Ok(u64::try_from(count)?)
    }

    async fn delete_dead_letter(&self, key: String, event_id: Ulid) -> anyhow::Result<()> {
        let q = query::prepare(
            &Query::delete()
                .from_table(DeadLetterTable::Table)
                .and_where(Expr::col(DeadLetterTable::Subscriber).eq(key))
                .and_where(Expr::col(DeadLetterTable::EventId).eq(event_id.to_string()))
                .to_owned(),
        );
        self.write_one(Durability::Relaxed, q).await?;
        Ok(())
    }
}

/// A connection to `db` that waits [`BUSY_TIMEOUT`] on a lock.
pub(crate) fn connect(db: &turso::Database) -> anyhow::Result<turso::Connection> {
    let conn = db.connect()?;
    conn.busy_timeout(BUSY_TIMEOUT)?;
    Ok(conn)
}

/// A connection to `db` for reads retried by [`query`](crate::query): it
/// does not wait on a lock.
pub(crate) fn connect_read(db: &turso::Database) -> anyhow::Result<turso::Connection> {
    let conn = db.connect()?;
    conn.busy_timeout(std::time::Duration::ZERO)?;
    Ok(conn)
}

/// `path` as the string Turso's builder takes.
fn path_str(path: &Path) -> anyhow::Result<&str> {
    path.to_str()
        .ok_or_else(|| anyhow::anyhow!("database path is not UTF-8"))
}

impl From<Turso> for evento_core::Evento {
    fn from(value: Turso) -> Self {
        evento_core::Evento::new(value)
    }
}

impl From<&Turso> for evento_core::Evento {
    fn from(value: &Turso) -> Self {
        evento_core::Evento::new(value.clone())
    }
}

#[cfg(test)]
mod tests {
    //! What Turso's planner does with the statements a subscription runs:
    //! every read and every `MAX(timestamp)` is an index seek, whatever the
    //! filters and the cursor (#478).

    /// The busy timeout `conn` waits on a lock, in milliseconds.
    async fn busy_timeout(conn: &turso::Connection) -> anyhow::Result<i64> {
        let mut rows = conn.query("PRAGMA busy_timeout", ()).await?;
        let row = rows.next().await?.expect("the pragma returns a row");
        Ok(row.get::<i64>(0)?)
    }

    /// Issue #536: Turso polls through a busy timeout with the thread kept
    /// busy, so the connections the store reads with do not wait on a lock;
    /// their reads are run again by `query::fetch_rows`, which sleeps.
    #[tokio::test]
    async fn a_read_connection_does_not_wait_on_a_lock() -> anyhow::Result<()> {
        let store = Turso::in_memory_concurrent().await?;
        assert_eq!(
            busy_timeout(crate::readers::Reads::connection(&store.reader()?)).await?,
            0
        );
        assert_eq!(busy_timeout(&store.connect_read()?).await?, 0);
        assert_eq!(
            busy_timeout(&store.connect()?).await?,
            BUSY_TIMEOUT.as_millis() as i64
        );
        Ok(())
    }

    use super::*;

    /// The checkpoint threshold of `store`'s database, in bytes.
    async fn checkpoint_threshold(store: &Turso) -> anyhow::Result<i64> {
        let conn = store.connect()?;
        let mut rows = conn.query("PRAGMA mvcc_checkpoint_threshold", ()).await?;
        let row = rows.next().await?.expect("the pragma returns a row");
        Ok(row.get::<i64>(0)?)
    }

    /// Issue #544: a checkpoint stops the world for as long as its log is
    /// large, so a concurrent store keeps the log short, at every open, and
    /// lets the application choose otherwise.
    #[tokio::test]
    async fn a_concurrent_store_checkpoints_a_short_log() -> anyhow::Result<()> {
        let store = Turso::temporary_concurrent().await?;
        assert_eq!(checkpoint_threshold(&store).await?, CHECKPOINT_BYTES as i64);
        store.checkpoint_every(Some(1 << 20)).await?;
        assert_eq!(checkpoint_threshold(&store).await?, 1 << 20);
        store.checkpoint_every(None).await?;
        assert_eq!(checkpoint_threshold(&store).await?, -1);

        // Never by itself: the events stay in the log until asked.
        let event = |id: &str| Event {
            id: ulid::Ulid::generate(),
            aggregate_type: "demo/Page".into(),
            aggregate_id: id.into(),
            version: 1,
            name: "Created".into(),
            ..Default::default()
        };
        store.write(vec![event("p1")]).await?;
        store.checkpoint().await?;
        store.write(vec![event("p2")]).await?;
        let read = store
            .read(
                Some([EventFilter::by_type_raw("demo/Page")].into()),
                None,
                TenantFilter::All,
                Args::forward(10, None),
                None,
            )
            .await?;
        assert_eq!(read.edges.len(), 2, "a checkpoint loses nothing");

        let serial = Turso::in_memory().await?;
        assert!(serial.checkpoint_every(None).await.is_err());
        Ok(())
    }

    /// A store holding a few events of two types; the cursor of the last one.
    async fn store() -> anyhow::Result<(Turso, Value)> {
        let store = Turso::in_memory().await?;
        for (aggregate_type, name, id) in [
            ("demo/Page", "Created", "p1"),
            ("demo/Comment", "Posted", "c1"),
            ("demo/Page", "Edited", "p1"),
        ] {
            store
                .write(vec![Event {
                    id: Ulid::generate(),
                    aggregate_type: aggregate_type.into(),
                    aggregate_id: id.into(),
                    name: name.into(),
                    version: if name == "Edited" { 2 } else { 1 },
                    ..Default::default()
                }])
                .await?;
        }
        let head = store
            .read(
                None,
                Some(RoutingKey::All),
                TenantFilter::All,
                Args::backward(1, None),
                None,
            )
            .await?;
        let cursor = head.edges.first().expect("an event").cursor.clone();
        Ok((store, cursor))
    }

    async fn read_plan(
        store: &Turso,
        filters: &[EventFilter],
        cursor: Option<Value>,
    ) -> anyhow::Result<(String, Vec<String>)> {
        read_plan_under(store, filters, &RoutingKey::All, Args::forward(300, cursor)).await
    }

    async fn read_plan_under(
        store: &Turso,
        filters: &[EventFilter],
        routing_key: &RoutingKey,
        args: Args,
    ) -> anyhow::Result<(String, Vec<String>)> {
        let reader = read_reader(
            Some(filters),
            Some(routing_key),
            &TenantFilter::All,
            None,
            args,
        );
        let (prepared, _) = reader.prepared::<EventRow>()?;
        let plan = prepared.explain(&store.connect()?).await?;
        Ok((prepared.sql().to_owned(), plan))
    }

    fn count(plan: &[String], step: &str) -> usize {
        plan.iter().filter(|line| line.contains(step)).count()
    }

    fn assert_no_scan(plan: &[String]) {
        for line in plan {
            assert!(
                !line.contains("SORTER")
                    && !line.contains("MULTI-INDEX OR")
                    && !line.starts_with("SCAN event"),
                "not a seek: {line:?} in {plan:#?}"
            );
        }
    }

    #[tokio::test]
    async fn a_read_by_event_seeks_the_name_then_the_cursor() -> anyhow::Result<()> {
        let (store, cursor) = store().await?;
        let (_, plan) = read_plan(
            &store,
            &[EventFilter::by_event_raw("demo/Page", "Edited")],
            Some(cursor),
        )
        .await?;
        assert_eq!(
            count(
                &plan,
                "idx_event_type_name_cursor (aggregator_type=? AND name=? AND timestamp>=?)"
            ),
            1,
            "{plan:#?}"
        );
        assert_no_scan(&plan);
        Ok(())
    }

    #[tokio::test]
    async fn a_read_by_type_seeks_the_cursor() -> anyhow::Result<()> {
        let (store, cursor) = store().await?;
        let (_, plan) = read_plan(
            &store,
            &[EventFilter::by_type_raw("demo/Page")],
            Some(cursor),
        )
        .await?;
        assert_eq!(
            count(
                &plan,
                "idx_event_type_cursor (aggregator_type=? AND timestamp>=?)"
            ),
            1,
            "{plan:#?}"
        );
        assert_no_scan(&plan);
        Ok(())
    }

    /// A read by type from no cursor — the newest event a subscription
    /// follows, as `lag()` and a start from the latest read it, and the
    /// first pass of a subscription that never acknowledged — walks the
    /// index that carries the order from one end. With nothing said of the
    /// timestamp the planner took the stream index and sorted every event of
    /// the type (#631).
    #[tokio::test]
    async fn a_read_by_type_from_no_cursor_walks_the_cursor_index() -> anyhow::Result<()> {
        let (store, _) = store().await?;
        let one = [EventFilter::by_type_raw("demo/Page")];
        let several = [
            EventFilter::by_type_raw("demo/Page"),
            EventFilter::by_type_raw("demo/Comment"),
        ];
        for args in [Args::backward(1, None), Args::forward(300, None)] {
            let (_, plan) = read_plan_under(&store, &one, &RoutingKey::All, args.clone()).await?;
            assert_eq!(
                plan,
                ["SEARCH event USING INDEX idx_event_type_cursor (aggregator_type=? AND timestamp>=?)"],
                "{args:?}"
            );
            let (_, plan) =
                read_plan_under(&store, &several, &RoutingKey::All, args.clone()).await?;
            assert_eq!(
                count(
                    &plan,
                    "idx_event_type_cursor (aggregator_type=? AND timestamp>=?)"
                ),
                2,
                "{args:?}: {plan:#?}"
            );
            // The arms' top rows are sorted again: the one sort of the page.
            assert_eq!(count(&plan, "SORTER"), 1, "{args:?}: {plan:#?}");

            // Under a routing key, the index that carries it.
            for routing_key in [
                RoutingKey::Value(None),
                RoutingKey::Value(Some("eu".to_owned())),
            ] {
                let (_, plan) = read_plan_under(&store, &one, &routing_key, args.clone()).await?;
                assert_eq!(
                    plan,
                    ["SEARCH event USING INDEX idx_event_type_routing_cursor \
                      (aggregator_type=? AND routing_key=? AND timestamp>=?)"],
                    "{args:?} under {routing_key:?}"
                );
            }
        }
        Ok(())
    }

    #[tokio::test]
    async fn a_read_over_several_arms_seeks_each() -> anyhow::Result<()> {
        let (store, cursor) = store().await?;
        let filters = [
            EventFilter::by_event_raw("demo/Page", "Edited"),
            EventFilter::by_event_raw("demo/Page", "Created"),
            EventFilter::by_event_raw("demo/Comment", "Posted"),
        ];
        let (sql, plan) = read_plan(&store, &filters, Some(cursor)).await?;
        assert_eq!(sql.matches("UNION ALL").count(), 2, "{sql}");
        assert_eq!(
            count(
                &plan,
                "idx_event_type_name_cursor (aggregator_type=? AND name=? AND timestamp>=?)"
            ),
            3,
            "{plan:#?}"
        );
        assert_eq!(count(&plan, "MULTI-INDEX OR"), 0, "{plan:#?}");
        // The arms' top rows are sorted again: the one sort of the page.
        assert_eq!(count(&plan, "SORTER"), 1, "{plan:#?}");

        // Without a cursor (a subscription that never matched an event),
        // every arm still seeks its name.
        let (_, plan) = read_plan(&store, &filters, None).await?;
        assert_eq!(
            count(
                &plan,
                "idx_event_type_name_cursor (aggregator_type=? AND name=? AND timestamp>=?)"
            ),
            3,
            "{plan:#?}"
        );
        assert_eq!(count(&plan, "MULTI-INDEX OR"), 0, "{plan:#?}");
        Ok(())
    }

    /// A subscription reads under a routing key most of the time: its
    /// executor's default, or none. With no index carrying the name and the
    /// key together the read sought one and filtered the other, row by row:
    /// every event of the type past the cursor, whatever its name (#635).
    /// The plan showed a seek all the same, so the index is named here.
    #[tokio::test]
    async fn a_read_by_event_under_a_routing_key_seeks_the_key_too() -> anyhow::Result<()> {
        let (store, cursor) = store().await?;
        let one = [EventFilter::by_event_raw("demo/Page", "Edited")];
        let several = [
            EventFilter::by_event_raw("demo/Page", "Edited"),
            EventFilter::by_event_raw("demo/Comment", "Posted"),
        ];
        for routing_key in [
            RoutingKey::Value(None),
            RoutingKey::Value(Some("eu".to_owned())),
        ] {
            for (filters, arms) in [(&one[..], 1), (&several[..], 2)] {
                // A pass, and the forward read of `lag()`.
                let args = Args::forward(1, Some(cursor.clone()));
                let (_, plan) = read_plan_under(&store, filters, &routing_key, args).await?;
                assert_eq!(
                    count(
                        &plan,
                        "idx_event_type_name_routing_cursor \
                         (aggregator_type=? AND name=? AND routing_key=? AND timestamp>=?)"
                    ),
                    arms,
                    "{routing_key:?}: {plan:#?}"
                );
                // The newest event followed, as `lag()` and a start from
                // the latest read it.
                let args = Args::backward(1, None);
                let (_, plan) = read_plan_under(&store, filters, &routing_key, args).await?;
                assert_eq!(
                    count(
                        &plan,
                        "idx_event_type_name_routing_cursor \
                         (aggregator_type=? AND name=? AND routing_key=? AND timestamp>=?)"
                    ),
                    arms,
                    "{routing_key:?}: {plan:#?}"
                );
            }
        }
        Ok(())
    }

    /// The join copy (`evento-cluster`'s `snapshot_page`) reads the whole log
    /// — no filters, every routing key, every tenant — in cursor order, a
    /// page at a time. Without an index led by the cursor each page scanned
    /// and sorted the table (#505); `idx_event_cursor` seeks it.
    #[tokio::test]
    async fn an_unfiltered_read_seeks_the_cursor() -> anyhow::Result<()> {
        let (store, cursor) = store().await?;
        let unfiltered = |after: Option<Value>| {
            let reader = read_reader(
                None,
                None,
                &TenantFilter::All,
                None,
                Args::forward(300, after),
            );
            let (prepared, _) = reader.prepared::<EventRow>()?;
            assert!(!prepared.sql().contains("UNION"), "{}", prepared.sql());
            anyhow::Ok(prepared)
        };
        // A later page: a seek to the cursor, the rows in index order.
        let plan = unfiltered(Some(cursor))?.explain(&store.connect()?).await?;
        assert_eq!(
            count(&plan, "idx_event_cursor (timestamp>=?)"),
            1,
            "{plan:#?}"
        );
        assert_no_scan(&plan);
        // The first page: the index walked from its start, no sort.
        let plan = unfiltered(None)?.explain(&store.connect()?).await?;
        assert_eq!(
            plan,
            ["SEARCH event USING INDEX idx_event_cursor (timestamp>=?)"]
        );
        Ok(())
    }

    #[tokio::test]
    async fn a_projection_load_seeks_its_stream_once() -> anyhow::Result<()> {
        let (store, _) = store().await?;
        let filters = [
            EventFilter::exact_raw("demo/Page", "p1", "Created"),
            EventFilter::exact_raw("demo/Page", "p1", "Edited"),
        ];
        let reader = read_reader(
            Some(&filters),
            Some(&RoutingKey::All),
            &TenantFilter::Only("".into()),
            None,
            Args::forward(300, None),
        );
        let (prepared, _) = reader.prepared::<EventRow>()?;
        assert!(!prepared.sql().contains("UNION"), "{}", prepared.sql());
        let plan = prepared.explain(&store.connect()?).await?;
        assert_eq!(
            count(
                &plan,
                "idx_event_type_id_tenant_cursor \
                 (aggregator_type=? AND aggregator_id=? AND tenant=? AND timestamp>=?)"
            ),
            1,
            "{plan:#?}"
        );
        assert_no_scan(&plan);
        Ok(())
    }

    #[tokio::test]
    async fn overlapping_filters_read_as_one_or() -> anyhow::Result<()> {
        let (store, _) = store().await?;
        let filters = [
            EventFilter::by_type_raw("demo/Page"),
            EventFilter::by_event_raw("demo/Page", "Edited"),
        ];
        let (sql, _) = read_plan(&store, &filters, None).await?;
        assert!(!sql.contains("UNION"), "{sql}");
        assert!(sql.contains(" OR "), "{sql}");
        // Every event once.
        let page = store
            .read(
                Some(filters.to_vec().into()),
                Some(RoutingKey::All),
                TenantFilter::All,
                Args::forward(10, None),
                None,
            )
            .await?;
        assert_eq!(page.edges.len(), 2);
        Ok(())
    }

    #[tokio::test]
    async fn latest_timestamp_seeks_each_arm() -> anyhow::Result<()> {
        let (store, _) = store().await?;
        let filters = [
            EventFilter::by_event_raw("demo/Page", "Edited"),
            EventFilter::by_event_raw("demo/Comment", "Posted"),
            // An arm without events contributes a NULL that MAX ignores.
            EventFilter::by_event_raw("demo/Page", "Deleted"),
        ];
        let statement =
            latest_timestamp_statement(Some(&filters), Some(&RoutingKey::All), &TenantFilter::All);
        let prepared = query::prepare(&statement);
        let plan = prepared.explain(&store.connect()?).await?;
        assert_eq!(
            count(
                &plan,
                "COVERING INDEX idx_event_type_name_cursor (aggregator_type=? AND name=?)"
            ),
            3,
            "{plan:#?}"
        );
        let latest = store
            .latest_timestamp(
                Some(filters.to_vec().into()),
                Some(RoutingKey::All),
                TenantFilter::All,
            )
            .await?;
        let all = store
            .latest_timestamp(None, Some(RoutingKey::All), TenantFilter::All)
            .await?;
        assert_eq!(latest, all);
        assert!(latest > 0);
        Ok(())
    }
}
