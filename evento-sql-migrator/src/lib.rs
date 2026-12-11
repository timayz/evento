#![cfg_attr(docsrs, feature(doc_auto_cfg))]
//! SQL database migrations for the Evento event sourcing library.
//!
//! This crate provides database schema migrations required for storing events, snapshots,
//! and subscriber state in SQL databases. It supports SQLite, MySQL, and PostgreSQL through
//! feature flags.
//!
//! # Features
//!
//! - **`sqlite`** - Enables SQLite database support
//! - **`mysql`** - Enables MySQL database support
//! - **`postgres`** - Enables PostgreSQL database support
//!
//! All features are enabled by default. You can selectively enable only the databases you need:
//!
//! ```toml
//! [dependencies]
//! evento-sql-migrator = { version = "1.8", default-features = false, features = ["postgres"] }
//! ```
//!
//! # Usage
//!
//! The main entry point is the [`new`] function, which creates a [`Migrator`]
//! instance configured with all Evento migrations.
//!
//! ```rust,no_run
//! use sqlx_migrator::Plan;
//!
//! # async fn run(pool: sqlx::SqlitePool) -> Result<(), Box<dyn std::error::Error>> {
//! // Acquire a database connection
//! let mut conn = pool.acquire().await?;
//!
//! // Create the migrator for your database type
//! let migrator = evento_sql_migrator::new::<sqlx::Sqlite>()?;
//!
//! // Run all pending migrations
//! migrator.run(&mut *conn, &Plan::apply_all()).await?;
//! # Ok(())
//! # }
//! ```
//!
//! When using the main `evento` crate, the migrator is re-exported:
//!
//! ```rust,no_run
//! # fn run() -> Result<(), Box<dyn std::error::Error>> {
//! let migrator = evento::sql_migrator::new::<sqlx::Sqlite>()?;
//! # let _ = migrator;
//! # Ok(())
//! # }
//! ```
//!
//! # Migrations
//!
//! The crate includes the following migrations:
//!
//! - [`InitMigration`] - Creates the initial database schema (event, snapshot, subscriber tables)
//! - [`M0002`] - Adds `timestamp_subsec` column for sub-second precision timestamps
//! - [`M0003`] - Widens the event `name` column (no-op on databases created at the current schema)
//! - [`M0004`] - Replaces `idx_event_type` with a composite cursor-scan index
//! - [`M0005`] - Adds a leading-cursor index for no-routing-key subscription scans
//! - [`M0006`] - Repairs schema drift from early alphas (recreates `snapshot`, widens columns)
//!   and aligns `event` indexes with the hot read paths (aggregate-scoped cursor index, drops
//!   the redundant `(type, id)` prefix index, adds `id` to the routing cursor index)
//! - [`M0007`] - Keys snapshots by projection: recreates `snapshot` with primary key
//!   `(type, projection, id)` (existing snapshots are discarded; they are a cache)
//! - [`M0008`] - Adds the tenant: `event.tenant` joins the stream's identity (unique
//!   `(type, id, tenant, version)`) and gets a `(type, tenant, …cursor)` index, and
//!   `snapshot` is keyed by `(tenant, type, projection, id)` (snapshots discarded)
//! - [`M0009`] - Adds `idx_event_type_name_cursor`, so a subscription's reads by event
//!   name and its lag `MAX(timestamp)` seek instead of scanning the type
//! - [`M0010`] - Adds `idx_event_cursor`, so an unfiltered read of the whole log (the
//!   cluster's join copy) seeks its cursor instead of scanning and sorting the table
//! - [`M0011`] - Adds the `dead_letter` table: the events a subscription gave up on
//! - [`M0012`] - Adds `idx_event_type_name_routing_cursor`, so a subscription's reads by
//!   event name under a routing key seek the key too instead of filtering it row by row
//!
//! # Database Schema
//!
//! After running all migrations, the database will contain:
//!
//! ## Event Table
//!
//! Stores all domain events:
//!
//! | Column | Type | Description |
//! |--------|------|-------------|
//! | `id` | VARCHAR(26) | Event ID (ULID format) |
//! | `name` | VARCHAR(50) | Event type name |
//! | `aggregator_type` | VARCHAR(50) | Aggregate root type |
//! | `aggregator_id` | VARCHAR(64) | Aggregate root instance ID |
//! | `version` | INTEGER | Event sequence number |
//! | `data` | BLOB | Serialized event data |
//! | `metadata` | BLOB | Serialized event metadata |
//! | `routing_key` | VARCHAR(255) | Optional routing key |
//! | `tenant` | VARCHAR(255) | Tenant the aggregate belongs to (`''` = default tenant) |
//! | `timestamp` | BIGINT | Event timestamp (seconds) |
//! | `timestamp_subsec` | BIGINT | Sub-second precision |
//!
//! ## Snapshot Table
//!
//! Caches projection state; primary key `(tenant, type, projection, id)`:
//!
//! | Column | Type | Description |
//! |--------|------|-------------|
//! | `tenant` | VARCHAR(255) | Tenant the aggregate belongs to |
//! | `type` | VARCHAR(50) | Aggregate root type |
//! | `projection` | VARCHAR(255) | Name of the projection the snapshot belongs to |
//! | `id` | VARCHAR(64) | Aggregate root instance ID |
//! | `cursor` | TEXT | Event stream position the snapshot reflects |
//! | `revision` | TEXT | Projection revision the snapshot was taken at |
//! | `data` | BLOB | Serialized projection state |
//! | `created_at` | TIMESTAMP | Creation timestamp |
//! | `updated_at` | TIMESTAMP | Last update timestamp |
//!
//! ## Subscriber Table
//!
//! Tracks event subscription progress:
//!
//! | Column | Type | Description |
//! |--------|------|-------------|
//! | `key` | VARCHAR(255) | Subscriber identifier (primary key) |
//! | `worker_id` | VARCHAR(26) | Associated worker ID |
//! | `cursor` | TEXT | Current event stream position |
//! | `lag` | INTEGER | Seconds behind the newest matching event |
//! | `enabled` | BOOLEAN | Whether subscription is active |
//! | `created_at` | TIMESTAMP | Creation timestamp |
//! | `updated_at` | TIMESTAMP | Last update timestamp |
//!
//! ## Dead Letter Table
//!
//! The events a subscription gave up on; primary key `(subscriber, event_id)`:
//!
//! | Column | Type | Description |
//! |--------|------|-------------|
//! | `subscriber` | VARCHAR(255) | Storage key of the subscription |
//! | `event_id` | VARCHAR(26) | Event ID (ULID format) |
//! | `aggregator_type` | VARCHAR(255) | The event's aggregate root type |
//! | `aggregator_id` | VARCHAR(255) | The event's aggregate root instance ID |
//! | `name` | VARCHAR(255) | The event's type name |
//! | `tenant` | VARCHAR(255) | Tenant of the event's stream |
//! | `routing_key` | VARCHAR(255) | The event's routing key |
//! | `version` | BIGINT | The event's sequence number |
//! | `error` | TEXT | The last error |
//! | `attempts` | BIGINT | How many times the handler ran on the event |
//! | `timestamp` | BIGINT | When it was given up on (seconds) |

use sqlx_migrator::migrator::SupportedDatabase;
use sqlx_migrator::Migrator;

#[cfg(feature = "cluster")]
mod cluster;
mod m0001;
mod m0002;
mod m0003;
mod m0004;
mod m0005;
mod m0006;
mod m0007;
mod m0008;
mod m0009;
mod m0010;
mod m0011;
mod m0012;
mod step;

#[cfg(feature = "cluster")]
pub use cluster::ClusterMigration;
pub use m0001::InitMigration;
pub use m0002::M0002;
pub use m0003::M0003;
pub use m0004::M0004;
pub use m0005::M0005;
pub use m0006::M0006;
pub use m0007::M0007;
pub use m0008::M0008;
pub use m0009::M0009;
pub use m0010::M0010;
pub use m0011::M0011;
pub use m0012::M0012;

/// Creates a new [`Migrator`] instance with all Evento migrations registered.
///
/// The migrator is generic over the database type and works with SQLite, MySQL, and PostgreSQL
/// when the corresponding feature is enabled.
///
/// # Example
///
/// ```rust,no_run
/// use sqlx_migrator::Plan;
///
/// # async fn run(
/// #     conn: &mut sqlx::pool::PoolConnection<sqlx::MySql>,
/// # ) -> Result<(), Box<dyn std::error::Error>> {
/// // For SQLite
/// let migrator = evento_sql_migrator::new::<sqlx::Sqlite>()?;
///
/// // For PostgreSQL
/// let migrator = evento_sql_migrator::new::<sqlx::Postgres>()?;
///
/// // For MySQL
/// let migrator = evento_sql_migrator::new::<sqlx::MySql>()?;
///
/// // Run migrations
/// migrator.run(&mut **conn, &Plan::apply_all()).await?;
/// # Ok(())
/// # }
/// ```
///
/// # Errors
///
/// Returns an error if migration registration fails.
// Two definitions: the `cluster` build adds the consensus-journal migration (and its
// extra trait bound); the default build is unchanged — so the `ClusterMigration` bound
// never leaks onto callers (e.g. evento-sql's generic test harness) that don't opt in.
#[cfg(not(feature = "cluster"))]
pub fn new<DB: SupportedDatabase>() -> Result<Migrator<DB>, sqlx_migrator::Error>
where
    Migrator<DB>: Default,
    InitMigration: sqlx_migrator::Migration<DB>,
    M0002: sqlx_migrator::Migration<DB>,
    M0003: sqlx_migrator::Migration<DB>,
    M0004: sqlx_migrator::Migration<DB>,
    M0005: sqlx_migrator::Migration<DB>,
    M0006: sqlx_migrator::Migration<DB>,
    M0007: sqlx_migrator::Migration<DB>,
    M0008: sqlx_migrator::Migration<DB>,
    M0009: sqlx_migrator::Migration<DB>,
    M0010: sqlx_migrator::Migration<DB>,
    M0011: sqlx_migrator::Migration<DB>,
    M0012: sqlx_migrator::Migration<DB>,
{
    let mut migrator = Migrator::default();
    migrator.add_migration(Box::new(InitMigration))?;
    migrator.add_migration(Box::new(M0002))?;
    migrator.add_migration(Box::new(M0003))?;
    migrator.add_migration(Box::new(M0004))?;
    migrator.add_migration(Box::new(M0005))?;
    migrator.add_migration(Box::new(M0006))?;
    migrator.add_migration(Box::new(M0007))?;
    migrator.add_migration(Box::new(M0008))?;
    migrator.add_migration(Box::new(M0009))?;
    migrator.add_migration(Box::new(M0010))?;
    migrator.add_migration(Box::new(M0011))?;
    migrator.add_migration(Box::new(M0012))?;
    Ok(migrator)
}

/// Creates a new [`Migrator`] instance with all Evento migrations registered.
///
/// This is the `cluster` variant: identical to the default build, plus the
/// consensus-journal migration ([`ClusterMigration`]) required by
/// `evento-cluster`'s SQL journal.
///
/// # Example
///
/// ```rust,no_run
/// use sqlx_migrator::Plan;
///
/// # async fn run(
/// #     conn: &mut sqlx::pool::PoolConnection<sqlx::MySql>,
/// # ) -> Result<(), Box<dyn std::error::Error>> {
/// // For SQLite
/// let migrator = evento_sql_migrator::new::<sqlx::Sqlite>()?;
///
/// // For PostgreSQL
/// let migrator = evento_sql_migrator::new::<sqlx::Postgres>()?;
///
/// // For MySQL
/// let migrator = evento_sql_migrator::new::<sqlx::MySql>()?;
///
/// // Run migrations
/// migrator.run(&mut **conn, &Plan::apply_all()).await?;
/// # Ok(())
/// # }
/// ```
///
/// # Errors
///
/// Returns an error if migration registration fails.
#[cfg(feature = "cluster")]
pub fn new<DB: SupportedDatabase>() -> Result<Migrator<DB>, sqlx_migrator::Error>
where
    Migrator<DB>: Default,
    InitMigration: sqlx_migrator::Migration<DB>,
    M0002: sqlx_migrator::Migration<DB>,
    M0003: sqlx_migrator::Migration<DB>,
    M0004: sqlx_migrator::Migration<DB>,
    M0005: sqlx_migrator::Migration<DB>,
    M0006: sqlx_migrator::Migration<DB>,
    M0007: sqlx_migrator::Migration<DB>,
    M0008: sqlx_migrator::Migration<DB>,
    M0009: sqlx_migrator::Migration<DB>,
    M0010: sqlx_migrator::Migration<DB>,
    M0011: sqlx_migrator::Migration<DB>,
    M0012: sqlx_migrator::Migration<DB>,
    ClusterMigration: sqlx_migrator::Migration<DB>,
{
    let mut migrator = Migrator::default();
    migrator.add_migration(Box::new(InitMigration))?;
    migrator.add_migration(Box::new(M0002))?;
    migrator.add_migration(Box::new(M0003))?;
    migrator.add_migration(Box::new(M0004))?;
    migrator.add_migration(Box::new(M0005))?;
    migrator.add_migration(Box::new(M0006))?;
    migrator.add_migration(Box::new(M0007))?;
    migrator.add_migration(Box::new(M0008))?;
    migrator.add_migration(Box::new(M0009))?;
    migrator.add_migration(Box::new(M0010))?;
    migrator.add_migration(Box::new(M0011))?;
    migrator.add_migration(Box::new(M0012))?;
    // The optional evento-cluster consensus-journal tables.
    migrator.add_migration(Box::new(ClusterMigration))?;
    Ok(migrator)
}
