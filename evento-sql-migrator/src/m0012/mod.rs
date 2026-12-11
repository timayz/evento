//! Adds the event name + routing key cursor index.
//!
//! A subscription that follows events by name reads under a routing key most
//! of the time: its executor's default, or none (`routing_key IS NULL`). No
//! index carried the name and the key together, so such a read sought one
//! and filtered the other row by row: every event of the type past the
//! cursor under that key, whatever its name, or every event of the name
//! under another key. A subscription following a name seldom written, on a
//! type written to all the time, paid for each event since its cursor, on
//! every pass and every `lag()` (#635, the SQL half).
//! `idx_event_type_name_routing_cursor` on `(aggregator_type, name,
//! routing_key, …cursor)` seeks the name, the key, then the cursor.

use sea_query::Index;
use sqlx_migrator::vec_box;

use evento_sql::Event;

use crate::step::{step_operation, Backend, Step};

/// Migration that indexes events by type, name, routing key and cursor.
///
/// ## Changes
///
/// 1. Creates `idx_event_type_name_routing_cursor` on `(aggregator_type,
///    name, routing_key, timestamp, timestamp_subsec, version, id)`.
///
/// ## Dependencies
///
/// This migration depends on [`M0011`](crate::M0011).
pub struct M0012;

#[cfg(feature = "sqlite")]
sqlx_migrator::sqlite_migration!(
    M0012,
    "main",
    "m0012",
    vec_box![crate::M0011],
    vec_box![CreateTypeNameRoutingCursorIdx]
);

#[cfg(feature = "mysql")]
sqlx_migrator::mysql_migration!(
    M0012,
    "main",
    "m0012",
    vec_box![crate::M0011],
    vec_box![CreateTypeNameRoutingCursorIdx]
);

#[cfg(feature = "postgres")]
sqlx_migrator::postgres_migration!(
    M0012,
    "main",
    "m0012",
    vec_box![crate::M0011],
    vec_box![CreateTypeNameRoutingCursorIdx]
);

/// Creates `idx_event_type_name_routing_cursor`.
pub struct CreateTypeNameRoutingCursorIdx;

impl Step for CreateTypeNameRoutingCursorIdx {
    fn up(&self, backend: Backend) -> Vec<String> {
        vec![backend.schema(
            Index::create()
                .name("idx_event_type_name_routing_cursor")
                .table(Event::Table)
                .col(Event::AggregatorType)
                .col(Event::Name)
                .col(Event::RoutingKey)
                .col(Event::Timestamp)
                .col(Event::TimestampSubsec)
                .col(Event::Version)
                .col(Event::Id),
        )]
    }

    fn down(&self, backend: Backend) -> Vec<String> {
        vec![backend.schema(
            Index::drop()
                .name("idx_event_type_name_routing_cursor")
                .table(Event::Table),
        )]
    }
}

step_operation!(CreateTypeNameRoutingCursorIdx);
