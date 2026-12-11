//! The shared executor scenarios and the SQL ones over SQLite, on one pool
//! and on a read/write pair.

use evento::sql::{RwSqlite, Sql};
use sqlx::{
    sqlite::{SqliteConnectOptions, SqlitePoolOptions},
    SqlitePool,
};
use std::str::FromStr;

mod pool;

fn rw_from_pools(pools: (SqlitePool, SqlitePool)) -> RwSqlite {
    let (r, w) = pools;
    (evento::Sqlite::from(r), evento::Sqlite::from(w)).into()
}

#[tokio::test]
async fn sqlite_routing_key() -> anyhow::Result<()> {
    let executor = create_sqlite_executor("routing_key").await?;

    evento_test::routing_key(&executor).await
}

#[tokio::test]
async fn sqlite_load() -> anyhow::Result<()> {
    let executor = create_sqlite_executor("load").await?;

    evento_test::load(&executor).await
}

#[tokio::test]
async fn sqlite_load_multiple_aggregator() -> anyhow::Result<()> {
    let executor = create_sqlite_executor("load_multiple_aggregator").await?;

    evento_test::load_multiple_aggregator(&executor).await
}

#[tokio::test]
async fn sqlite_load_with_snapshot() -> anyhow::Result<()> {
    let executor = create_sqlite_executor("load_with_snapshot").await?;

    evento_test::load_with_snapshot(&executor).await
}

#[tokio::test]
async fn sqlite_invalid_original_version() -> anyhow::Result<()> {
    let executor = create_sqlite_executor("invalid_original_version").await?;

    evento_test::invalid_original_version(&executor).await
}

#[tokio::test]
async fn sqlite_subscriber_running() -> anyhow::Result<()> {
    let pool = create_sqlite_pool("subscriber_running").await?;

    evento_test::subscriber_running::<Sql<sqlx::Sqlite>>(&pool.into()).await
}

#[tokio::test]
async fn sqlite_subscribe() -> anyhow::Result<()> {
    let pool = create_sqlite_pool("subscribe").await?;

    evento_test::subscribe::<Sql<sqlx::Sqlite>>(&pool.into()).await
}

#[tokio::test]
async fn sqlite_subscribe_low_latency() -> anyhow::Result<()> {
    let pool = create_sqlite_pool("subscribe_low_latency").await?;

    // Subscription latency ≈ stable_margin + a short re-check tick (the
    // watermark gate defers events younger than the margin). The default 1s
    // margin is sized for multi-process deployments; this single-writer test
    // DB shrinks it so the sub-500ms latency assertion measures the wake path.
    let executor =
        Sql::<sqlx::Sqlite>::from(pool).stable_margin(std::time::Duration::from_millis(50));
    evento_test::subscribe_low_latency::<Sql<sqlx::Sqlite>>(&executor).await
}

#[tokio::test]
async fn sqlite_subscribe_routing_key() -> anyhow::Result<()> {
    let pool = create_sqlite_pool("subscribe_routing_key").await?;

    evento_test::subscribe_routing_key::<Sql<sqlx::Sqlite>>(&pool.into()).await
}

#[tokio::test]
async fn sqlite_subscribe_default() -> anyhow::Result<()> {
    let pool = create_sqlite_pool("subscribe_default").await?;

    evento_test::subscribe_default::<Sql<sqlx::Sqlite>>(&pool.into()).await
}

#[tokio::test]
async fn sqlite_subscribe_multiple_aggregator() -> anyhow::Result<()> {
    let pool = create_sqlite_pool("subscribe_multiple_aggregator").await?;

    evento_test::subscribe_multiple_aggregator::<Sql<sqlx::Sqlite>>(&pool.into()).await
}

#[tokio::test]
async fn sqlite_subscribe_co_keyed_aggregator() -> anyhow::Result<()> {
    let pool = create_sqlite_pool("subscribe_co_keyed_aggregator").await?;

    evento_test::subscribe_co_keyed_aggregator::<Sql<sqlx::Sqlite>>(&pool.into()).await
}

#[tokio::test]
async fn sqlite_load_co_keyed_aggregator() -> anyhow::Result<()> {
    let pool = create_sqlite_pool("load_co_keyed_aggregator").await?;

    evento_test::load_co_keyed_aggregator::<Sql<sqlx::Sqlite>>(&pool.into()).await
}

#[tokio::test]
async fn sqlite_subscribe_routing_key_multiple_aggregator() -> anyhow::Result<()> {
    let pool = create_sqlite_pool("subscribe_routing_key_multiple_aggregator").await?;

    evento_test::subscribe_routing_key_multiple_aggregator::<Sql<sqlx::Sqlite>>(&pool.into()).await
}

#[tokio::test]
async fn sqlite_subscribe_default_multiple_aggregator() -> anyhow::Result<()> {
    let pool = create_sqlite_pool("subscribe_default_multiple_aggregator").await?;

    evento_test::subscribe_default_multiple_aggregator::<Sql<sqlx::Sqlite>>(&pool.into()).await
}

#[tokio::test]
async fn sqlite_subscribe_default_routing_key() -> anyhow::Result<()> {
    let pool = create_sqlite_pool("subscribe_default_routing_key").await?;

    evento_test::subscribe_default_routing_key::<Sql<sqlx::Sqlite>>(&pool.into()).await
}

#[tokio::test]
async fn sqlite_subscribe_default_routing_key_all_isolation() -> anyhow::Result<()> {
    let pool = create_sqlite_pool("subscribe_default_routing_key_all_isolation").await?;

    evento_test::subscribe_default_routing_key_all_isolation::<Sql<sqlx::Sqlite>>(&pool.into())
        .await
}

#[tokio::test]
async fn sqlite_all_commands() -> anyhow::Result<()> {
    let pool = create_sqlite_pool("all_commands").await?;

    evento_test::all_commands::<Sql<sqlx::Sqlite>>(&pool.into()).await
}

#[tokio::test]
async fn rw_sqlite_routing_key() -> anyhow::Result<()> {
    let executor = create_rw_sqlite_executor("routing_key").await?;

    evento_test::routing_key(&executor).await
}

#[tokio::test]
async fn rw_sqlite_load() -> anyhow::Result<()> {
    let executor = create_rw_sqlite_executor("load").await?;

    evento_test::load(&executor).await
}

#[tokio::test]
async fn rw_sqlite_load_multiple_aggregator() -> anyhow::Result<()> {
    let executor = create_rw_sqlite_executor("load_multiple_aggregator").await?;

    evento_test::load_multiple_aggregator(&executor).await
}

#[tokio::test]
async fn rw_sqlite_load_with_snapshot() -> anyhow::Result<()> {
    let executor = create_rw_sqlite_executor("load_with_snapshot").await?;

    evento_test::load_with_snapshot(&executor).await
}

#[tokio::test]
async fn rw_sqlite_invalid_original_version() -> anyhow::Result<()> {
    let executor = create_rw_sqlite_executor("invalid_original_version").await?;

    evento_test::invalid_original_version(&executor).await
}

#[tokio::test]
async fn rw_sqlite_subscriber_running() -> anyhow::Result<()> {
    let pool = create_rw_sqlite_pool("subscriber_running").await?;

    evento_test::subscriber_running::<RwSqlite>(&rw_from_pools(pool)).await
}

#[tokio::test]
async fn rw_sqlite_subscribe() -> anyhow::Result<()> {
    let pool = create_rw_sqlite_pool("subscribe").await?;

    evento_test::subscribe::<RwSqlite>(&rw_from_pools(pool)).await
}

#[tokio::test]
async fn rw_sqlite_subscribe_routing_key() -> anyhow::Result<()> {
    let pool = create_rw_sqlite_pool("subscribe_routing_key").await?;

    evento_test::subscribe_routing_key::<RwSqlite>(&rw_from_pools(pool)).await
}

#[tokio::test]
async fn rw_sqlite_subscribe_default() -> anyhow::Result<()> {
    let pool = create_rw_sqlite_pool("subscribe_default").await?;

    evento_test::subscribe_default::<RwSqlite>(&rw_from_pools(pool)).await
}

#[tokio::test]
async fn rw_sqlite_subscribe_multiple_aggregator() -> anyhow::Result<()> {
    let pool = create_rw_sqlite_pool("subscribe_multiple_aggregator").await?;

    evento_test::subscribe_multiple_aggregator::<RwSqlite>(&rw_from_pools(pool)).await
}

#[tokio::test]
async fn rw_sqlite_subscribe_co_keyed_aggregator() -> anyhow::Result<()> {
    let pool = create_rw_sqlite_pool("subscribe_co_keyed_aggregator").await?;

    evento_test::subscribe_co_keyed_aggregator::<RwSqlite>(&rw_from_pools(pool)).await
}

#[tokio::test]
async fn rw_sqlite_load_co_keyed_aggregator() -> anyhow::Result<()> {
    let pool = create_rw_sqlite_pool("load_co_keyed_aggregator").await?;

    evento_test::load_co_keyed_aggregator::<RwSqlite>(&rw_from_pools(pool)).await
}

#[tokio::test]
async fn rw_sqlite_subscribe_routing_key_multiple_aggregator() -> anyhow::Result<()> {
    let pool = create_rw_sqlite_pool("subscribe_routing_key_multiple_aggregator").await?;

    evento_test::subscribe_routing_key_multiple_aggregator::<RwSqlite>(&rw_from_pools(pool)).await
}

#[tokio::test]
async fn rw_sqlite_subscribe_default_multiple_aggregator() -> anyhow::Result<()> {
    let pool = create_rw_sqlite_pool("subscribe_default_multiple_aggregator").await?;

    evento_test::subscribe_default_multiple_aggregator::<RwSqlite>(&rw_from_pools(pool)).await
}

#[tokio::test]
async fn rw_sqlite_all_commands() -> anyhow::Result<()> {
    let pool = create_rw_sqlite_pool("all_commands").await?;

    evento_test::all_commands::<RwSqlite>(&rw_from_pools(pool)).await
}

#[tokio::test]
async fn sqlite_forward_asc() -> anyhow::Result<()> {
    let pool = create_sqlite_pool("forward_asc").await?;

    pool::forward_asc(pool).await
}

#[tokio::test]
async fn sqlite_forward_desc() -> anyhow::Result<()> {
    let pool = create_sqlite_pool("forward_desc").await?;

    pool::forward_desc(pool).await
}

#[tokio::test]
async fn sqlite_backward_asc() -> anyhow::Result<()> {
    let pool = create_sqlite_pool("backward_asc").await?;

    pool::backward_asc(pool).await
}

#[tokio::test]
async fn sqlite_backward_desc() -> anyhow::Result<()> {
    let pool = create_sqlite_pool("backward_desc").await?;

    pool::backward_desc(pool).await
}

#[tokio::test]
async fn sqlite_reader_reuse() -> anyhow::Result<()> {
    let pool = create_sqlite_pool("reader_reuse").await?;

    pool::reader_reuse(pool).await
}

async fn create_rw_sqlite_executor(
    key: impl Into<String>,
) -> anyhow::Result<evento::Rw<evento::Sqlite, evento::Sqlite>> {
    let (r, w) = create_rw_sqlite_pool(key).await?;
    Ok((evento::Sqlite::from(r), evento::Sqlite::from(w)).into())
}

async fn create_sqlite_executor(key: impl Into<String>) -> anyhow::Result<evento::Evento> {
    let executor: evento::Sqlite = create_sqlite_pool(key).await?.into();

    Ok(executor.into())
}

async fn create_rw_sqlite_pool(key: impl Into<String>) -> anyhow::Result<(SqlitePool, SqlitePool)> {
    let key = key.into();
    let key = format!("rw_{key}");
    let url = format!("sqlite:../target/tmp/test_sql_{key}.db");

    let w = create_sqlite_pool(key).await?;
    sqlx::query("PRAGMA journal_mode = WAL").execute(&w).await?;
    sqlx::query("PRAGMA busy_timeout = 5000")
        .execute(&w)
        .await?;
    sqlx::query("PRAGMA synchronous = NORMAL")
        .execute(&w)
        .await?;
    sqlx::query("PRAGMA cache_size = -20000")
        .execute(&w)
        .await?;
    sqlx::query("PRAGMA foreign_keys = true")
        .execute(&w)
        .await?;
    sqlx::query("PRAGMA temp_store = memory")
        .execute(&w)
        .await?;

    let options = SqliteConnectOptions::from_str(&url)?.read_only(true);

    let r = SqlitePoolOptions::new().connect_with(options).await?;
    sqlx::query("PRAGMA journal_mode = WAL").execute(&r).await?;
    sqlx::query("PRAGMA busy_timeout = 5000")
        .execute(&r)
        .await?;
    sqlx::query("PRAGMA synchronous = NORMAL")
        .execute(&r)
        .await?;
    sqlx::query("PRAGMA cache_size = -20000")
        .execute(&r)
        .await?;
    sqlx::query("PRAGMA foreign_keys = true")
        .execute(&r)
        .await?;
    sqlx::query("PRAGMA temp_store = memory")
        .execute(&r)
        .await?;

    Ok((r, w))
}

async fn create_sqlite_pool(key: impl Into<String>) -> anyhow::Result<SqlitePool> {
    let key = key.into();
    let url = format!("sqlite:../target/tmp/test_sql_{key}.db");

    pool::create_pool(url).await
}

#[tokio::test]
async fn sqlite_read_order_timestamp() -> anyhow::Result<()> {
    let executor = create_sqlite_executor("read_order_timestamp").await?;
    evento_test::read_order_timestamp(&executor).await
}

#[tokio::test]
async fn sqlite_exact_filter() -> anyhow::Result<()> {
    let executor = create_sqlite_executor("exact_filter").await?;
    evento_test::exact_filter(&executor).await
}

#[tokio::test]
async fn sqlite_write_restamps_client_clock() -> anyhow::Result<()> {
    let executor = create_sqlite_executor("write_restamps_client_clock").await?;
    evento_test::write_restamps_client_clock(&executor).await
}

#[tokio::test]
async fn sqlite_write_validates_every_event() -> anyhow::Result<()> {
    let executor = create_sqlite_executor("write_validates_every_event").await?;
    evento_test::write_validates_every_event(&executor).await
}

#[tokio::test]
async fn sqlite_concurrent_append() -> anyhow::Result<()> {
    let executor = create_sqlite_executor("concurrent_append").await?;
    evento_test::concurrent_append(&executor).await
}

#[tokio::test]
async fn sqlite_strict_unhandled() -> anyhow::Result<()> {
    let executor = create_sqlite_executor("strict_unhandled").await?;
    evento_test::strict_unhandled(&executor).await
}

#[tokio::test]
async fn sqlite_tombstone() -> anyhow::Result<()> {
    let executor = create_sqlite_executor("tombstone").await?;
    evento_test::tombstone(&executor).await
}

#[tokio::test]
async fn sqlite_subscription_data() -> anyhow::Result<()> {
    let executor = create_sqlite_executor("subscription_data").await?;
    evento_test::subscription_data(&executor).await
}

#[tokio::test]
async fn sqlite_subscription_stop_reason() -> anyhow::Result<()> {
    let executor = create_sqlite_executor("subscription_stop_reason").await?;
    evento_test::subscription_stop_reason(&executor).await
}

#[tokio::test]
async fn sqlite_subscription_shutdown_acknowledges_in_flight() -> anyhow::Result<()> {
    let executor = create_sqlite_executor("subscription_shutdown_acknowledges_in_flight").await?;
    evento_test::subscription_shutdown_acknowledges_in_flight(&executor).await
}

#[tokio::test]
async fn sqlite_subscription_all_counts() -> anyhow::Result<()> {
    let executor = create_sqlite_executor("subscription_all_counts").await?;
    evento_test::subscription_all_counts(&executor).await
}

#[tokio::test]
async fn sqlite_snapshot_revision_scope() -> anyhow::Result<()> {
    let executor = create_sqlite_executor("snapshot_revision_scope").await?;
    evento_test::snapshot_revision_scope(&executor).await
}

#[tokio::test]
async fn sqlite_snapshot_projection_scope() -> anyhow::Result<()> {
    let executor = create_sqlite_executor("snapshot_projection_scope").await?;
    evento_test::snapshot_projection_scope(&executor).await
}

#[tokio::test]
async fn sqlite_upcast_load() -> anyhow::Result<()> {
    let executor = create_sqlite_executor("upcast_load").await?;
    evento_test::upcast_load(&executor).await
}

#[tokio::test]
async fn sqlite_upcast_nearest_target() -> anyhow::Result<()> {
    let executor = create_sqlite_executor("upcast_nearest_target").await?;
    evento_test::upcast_nearest_target(&executor).await
}

#[tokio::test]
async fn sqlite_upcast_explicit_wins() -> anyhow::Result<()> {
    let executor = create_sqlite_executor("upcast_explicit_wins").await?;
    evento_test::upcast_explicit_wins(&executor).await
}

#[tokio::test]
async fn sqlite_upcast_skip() -> anyhow::Result<()> {
    let executor = create_sqlite_executor("upcast_skip").await?;
    evento_test::upcast_skip(&executor).await
}

#[tokio::test]
async fn sqlite_upcast_strict_unhandled_target() -> anyhow::Result<()> {
    let executor = create_sqlite_executor("upcast_strict_unhandled_target").await?;
    evento_test::upcast_strict_unhandled_target(&executor).await
}

#[tokio::test]
async fn sqlite_upcast_subscription() -> anyhow::Result<()> {
    let executor = create_sqlite_executor("upcast_subscription").await?;
    evento_test::upcast_subscription(&executor).await
}

#[tokio::test]
async fn sqlite_upcast_projection_subscription() -> anyhow::Result<()> {
    let executor = create_sqlite_executor("upcast_projection_subscription").await?;
    evento_test::upcast_projection_subscription(&executor).await
}

#[tokio::test]
async fn sqlite_upcast_tombstone() -> anyhow::Result<()> {
    let executor = create_sqlite_executor("upcast_tombstone").await?;
    evento_test::upcast_tombstone(&executor).await
}

#[tokio::test]
async fn sqlite_upcast_has_event() -> anyhow::Result<()> {
    let executor = create_sqlite_executor("upcast_has_event").await?;
    evento_test::upcast_has_event(&executor).await
}

#[tokio::test]
async fn sqlite_read_stream() -> anyhow::Result<()> {
    let executor = create_sqlite_executor("read_stream").await?;
    evento_test::read_stream(&executor).await
}

#[tokio::test]
async fn sqlite_read_drains_pages() -> anyhow::Result<()> {
    let executor = create_sqlite_executor("read_drains_pages").await?;
    evento_test::read_drains_pages(&executor).await
}

#[tokio::test]
async fn sqlite_read_limit() -> anyhow::Result<()> {
    let executor = create_sqlite_executor("read_limit").await?;
    evento_test::read_limit(&executor).await
}

#[tokio::test]
async fn sqlite_read_page_cursor() -> anyhow::Result<()> {
    let executor = create_sqlite_executor("read_page_cursor").await?;
    evento_test::read_page_cursor(&executor).await
}

#[tokio::test]
async fn sqlite_read_decode() -> anyhow::Result<()> {
    let executor = create_sqlite_executor("read_decode").await?;
    evento_test::read_decode(&executor).await
}

#[tokio::test]
async fn sqlite_read_routing_key() -> anyhow::Result<()> {
    let executor = create_sqlite_executor("read_routing_key").await?;
    evento_test::read_routing_key(&executor).await
}

#[tokio::test]
async fn sqlite_subscription_start_from_latest() -> anyhow::Result<()> {
    let executor = create_sqlite_executor("sub_start_from_latest").await?;
    evento_test::subscription_start_from_latest(&executor).await
}

#[tokio::test]
async fn sqlite_subscription_ephemeral() -> anyhow::Result<()> {
    let executor = create_sqlite_executor("sub_ephemeral").await?;
    evento_test::subscription_ephemeral(&executor).await
}

#[tokio::test]
async fn sqlite_subscription_ephemeral_start_from_latest() -> anyhow::Result<()> {
    let executor = create_sqlite_executor("sub_ephemeral_start_from_latest").await?;
    evento_test::subscription_ephemeral_start_from_latest(&executor).await
}

#[tokio::test]
async fn sqlite_subscription_ephemeral_concurrent_same_key() -> anyhow::Result<()> {
    let executor = create_sqlite_executor("sub_ephemeral_concurrent_same_key").await?;
    evento_test::subscription_ephemeral_concurrent_same_key(&executor).await
}

#[tokio::test]
async fn sqlite_subscription_context_stop() -> anyhow::Result<()> {
    let executor = create_sqlite_executor("sub_context_stop").await?;
    evento_test::subscription_context_stop(&executor).await
}

#[tokio::test]
async fn sqlite_subscription_live() -> anyhow::Result<()> {
    let executor = create_sqlite_executor("sub_live").await?;
    evento_test::subscription_live(&executor).await
}

#[tokio::test]
async fn sqlite_subscription_ephemeral_run_once() -> anyhow::Result<()> {
    let executor = create_sqlite_executor("sub_ephemeral_run_once").await?;
    evento_test::subscription_ephemeral_run_once(&executor).await
}

#[tokio::test]
async fn sqlite_replicate_large_batch() -> anyhow::Result<()> {
    let executor = create_sqlite_executor("replicate_large_batch").await?;

    evento_test::replicate_large_batch(&executor).await
}

#[tokio::test]
async fn sqlite_m0008_round_trip() -> anyhow::Result<()> {
    let pool = create_sqlite_pool("m0008_round_trip").await?;
    pool::m0008_round_trip(pool).await
}

#[tokio::test]
async fn sqlite_m0009_round_trip() -> anyhow::Result<()> {
    let pool = create_sqlite_pool("m0009_round_trip").await?;
    pool::m0009_round_trip(pool).await
}

#[tokio::test]
async fn sqlite_the_writes_of_another_executor_wake_their_watchers() -> anyhow::Result<()> {
    let pool = create_sqlite_pool("the_writes_of_another_executor_wake_their_watchers").await?;
    pool::the_writes_of_another_executor_wake_their_watchers(pool).await
}

#[tokio::test]
async fn sqlite_several_filters_page_like_every_event() -> anyhow::Result<()> {
    let pool = create_sqlite_pool("several_filters_page_like_every_event").await?;
    pool::several_filters_page_like_every_event(pool).await
}

#[tokio::test]
async fn sqlite_a_subset_of_arms_pages_in_order_without_duplicates() -> anyhow::Result<()> {
    let pool = create_sqlite_pool("a_subset_of_arms_pages_in_order_without_duplicates").await?;
    pool::a_subset_of_arms_pages_in_order_without_duplicates(pool).await
}

#[tokio::test]
async fn sqlite_latest_timestamp_is_the_greatest_arm() -> anyhow::Result<()> {
    let pool = create_sqlite_pool("latest_timestamp_is_the_greatest_arm").await?;
    pool::latest_timestamp_is_the_greatest_arm(pool).await
}

#[tokio::test]
async fn sqlite_tenant_streams_are_isolated() -> anyhow::Result<()> {
    let executor = create_sqlite_executor("tenant_streams_are_isolated").await?;
    evento_test::tenant_streams_are_isolated(&executor).await
}

#[tokio::test]
async fn sqlite_tenant_subscriptions() -> anyhow::Result<()> {
    let executor = create_sqlite_executor("tenant_subscriptions").await?;
    evento_test::tenant_subscriptions(&executor).await
}

#[tokio::test]
async fn sqlite_tenant_filtered_subscription() -> anyhow::Result<()> {
    let executor = create_sqlite_executor("tenant_filtered_subscription").await?;
    evento_test::tenant_filtered_subscription(&executor).await
}

#[tokio::test]
async fn sqlite_undecodable_event_is_skipped() -> anyhow::Result<()> {
    let executor = create_sqlite_executor("undecodable_event_is_skipped").await?;
    evento_test::undecodable_event_is_skipped(&executor).await
}

#[tokio::test]
async fn sqlite_dead_letters() -> anyhow::Result<()> {
    let executor = create_sqlite_executor("dead_letters").await?;
    evento_test::dead_letters(&executor).await
}

#[tokio::test]
async fn sqlite_subscription_lag() -> anyhow::Result<()> {
    let executor = create_sqlite_executor("subscription_lag").await?;
    evento_test::subscription_lag(&executor).await
}

#[tokio::test]
async fn sqlite_tenant_projection_subscription() -> anyhow::Result<()> {
    let executor = create_sqlite_executor("tenant_projection_subscription").await?;
    evento_test::tenant_projection_subscription(&executor).await
}

#[tokio::test]
async fn sqlite_tenant_projection_write_gateway() -> anyhow::Result<()> {
    let executor = create_sqlite_executor("tenant_projection_write_gateway").await?;
    evento_test::tenant_projection_write_gateway(&executor).await
}

#[tokio::test]
async fn sqlite_tenant_snapshots_are_isolated() -> anyhow::Result<()> {
    let executor = create_sqlite_executor("tenant_snapshots_are_isolated").await?;
    evento_test::tenant_snapshots_are_isolated(&executor).await
}

#[tokio::test]
async fn sqlite_delete_stream() -> anyhow::Result<()> {
    let executor = create_sqlite_executor("delete_stream").await?;

    evento_test::delete_stream(&executor).await
}

/// Not a test: what idle subscriptions cost the store under writes (#536).
/// `SIZING_WRITERS=1 cargo test -p evento-sql --test sqlite sizing -- --ignored --nocapture`
/// (the test pool has no busy timeout: a second writer finds the database
/// locked).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "a measurement, not a test"]
async fn sizing_idle_subscriptions() -> anyhow::Result<()> {
    let pool = create_sqlite_pool("sizing_idle_subscriptions").await?;
    evento_test::sizing_idle_subscriptions(&Sql::<sqlx::Sqlite>::from(pool)).await
}
