//! A client over a store that hears every write (issue #628): it says so
//! once its server answered, a subscription at rest over it is past an event
//! at no poll, and a watcher is woken for what was written while the
//! connection was down.

use std::sync::{Arc, Mutex};
use std::time::Duration;

use bank::aggregator::AccountOpened;
use bank::{AccountType, OpenAccount};
use evento::cursor::Args;
use evento::metadata::Event;
use evento::subscription::{Context, SubscriptionBuilder};
use evento::{Executor, Sidecar, TenantFilter};
use evento_core::{EventFilter, RoutingKey, WriteInterest};
use evento_fjall::Fjall;
use evento_remote::{serve, Client};
use tokio::net::TcpListener;

async fn eventually(what: &str, mut ok: impl FnMut() -> bool) {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    while !ok() {
        assert!(tokio::time::Instant::now() < deadline, "timed out: {what}");
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

/// The stamp of the last event of `store`.
async fn last_stamp(store: &Fjall) -> anyhow::Result<u64> {
    let events = store
        .read(None, None, TenantFilter::All, Args::backward(1, None), None)
        .await?;
    Ok(events.edges[0].node.timestamp_micros())
}

/// An event no subscription of these tests follows.
fn other(id: &str) -> evento::Event {
    evento::Event {
        id: ulid::Ulid::generate(),
        aggregate_type: "test/Other".to_owned(),
        aggregate_id: id.to_owned(),
        version: 1,
        name: "Happened".to_owned(),
        ..Default::default()
    }
}

#[derive(Clone, Default)]
struct Opened(Arc<Mutex<Vec<String>>>);

#[evento::subscription]
async fn on_account_opened<E: Executor>(
    context: &Context<'_, E>,
    event: Event<AccountOpened>,
) -> anyhow::Result<()> {
    let opened = context.extract::<Opened>();
    opened.0.lock().unwrap().push(event.aggregate_id.clone());
    Ok(())
}

#[tokio::test]
async fn a_client_says_what_its_server_hears_once_it_answered() -> anyhow::Result<()> {
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let addr = listener.local_addr()?;
    drop(listener);
    let client = Client::builder(addr)
        .reconnect_backoff(Duration::from_millis(5), Duration::from_millis(20))
        .connect_lazy();
    assert!(!client.hears_every_write(), "not known yet");
    client
        .heard_timestamp()
        .await
        .expect_err("nothing to ask yet");

    let _server = serve(TcpListener::bind(addr).await?, Fjall::temporary()?);
    client.connected().await?;
    assert!(client.hears_every_write());
    client.heard_timestamp().await?;
    // The events of a sidecar are the client's, and so is what tells of
    // them.
    assert!(Sidecar::new(client, Fjall::temporary()?).hears_every_write());
    Ok(())
}

/// A subscription left to its default polls every 5 s over such a client.
/// At rest it is past an event it does not follow well before that, and it
/// is never said past an event it follows before it handled it.
#[tokio::test]
async fn a_subscription_at_rest_over_a_client_is_past_an_event_at_no_poll() -> anyhow::Result<()> {
    let store = Fjall::temporary()?;
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let addr = listener.local_addr()?;
    let _server = serve(listener, store.clone());
    let client = Client::connect(addr).await?;
    let opened = Opened::default();
    let subscription = SubscriptionBuilder::new("catalog")
        .data(opened.clone())
        .handler(on_account_opened())
        .no_retry()
        .start(&client)
        .await?;

    // Written by another process of the store, as far as the client knows.
    store.write(vec![other("o0")]).await?;
    let stamp = last_stamp(&store).await?;
    tokio::time::timeout(Duration::from_secs(2), subscription.handled_through(stamp))
        .await
        .expect("past it before the next poll")
        .unwrap();
    assert!(opened.0.lock().unwrap().is_empty());

    for round in 0..20 {
        let account = bank::Command(store.clone())
            .open_account(OpenAccount {
                owner_id: format!("owner-{round}"),
                owner_name: "ada".to_owned(),
                account_type: AccountType::Checking,
                currency: "USD".to_owned(),
                initial_balance: 100,
            })
            .await?;
        let stamp = last_stamp(&store).await?;
        tokio::time::timeout(Duration::from_secs(2), subscription.handled_through(stamp))
            .await
            .expect("woken by the write")
            .unwrap();
        assert_eq!(
            opened.0.lock().unwrap().last(),
            Some(&account),
            "round {round}: said past an event that was not handled"
        );
    }

    subscription.shutdown().await?;
    Ok(())
}

/// No notify is sent for the writes that land while the connection is down:
/// the watcher is woken once it is back.
#[tokio::test]
async fn a_watcher_is_woken_for_what_was_written_while_the_connection_was_down(
) -> anyhow::Result<()> {
    let store = Fjall::temporary()?;
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let addr = listener.local_addr()?;
    let server = serve(listener, store.clone());
    let client = Client::builder(addr)
        .reconnect_backoff(Duration::from_millis(5), Duration::from_millis(20))
        .connect()
        .await?;
    let mut writes = client
        .write_watch_for(&WriteInterest {
            filters: Some([EventFilter::by_type_raw("test/Other")].into()),
            routing_key: Some(RoutingKey::Value(None)),
            tenant: TenantFilter::All,
        })
        .unwrap();
    // Named once as it is registered.
    tokio::time::timeout(Duration::from_secs(5), writes.changed()).await??;
    client.heard_timestamp().await?;
    writes.borrow_and_update();

    server.shutdown().await;
    eventually("the client sees the connection go", || {
        !client.state().is_connected()
    })
    .await;
    store.write(vec![other("o0")]).await?;
    assert!(!writes.has_changed()?, "nothing tells of it");

    let _server = serve(TcpListener::bind(addr).await?, store.clone());
    tokio::time::timeout(Duration::from_secs(5), writes.changed()).await??;
    Ok(())
}
