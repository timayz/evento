//! Shared conformance test suite for evento [`Executor`] backends.
//!
//! Each public async function is one scenario, generic over the executor, so
//! every backend (`evento-sql`, `evento-fjall`, `evento-remote`, …) runs the
//! exact same behavioral checks. A backend's integration test simply calls
//! each scenario with its executor:
//!
//! ```rust,ignore
//! #[tokio::test]
//! async fn load() -> anyhow::Result<()> {
//!     evento_test::load(&my_executor().into()).await
//! }
//! ```

use std::collections::HashMap;

use bank::aggregator::{BankAccount, Created, MoneyDeposited, NameChanged};
use bank::{
    load_account_details, AccountDetailsView, AccountStatus, AccountType, ChangeOverdraftLimit,
    CloseAccount, DepositMoney, FreezeAccount, OpenAccount, ReceiveMoney, TransferMoney,
    UnfreezeAccount, WithdrawMoney,
};
use evento::cursor::{self, Order, ReadResult};
use evento::Event;
use evento::{
    cursor::Args, Aggregate, AggregateExt, EventFilter, Executor, ProjectionAggregate,
    TenantFilter, WriteError,
};
use rand::seq::IndexedRandom;
use rand::RngExt;
use ulid::Ulid;

async fn last_routing_key<E: Executor>(
    executor: &E,
    id: impl Into<String>,
) -> anyhow::Result<Option<String>> {
    let events = executor
        .read(
            Some([EventFilter::by_id::<BankAccount>(id)].into()),
            None,
            TenantFilter::All,
            Args::backward(1, None),
            None,
        )
        .await?
        .edges;
    Ok(events.first().unwrap().node.routing_key.clone())
}

/// Blocks until the stability watermark has passed every event committed so
/// far, so a watermark-bounded read can actually see them.
///
/// Returns immediately on a backend without a watermark (fjall, and remote over
/// a served fjall store), where such reads are unbounded anyway. On SQL this
/// waits out the configured `stable_margin` (1s by default).
async fn wait_for_stable_watermark<E: Executor>(executor: &E) -> anyhow::Result<()> {
    use std::time::{Duration, Instant};

    // `latest_timestamp` has whole-second resolution, so cover the entire
    // latest second — the same bound `run_once` uses.
    let target = executor
        .latest_timestamp(None, None, TenantFilter::All)
        .await?
        .saturating_add(1)
        .saturating_mul(1_000_000);

    let deadline = Instant::now() + Duration::from_secs(15);
    loop {
        match executor.stable_timestamp().await? {
            None => return Ok(()),
            Some(w) if w >= target => return Ok(()),
            _ => {}
        }
        if Instant::now() >= deadline {
            anyhow::bail!("the stability watermark did not reach {target} within 15s");
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
}

/// Scenario: committed events fold into the expected projection state on load.
pub async fn load<E: Executor + Clone>(executor: &E) -> anyhow::Result<()> {
    let cmd = bank::Command(executor.clone());
    // Create first account (John) with initial balance
    let john_id = cmd
        .open_account(OpenAccount {
            owner_id: "owner_john".to_owned(),
            owner_name: "John Doe".to_owned(),
            account_type: AccountType::Checking,
            currency: "USD".to_owned(),
            initial_balance: 1000,
        })
        .await?;

    // Create second account (Jane) with different balance
    let jane_id = cmd
        .open_account(OpenAccount {
            owner_id: "owner_jane".to_owned(),
            owner_name: "Jane Smith".to_owned(),
            account_type: AccountType::Savings,
            currency: "EUR".to_owned(),
            initial_balance: 500,
        })
        .await?;

    // Load John's account and verify initial state
    let john = cmd
        .load(&john_id)
        .await?
        .expect("john account should exist");

    assert_eq!(john.balance, 1000);
    assert_eq!(john.aggregate_version()?, 1);
    assert!(john.is_active());

    // Load Jane's account and verify initial state
    let jane = cmd
        .load(&jane_id)
        .await?
        .expect("jane account should exist");

    assert_eq!(jane.balance, 500);
    assert_eq!(jane.aggregate_version()?, 1);
    assert!(jane.is_active());

    // Deposit money to John's account
    cmd.deposit_money(
        &john_id,
        DepositMoney {
            amount: 250,
            transaction_id: Ulid::generate().to_string(),
            description: "Salary deposit".to_owned(),
        },
    )
    .await?;

    // Reload John and verify updated balance and version
    let john = cmd
        .load(&john_id)
        .await?
        .expect("john account should exist");

    assert_eq!(john.balance, 1250);
    assert_eq!(john.aggregate_version()?, 2);

    // Transfer money from John to Jane
    let transaction_id = Ulid::generate().to_string();

    cmd.transfer_money(
        &john_id,
        TransferMoney {
            amount: 300,
            to_account_id: jane_id.clone(),
            transaction_id: transaction_id.clone(),
            description: "Payment to Jane".to_owned(),
        },
    )
    .await?;

    // Jane receives the money
    let jane = cmd
        .load(&jane_id)
        .await?
        .expect("jane account should exist");

    cmd.receive_money(
        &jane.id,
        ReceiveMoney {
            amount: 300,
            from_account_id: john_id.clone(),
            transaction_id,
            description: "Payment from John".to_owned(),
        },
    )
    .await?;

    // Verify final balances and versions
    let john = cmd
        .load(&john_id)
        .await?
        .expect("john account should exist");
    let jane = cmd
        .load(&jane_id)
        .await?
        .expect("jane account should exist");

    assert_eq!(john.balance, 950); // 1250 - 300
    assert_eq!(john.aggregate_version()?, 3); // AccountOpened + MoneyDeposited + MoneyTransferred
    assert_eq!(jane.balance, 800); // 500 + 300
    assert_eq!(jane.aggregate_version()?, 2); // AccountOpened + MoneyReceived

    // Verify non-existent account returns None
    let non_existent = cmd.load("non_existent_id").await?;
    assert!(non_existent.is_none());

    Ok(())
}

/// Scenario: a stream's routing key is locked at first write and preserved by
/// later commits.
pub async fn routing_key<E: Executor + Clone>(executor: &E) -> anyhow::Result<()> {
    let cmd = bank::Command(executor.clone());

    // Create account WITH routing key "us-east-1"
    let account_id = cmd
        .open_account_with_routing(
            OpenAccount {
                owner_id: "owner1".to_owned(),
                owner_name: "Alice".to_owned(),
                account_type: AccountType::Checking,
                currency: "USD".to_owned(),
                initial_balance: 1000,
            },
            "us-east-1",
        )
        .await?;

    // Load and verify routing key and version
    let account = cmd.load(&account_id).await?.expect("account should exist");

    let routing_key = last_routing_key(executor, &account_id).await?;

    assert_eq!(routing_key, Some("us-east-1".to_owned()));
    assert_eq!(account.aggregate_version()?, 1);
    assert_eq!(account.balance, 1000);

    // Deposit money - routing key should be preserved from first event
    cmd.deposit_money(
        &account_id,
        DepositMoney {
            amount: 500,
            transaction_id: Ulid::generate().to_string(),
            description: "Deposit".to_owned(),
        },
    )
    .await?;

    // Reload and verify routing key is preserved and version incremented
    let account = cmd.load(&account_id).await?.expect("account should exist");

    let routing_key = last_routing_key(executor, &account_id).await?;

    assert_eq!(routing_key, Some("us-east-1".to_owned()));
    assert_eq!(account.aggregate_version()?, 2);
    assert_eq!(account.balance, 1500);

    // Create another account with different routing key "eu-west-1"
    let account2_id = cmd
        .open_account_with_routing(
            OpenAccount {
                owner_id: "owner2".to_owned(),
                owner_name: "Bob".to_owned(),
                account_type: AccountType::Savings,
                currency: "EUR".to_owned(),
                initial_balance: 2000,
            },
            "eu-west-1",
        )
        .await?;

    let account2 = cmd
        .load(&account2_id)
        .await?
        .expect("account2 should exist");

    let routing_key = last_routing_key(executor, &account2_id).await?;
    assert_eq!(routing_key, Some("eu-west-1".to_owned()));
    assert_eq!(account2.aggregate_version()?, 1);

    // Create account WITHOUT routing key
    let account3_id = cmd
        .open_account(OpenAccount {
            owner_id: "owner3".to_owned(),
            owner_name: "Charlie".to_owned(),
            account_type: AccountType::Business,
            currency: "GBP".to_owned(),
            initial_balance: 3000,
        })
        .await?;

    let account3 = cmd
        .load(&account3_id)
        .await?
        .expect("account3 should exist");

    let routing_key = last_routing_key(executor, &account3_id).await?;
    assert_eq!(routing_key, None);
    assert_eq!(account3.aggregate_version()?, 1);

    // Deposit to account without routing key - should remain None
    cmd.deposit_money(
        &account3_id,
        DepositMoney {
            amount: 100,
            transaction_id: Ulid::generate().to_string(),
            description: "Small deposit".to_owned(),
        },
    )
    .await?;

    let account3 = cmd
        .load(&account3_id)
        .await?
        .expect("account3 should exist");

    let routing_key = last_routing_key(executor, &account3_id).await?;
    assert_eq!(routing_key, None);
    assert_eq!(account3.aggregate_version()?, 2);
    assert_eq!(account3.balance, 3100);

    Ok(())
}

/// Scenario: loading a projection whose handlers span multiple aggregate types.
pub async fn load_multiple_aggregator<E: Executor + Clone>(executor: &E) -> anyhow::Result<()> {
    let cmd = bank::Command(executor.clone());

    // Create an Owner aggregate
    let owner_id = evento::create()
        .event(&Created {
            name: "John Doe".to_owned(),
        })
        .commit(executor)
        .await?;

    // Create a bank account with this owner
    let account_id = cmd
        .open_account(OpenAccount {
            owner_id: owner_id.clone(),
            owner_name: "John Doe".to_owned(),
            account_type: AccountType::Checking,
            currency: "USD".to_owned(),
            initial_balance: 1000,
        })
        .await?;

    // Load account details (should include owner info)
    let account = load_account_details(executor, &account_id, &owner_id)
        .await?
        .expect("account should exist");

    assert_eq!(account.balance, 1000);
    assert_eq!(account.owner_id, owner_id);
    assert_eq!(account.owner_name, "John Doe");

    // Deposit money
    cmd.deposit_money(
        &account_id,
        DepositMoney {
            amount: 500,
            transaction_id: Ulid::generate().to_string(),
            description: "Deposit".to_owned(),
        },
    )
    .await?;

    // Update owner name
    evento::append(&owner_id)
        .original_version(1)
        .event(&NameChanged {
            value: "John Smith".to_owned(),
        })
        .commit(executor)
        .await?;

    // Load account details again - should reflect both changes
    let account = load_account_details(executor, &account_id, &owner_id)
        .await?
        .expect("account should exist");

    // Verify BankAccount events were applied
    assert_eq!(account.balance, 1500); // 1000 + 500
    assert_eq!(account.available_balance, 1500);

    // Verify Owner::NameChanged was applied
    assert_eq!(account.owner_name, "John Smith");

    Ok(())
}

/// Scenario: loading a projection resumes from a stored snapshot plus trailing
/// events.
pub async fn load_with_snapshot<E: Executor + Clone>(executor: &E) -> anyhow::Result<()> {
    let cmd = bank::Command(executor.clone());

    // Create an account
    let account_id = cmd
        .open_account(OpenAccount {
            owner_id: "owner1".to_owned(),
            owner_name: "John".to_owned(),
            account_type: AccountType::Checking,
            currency: "USD".to_owned(),
            initial_balance: 1000,
        })
        .await?;

    // Deposit money twice (version 2 and 3)
    cmd.deposit_money(
        &account_id,
        DepositMoney {
            amount: 200,
            transaction_id: Ulid::generate().to_string(),
            description: "Deposit 1".to_owned(),
        },
    )
    .await?;

    let data1 = cmd.load(&account_id).await?.unwrap();

    cmd.deposit_money(
        &account_id,
        DepositMoney {
            amount: 300,
            transaction_id: Ulid::generate().to_string(),
            description: "Deposit 2".to_owned(),
        },
    )
    .await?;

    let data2 = cmd.load(&account_id).await?.unwrap();

    // Now we have events: AccountOpened(v1), MoneyDeposited(v2), MoneyDeposited(v3)
    // Real balance should be: 1000 + 200 + 300 = 1500

    // Manually insert a "snapshot" at version 1 with balance 1000
    // This simulates a snapshot taken after AccountOpened
    {
        let mut rows = bank::BankAccount::snapshot_rows().write().unwrap();
        rows.insert((String::new(), account_id.clone()), data1);
    }

    // Load - should restore from snapshot (version 1, balance 1000)
    // and apply events v2 and v3 (+200 +300)
    let account = cmd.load(&account_id).await?.unwrap();

    assert_eq!(account.balance, 1500); // 1000 (snapshot) + 200 + 300
    assert_eq!(account.aggregate_version()?, 3);

    // Test with a snapshot at version 2
    {
        let mut rows = bank::BankAccount::snapshot_rows().write().unwrap();
        rows.insert((String::new(), account_id.clone()), data2);
    }

    // Load - should restore from snapshot (version 2, balance 1200)
    // and apply only event v3 (+300)
    let account = cmd.load(&account_id).await?.unwrap();

    assert_eq!(account.balance, 1500); // 1200 (snapshot) + 300
    assert_eq!(account.aggregate_version()?, 3);

    // Test with snapshot at latest version (no events to apply)
    {
        let mut rows = bank::BankAccount::snapshot_rows().write().unwrap();
        rows.insert((String::new(), account_id.clone()), account.clone());
    }

    // Load - should restore from snapshot (version 3), no events to apply
    let account = cmd.load(&account_id).await?.unwrap();

    assert_eq!(account.balance, 1500);
    assert_eq!(account.aggregate_version()?, 3);

    Ok(())
}

/// Scenario: optimistic concurrency — a commit with a stale `original_version`
/// is rejected.
pub async fn invalid_original_version<E: Executor + Clone>(executor: &E) -> anyhow::Result<()> {
    let cmd = bank::Command(executor.clone());

    // Create an account
    let account_id = cmd
        .open_account(OpenAccount {
            owner_id: "owner1".to_owned(),
            owner_name: "Alice".to_owned(),
            account_type: AccountType::Checking,
            currency: "USD".to_owned(),
            initial_balance: 1000,
        })
        .await?;

    // Load and verify initial version
    let account = cmd.load(&account_id).await?.expect("account should exist");
    assert_eq!(account.aggregate_version()?, 1);

    // First deposit commits successfully (version 1 -> 2)
    cmd.deposit_money(
        &account_id,
        DepositMoney {
            amount: 100,
            transaction_id: Ulid::generate().to_string(),
            description: "First deposit".to_owned(),
        },
    )
    .await?;

    // Verify first commit succeeded
    let account_after_first = cmd.load(&account_id).await?.expect("account should exist");
    assert_eq!(account_after_first.aggregate_version()?, 2);
    assert_eq!(account_after_first.balance, 1100);

    // Simulate a stale client trying to commit with version 1
    // This should fail because version is now 2
    let result = evento::append(&account_id)
        .original_version(1) // stale version
        .event(&MoneyDeposited {
            amount: 200,
            transaction_id: Ulid::generate().to_string(),
            description: "Second deposit (should fail)".to_owned(),
        })
        .commit(executor)
        .await;

    // Should get InvalidOriginalVersion error
    assert!(result.is_err());
    let err = result.unwrap_err();
    assert!(
        err.to_string().contains("invalid original version"),
        "Expected InvalidOriginalVersion error, got: {:?}",
        err
    );

    // Verify the second commit didn't go through - balance unchanged
    let account_final = cmd.load(&account_id).await?.expect("account should exist");
    assert_eq!(account_final.aggregate_version()?, 2);
    assert_eq!(account_final.balance, 1100); // Only first deposit counted

    Ok(())
}

/// Scenario: subscriber registration and worker-ownership tracking.
pub async fn subscriber_running<E: Executor + Clone>(executor: &E) -> anyhow::Result<()> {
    let sub1 = simple::subscription().start(executor).await?;
    let sub2 = simple::subscription().start(executor).await?;

    assert!(
        !executor
            .is_subscriber_running("simple".to_owned(), sub1.id)
            .await?
    );
    assert!(
        executor
            .is_subscriber_running("simple".to_owned(), sub2.id)
            .await?
    );

    Ok(())
}

/// Scenario: a running subscription processes existing backlog and live writes.
pub async fn subscribe<E: Executor + Clone>(executor: &E) -> anyhow::Result<()> {
    let cmd = bank::Command(executor.clone());

    // Create first account (Alice)
    let alice_id = cmd
        .open_account(OpenAccount {
            owner_id: "owner_alice".to_owned(),
            owner_name: "Alice".to_owned(),
            account_type: AccountType::Checking,
            currency: "USD".to_owned(),
            initial_balance: 1000,
        })
        .await?;

    // Create second account (Bob)
    let bob_id = cmd
        .open_account(OpenAccount {
            owner_id: "owner_bob".to_owned(),
            owner_name: "Bob".to_owned(),
            account_type: AccountType::Savings,
            currency: "EUR".to_owned(),
            initial_balance: 500,
        })
        .await?;

    // Perform some operations
    cmd.deposit_money(
        &alice_id,
        DepositMoney {
            amount: 200,
            transaction_id: Ulid::generate().to_string(),
            description: "Deposit".to_owned(),
        },
    )
    .await?;

    let transaction_id = Ulid::generate().to_string();
    cmd.transfer_money(
        &alice_id,
        TransferMoney {
            amount: 300,
            to_account_id: bob_id.clone(),
            transaction_id: transaction_id.clone(),
            description: "Transfer to Bob".to_owned(),
        },
    )
    .await?;

    cmd.receive_money(
        &bob_id,
        ReceiveMoney {
            amount: 300,
            from_account_id: alice_id.clone(),
            transaction_id,
            description: "From Alice".to_owned(),
        },
    )
    .await?;

    // Remove only this test's accounts to simulate fresh projection state
    {
        let mut rows = simple::ROWS.write().unwrap();
        rows.remove(&alice_id);
        rows.remove(&bob_id);
    }

    // Verify our accounts are not in projection
    {
        let rows = simple::ROWS.read().unwrap();
        assert!(!rows.contains_key(&alice_id));
        assert!(!rows.contains_key(&bob_id));
    }

    // Run subscription to rebuild projection from events
    simple::subscription().no_retry().run_once(executor).await?;

    // Verify projection was rebuilt correctly
    let rows = simple::ROWS.read().unwrap();

    // Check Alice's account
    let alice_row = rows
        .get(&alice_id)
        .expect("Alice should exist in projection");
    assert_eq!(alice_row.status, AccountStatus::Active); // 1000 + 200 - 300

    // Check Bob's account
    let bob_row = rows.get(&bob_id).expect("Bob should exist in projection");
    assert_eq!(bob_row.status, AccountStatus::Active); // 500 + 300

    Ok(())
}

/// A running subscription must pick up a freshly written event almost
/// immediately, driven by the executor's in-process write signal rather than by
/// the poll interval.
///
/// The poll interval is set deliberately high (5s) so that polling alone cannot
/// explain a fast pickup — if the handler runs well under that, it is the
/// `write_watch` signal waking the loop. A regression to pure polling would make
/// this take ~5s and time out.
///
/// The latency is counted from the moment the write returns: that is when the
/// signal fires, and the write itself can take longer than the bound on a
/// loaded machine (issue #534).
/// Scenario: writes wake a subscription without waiting out the poll interval.
pub async fn subscribe_low_latency<E: Executor + Clone>(executor: &E) -> anyhow::Result<()> {
    use std::time::{Duration, Instant};

    let subscription = simple::subscription()
        .poll_interval(Duration::from_secs(5))
        .start(executor)
        .await?;

    let cmd = bank::Command(executor.clone());
    let open = |owner: &str| {
        cmd.open_account(OpenAccount {
            owner_id: owner.to_owned(),
            owner_name: "Low Latency".to_owned(),
            account_type: AccountType::Checking,
            currency: "USD".to_owned(),
            initial_balance: 100,
        })
    };
    // How long after `since` the handler has processed `account_id`'s event.
    let seen = |account_id: String, since: Instant, within: Duration| async move {
        loop {
            if simple::ROWS.read().unwrap().contains_key(&account_id) {
                break Some(since.elapsed());
            }
            if since.elapsed() >= within {
                break None;
            }
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
    };

    // A first event, waited for: once it is handled the worker has used up
    // the poll tick it starts with, so nothing but the write signal can
    // deliver the next one before the 5s are out.
    let warm_up = open("owner_lowlat_warm_up").await?;
    if seen(warm_up, Instant::now(), Duration::from_secs(10))
        .await
        .is_none()
    {
        subscription.shutdown().await.ok();
        anyhow::bail!("the first event was not processed within 10s");
    }

    let account_id = open("owner_lowlat").await?;
    let Some(elapsed) = seen(account_id.clone(), Instant::now(), Duration::from_secs(2)).await
    else {
        subscription.shutdown().await.ok();
        anyhow::bail!(
            "event not processed within 2s despite a 5s poll interval: \
             write signal did not wake the subscription"
        );
    };

    // Far below the 5s poll interval — proves the wakeup came from the signal.
    assert!(
        elapsed < Duration::from_millis(500),
        "expected sub-500ms latency from the write signal, got {elapsed:?}"
    );

    {
        let rows = simple::ROWS.read().unwrap();
        assert_eq!(
            rows.get(&account_id)
                .expect("account should be in projection")
                .status,
            AccountStatus::Active
        );
    }

    subscription.shutdown().await.ok();

    Ok(())
}

/// A setting of a sizing run, from the environment.
fn setting(name: &str, default: usize) -> usize {
    std::env::var(name)
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(default)
}

/// The processor time of the process so far (user and system).
fn processor() -> std::time::Duration {
    let stat = std::fs::read_to_string("/proc/self/stat").unwrap_or_default();
    let fields: Vec<&str> = stat
        .rsplit(')')
        .next()
        .unwrap_or_default()
        .split_whitespace()
        .collect();
    let ticks = |n: usize| {
        fields
            .get(n)
            .and_then(|v| v.parse::<u64>().ok())
            .unwrap_or(0)
    };
    // Clock ticks, 100 a second on Linux.
    std::time::Duration::from_millis((ticks(11) + ticks(12)) * 10)
}

/// Not a scenario: prints what `SIZING_SUBSCRIPTIONS` subscriptions (default
/// 47) that follow nothing written cost a store while `SIZING_WRITERS`
/// writers (default 20) write `SIZING_EVENTS` single-event streams between
/// them (default 20,000) — the processor the writes take with the
/// subscriptions polling every `SIZING_POLL_MS` (default 250), against the
/// same writes without them (issue #536). Run it from a multi-threaded test.
pub async fn sizing_idle_subscriptions<E: Executor + Clone>(executor: &E) -> anyhow::Result<()> {
    use std::time::{Duration, Instant};

    async fn write<E: Executor + Clone>(executor: &E, run: &str, writers: usize, events: usize) {
        let mut tasks = Vec::new();
        for writer in 0..writers {
            let executor = executor.clone();
            let run = run.to_owned();
            tasks.push(tokio::spawn(async move {
                for n in 0..events / writers {
                    let event = evento::Event {
                        id: ulid::Ulid::generate(),
                        aggregate_id: format!("{run}-{writer}-{n}"),
                        aggregate_type: "sizing/Order".to_owned(),
                        version: 1,
                        name: "Placed".to_owned(),
                        ..Default::default()
                    };
                    executor.write(vec![event]).await.expect("write");
                }
            }));
        }
        for task in tasks {
            task.await.expect("writer panicked");
        }
    }

    let (writers, events) = (
        setting("SIZING_WRITERS", 20),
        setting("SIZING_EVENTS", 20_000),
    );
    let subscriptions = setting("SIZING_SUBSCRIPTIONS", 47);
    let poll = Duration::from_millis(setting("SIZING_POLL_MS", 250) as u64);

    // The writes get dearer as the store grows, so the polled run is set
    // against the mean of a run before it and a run after it.
    let (started, before) = (Instant::now(), processor());
    write(executor, "before", writers, events).await;
    let (mut alone, mut alone_processor) = (started.elapsed(), processor() - before);

    let mut running = Vec::new();
    for n in 0..subscriptions {
        running.push(
            simple_explicit::subscription(format!("sizing-idle-{n}"))
                .poll_interval(poll)
                .start(executor)
                .await?,
        );
    }
    let (started, before) = (Instant::now(), processor());
    write(executor, "polled", writers, events).await;
    let (polled, polled_processor) = (started.elapsed(), processor() - before);
    for subscription in running {
        subscription.shutdown().await.ok();
    }

    let (started, before) = (Instant::now(), processor());
    write(executor, "after", writers, events).await;
    alone = (alone + started.elapsed()) / 2;
    alone_processor = (alone_processor + (processor() - before)) / 2;

    let polls = polled.as_secs_f64() / poll.as_secs_f64() * subscriptions as f64;
    println!(
        "{events} writes by {writers} writers: {alone:.2?} ({alone_processor:.2?} of processor) \
         alone, {polled:.2?} ({polled_processor:.2?}) with {subscriptions} idle subscriptions \
         polling every {poll:?}: {:.2} ms of processor a poll",
        polled_processor
            .saturating_sub(alone_processor)
            .as_secs_f64()
            * 1000.0
            / polls.max(1.0),
    );
    Ok(())
}

/// Not a scenario: prints what `SIZING_SUBSCRIPTIONS` subscriptions (default
/// 50) at rest cost a store nobody writes to, over `SIZING_SECONDS` (default
/// 30) — the statements the store ran, counted by `statements` (a counter the
/// database keeps), and the processor of this process (issue #627). Run it
/// from a multi-threaded test.
pub async fn sizing_idle_polls<E, F, Fut>(executor: &E, statements: F) -> anyhow::Result<()>
where
    E: Executor + Clone,
    F: Fn() -> Fut,
    Fut: std::future::Future<Output = anyhow::Result<u64>>,
{
    use std::time::Duration;

    let subscriptions = setting("SIZING_SUBSCRIPTIONS", 50);
    let seconds = setting("SIZING_SECONDS", 30) as u64;

    let mut running = Vec::new();
    for n in 0..subscriptions {
        running.push(
            simple_explicit::subscription(format!("sizing-rest-{n}"))
                .start(executor)
                .await?,
        );
    }
    // Their first passes are not what rest costs.
    tokio::time::sleep(Duration::from_secs(5)).await;

    let (before, before_processor) = (statements().await?, processor());
    tokio::time::sleep(Duration::from_secs(seconds)).await;
    let (ran, ran_processor) = (statements().await? - before, processor() - before_processor);
    for subscription in running {
        subscription.shutdown().await.ok();
    }

    println!(
        "{subscriptions} subscriptions at rest for {seconds}s: {:.1} statements a second, \
         {:.2}% of a processor",
        ran as f64 / seconds as f64,
        ran_processor.as_secs_f64() * 100.0 / seconds as f64,
    );
    Ok(())
}

/// Handles the `Placed` events of `sizing/Order` by doing nothing.
struct Placed;

impl<E: Executor> evento::subscription::Handler<E> for Placed {
    fn handle<'a>(
        &'a self,
        _context: &'a evento::subscription::Context<'a, E>,
        _event: &'a Event,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = anyhow::Result<()>> + Send + 'a>> {
        Box::pin(async { Ok(()) })
    }

    fn aggregate_type(&self) -> &'static str {
        "sizing/Order"
    }

    fn event_name(&self) -> &'static str {
        "Placed"
    }
}

/// Not a scenario: prints what draining a backlog of `SIZING_EVENTS` events
/// (default 6,000) costs a store, by a subscription that goes on from the
/// cursor it holds and by one that reads it before every chunk, in chunks of
/// one event and of 300 — the statements the store ran, counted by
/// `statements` (a counter the database keeps, or zero where it keeps none),
/// and the time it took (issue #629). Each is run twice, in turn: a database
/// tells its counters late, so the first run of a chunk size is also charged
/// some of what ran before it.
pub async fn sizing_drain<E, F, Fut>(executor: &E, statements: F) -> anyhow::Result<()>
where
    E: Executor + Clone,
    F: Fn() -> Fut,
    Fut: std::future::Future<Output = anyhow::Result<u64>>,
{
    use std::time::{Duration, Instant};

    let events = setting("SIZING_EVENTS", 6_000);
    let writers: Vec<_> = (0..20)
        .map(|writer| {
            let executor = executor.clone();
            tokio::spawn(async move {
                for n in 0..events / 20 {
                    let event = Event {
                        id: ulid::Ulid::generate(),
                        aggregate_id: format!("drain-{writer}-{n}"),
                        aggregate_type: "sizing/Order".to_owned(),
                        version: 1,
                        name: "Placed".to_owned(),
                        ..Default::default()
                    };
                    executor.write(vec![event]).await.expect("write");
                }
            })
        })
        .collect();
    for writer in writers {
        writer.await.expect("writer panicked");
    }
    // Past the stability watermark of a store that has one, and the
    // counters of the writes' sessions told.
    tokio::time::sleep(Duration::from_secs(2)).await;

    for chunk_size in [1, 300] {
        for reread in [false, true, false, true] {
            let mut builder = evento::subscription::SubscriptionBuilder::new(format!(
                "sizing-drain-{chunk_size}-{reread}-{}",
                ulid::Ulid::generate()
            ))
            .handler(Placed)
            .chunk_size(chunk_size);
            if reread {
                builder = builder.reread_cursor();
            }
            let (before, started) = (statements().await?, Instant::now());
            builder.run_once(executor).await?;
            let took = started.elapsed();
            tokio::time::sleep(Duration::from_secs(2)).await;
            let ran = statements().await?.saturating_sub(before);
            println!(
                "{events} events in chunks of {chunk_size}, cursor {}: {took:.2?}, \
                 {:.1} µs an event, {:.3} statements an event",
                if reread {
                    "read before every chunk"
                } else {
                    "held"
                },
                took.as_secs_f64() * 1e6 / events as f64,
                ran as f64 / events as f64,
            );
        }
    }
    Ok(())
}

/// Scenario: a subscription only receives events matching its routing key.
pub async fn subscribe_routing_key<E: Executor + Clone>(executor: &E) -> anyhow::Result<()> {
    let cmd = bank::Command(executor.clone());

    // Create account with routing key "us-east-1"
    let us_account_id = cmd
        .open_account_with_routing(
            OpenAccount {
                owner_id: "owner_us".to_owned(),
                owner_name: "US User".to_owned(),
                account_type: AccountType::Checking,
                currency: "USD".to_owned(),
                initial_balance: 1000,
            },
            "us-east-1",
        )
        .await?;

    // Create account with routing key "eu-west-1"
    let eu_account_id = cmd
        .open_account_with_routing(
            OpenAccount {
                owner_id: "owner_eu".to_owned(),
                owner_name: "EU User".to_owned(),
                account_type: AccountType::Checking,
                currency: "EUR".to_owned(),
                initial_balance: 2000,
            },
            "eu-west-1",
        )
        .await?;

    // Deposit to both accounts
    cmd.deposit_money(
        &us_account_id,
        DepositMoney {
            amount: 500,
            transaction_id: Ulid::generate().to_string(),
            description: "US deposit".to_owned(),
        },
    )
    .await?;

    cmd.deposit_money(
        &eu_account_id,
        DepositMoney {
            amount: 300,
            transaction_id: Ulid::generate().to_string(),
            description: "EU deposit".to_owned(),
        },
    )
    .await?;

    // Remove only this test's accounts from projection
    {
        let mut rows = simple::ROWS.write().unwrap();
        rows.remove(&us_account_id);
        rows.remove(&eu_account_id);
    }

    // Run subscription filtered by "us-east-1" routing key
    simple::subscription()
        .routing_key("us-east-1")
        .no_retry()
        .run_once(executor)
        .await?;

    // Verify only US account was processed
    {
        let rows = simple::ROWS.read().unwrap();

        // US account should exist with correct balance
        let us_row = rows
            .get(&us_account_id)
            .expect("US account should exist in projection");
        assert_eq!(us_row.status, AccountStatus::Active); // 1000 + 500

        // EU account should NOT exist (not processed by this subscription)
        assert!(
            !rows.contains_key(&eu_account_id),
            "EU account should NOT be in projection (different routing key)"
        );
    }

    // Now run subscription filtered by "eu-west-1" routing key
    simple::subscription()
        .routing_key("eu-west-1")
        .no_retry()
        .run_once(executor)
        .await?;

    // Verify EU account was now processed
    {
        let rows = simple::ROWS.read().unwrap();

        // EU account should now exist
        let eu_row = rows
            .get(&eu_account_id)
            .expect("EU account should exist in projection");
        assert_eq!(eu_row.status, AccountStatus::Active); // 2000 + 300
    }

    Ok(())
}

/// Scenario: subscription behavior when no explicit routing key is configured.
pub async fn subscribe_default<E: Executor + Clone>(executor: &E) -> anyhow::Result<()> {
    let cmd = bank::Command(executor.clone());

    // Create account WITHOUT routing key (default/None)
    let default_account_id = cmd
        .open_account(OpenAccount {
            owner_id: "owner_default".to_owned(),
            owner_name: "Default User".to_owned(),
            account_type: AccountType::Checking,
            currency: "USD".to_owned(),
            initial_balance: 1000,
        })
        .await?;

    // Create account WITH routing key
    let routed_account_id = cmd
        .open_account_with_routing(
            OpenAccount {
                owner_id: "owner_routed".to_owned(),
                owner_name: "Routed User".to_owned(),
                account_type: AccountType::Checking,
                currency: "EUR".to_owned(),
                initial_balance: 2000,
            },
            "eu-west-1",
        )
        .await?;

    // Deposit to both accounts
    cmd.deposit_money(
        &default_account_id,
        DepositMoney {
            amount: 500,
            transaction_id: Ulid::generate().to_string(),
            description: "Default deposit".to_owned(),
        },
    )
    .await?;

    cmd.deposit_money(
        &routed_account_id,
        DepositMoney {
            amount: 300,
            transaction_id: Ulid::generate().to_string(),
            description: "Routed deposit".to_owned(),
        },
    )
    .await?;

    // Remove only this test's accounts from projection
    {
        let mut rows = simple::ROWS.write().unwrap();
        rows.remove(&default_account_id);
        rows.remove(&routed_account_id);
    }

    // Run default subscription (no routing key = processes events with routing_key IS NULL)
    simple::subscription().no_retry().run_once(executor).await?;

    // Verify only default (no routing key) account was processed
    {
        let rows = simple::ROWS.read().unwrap();

        // Default account should exist with correct balance
        let default_row = rows
            .get(&default_account_id)
            .expect("Default account should exist in projection");
        assert_eq!(default_row.status, AccountStatus::Active); // 1000 + 500

        // Routed account should NOT exist (has routing key, not processed by default subscription)
        assert!(
            !rows.contains_key(&routed_account_id),
            "Routed account should NOT be in projection (has routing key)"
        );
    }

    // Now run subscription with specific routing key
    simple::subscription()
        .routing_key("eu-west-1")
        .no_retry()
        .run_once(executor)
        .await?;

    // Verify routed account was now processed
    {
        let rows = simple::ROWS.read().unwrap();

        // Routed account should now exist
        let routed_row = rows
            .get(&routed_account_id)
            .expect("Routed account should exist in projection");
        assert_eq!(routed_row.status, AccountStatus::Active); // 2000 + 300
    }

    Ok(())
}

/// Scenario: an executor-level default routing key is inherited by writes and
/// subscriptions.
pub async fn subscribe_default_routing_key<E: Executor + Clone>(
    executor: &E,
) -> anyhow::Result<()> {
    // Wrap the underlying executor in an Evento with a global default routing key.
    let evento = evento::Evento::new(executor.clone()).default_routing_key("default-region");
    let cmd = bank::Command(evento.clone());

    // (1) Writing without an explicit routing key should pick up the executor default.
    let default_account_id = cmd
        .open_account(OpenAccount {
            owner_id: "owner_default".to_owned(),
            owner_name: "Default User".to_owned(),
            account_type: AccountType::Checking,
            currency: "USD".to_owned(),
            initial_balance: 1000,
        })
        .await?;

    // (2) Writing with an explicit routing key should still win over the default.
    let other_account_id = cmd
        .open_account_with_routing(
            OpenAccount {
                owner_id: "owner_other".to_owned(),
                owner_name: "Other User".to_owned(),
                account_type: AccountType::Checking,
                currency: "EUR".to_owned(),
                initial_balance: 2000,
            },
            "other-region",
        )
        .await?;

    assert_eq!(
        last_routing_key(&evento, &default_account_id).await?,
        Some("default-region".to_owned()),
        "events without explicit routing key should inherit the executor default"
    );
    assert_eq!(
        last_routing_key(&evento, &other_account_id).await?,
        Some("other-region".to_owned()),
        "explicit per-aggregator routing key must win over the executor default"
    );

    // Drop any state these accounts left behind so we can observe the subscription pass.
    {
        let mut rows = simple::ROWS.write().unwrap();
        rows.remove(&default_account_id);
        rows.remove(&other_account_id);
    }

    // (3) A subscription with neither .routing_key() nor .any_routing_key()
    // should inherit the executor default when started against the Evento
    // wrapper.
    simple::subscription().no_retry().run_once(&evento).await?;

    {
        let rows = simple::ROWS.read().unwrap();
        assert!(
            rows.contains_key(&default_account_id),
            "default-region account should be processed by the inherited subscription"
        );
        assert!(
            !rows.contains_key(&other_account_id),
            "other-region account should NOT be processed by the inherited subscription"
        );
    }

    // (4) An explicit .routing_key("other-region") on the SubscriptionBuilder still
    // overrides the executor default. Use a separate subscription key to keep its
    // cursor independent from the one above.
    simple_explicit::subscription("simple_other")
        .routing_key("other-region")
        .no_retry()
        .run_once(&evento)
        .await?;

    {
        let rows = simple_explicit::ROWS.read().unwrap();
        let other_row = rows.get(&other_account_id).expect(
            "other-region account should be processed when subscription explicitly opts in",
        );
        assert_eq!(other_row.status, AccountStatus::Active);
        assert!(
            !rows.contains_key(&default_account_id),
            "default-region account should NOT be processed by an explicit other-region subscription"
        );
    }

    // (5) `.no_routing_key()` follows the events written without a key, which
    // the executor default hides from a builder left alone. The account is
    // opened through the bare executor, as a stream created before the
    // default was set would have been.
    let keyless_account_id = bank::Command(executor.clone())
        .open_account(OpenAccount {
            owner_id: "owner_keyless".to_owned(),
            owner_name: "Keyless User".to_owned(),
            account_type: AccountType::Checking,
            currency: "USD".to_owned(),
            initial_balance: 3000,
        })
        .await?;
    assert_eq!(last_routing_key(&evento, &keyless_account_id).await?, None);
    simple_explicit::ROWS
        .write()
        .unwrap()
        .remove(&other_account_id);

    simple::subscription().no_retry().run_once(&evento).await?;
    assert!(
        !simple::ROWS
            .read()
            .unwrap()
            .contains_key(&keyless_account_id),
        "the inherited subscription follows the default key, not the keyless events"
    );

    simple_explicit::subscription("simple_keyless")
        .no_routing_key()
        .no_retry()
        .run_once(&evento)
        .await?;

    {
        let rows = simple_explicit::ROWS.read().unwrap();
        assert!(
            rows.contains_key(&keyless_account_id),
            "the keyless account should be processed when the subscription asks for no routing key"
        );
        assert!(
            !rows.contains_key(&default_account_id) && !rows.contains_key(&other_account_id),
            "accounts written under a key should NOT be processed by a no-routing-key subscription"
        );
    }
    // Its cursor sits under the bare key: the row of a builder left alone on
    // an executor without a default.
    assert!(
        evento
            .get_subscriber_cursor("simple_keyless".to_owned())
            .await?
            .is_some(),
        "a no-routing-key subscription stores its cursor without a prefix"
    );

    Ok(())
}

/// Regression test for the bug where two Evento wrappers with different
/// `default_routing_key` values shared the same row in the subscriber table
/// when subscriptions called `.any_routing_key()`, so the second tenant
/// inherited the first tenant's cursor and never replayed.
///
/// The storage key for `.any_routing_key()` must include the executor's default
/// routing key as a prefix; otherwise tenant-b reads from where tenant-a
/// stopped.
/// Scenario: isolation between default-routing-key subscriptions and
/// all-events subscriptions.
pub async fn subscribe_default_routing_key_all_isolation<E: Executor + Clone>(
    executor: &E,
) -> anyhow::Result<()> {
    let evento_a = evento::Evento::new(executor.clone()).default_routing_key("tenant-a");
    let evento_b = evento::Evento::new(executor.clone()).default_routing_key("tenant-b");
    let cmd_a = bank::Command(evento_a.clone());
    let cmd_b = bank::Command(evento_b.clone());

    let acc_a = cmd_a
        .open_account(OpenAccount {
            owner_id: "owner_a".to_owned(),
            owner_name: "A".to_owned(),
            account_type: AccountType::Checking,
            currency: "USD".to_owned(),
            initial_balance: 100,
        })
        .await?;
    let acc_b = cmd_b
        .open_account(OpenAccount {
            owner_id: "owner_b".to_owned(),
            owner_name: "B".to_owned(),
            account_type: AccountType::Checking,
            currency: "USD".to_owned(),
            initial_balance: 200,
        })
        .await?;

    // Tenant-a runs .any_routing_key() — should process both events (it reads
    // every routing key).
    simple::subscription()
        .any_routing_key()
        .no_retry()
        .run_once(&evento_a)
        .await?;
    {
        let rows = simple::ROWS.read().unwrap();
        assert!(
            rows.contains_key(&acc_a),
            "tenant-a .any_routing_key() should process acc_a"
        );
        assert!(
            rows.contains_key(&acc_b),
            "tenant-a .any_routing_key() should process acc_b"
        );
    }

    // Wipe the projection so we can observe whether tenant-b actually re-reads
    // the events from its own cursor (which should start fresh).
    {
        let mut rows = simple::ROWS.write().unwrap();
        rows.remove(&acc_a);
        rows.remove(&acc_b);
    }

    // Tenant-b runs .any_routing_key() — with the fix, it has its own cursor
    // (storage key "tenant-b.simple" vs tenant-a's "tenant-a.simple") and
    // replays both events from the beginning.
    simple::subscription()
        .any_routing_key()
        .no_retry()
        .run_once(&evento_b)
        .await?;
    {
        let rows = simple::ROWS.read().unwrap();
        assert!(
            rows.contains_key(&acc_a),
            "tenant-b .any_routing_key() must replay acc_a — without per-tenant \
             cursor scoping it would inherit tenant-a's position"
        );
        assert!(
            rows.contains_key(&acc_b),
            "tenant-b .any_routing_key() must replay acc_b"
        );
    }

    Ok(())
}

/// Scenario: one subscription handling events from multiple aggregate types.
pub async fn subscribe_multiple_aggregator<E: Executor + Clone>(
    executor: &E,
) -> anyhow::Result<()> {
    let cmd = bank::Command(executor.clone());

    // Create an Owner aggregate using evento::create()
    let owner_id = evento::create()
        .event(&Created {
            name: "John Doe".to_owned(),
        })
        .commit(executor)
        .await?;

    // Create a bank account with this owner
    let account_id = cmd
        .open_account(OpenAccount {
            owner_id: owner_id.clone(),
            owner_name: "John Doe".to_owned(),
            account_type: AccountType::Checking,
            currency: "USD".to_owned(),
            initial_balance: 1000,
        })
        .await?;

    // Deposit some money
    cmd.deposit_money(
        &account_id,
        DepositMoney {
            amount: 500,
            transaction_id: Ulid::generate().to_string(),
            description: "Deposit".to_owned(),
        },
    )
    .await?;

    // Update owner name using evento::append()
    evento::append(&owner_id)
        .original_version(1)
        .event(&NameChanged {
            value: "John Smith".to_owned(),
        })
        .commit(executor)
        .await?;

    // Remove this test's account from projection
    {
        let mut rows = AccountDetailsView::snapshot_rows().write().unwrap();
        rows.remove(&(String::new(), account_id.clone()));
    }

    // Run account_details subscription (handles both BankAccount and Owner events)
    multiple::subscription()
        .no_retry()
        .run_once(executor)
        .await?;

    // Verify projection was rebuilt correctly with both aggregator types processed
    let rows = multiple::ROWS.read().unwrap();

    let account_row = rows
        .get(&account_id)
        .expect("Account should exist in projection");

    // Verify Owner::NameChanged event was processed (updates owner_name)
    assert_eq!(account_row.owner_name, "John Smith");

    Ok(())
}

/// A `Projection` whose handlers span the primary (`BankAccount`) and a
/// **co-keyed** secondary (`Owner`) aggregate — one whose events share the
/// primary's id. In subscription mode the worker must wake on the secondary's
/// events and scope them to `event.aggregate_id`; without that, an `Owner`
/// handler would read every `NameChanged` in the store and smear the last one
/// into every row.
mod co_keyed {
    use std::{collections::HashMap, sync::RwLock};

    use bank::aggregator::{AccountOpened, BankAccount, NameChanged};
    use evento::{metadata::Event, projection::Projection, Executor};
    use once_cell::sync::Lazy;

    // aggregate_id -> owner_name, written by the Owner handler as a subscription
    // applies co-keyed `NameChanged` events. Keyed by the unique account id so
    // concurrent backend tests don't collide.
    pub static ROWS: Lazy<RwLock<HashMap<String, String>>> = Lazy::new(Default::default);

    #[evento::projection(bitcode::Encode, bitcode::Decode)]
    pub struct View {
        pub id: String,
        pub owner_name: String,
    }

    // Sets identity only — deliberately does not touch `owner_name`, so the
    // co-keyed `NameChanged` is its sole writer and the result is independent of
    // the order the two co-keyed events (same id, both version 1) replay in.
    #[evento::handler]
    async fn on_account_opened(event: Event<AccountOpened>, view: &mut View) -> anyhow::Result<()> {
        view.id = event.aggregate_id.to_owned();
        Ok(())
    }

    #[evento::handler]
    async fn on_owner_name_changed(
        event: Event<NameChanged>,
        view: &mut View,
    ) -> anyhow::Result<()> {
        view.owner_name = event.data.value.to_owned();
        ROWS.write()
            .unwrap()
            .insert(event.aggregate_id.to_owned(), event.data.value);
        Ok(())
    }

    pub fn projection<E: Executor>() -> Projection<E, View> {
        Projection::new::<BankAccount>()
            .handler(on_account_opened())
            .handler(on_owner_name_changed())
    }
}

/// A projection subscription over a co-keyed secondary aggregate must scope that
/// aggregate to each event's id — not read every instance of its type.
/// Scenario: subscribing over a secondary aggregate co-keyed with the
/// projection id.
pub async fn subscribe_co_keyed_aggregator<E: Executor + Clone>(
    executor: &E,
) -> anyhow::Result<()> {
    let cmd = bank::Command(executor.clone());

    // Two accounts, each with an `Owner` stream co-keyed under the account's own
    // id (append the Owner `NameChanged` to the account id). Versions are tracked
    // per (aggregate_type, id), so this is independent of the account's version.
    let account_a = cmd
        .open_account(OpenAccount {
            owner_id: Ulid::generate().to_string(),
            owner_name: "A-at-open".to_owned(),
            account_type: AccountType::Checking,
            currency: "USD".to_owned(),
            initial_balance: 1000,
        })
        .await?;
    evento::append(&account_a)
        .event(&NameChanged {
            value: "Alice".to_owned(),
        })
        .commit(executor)
        .await?;

    let account_b = cmd
        .open_account(OpenAccount {
            owner_id: Ulid::generate().to_string(),
            owner_name: "B-at-open".to_owned(),
            account_type: AccountType::Checking,
            currency: "USD".to_owned(),
            initial_balance: 2000,
        })
        .await?;
    evento::append(&account_b)
        .event(&NameChanged {
            value: "Bob".to_owned(),
        })
        .commit(executor)
        .await?;

    // Co-keying is automatic: no `.aggregate::<Owner>()` call needed.
    co_keyed::projection()
        .subscription("co-keyed")
        .any_routing_key()
        .no_retry()
        .run_once(executor)
        .await?;

    // Copy the values out and drop the lock before asserting, so a failing
    // assert can't poison the shared lock for other concurrent tests.
    let (a, b) = {
        let rows = co_keyed::ROWS.read().unwrap();
        (rows.get(&account_a).cloned(), rows.get(&account_b).cloned())
    };
    assert_eq!(
        a.as_deref(),
        Some("Alice"),
        "account A must get its own co-keyed owner name"
    );
    assert_eq!(
        b.as_deref(),
        Some("Bob"),
        "co-keyed Owner must be scoped per id, not smeared across every account"
    );

    Ok(())
}

/// `.load()` auto-keys a secondary aggregate to the loaded id when it is not
/// registered with `.aggregate::<S>(id)` — scoping its events to that id rather
/// than reading every instance of the type.
/// Scenario: loading a projection over a secondary aggregate co-keyed with the
/// projection id.
pub async fn load_co_keyed_aggregator<E: Executor + Clone>(executor: &E) -> anyhow::Result<()> {
    let cmd = bank::Command(executor.clone());

    let account_a = cmd
        .open_account(OpenAccount {
            owner_id: Ulid::generate().to_string(),
            owner_name: "A-at-open".to_owned(),
            account_type: AccountType::Checking,
            currency: "USD".to_owned(),
            initial_balance: 1000,
        })
        .await?;
    evento::append(&account_a)
        .event(&NameChanged {
            value: "Alice".to_owned(),
        })
        .commit(executor)
        .await?;

    // A second account with its own co-keyed Owner rename — it must not leak
    // into account A's view.
    let account_b = cmd
        .open_account(OpenAccount {
            owner_id: Ulid::generate().to_string(),
            owner_name: "B-at-open".to_owned(),
            account_type: AccountType::Checking,
            currency: "USD".to_owned(),
            initial_balance: 2000,
        })
        .await?;
    evento::append(&account_b)
        .event(&NameChanged {
            value: "Bob".to_owned(),
        })
        .commit(executor)
        .await?;

    // No `.aggregate::<Owner>(..)`: the Owner handler auto-keys to `account_a`.
    let view = co_keyed::projection()
        .load(&account_a)
        .execute(executor)
        .await?
        .expect("account A view");
    assert_eq!(
        view.owner_name, "Alice",
        "unregistered secondary must auto-key to the loaded id, not read every instance"
    );

    Ok(())
}

/// Scenario: routing-key filtering combined with handlers over multiple
/// aggregate types.
pub async fn subscribe_routing_key_multiple_aggregator<E: Executor + Clone>(
    executor: &E,
) -> anyhow::Result<()> {
    let cmd = bank::Command(executor.clone());

    // Create Owner with routing key "us-east-1"
    let us_owner_id = evento::create()
        .routing_key("us-east-1")
        .event(&Created {
            name: "US Owner".to_owned(),
        })
        .commit(executor)
        .await?;

    // Create Owner with routing key "eu-west-1"
    let eu_owner_id = evento::create()
        .routing_key("eu-west-1")
        .event(&Created {
            name: "EU Owner".to_owned(),
        })
        .commit(executor)
        .await?;

    // Create bank account with routing key "us-east-1"
    let us_account_id = cmd
        .open_account_with_routing(
            OpenAccount {
                owner_id: us_owner_id.clone(),
                owner_name: "US Owner".to_owned(),
                account_type: AccountType::Checking,
                currency: "USD".to_owned(),
                initial_balance: 1000,
            },
            "us-east-1",
        )
        .await?;

    // Create bank account with routing key "eu-west-1"
    let eu_account_id = cmd
        .open_account_with_routing(
            OpenAccount {
                owner_id: eu_owner_id.clone(),
                owner_name: "EU Owner".to_owned(),
                account_type: AccountType::Checking,
                currency: "EUR".to_owned(),
                initial_balance: 2000,
            },
            "eu-west-1",
        )
        .await?;

    // Update US owner name
    evento::append(&us_owner_id)
        .original_version(1)
        .routing_key("us-east-1")
        .event(&NameChanged {
            value: "US Owner Updated".to_owned(),
        })
        .commit(executor)
        .await?;

    // Update EU owner name
    evento::append(&eu_owner_id)
        .original_version(1)
        .routing_key("eu-west-1")
        .event(&NameChanged {
            value: "EU Owner Updated".to_owned(),
        })
        .commit(executor)
        .await?;

    // Remove this test's accounts from projection
    {
        let mut rows = multiple::ROWS.write().unwrap();
        rows.remove(&us_account_id);
        rows.remove(&eu_account_id);
    }

    // Run subscription filtered by "us-east-1" routing key
    multiple::subscription()
        .routing_key("us-east-1")
        .no_retry()
        .run_once(executor)
        .await?;

    // Verify only US account was processed
    {
        let rows = multiple::ROWS.read().unwrap();

        // US account should exist with updated owner name
        let us_row = rows
            .get(&us_account_id)
            .expect("US account should exist in projection");
        assert_eq!(us_row.owner_name, "US Owner Updated"); // NameChanged was processed

        // EU account should NOT exist (different routing key)
        assert!(
            !rows.contains_key(&eu_account_id),
            "EU account should NOT be in projection (different routing key)"
        );
    }

    // Now run subscription filtered by "eu-west-1" routing key
    multiple::subscription()
        .routing_key("eu-west-1")
        .no_retry()
        .run_once(executor)
        .await?;

    // Verify EU account was now processed
    {
        let rows = multiple::ROWS.read().unwrap();

        let eu_row = rows
            .get(&eu_account_id)
            .expect("EU account should exist in projection");
        assert_eq!(eu_row.owner_name, "EU Owner Updated"); // NameChanged was processed
    }

    Ok(())
}

/// Scenario: default-key subscription with handlers over multiple aggregate
/// types.
pub async fn subscribe_default_multiple_aggregator<E: Executor + Clone>(
    executor: &E,
) -> anyhow::Result<()> {
    let cmd = bank::Command(executor.clone());

    // Create Owner WITHOUT routing key (default)
    let default_owner_id = evento::create()
        .event(&Created {
            name: "Default Owner".to_owned(),
        })
        .commit(executor)
        .await?;

    // Create Owner WITH routing key
    let routed_owner_id = evento::create()
        .routing_key("eu-west-1")
        .event(&Created {
            name: "Routed Owner".to_owned(),
        })
        .commit(executor)
        .await?;

    // Create bank account WITHOUT routing key (default)
    let default_account_id = cmd
        .open_account(OpenAccount {
            owner_id: default_owner_id.clone(),
            owner_name: "Default Owner".to_owned(),
            account_type: AccountType::Checking,
            currency: "USD".to_owned(),
            initial_balance: 1000,
        })
        .await?;

    // Create bank account WITH routing key
    let routed_account_id = cmd
        .open_account_with_routing(
            OpenAccount {
                owner_id: routed_owner_id.clone(),
                owner_name: "Routed Owner".to_owned(),
                account_type: AccountType::Checking,
                currency: "EUR".to_owned(),
                initial_balance: 2000,
            },
            "eu-west-1",
        )
        .await?;

    // Update default owner name (no routing key)
    evento::append(&default_owner_id)
        .original_version(1)
        .event(&NameChanged {
            value: "Default Owner Updated".to_owned(),
        })
        .commit(executor)
        .await?;

    // Update routed owner name (with routing key)
    evento::append(&routed_owner_id)
        .original_version(1)
        .routing_key("eu-west-1")
        .event(&NameChanged {
            value: "Routed Owner Updated".to_owned(),
        })
        .commit(executor)
        .await?;

    // Remove this test's accounts from projection
    {
        let mut rows = multiple::ROWS.write().unwrap();
        rows.remove(&default_account_id);
        rows.remove(&routed_account_id);
    }

    // Run default subscription (no routing key = processes events with routing_key IS NULL)
    multiple::subscription()
        .no_retry()
        .run_once(executor)
        .await?;

    // Verify only default (no routing key) account was processed
    {
        let rows = multiple::ROWS.read().unwrap();

        // Default account should exist with updated owner name
        let default_row = rows
            .get(&default_account_id)
            .expect("Default account should exist in projection");
        assert_eq!(default_row.owner_name, "Default Owner Updated"); // NameChanged was processed

        // Routed account should NOT exist (has routing key)
        assert!(
            !rows.contains_key(&routed_account_id),
            "Routed account should NOT be in projection (has routing key)"
        );
    }

    // Now run subscription with specific routing key
    multiple::subscription()
        .routing_key("eu-west-1")
        .no_retry()
        .run_once(executor)
        .await?;

    // Verify routed account was now processed
    {
        let rows = multiple::ROWS.read().unwrap();

        let routed_row = rows
            .get(&routed_account_id)
            .expect("Routed account should exist in projection");
        assert_eq!(routed_row.owner_name, "Routed Owner Updated"); // NameChanged was processed
    }

    Ok(())
}

/// Comprehensive test that exercises all Command operations, loads state, and runs subscription.
///
/// This test covers:
/// - OpenAccount (with and without routing key)
/// - DepositMoney
/// - WithdrawMoney
/// - TransferMoney / ReceiveMoney
/// - ChangeOverdraftLimit
/// - FreezeAccount / UnfreezeAccount
/// - CloseAccount
pub async fn all_commands<E: Executor + Clone>(executor: &E) -> anyhow::Result<()> {
    let cmd = bank::Command(executor.clone());

    // =========================================================================
    // 1. Open two accounts
    // =========================================================================

    // Account A: Primary test account
    let account_a_id = cmd
        .open_account(OpenAccount {
            owner_id: "owner_a".to_owned(),
            owner_name: "Alice".to_owned(),
            account_type: AccountType::Checking,
            currency: "USD".to_owned(),
            initial_balance: 5000,
        })
        .await?;

    // Account B: Secondary account for transfers (with routing key)
    let account_b_id = cmd
        .open_account_with_routing(
            OpenAccount {
                owner_id: "owner_b".to_owned(),
                owner_name: "Bob".to_owned(),
                account_type: AccountType::Savings,
                currency: "USD".to_owned(),
                initial_balance: 1000,
            },
            "region-1",
        )
        .await?;

    // Verify initial state
    let account_a = cmd
        .load(&account_a_id)
        .await?
        .expect("Account A should exist");
    assert_eq!(account_a.balance, 5000);
    assert_eq!(account_a.aggregate_version()?, 1);
    assert!(account_a.is_active());

    let account_b = cmd
        .load(&account_b_id)
        .await?
        .expect("Account B should exist");
    assert_eq!(account_b.balance, 1000);

    // =========================================================================
    // 2. DepositMoney
    // =========================================================================

    cmd.deposit_money(
        &account_a_id,
        DepositMoney {
            amount: 2500,
            transaction_id: Ulid::generate().to_string(),
            description: "Salary deposit".to_owned(),
        },
    )
    .await?;

    let account_a = cmd
        .load(&account_a_id)
        .await?
        .expect("Account A should exist");
    assert_eq!(account_a.balance, 7500); // 5000 + 2500
    assert_eq!(account_a.aggregate_version()?, 2);

    // =========================================================================
    // 3. WithdrawMoney
    // =========================================================================

    cmd.withdraw_money(
        &account_a_id,
        WithdrawMoney {
            amount: 500,
            transaction_id: Ulid::generate().to_string(),
            description: "ATM withdrawal".to_owned(),
        },
    )
    .await?;

    let account_a = cmd
        .load(&account_a_id)
        .await?
        .expect("Account A should exist");
    assert_eq!(account_a.balance, 7000); // 7500 - 500
    assert_eq!(account_a.aggregate_version()?, 3);

    // =========================================================================
    // 4. ChangeOverdraftLimit
    // =========================================================================

    cmd.change_overdraft_limit(&account_a_id, ChangeOverdraftLimit { new_limit: 1000 })
        .await?;

    let account_a = cmd
        .load(&account_a_id)
        .await?
        .expect("Account A should exist");
    assert_eq!(account_a.overdraft_limit, 1000);
    assert_eq!(account_a.aggregate_version()?, 4);

    // =========================================================================
    // 5. TransferMoney / ReceiveMoney
    // =========================================================================

    let transfer_tx_id = Ulid::generate().to_string();

    // Alice transfers to Bob
    cmd.transfer_money(
        &account_a_id,
        TransferMoney {
            amount: 2000,
            to_account_id: account_b_id.clone(),
            transaction_id: transfer_tx_id.clone(),
            description: "Payment to Bob".to_owned(),
        },
    )
    .await?;

    // Bob receives from Alice
    cmd.receive_money(
        &account_b_id,
        ReceiveMoney {
            amount: 2000,
            from_account_id: account_a_id.clone(),
            transaction_id: transfer_tx_id,
            description: "Payment from Alice".to_owned(),
        },
    )
    .await?;

    // Verify balances after transfer
    let account_a = cmd
        .load(&account_a_id)
        .await?
        .expect("Account A should exist");
    let account_b = cmd
        .load(&account_b_id)
        .await?
        .expect("Account B should exist");

    assert_eq!(account_a.balance, 5000); // 7000 - 2000
    assert_eq!(account_a.aggregate_version()?, 5);
    assert_eq!(account_b.balance, 3000); // 1000 + 2000
    assert_eq!(account_b.aggregate_version()?, 2);

    // =========================================================================
    // 6. FreezeAccount / UnfreezeAccount
    // =========================================================================

    cmd.freeze_account(
        &account_a_id,
        FreezeAccount {
            reason: "Suspicious activity detected".to_owned(),
        },
    )
    .await?;

    let account_a = cmd
        .load(&account_a_id)
        .await?
        .expect("Account A should exist");
    assert!(account_a.is_frozen());
    assert_eq!(account_a.aggregate_version()?, 6);

    // Try to withdraw while frozen - should fail
    let withdraw_result = cmd
        .withdraw_money(
            &account_a_id,
            WithdrawMoney {
                amount: 100,
                transaction_id: Ulid::generate().to_string(),
                description: "Should fail".to_owned(),
            },
        )
        .await;
    assert!(withdraw_result.is_err());

    // Unfreeze the account
    cmd.unfreeze_account(
        &account_a_id,
        UnfreezeAccount {
            reason: "Investigation complete".to_owned(),
        },
    )
    .await?;

    let account_a = cmd
        .load(&account_a_id)
        .await?
        .expect("Account A should exist");
    assert!(account_a.is_active());
    assert_eq!(account_a.aggregate_version()?, 7);

    // =========================================================================
    // 7. CloseAccount
    // =========================================================================

    // First, withdraw remaining balance to prepare for closure
    cmd.withdraw_money(
        &account_a_id,
        WithdrawMoney {
            amount: 5000,
            transaction_id: Ulid::generate().to_string(),
            description: "Final withdrawal before closure".to_owned(),
        },
    )
    .await?;

    let account_a = cmd
        .load(&account_a_id)
        .await?
        .expect("Account A should exist");
    assert_eq!(account_a.balance, 0);
    assert_eq!(account_a.aggregate_version()?, 8);

    // Close the account
    cmd.close_account(
        &account_a_id,
        CloseAccount {
            reason: "Customer request".to_owned(),
        },
    )
    .await?;

    let account_a = cmd
        .load(&account_a_id)
        .await?
        .expect("Account A should exist");
    assert!(account_a.is_closed());
    assert_eq!(account_a.aggregate_version()?, 9);

    // Try operations on closed account - should fail
    let deposit_result = cmd
        .deposit_money(
            &account_a_id,
            DepositMoney {
                amount: 100,
                transaction_id: Ulid::generate().to_string(),
                description: "Should fail".to_owned(),
            },
        )
        .await;
    assert!(deposit_result.is_err());

    // =========================================================================
    // 8. Verify final state via subscription
    // =========================================================================

    // Clear projection state for our test accounts
    {
        let mut rows = simple::ROWS.write().unwrap();
        rows.remove(&account_a_id);
        rows.remove(&account_b_id);
    }

    // Run subscription to rebuild projection from events
    simple::subscription().no_retry().run_once(executor).await?;

    // Verify Account A projection
    {
        let rows = simple::ROWS.read().unwrap();

        let account_a_row = rows
            .get(&account_a_id)
            .expect("Account A should exist in projection");
        assert_eq!(account_a_row.status, AccountStatus::Closed);
    }

    // Run subscription with routing key for Account B
    simple::subscription()
        .routing_key("region-1")
        .no_retry()
        .run_once(executor)
        .await?;

    // Verify Account B projection
    {
        let rows = simple::ROWS.read().unwrap();

        let account_b_row = rows
            .get(&account_b_id)
            .expect("Account B should exist in projection");
        assert_eq!(account_b_row.status, AccountStatus::Active);
    }

    Ok(())
}

mod simple {
    use std::{collections::HashMap, sync::RwLock};

    use bank::aggregator::{AccountClosed, AccountFrozen, AccountOpened};
    use bank::AccountStatus;
    use evento::{
        metadata::Event,
        subscription::{Context, SubscriptionBuilder},
        Executor,
    };
    use once_cell::sync::Lazy;

    pub static ROWS: Lazy<RwLock<HashMap<String, Row>>> = Lazy::new(Default::default);

    #[derive(Default)]
    pub struct Row {
        pub status: AccountStatus,
    }

    pub fn subscription<E: Executor>() -> SubscriptionBuilder<E> {
        SubscriptionBuilder::new("simple")
            .handler(handle_account_opened())
            .handler(handle_account_frozen())
            .handler(handle_account_closed())
    }

    #[evento::subscription]
    async fn handle_account_opened<E: Executor>(
        _context: &Context<'_, E>,
        event: Event<AccountOpened>,
    ) -> anyhow::Result<()> {
        let mut rows = ROWS.write().unwrap();
        rows.insert(
            event.aggregate_id.to_owned(),
            Row {
                status: AccountStatus::Active,
            },
        );

        Ok(())
    }

    #[evento::subscription]
    async fn handle_account_frozen<E: Executor>(
        _context: &Context<'_, E>,
        event: Event<AccountFrozen>,
    ) -> anyhow::Result<()> {
        let mut rows = ROWS.write().unwrap();
        rows.insert(
            event.aggregate_id.to_owned(),
            Row {
                status: AccountStatus::Frozen,
            },
        );

        Ok(())
    }

    #[evento::subscription]
    async fn handle_account_closed<E: Executor>(
        _context: &Context<'_, E>,
        event: Event<AccountClosed>,
    ) -> anyhow::Result<()> {
        let mut rows = ROWS.write().unwrap();
        rows.insert(
            event.aggregate_id.to_owned(),
            Row {
                status: AccountStatus::Closed,
            },
        );

        Ok(())
    }
}

mod simple_explicit {
    use std::{collections::HashMap, sync::RwLock};

    use bank::aggregator::AccountOpened;
    use bank::AccountStatus;
    use evento::{
        metadata::Event,
        subscription::{Context, SubscriptionBuilder},
        Executor,
    };
    use once_cell::sync::Lazy;

    pub static ROWS: Lazy<RwLock<HashMap<String, Row>>> = Lazy::new(Default::default);

    #[derive(Default)]
    pub struct Row {
        pub status: AccountStatus,
    }

    pub fn subscription<E: Executor>(key: impl Into<String>) -> SubscriptionBuilder<E> {
        SubscriptionBuilder::new(key).handler(handle_account_opened())
    }

    #[evento::subscription]
    async fn handle_account_opened<E: Executor>(
        _context: &Context<'_, E>,
        event: Event<AccountOpened>,
    ) -> anyhow::Result<()> {
        let mut rows = ROWS.write().unwrap();
        rows.insert(
            event.aggregate_id.to_owned(),
            Row {
                status: AccountStatus::Active,
            },
        );

        Ok(())
    }
}

mod multiple {
    use std::{collections::HashMap, sync::RwLock};

    use bank::aggregator::{AccountFrozen, AccountOpened, NameChanged};
    use bank::AccountStatus;
    use evento::{
        metadata::Event,
        subscription::{Context, SubscriptionBuilder},
        Executor,
    };
    use once_cell::sync::Lazy;

    pub static ROWS: Lazy<RwLock<HashMap<String, Row>>> = Lazy::new(Default::default);

    #[derive(Default)]
    pub struct Row {
        pub owner_id: String,
        pub owner_name: String,
        pub status: AccountStatus,
    }

    pub fn subscription<E: Executor>() -> SubscriptionBuilder<E> {
        SubscriptionBuilder::new("multiple")
            .handler(handle_account_opened())
            .handler(handle_account_frozen())
            .handler(handle_owned_name_chaged())
    }

    #[evento::subscription]
    async fn handle_account_opened<E: Executor>(
        _context: &Context<'_, E>,
        event: Event<AccountOpened>,
    ) -> anyhow::Result<()> {
        let mut rows = ROWS.write().unwrap();
        rows.insert(
            event.aggregate_id.to_owned(),
            Row {
                status: AccountStatus::Active,
                owner_name: event.data.owner_name,
                owner_id: event.data.owner_id,
            },
        );

        Ok(())
    }

    #[evento::subscription]
    async fn handle_account_frozen<E: Executor>(
        _context: &Context<'_, E>,
        event: Event<AccountFrozen>,
    ) -> anyhow::Result<()> {
        let mut rows = ROWS.write().unwrap();
        let row = rows.get_mut(&event.aggregate_id).unwrap();
        row.status = AccountStatus::Frozen;

        Ok(())
    }

    #[evento::subscription]
    async fn handle_owned_name_chaged<E: Executor>(
        _context: &Context<'_, E>,
        event: Event<NameChanged>,
    ) -> anyhow::Result<()> {
        let mut rows = ROWS.write().unwrap();
        for row in rows.values_mut() {
            if row.owner_id == event.aggregate_id {
                row.owner_name = event.data.value.to_owned();
            }
        }

        Ok(())
    }
}

/// Events must order by whole seconds, THEN sub-seconds, THEN version, THEN id —
/// matching the SQL `ORDER BY timestamp, timestamp_subsec, version, id`. This is a
/// regression guard against ordering by `timestamp_subsec` first (which reorders
/// events whose larger whole-second carries a smaller sub-second). The existing
/// suite cannot catch it because it always uses `timestamp_subsec: 0`.
/// Scenario: events read back in commit (timestamp/cursor) order.
pub async fn read_order_timestamp<E: Executor + Clone>(executor: &E) -> anyhow::Result<()> {
    let agg_type = "evento/OrderTest";
    let mk = |t: u64, s: u32| Event {
        id: Ulid::generate(),
        aggregate_id: Ulid::generate().to_string(),
        aggregate_type: agg_type.to_owned(),
        version: 1,
        name: "Tick".to_owned(),
        routing_key: None,
        tenant: String::new(),
        data: vec![],
        metadata: Default::default(),
        timestamp: t,
        timestamp_subsec: s,
    };
    // (100,500) < (101,100) < (101,900) < (102,0) by (timestamp, subsec).
    let e1 = mk(100, 500);
    let e2 = mk(101, 100);
    let e3 = mk(101, 900);
    let e4 = mk(102, 0);
    let expected = vec![e1.id, e2.id, e3.id, e4.id];
    // `replicate` persists the hand-crafted timestamps verbatim; `write` would
    // re-stamp them with the store's commit clock.
    executor
        .replicate(vec![e1.clone(), e2.clone(), e3.clone(), e4.clone()])
        .await?;

    let ids = |r: &ReadResult<Event>| r.edges.iter().map(|e| e.node.id).collect::<Vec<_>>();
    let read = |args| {
        let f = EventFilter::by_type_raw(agg_type);
        async move {
            executor
                .read(Some([f].into()), None, TenantFilter::All, args, None)
                .await
        }
    };

    // Full forward read.
    let all = read(Args::forward(10, None)).await?;
    assert_eq!(ids(&all), expected, "forward order must be timestamp-major");

    // Forward pagination across the boundary.
    let p1 = read(Args::forward(2, None)).await?;
    assert_eq!(ids(&p1), vec![expected[0], expected[1]]);
    assert!(p1.page_info.has_next_page);
    let p2 = read(Args::forward(2, p1.page_info.end_cursor.clone())).await?;
    assert_eq!(ids(&p2), vec![expected[2], expected[3]]);

    // Backward selects the last window but still yields ascending order (Relay-style).
    let back = read(Args::backward(2, None)).await?;
    assert_eq!(
        ids(&back),
        vec![expected[2], expected[3]],
        "backward(last=2) must return the last two events in ascending order"
    );

    Ok(())
}

/// `write` must replace client-supplied timestamps with the store's commit
/// clock (so cursor order tracks commit order), while `replicate` persists
/// them verbatim (for replication layers that own ordering).
/// Scenario: `write` re-stamps client-supplied timestamps with the store's
/// commit clock.
pub async fn write_restamps_client_clock<E: Executor + Clone>(executor: &E) -> anyhow::Result<()> {
    let agg_type = "evento/RestampTest";
    let mk = |id: &str| Event {
        id: Ulid::generate(),
        aggregate_id: id.to_owned(),
        aggregate_type: agg_type.to_owned(),
        version: 1,
        name: "Stamped".to_owned(),
        routing_key: None,
        tenant: String::new(),
        data: vec![],
        metadata: Default::default(),
        // A stale client stamp, long in the past.
        timestamp: 42,
        timestamp_subsec: 7,
    };

    executor.write(vec![mk("restamped")]).await?;
    executor.replicate(vec![mk("verbatim")]).await?;

    let restamped = executor
        .read(
            Some([EventFilter::by_id_raw(agg_type, "restamped")].into()),
            None,
            TenantFilter::All,
            Args::forward(1, None),
            None,
        )
        .await?;
    assert!(
        restamped.edges[0].node.timestamp > 42,
        "write must replace the stale client stamp with the store's commit clock, got {}",
        restamped.edges[0].node.timestamp
    );

    let verbatim = executor
        .read(
            Some([EventFilter::by_id_raw(agg_type, "verbatim")].into()),
            None,
            TenantFilter::All,
            Args::forward(1, None),
            None,
        )
        .await?;
    assert_eq!(verbatim.edges[0].node.timestamp, 42);
    assert_eq!(verbatim.edges[0].node.timestamp_subsec, 7);

    Ok(())
}

/// Scenario: `write` validates every event of a batch against its stream's
/// current version, not only the first. A batch with a gap inside one stream,
/// or with a second stream at the wrong version behind a valid first event,
/// is rejected whole; a contiguous multi-stream batch is accepted.
pub async fn write_validates_every_event<E: Executor + Clone>(executor: &E) -> anyhow::Result<()> {
    let agg_type = "evento/BatchContiguity";
    let mk = |id: &str, version: u16| Event {
        id: Ulid::generate(),
        aggregate_id: id.to_owned(),
        aggregate_type: agg_type.to_owned(),
        version,
        name: "Bumped".to_owned(),
        routing_key: None,
        tenant: String::new(),
        data: vec![],
        metadata: Default::default(),
        timestamp: 0,
        timestamp_subsec: 0,
    };
    let latest =
        |id: &str| executor.latest_version(String::new(), agg_type.to_owned(), id.to_owned());

    executor.write(vec![mk("a", 1)]).await?;
    executor.write(vec![mk("b", 1), mk("b", 2)]).await?;

    // A gap inside one stream, behind a valid first event.
    let err = executor
        .write(vec![mk("a", 2), mk("a", 4)])
        .await
        .expect_err("a gap inside the batch must be rejected");
    assert!(
        matches!(err, WriteError::InvalidOriginalVersion),
        "expected InvalidOriginalVersion, got {err:?}"
    );
    // A second stream at the wrong version, behind a valid first event.
    let err = executor
        .write(vec![mk("a", 2), mk("b", 4)])
        .await
        .expect_err("a second stream's gap must be rejected");
    assert!(
        matches!(err, WriteError::InvalidOriginalVersion),
        "expected InvalidOriginalVersion, got {err:?}"
    );
    // A rejected batch leaves nothing behind.
    assert_eq!(latest("a").await?, 1);
    assert_eq!(latest("b").await?, 2);

    // A contiguous batch over several streams is accepted whole.
    executor
        .write(vec![mk("a", 2), mk("a", 3), mk("b", 3)])
        .await?;
    assert_eq!(latest("a").await?, 3);
    assert_eq!(latest("b").await?, 3);

    Ok(())
}

/// `EventFilter::exact_raw(type, id, name)` must return only events of that exact name
/// for the given aggregate. This exercises Fjall's `agg_name_index` fast path.
/// Scenario: `EventFilter::exact_raw` matches a single aggregate/event pair only.
pub async fn exact_filter<E: Executor + Clone>(executor: &E) -> anyhow::Result<()> {
    let agg_type = "evento/FilterTest";
    let id = Ulid::generate().to_string();
    let mk = |v: u16, name: &str| Event {
        id: Ulid::generate(),
        aggregate_id: id.clone(),
        aggregate_type: agg_type.to_owned(),
        version: v,
        name: name.to_owned(),
        routing_key: None,
        tenant: String::new(),
        data: vec![],
        metadata: Default::default(),
        timestamp: 100 + v as u64,
        timestamp_subsec: 0,
    };
    executor
        .write(vec![mk(1, "Alpha"), mk(2, "Beta"), mk(3, "Alpha")])
        .await?;

    let alpha = executor
        .read(
            Some([EventFilter::exact_raw(agg_type, &id, "Alpha")].into()),
            None,
            TenantFilter::All,
            Args::forward(10, None),
            None,
        )
        .await?;
    assert_eq!(
        alpha.edges.len(),
        2,
        "exact filter must return both Alpha events"
    );
    assert!(alpha.edges.iter().all(|e| e.node.name == "Alpha"));

    let beta = executor
        .read(
            Some([EventFilter::exact_raw(agg_type, &id, "Beta")].into()),
            None,
            TenantFilter::All,
            Args::forward(10, None),
            None,
        )
        .await?;
    assert_eq!(
        beta.edges.len(),
        1,
        "exact filter must return the single Beta event"
    );

    Ok(())
}

/// Concurrent appends at the same `original_version` must conflict: exactly one
/// wins, the rest get `InvalidOriginalVersion`. Guards optimistic concurrency under
/// real parallelism (the existing suite only tests it sequentially).
/// Scenario: concurrent appends to one stream serialize without losing events.
pub async fn concurrent_append<E: Executor + Clone>(executor: &E) -> anyhow::Result<()> {
    let id = evento::create()
        .event(&MoneyDeposited {
            amount: 1,
            transaction_id: Ulid::generate().to_string(),
            description: "seed".to_owned(),
        })
        .commit(executor)
        .await?;

    let mut handles = Vec::new();
    for i in 0..8u32 {
        let ex = executor.clone();
        let id = id.clone();
        handles.push(tokio::spawn(async move {
            evento::append(&id)
                .original_version(1)
                .event(&MoneyDeposited {
                    amount: 10,
                    transaction_id: Ulid::generate().to_string(),
                    description: format!("concurrent-{i}"),
                })
                .commit(&ex)
                .await
        }));
    }

    let mut winners = 0;
    for h in handles {
        if h.await?.is_ok() {
            winners += 1;
        }
    }
    assert_eq!(
        winners, 1,
        "exactly one concurrent append at the same version must win"
    );

    assert_eq!(
        executor.original_version::<MoneyDeposited>(&id).await?,
        Some(2),
        "the aggregate must advance by exactly one version"
    );

    Ok(())
}

/// A `.strict()` subscription must fail when it encounters an event with no handler.
/// Scenario: a `strict()` subscription fails on an event without a handler.
pub async fn strict_unhandled<E: Executor + Clone>(executor: &E) -> anyhow::Result<()> {
    let cmd = bank::Command(executor.clone());
    let id = cmd
        .open_account(OpenAccount {
            owner_id: "owner".to_owned(),
            owner_name: "Strict".to_owned(),
            account_type: AccountType::Checking,
            currency: "USD".to_owned(),
            initial_balance: 100,
        })
        .await?;
    // MoneyDeposited has no handler in `simple` -> strict must reject it.
    cmd.deposit_money(
        &id,
        DepositMoney {
            amount: 10,
            transaction_id: Ulid::generate().to_string(),
            description: "d".to_owned(),
        },
    )
    .await?;

    let result = simple::subscription()
        .strict()
        .no_retry()
        .run_once(executor)
        .await;
    assert!(
        result.is_err(),
        "strict subscription must fail on an unhandled event"
    );

    Ok(())
}

/// A registered tombstone event must make projection load return `None`.
/// Scenario: tombstone handling for deleted aggregates.
pub async fn tombstone<E: Executor + Clone>(executor: &E) -> anyhow::Result<()> {
    use bank::aggregator::AccountClosed;

    let cmd = bank::Command(executor.clone());
    let id = cmd
        .open_account(OpenAccount {
            owner_id: "owner".to_owned(),
            owner_name: "Tomb".to_owned(),
            account_type: AccountType::Checking,
            currency: "USD".to_owned(),
            initial_balance: 100,
        })
        .await?;

    // Without a tombstone the projection loads normally.
    let alive = feature::balance().load(&id).execute(executor).await?;
    assert!(alive.is_some(), "account should load before it is closed");

    cmd.close_account(
        &id,
        CloseAccount {
            reason: "closing".to_owned(),
        },
    )
    .await?; // emits AccountClosed

    // With a tombstone on AccountClosed, load returns None once the event exists.
    let dead = feature::balance()
        .tombstone::<AccountClosed>()
        .load(&id)
        .execute(executor)
        .await?;
    assert!(dead.is_none(), "tombstone event must make load return None");

    Ok(())
}

/// `#[subscription_all]` must observe every event of the aggregate regardless of type.
/// Scenario: an all-events subscription observes every event exactly once.
pub async fn subscription_all_counts<E: Executor + Clone>(executor: &E) -> anyhow::Result<()> {
    use std::sync::atomic::Ordering::SeqCst;

    feature::ALL_COUNT.store(0, SeqCst);
    let cmd = bank::Command(executor.clone());
    let id = cmd
        .open_account(OpenAccount {
            owner_id: "owner".to_owned(),
            owner_name: "All".to_owned(),
            account_type: AccountType::Checking,
            currency: "USD".to_owned(),
            initial_balance: 100,
        })
        .await?; // AccountOpened
    cmd.deposit_money(
        &id,
        DepositMoney {
            amount: 10,
            transaction_id: Ulid::generate().to_string(),
            description: "d".to_owned(),
        },
    )
    .await?; // MoneyDeposited

    feature::all_subscription()
        .no_retry()
        .run_once(executor)
        .await?;

    assert_eq!(
        feature::ALL_COUNT.load(SeqCst),
        2,
        "subscription_all must see every event regardless of type"
    );

    Ok(())
}

/// The executor snapshot contract: snapshots are scoped by revision (a revision
/// bump invalidates old snapshots), and delete removes them.
/// Scenario: stored snapshots are scoped to the projection revision that wrote
/// them.
pub async fn snapshot_revision_scope<E: Executor + Clone>(executor: &E) -> anyhow::Result<()> {
    use evento::cursor::Value;

    let agg = "evento/SnapTest";
    let view = "evento_test::SnapView";
    let id = "snap-1";
    let data = vec![1u8, 2, 3];

    executor
        .save_snapshot(
            String::new(),
            agg.to_owned(),
            view.to_owned(),
            "0".to_owned(),
            id.to_owned(),
            data.clone(),
            Value(String::new()),
        )
        .await?;

    let same = executor
        .get_snapshot(
            String::new(),
            agg.to_owned(),
            view.to_owned(),
            "0".to_owned(),
            id.to_owned(),
        )
        .await?;
    assert!(same.is_some(), "same revision must return the snapshot");
    assert_eq!(same.unwrap().0, data);

    let other = executor
        .get_snapshot(
            String::new(),
            agg.to_owned(),
            view.to_owned(),
            "1".to_owned(),
            id.to_owned(),
        )
        .await?;
    assert!(
        other.is_none(),
        "a snapshot stored under a different revision must not be returned"
    );

    executor
        .delete_snapshot(
            String::new(),
            agg.to_owned(),
            view.to_owned(),
            id.to_owned(),
        )
        .await?;
    assert!(
        executor
            .get_snapshot(
                String::new(),
                agg.to_owned(),
                view.to_owned(),
                "0".to_owned(),
                id.to_owned()
            )
            .await?
            .is_none(),
        "delete_snapshot must remove the snapshot"
    );

    Ok(())
}

/// The executor snapshot contract: snapshots are keyed by projection name, so
/// several snapshotted projections of one aggregate never share a slot.
/// Scenario: stored snapshots are scoped to the projection that wrote them.
pub async fn snapshot_projection_scope<E: Executor + Clone>(executor: &E) -> anyhow::Result<()> {
    use evento::{cursor::Value, ProjectionCursor};

    // Executor level: same aggregate type, id and revision, two projections.
    let agg = "evento/SnapScopeTest";
    let id = "snap-scope-1";
    for (view, data) in [("view::A", vec![1u8]), ("view::B", vec![2u8, 2])] {
        executor
            .save_snapshot(
                String::new(),
                agg.to_owned(),
                view.to_owned(),
                "0".to_owned(),
                id.to_owned(),
                data,
                Value(String::new()),
            )
            .await?;
    }

    let get = |view: &'static str| {
        executor.get_snapshot(
            String::new(),
            agg.to_owned(),
            view.to_owned(),
            "0".to_owned(),
            id.to_owned(),
        )
    };
    assert_eq!(get("view::A").await?.map(|s| s.0), Some(vec![1u8]));
    assert_eq!(get("view::B").await?.map(|s| s.0), Some(vec![2u8, 2]));
    assert!(
        get("view::C").await?.is_none(),
        "a snapshot stored by another projection must not be returned"
    );

    executor
        .delete_snapshot(
            String::new(),
            agg.to_owned(),
            "view::A".to_owned(),
            id.to_owned(),
        )
        .await?;
    assert!(get("view::A").await?.is_none());
    assert_eq!(
        get("view::B").await?.map(|s| s.0),
        Some(vec![2u8, 2]),
        "deleting one projection's snapshot must leave the others"
    );

    // End to end: two differently-shaped snapshotted views of one account.
    assert_ne!(
        proj_scope_a::View::projection_name(),
        proj_scope_b::View::projection_name(),
        "same-named structs in different modules must get different names"
    );

    let cmd = bank::Command(executor.clone());
    let id = cmd
        .open_account(OpenAccount {
            owner_id: "owner".to_owned(),
            owner_name: "Scope".to_owned(),
            account_type: AccountType::Checking,
            currency: "USD".to_owned(),
            initial_balance: 100,
        })
        .await?;
    cmd.deposit_money(
        &id,
        DepositMoney {
            amount: 10,
            transaction_id: Ulid::generate().to_string(),
            description: "d".to_owned(),
        },
    )
    .await?;

    let mut a = proj_scope_a::view()
        .load(&id)
        .execute(executor)
        .await?
        .unwrap();
    let mut b = proj_scope_b::view()
        .load(&id)
        .execute(executor)
        .await?
        .unwrap();
    assert_eq!(a.amount, 110);
    assert_eq!((b.owner_name.as_str(), b.deposits), ("Scope", 1));

    // Store a marked snapshot for each at the cursor they reached: a load that
    // restores its own snapshot returns the mark, a rebuild would not. (Seeded
    // by hand because a backend with a stability watermark does not persist
    // fresh events yet.)
    let bank_account = BankAccount::aggregate_type().to_owned();
    a.amount = 9_999;
    b.owner_name = "Marked".to_owned();
    executor
        .save_snapshot(
            String::new(),
            bank_account.clone(),
            proj_scope_a::View::projection_name().to_owned(),
            "0".to_owned(),
            id.clone(),
            bitcode::encode(&a),
            a.get_cursor(),
        )
        .await?;
    executor
        .save_snapshot(
            String::new(),
            bank_account.clone(),
            proj_scope_b::View::projection_name().to_owned(),
            "0".to_owned(),
            id.clone(),
            bitcode::encode(&b),
            b.get_cursor(),
        )
        .await?;

    for _ in 0..2 {
        let a = proj_scope_a::view()
            .load(&id)
            .execute(executor)
            .await?
            .unwrap();
        let b = proj_scope_b::view()
            .load(&id)
            .execute(executor)
            .await?
            .unwrap();
        assert_eq!(a.amount, 9_999, "view A must restore its own snapshot");
        assert_eq!(
            (b.owner_name.as_str(), b.deposits),
            ("Marked", 1),
            "view B must restore its own snapshot"
        );
    }

    // A stored snapshot that does not decode is a cache miss, not an error.
    executor
        .save_snapshot(
            String::new(),
            bank_account,
            proj_scope_a::View::projection_name().to_owned(),
            "0".to_owned(),
            id.clone(),
            vec![0xFF],
            a.get_cursor(),
        )
        .await?;
    let a = proj_scope_a::view()
        .load(&id)
        .execute(executor)
        .await?
        .unwrap();
    assert_eq!(
        a.amount, 110,
        "an unreadable snapshot must be rebuilt from events"
    );

    Ok(())
}

/// First of two same-named, differently-shaped snapshotted views of
/// `BankAccount` for [`snapshot_projection_scope`].
mod proj_scope_a {
    use bank::aggregator::{AccountOpened, BankAccount, MoneyDeposited};
    use evento::{metadata::Event, projection::Projection, Executor};

    #[evento::projection(bitcode::Encode, bitcode::Decode)]
    pub struct View {
        pub amount: i64,
    }

    #[evento::handler]
    async fn on_opened(event: Event<AccountOpened>, view: &mut View) -> anyhow::Result<()> {
        view.amount = event.data.initial_balance;
        Ok(())
    }

    #[evento::handler]
    async fn on_deposited(event: Event<MoneyDeposited>, view: &mut View) -> anyhow::Result<()> {
        view.amount += event.data.amount;
        Ok(())
    }

    pub fn view<E: Executor>() -> Projection<E, View> {
        Projection::new::<BankAccount>()
            .handler(on_opened())
            .handler(on_deposited())
    }
}

/// Second view for [`snapshot_projection_scope`]; see [`proj_scope_a`].
mod proj_scope_b {
    use bank::aggregator::{AccountOpened, BankAccount, MoneyDeposited};
    use evento::{metadata::Event, projection::Projection, Executor};

    #[evento::projection(bitcode::Encode, bitcode::Decode)]
    pub struct View {
        pub owner_name: String,
        pub deposits: u32,
    }

    #[evento::handler]
    async fn on_opened(event: Event<AccountOpened>, view: &mut View) -> anyhow::Result<()> {
        view.owner_name = event.data.owner_name.to_owned();
        Ok(())
    }

    #[evento::handler]
    async fn on_deposited(_event: Event<MoneyDeposited>, view: &mut View) -> anyhow::Result<()> {
        view.deposits += 1;
        Ok(())
    }

    pub fn view<E: Executor>() -> Projection<E, View> {
        Projection::new::<BankAccount>()
            .handler(on_opened())
            .handler(on_deposited())
    }
}

/// Commits one refund stream holding every generation of the event:
/// `Refunded` (10), `RefundedV2` (20, "v2"), `RefundedV3` (30, "v3", "ref").
async fn upcast_refund_stream<E: Executor>(executor: &E) -> anyhow::Result<String> {
    let id = evento::create()
        .event(&upcast::Refunded { amount: 10 })
        .event(&upcast::RefundedV2 {
            amount: 20,
            reason: "v2".to_owned(),
        })
        .event(&upcast::RefundedV3 {
            amount: 30,
            reason: "v3".to_owned(),
            reference: Some("ref".to_owned()),
        })
        .commit(executor)
        .await?;

    Ok(id)
}

/// Scenario: a projection with only the newest event's handler folds every
/// older generation, converted through the whole `upcast_to` chain — in lenient
/// mode (older names are added to the read filter) and in `strict()` mode.
pub async fn upcast_load<E: Executor + Clone>(executor: &E) -> anyhow::Result<()> {
    let id = upcast_refund_stream(executor).await?;
    evento::append(&id)
        .original_version(3)
        .event(&upcast::Noted {
            text: "hello".to_owned(),
        })
        .commit(executor)
        .await?;

    for strict in [false, true] {
        let projection = upcast::latest_only();
        let projection = if strict {
            projection.strict()
        } else {
            projection
        };
        let view = projection.load(&id).execute(executor).await?.unwrap();

        assert_eq!(view.total, 60, "strict={strict}");
        assert_eq!(view.reasons, ["unknown", "v2", "v3"], "strict={strict}");
        assert_eq!(
            view.references,
            [None, None, Some("ref".to_owned())],
            "strict={strict}"
        );
        // Handlers see the newer event: name and payload are a consistent pair.
        assert_eq!(
            view.names,
            ["RefundedV3", "RefundedV3", "RefundedV3", "NotedV2"],
            "strict={strict}"
        );
        // `Noted` pins its stored name with `#[evento(name = "legacy.noted")]`.
        assert_eq!(view.notes, ["hello (anonymous)"], "strict={strict}");
        assert_eq!(view.aggregate_version, 4, "strict={strict}");
    }

    Ok(())
}

/// Scenario: with handlers for `V2` and `V3`, a `V1` event goes to the nearest
/// one (`V2`), whatever the registration order.
pub async fn upcast_nearest_target<E: Executor + Clone>(executor: &E) -> anyhow::Result<()> {
    let id = upcast_refund_stream(executor).await?;

    for projection in [upcast::v2_then_v3(), upcast::v3_then_v2()] {
        let view = projection
            .strict()
            .load(&id)
            .execute(executor)
            .await?
            .unwrap();
        assert_eq!(view.total, 60);
        assert_eq!(view.names, ["RefundedV2", "RefundedV2", "RefundedV3"]);
        assert_eq!(view.reasons, ["unknown", "v2", "v3"]);
    }

    Ok(())
}

/// Scenario: a handler registered for the older event itself wins over the
/// upcast, so consumers can migrate one at a time.
pub async fn upcast_explicit_wins<E: Executor + Clone>(executor: &E) -> anyhow::Result<()> {
    let id = upcast_refund_stream(executor).await?;

    let view = upcast::with_v1_handler()
        .strict()
        .load(&id)
        .execute(executor)
        .await?
        .unwrap();
    assert_eq!(view.names, ["Refunded", "RefundedV3", "RefundedV3"]);
    assert_eq!(view.reasons, ["v1-handler", "v2", "v3"]);

    Ok(())
}

/// Scenario: `.skip::<New>()` also skips the older events, without decoding
/// them (the stream below holds a `Refunded` whose bytes are not a `Refunded`).
pub async fn upcast_skip<E: Executor + Clone>(executor: &E) -> anyhow::Result<()> {
    let id = evento::create()
        .event(&upcast::NotedV2 {
            text: "kept".to_owned(),
            author: "me".to_owned(),
        })
        .commit(executor)
        .await?;
    // Bytes of another shape under the old name: converting them would fail.
    let mut broken = executor
        .read(
            Some([EventFilter::by_id::<upcast::Refund>(&id)].into()),
            None,
            TenantFilter::All,
            Args::forward(1, None),
            None,
        )
        .await?
        .edges
        .remove(0)
        .node;
    broken.id = Ulid::generate();
    broken.version = 2;
    broken.name = "Refunded".to_owned();
    broken.data = vec![0xFF];
    executor.replicate(vec![broken]).await?;

    let view = upcast::skip_refunds()
        .strict()
        .load(&id)
        .execute(executor)
        .await?
        .unwrap();
    assert_eq!(view.notes, ["kept (me)"]);
    assert_eq!(view.total, 0);

    // The same stream through a real handler surfaces the failed conversion.
    let err = upcast::latest_only().load(&id).execute(executor).await;
    assert!(
        err.is_err_and(|e| e.to_string().contains("failed to upcast `Refunded`")),
        "a payload that does not decode as the older event must fail the load"
    );

    Ok(())
}

/// Scenario: in `strict()` mode an older event whose target is neither
/// handled nor skipped still fails — upcasting never hides a missing consumer.
pub async fn upcast_strict_unhandled_target<E: Executor + Clone>(
    executor: &E,
) -> anyhow::Result<()> {
    let id = evento::create()
        .event(&upcast::Refunded { amount: 1 })
        .commit(executor)
        .await?;

    let result = upcast::notes_only()
        .strict()
        .load(&id)
        .execute(executor)
        .await;
    assert!(
        result.is_err_and(|e| e.to_string().contains("no handler")),
        "strict must reject an old event whose upcast target has no handler"
    );
    // Lenient: the unrelated event is simply not read.
    assert!(upcast::notes_only()
        .load(&id)
        .execute(executor)
        .await?
        .is_none());

    Ok(())
}

/// Scenario: a `SubscriptionBuilder` with only the newest handler receives the
/// older events upcast (`name` and `data` rewritten, everything else as
/// stored), while a `#[subscription_all]` handler sees them as stored.
pub async fn upcast_subscription<E: Executor + Clone>(executor: &E) -> anyhow::Result<()> {
    let id = evento::create()
        .metadata("trace", &"abc".to_owned())
        .event(&upcast::Refunded { amount: 10 })
        .event(&upcast::RefundedV2 {
            amount: 20,
            reason: "v2".to_owned(),
        })
        .commit(executor)
        .await?;

    upcast::subscription("upcast-sub")
        .any_routing_key()
        .no_retry()
        .run_once(executor)
        .await?;
    // Strict: older names resolve to the registered handler, nothing is unhandled.
    upcast::subscription("upcast-sub-strict")
        .strict()
        .any_routing_key()
        .no_retry()
        .run_once(executor)
        .await?;

    let seen = upcast::SEEN
        .read()
        .unwrap()
        .get(&id)
        .cloned()
        .unwrap_or_default();
    assert_eq!(seen.len(), 4, "two events, two subscriptions");
    for row in &seen {
        assert_eq!(row.name, "RefundedV3");
        assert_eq!(
            row.trace.as_deref(),
            Some("abc"),
            "metadata must be preserved"
        );
    }
    let mut versions: Vec<_> = seen
        .iter()
        .map(|r| (r.version, r.amount, r.reason.clone()))
        .collect();
    versions.sort();
    versions.dedup();
    assert_eq!(
        versions,
        [(1, 10, "unknown".to_owned()), (2, 20, "v2".to_owned())],
        "payload upcast, version preserved"
    );

    upcast::raw_subscription("upcast-sub-raw")
        .any_routing_key()
        .no_retry()
        .run_once(executor)
        .await?;
    let raw = upcast::RAW
        .read()
        .unwrap()
        .get(&id)
        .cloned()
        .unwrap_or_default();
    assert_eq!(
        raw,
        ["Refunded", "RefundedV2"],
        "subscription_all must see stored events, not upcast ones"
    );

    Ok(())
}

/// Scenario: a projection subscription whose projection only handles the
/// newest event is woken by the older events too.
pub async fn upcast_projection_subscription<E: Executor + Clone>(
    executor: &E,
) -> anyhow::Result<()> {
    let id = evento::create()
        .event(&upcast::Refunded { amount: 7 })
        .commit(executor)
        .await?;

    upcast::recording()
        .subscription("upcast-projection")
        .any_routing_key()
        .no_retry()
        .run_once(executor)
        .await?;

    let total = upcast::TOTALS.read().unwrap().get(&id).copied();
    assert_eq!(
        total,
        Some(7),
        "an older event alone must trigger the projection's auto handler"
    );

    Ok(())
}

/// Scenario: `tombstone::<New>()` also fires on the older events that upcast
/// to it — on load, and in a projection subscription.
pub async fn upcast_tombstone<E: Executor + Clone>(executor: &E) -> anyhow::Result<()> {
    let id = evento::create()
        .event(&upcast::Refunded { amount: 5 })
        .commit(executor)
        .await?;

    let alive = upcast::recording()
        .tombstone::<upcast::ClosedV2>()
        .load(&id)
        .execute(executor)
        .await?;
    assert!(alive.is_some());

    evento::append(&id)
        .original_version(1)
        .event(&upcast::Closed {
            by: "admin".to_owned(),
        })
        .commit(executor)
        .await?;

    let dead = upcast::recording()
        .tombstone::<upcast::ClosedV2>()
        .load(&id)
        .execute(executor)
        .await?;
    assert!(
        dead.is_none(),
        "an older tombstone event must make load return None"
    );

    // The subscription registers a tombstone handler per name without
    // colliding with the auto handlers.
    upcast::recording()
        .tombstone::<upcast::ClosedV2>()
        .subscription("upcast-tombstone")
        .any_routing_key()
        .no_retry()
        .run_once(executor)
        .await?;

    Ok(())
}

/// Scenario: `has_event::<New>()` is true for a stream that only holds an
/// older event upcasting to it.
pub async fn upcast_has_event<E: Executor + Clone>(executor: &E) -> anyhow::Result<()> {
    let id = evento::create()
        .event(&upcast::Refunded { amount: 1 })
        .commit(executor)
        .await?;

    assert!(executor.has_event::<upcast::Refunded>(&id).await?);
    assert!(executor.has_event::<upcast::RefundedV2>(&id).await?);
    assert!(executor.has_event::<upcast::RefundedV3>(&id).await?);
    assert!(!executor.has_event::<upcast::NotedV2>(&id).await?);

    Ok(())
}

/// Aggregate with several generations of its events, plus the projections and
/// subscriptions used by the `upcast_*` scenarios.
mod upcast {
    use std::{collections::HashMap, sync::RwLock};

    use evento::{
        metadata::{Event, RawEvent},
        projection::Projection,
        subscription::{Context, SubscriptionBuilder},
        Executor,
    };
    use once_cell::sync::Lazy;

    #[evento::aggregate(name = "evento-test/Refund")]
    pub enum Refund {
        #[evento(upcast_to = RefundedV2)]
        Refunded {
            amount: i64,
        },
        #[evento(upcast_to = RefundedV3)]
        RefundedV2 {
            amount: i64,
            reason: String,
        },
        RefundedV3 {
            amount: i64,
            reason: String,
            reference: Option<String>,
        },

        #[evento(name = "legacy.noted", upcast_to = NotedV2)]
        Noted {
            text: String,
        },
        NotedV2 {
            text: String,
            author: String,
        },

        #[evento(upcast_to = ClosedV2)]
        Closed {
            by: String,
        },
        ClosedV2 {
            by: String,
            reason: String,
        },
    }

    impl From<Refunded> for RefundedV2 {
        fn from(old: Refunded) -> Self {
            Self {
                amount: old.amount,
                reason: "unknown".to_owned(),
            }
        }
    }

    impl From<RefundedV2> for RefundedV3 {
        fn from(old: RefundedV2) -> Self {
            Self {
                amount: old.amount,
                reason: old.reason,
                reference: None,
            }
        }
    }

    impl From<Noted> for NotedV2 {
        fn from(old: Noted) -> Self {
            Self {
                text: old.text,
                author: "anonymous".to_owned(),
            }
        }
    }

    impl From<Closed> for ClosedV2 {
        fn from(old: Closed) -> Self {
            Self {
                by: old.by,
                reason: "unspecified".to_owned(),
            }
        }
    }

    #[evento::projection]
    #[evento::snapshot(none)]
    pub struct View {
        pub total: i64,
        pub reasons: Vec<String>,
        pub references: Vec<Option<String>>,
        /// `event.name` as each handler saw it.
        pub names: Vec<String>,
        pub notes: Vec<String>,
    }

    #[evento::handler]
    async fn on_refunded(event: Event<Refunded>, view: &mut View) -> anyhow::Result<()> {
        view.total += event.data.amount;
        view.reasons.push("v1-handler".to_owned());
        view.names.push(event.name.to_owned());
        Ok(())
    }

    #[evento::handler]
    async fn on_refunded_v2(event: Event<RefundedV2>, view: &mut View) -> anyhow::Result<()> {
        view.total += event.data.amount;
        view.reasons.push(event.data.reason.to_owned());
        view.names.push(event.name.to_owned());
        Ok(())
    }

    #[evento::handler]
    async fn on_refunded_v3(event: Event<RefundedV3>, view: &mut View) -> anyhow::Result<()> {
        view.total += event.data.amount;
        view.reasons.push(event.data.reason.to_owned());
        view.references.push(event.data.reference.to_owned());
        view.names.push(event.name.to_owned());
        Ok(())
    }

    #[evento::handler]
    async fn on_noted_v2(event: Event<NotedV2>, view: &mut View) -> anyhow::Result<()> {
        view.notes
            .push(format!("{} ({})", event.data.text, event.data.author));
        view.names.push(event.name.to_owned());
        Ok(())
    }

    /// Only the newest generation of each event is handled.
    pub fn latest_only<E: Executor>() -> Projection<E, View> {
        Projection::new::<Refund>()
            .handler(on_refunded_v3())
            .handler(on_noted_v2())
    }

    pub fn v2_then_v3<E: Executor>() -> Projection<E, View> {
        Projection::new::<Refund>()
            .handler(on_refunded_v2())
            .handler(on_refunded_v3())
    }

    pub fn v3_then_v2<E: Executor>() -> Projection<E, View> {
        Projection::new::<Refund>()
            .handler(on_refunded_v3())
            .handler(on_refunded_v2())
    }

    pub fn with_v1_handler<E: Executor>() -> Projection<E, View> {
        Projection::new::<Refund>()
            .handler(on_refunded())
            .handler(on_refunded_v3())
    }

    pub fn skip_refunds<E: Executor>() -> Projection<E, View> {
        Projection::new::<Refund>()
            .skip::<RefundedV3>()
            .handler(on_noted_v2())
    }

    pub fn notes_only<E: Executor>() -> Projection<E, View> {
        Projection::new::<Refund>().handler(on_noted_v2())
    }

    // aggregate id -> total, written as a projection subscription folds events.
    pub static TOTALS: Lazy<RwLock<HashMap<String, i64>>> = Lazy::new(Default::default);

    #[evento::projection]
    #[evento::snapshot(none)]
    pub struct Recorded {
        pub total: i64,
    }

    #[evento::handler]
    async fn record_refunded_v3(
        event: Event<RefundedV3>,
        view: &mut Recorded,
    ) -> anyhow::Result<()> {
        view.total += event.data.amount;
        TOTALS
            .write()
            .unwrap()
            .insert(event.aggregate_id.to_owned(), view.total);
        Ok(())
    }

    pub fn recording<E: Executor>() -> Projection<E, Recorded> {
        Projection::new::<Refund>().handler(record_refunded_v3())
    }

    #[derive(Clone, Debug)]
    pub struct Seen {
        pub name: String,
        pub version: u16,
        pub amount: i64,
        pub reason: String,
        pub trace: Option<String>,
    }

    // aggregate id -> what the subscription handler received.
    pub static SEEN: Lazy<RwLock<HashMap<String, Vec<Seen>>>> = Lazy::new(Default::default);
    // aggregate id -> stored names a `subscription_all` handler received.
    pub static RAW: Lazy<RwLock<HashMap<String, Vec<String>>>> = Lazy::new(Default::default);

    #[evento::subscription]
    async fn see_refunded_v3<E: Executor>(
        _context: &Context<'_, E>,
        event: Event<RefundedV3>,
    ) -> anyhow::Result<()> {
        SEEN.write()
            .unwrap()
            .entry(event.aggregate_id.to_owned())
            .or_default()
            .push(Seen {
                name: event.name.to_owned(),
                version: event.version,
                amount: event.data.amount,
                reason: event.data.reason.to_owned(),
                trace: event.metadata.try_get::<String>("trace").ok(),
            });
        Ok(())
    }

    pub fn subscription<E: Executor>(key: &str) -> SubscriptionBuilder<E> {
        SubscriptionBuilder::new(key)
            .handler(see_refunded_v3())
            .skip::<NotedV2>()
            .skip::<ClosedV2>()
    }

    #[evento::subscription_all]
    async fn see_raw<E: Executor>(
        _context: &Context<'_, E>,
        event: RawEvent<Refund>,
    ) -> anyhow::Result<()> {
        // `decode()` reconstructs the typed enum from the raw event. It is
        // verbatim: an old stored event decodes to its own variant, so the
        // name it reports must equal the name that was stored.
        let decoded = event.decode()?;
        assert_eq!(decoded.event_name(), event.name);

        RAW.write()
            .unwrap()
            .entry(event.aggregate_id.to_owned())
            .or_default()
            .push(event.name.to_owned());
        Ok(())
    }

    pub fn raw_subscription<E: Executor>(key: &str) -> SubscriptionBuilder<E> {
        SubscriptionBuilder::new(key).handler(see_raw())
    }
}

/// Supporting projection + subscription_all handler for the feature tests above.
mod feature {
    use std::sync::atomic::AtomicU32;

    use bank::aggregator::{AccountOpened, BankAccount, MoneyDeposited};
    use evento::{
        metadata::{Event, RawEvent},
        projection::Projection,
        subscription::{Context, SubscriptionBuilder},
        Executor,
    };

    pub static ALL_COUNT: AtomicU32 = AtomicU32::new(0);

    #[evento::projection(bitcode::Encode, bitcode::Decode)]
    pub struct Balance {
        pub amount: i64,
    }

    #[evento::handler]
    async fn on_opened(event: Event<AccountOpened>, view: &mut Balance) -> anyhow::Result<()> {
        view.amount = event.data.initial_balance;
        Ok(())
    }

    #[evento::handler]
    async fn on_deposited(event: Event<MoneyDeposited>, view: &mut Balance) -> anyhow::Result<()> {
        view.amount += event.data.amount;
        Ok(())
    }

    pub fn balance<E: Executor>() -> Projection<E, Balance> {
        Projection::new::<BankAccount>()
            .handler(on_opened())
            .handler(on_deposited())
    }

    #[evento::subscription_all]
    async fn count_all<E: Executor>(
        _ctx: &Context<'_, E>,
        _event: RawEvent<BankAccount>,
    ) -> anyhow::Result<()> {
        ALL_COUNT.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        Ok(())
    }

    pub fn all_subscription<E: Executor>() -> SubscriptionBuilder<E> {
        SubscriptionBuilder::new("feature_all").handler(count_all())
    }
}

/// Asserts that a backend's paginated read matches the in-memory
/// [`cursor::Reader`] reference implementation for the same data and args.
pub fn assert_read_result(
    args: Args,
    order: Order,
    data: Vec<Event>,
    result: ReadResult<Event>,
) -> anyhow::Result<()> {
    let data = cursor::Reader::new(data)
        .args(args)
        .order(order)
        .execute()?;

    assert_eq!(result.page_info, data.page_info);
    assert_eq!(result.edges, data.edges);

    Ok(())
}

/// Generates a randomized set of events across several aggregates, types, and
/// routing keys for pagination tests.
pub fn get_data() -> Vec<Event> {
    let aggregator_ids = [
        Ulid::generate().to_string(),
        Ulid::generate().to_string(),
        Ulid::generate().to_string(),
        Ulid::generate().to_string(),
        Ulid::generate().to_string(),
    ];

    let aggregator_types = ["evento/Calcul", "evento/MyCalcul"];

    let routing_keys = [
        Some("us-east-1".to_owned()),
        Some("eu-west-3".to_owned()),
        None,
    ];

    let timestamps: Vec<u16> = vec![rand::random(), rand::random(), rand::random()];
    let mut versions: HashMap<String, u16> = HashMap::new();
    let mut data = vec![];

    for _ in 0..10 {
        let mut rng = rand::rng();
        let aggregate_id = aggregator_ids
            .choose(&mut rng)
            .cloned()
            .unwrap_or_else(|| Ulid::generate().to_string());

        let routing_key = routing_keys.choose(&mut rng).cloned().unwrap_or(None);
        let aggregate_type = aggregator_types
            .choose(&mut rng)
            .cloned()
            .unwrap_or("Calcul");
        let version = versions.entry(aggregate_id.to_owned()).or_default();
        let timestamp = if rng.random_range(0..100) < 20 {
            timestamps.choose(&mut rng).cloned()
        } else {
            None
        }
        .unwrap_or_else(|| rng.random()) as u64;

        let event = Event {
            id: Ulid::generate(),
            name: "MessageSent".to_owned(),
            aggregate_id,
            aggregate_type: aggregate_type.to_owned(),
            version: *version,
            routing_key,
            tenant: String::new(),
            timestamp: timestamp as u64,
            timestamp_subsec: 0,
            data: Default::default(),
            metadata: Default::default(),
        };

        data.push(event);

        *version += 1;
    }

    data
}

/// Commits a stream of `count` deposits after an opening event, returning its id.
async fn seed_stream<E: Executor>(executor: &E, count: usize) -> anyhow::Result<String> {
    let id = evento::create()
        .event(&bank::aggregator::AccountOpened {
            owner_id: "owner-1".to_owned(),
            owner_name: "Alice".to_owned(),
            account_type: AccountType::Checking,
            currency: "EUR".to_owned(),
            initial_balance: 0,
        })
        .commit(executor)
        .await?;

    for i in 0..count {
        evento::append(&id)
            .original_version((i + 1) as u16)
            .event(&MoneyDeposited {
                amount: i as i64 + 1,
                transaction_id: format!("tx-{i}"),
                description: format!("deposit {i}"),
            })
            .commit(executor)
            .await?;
    }

    Ok(id)
}

/// `evento::read::<A>(id)` must return the aggregate's whole stream, and an
/// empty `Vec` — not an error — for an id that was never written.
///
/// Scenario: the reader returns every event of one aggregate instance.
pub async fn read_stream<E: Executor + Clone>(executor: &E) -> anyhow::Result<()> {
    let id = seed_stream(executor, 3).await?;

    let events = evento::read::<BankAccount>(&id).execute(executor).await?;
    assert_eq!(events.len(), 4, "opening event plus three deposits");
    assert_eq!(
        events.iter().map(|e| e.version).collect::<Vec<_>>(),
        vec![1, 2, 3, 4],
        "a single stream must come back in version order"
    );
    assert_eq!(events[0].name, "AccountOpened");
    assert!(
        events.iter().all(|e| e.aggregate_id == id),
        "the reader must not leak events of other instances"
    );

    let missing = evento::read::<BankAccount>("does-not-exist")
        .execute(executor)
        .await?;
    assert!(
        missing.is_empty(),
        "an unknown aggregate is an empty stream, not an error"
    );

    // Narrowing to one event type keeps only that name.
    let deposits = evento::read::<BankAccount>(&id)
        .event::<MoneyDeposited>()
        .execute(executor)
        .await?;
    assert_eq!(deposits.len(), 3);
    assert!(deposits.iter().all(|e| e.name == "MoneyDeposited"));

    Ok(())
}

/// `execute()` must page through the whole stream, not stop at one page — the
/// regression guard for the internal drain loop (page size 100).
///
/// Scenario: the reader drains past its internal page size.
pub async fn read_drains_pages<E: Executor + Clone>(executor: &E) -> anyhow::Result<()> {
    // 1 opening event + 249 deposits = 250, comfortably over two pages of 100.
    let id = seed_stream(executor, 249).await?;

    let events = evento::read::<BankAccount>(&id).execute(executor).await?;
    assert_eq!(
        events.len(),
        250,
        "execute() must drain every page, not return only the first"
    );

    let versions = events.iter().map(|e| e.version).collect::<Vec<_>>();
    assert_eq!(
        versions,
        (1..=250).collect::<Vec<u16>>(),
        "draining must neither drop nor duplicate an event across page boundaries"
    );

    Ok(())
}

/// `limit(n)` caps the total number of events returned across all pages, and is
/// a no-op when it exceeds the stream length.
///
/// Scenario: `limit` bounds the total, not the page size.
pub async fn read_limit<E: Executor + Clone>(executor: &E) -> anyhow::Result<()> {
    let id = seed_stream(executor, 4).await?;

    let capped = evento::read::<BankAccount>(&id)
        .limit(3)
        .execute(executor)
        .await?;
    assert_eq!(capped.len(), 3, "limit must cap the total");
    assert_eq!(
        capped.iter().map(|e| e.version).collect::<Vec<_>>(),
        vec![1, 2, 3]
    );

    let over = evento::read::<BankAccount>(&id)
        .limit(500)
        .execute(executor)
        .await?;
    assert_eq!(
        over.len(),
        5,
        "a limit above the stream length returns it all"
    );

    // A limit larger than one internal page still caps correctly.
    let long = seed_stream(executor, 149).await?;
    let partial = evento::read::<BankAccount>(&long)
        .limit(120)
        .execute(executor)
        .await?;
    assert_eq!(partial.len(), 120, "limit must cap across page boundaries");

    // `backward()` takes the tail of the stream, still oldest-first (GraphQL
    // `last:` semantics).
    let newest = evento::read::<BankAccount>(&id)
        .backward()
        .limit(2)
        .execute(executor)
        .await?;
    assert_eq!(
        newest.iter().map(|e| e.version).collect::<Vec<_>>(),
        vec![4, 5],
        "backward() must take the last events, in chronological order"
    );

    // Draining backward across several pages must stitch them back in order,
    // not emit page-sized blocks out of sequence.
    let tail = evento::read::<BankAccount>(&long)
        .backward()
        .limit(150)
        .execute(executor)
        .await?;
    assert_eq!(tail.len(), 150);
    assert_eq!(
        tail.iter().map(|e| e.version).collect::<Vec<_>>(),
        (1..=150).collect::<Vec<u16>>(),
        "a multi-page backward drain must stay chronological"
    );

    Ok(())
}

/// `page()` exposes the raw cursor surface: one page plus the `page_info` needed
/// to fetch the next, and `after(..)` must resume exactly where it left off.
///
/// Scenario: `page`/`after` paginate without gaps or duplicates.
pub async fn read_page_cursor<E: Executor + Clone>(executor: &E) -> anyhow::Result<()> {
    let id = seed_stream(executor, 4).await?;

    let first = evento::read::<BankAccount>(&id)
        .limit(2)
        .page(executor)
        .await?;
    assert_eq!(first.edges.len(), 2, "limit is the page size for page()");
    assert!(first.page_info.has_next_page, "two of five events remain");

    let cursor = first
        .page_info
        .end_cursor
        .clone()
        .expect("a non-empty page must carry an end cursor");

    let second = evento::read::<BankAccount>(&id)
        .limit(2)
        .after(cursor.clone())
        .page(executor)
        .await?;
    assert_eq!(
        second
            .edges
            .iter()
            .map(|e| e.node.version)
            .collect::<Vec<_>>(),
        vec![3, 4],
        "after(end_cursor) must resume with no gap and no repeat"
    );

    // The same cursor also seeds a drain of the remainder.
    let rest = evento::read::<BankAccount>(&id)
        .after(cursor)
        .execute(executor)
        .await?;
    assert_eq!(
        rest.iter().map(|e| e.version).collect::<Vec<_>>(),
        vec![3, 4, 5],
        "execute() must honour a starting cursor"
    );

    Ok(())
}

/// `decode()` must yield the generated events enum, in stream order.
///
/// Scenario: the reader decodes into `{Enum}Event`.
pub async fn read_decode<E: Executor + Clone>(executor: &E) -> anyhow::Result<()> {
    use bank::aggregator::BankAccountEvent;

    let id = seed_stream(executor, 2).await?;

    let events = evento::read::<BankAccount>(&id).decode(executor).await?;
    assert_eq!(events.len(), 3);

    assert!(
        matches!(events[0], BankAccountEvent::AccountOpened(_)),
        "first event must decode to the opening variant"
    );

    let amounts = events
        .iter()
        .filter_map(|e| match e {
            BankAccountEvent::MoneyDeposited(d) => Some(d.amount),
            _ => None,
        })
        .collect::<Vec<_>>();
    assert_eq!(amounts, vec![1, 2], "payloads must decode in stream order");

    Ok(())
}

/// The reader's routing-key default is the inverse of a subscription's: with no
/// filter it reads **every** routing key, and `routing_key(..)` narrows it.
///
/// Scenario: routing keys filter the reader only when asked.
pub async fn read_routing_key<E: Executor + Clone>(executor: &E) -> anyhow::Result<()> {
    let open = |owner: &str| bank::aggregator::AccountOpened {
        owner_id: owner.to_owned(),
        owner_name: owner.to_owned(),
        account_type: AccountType::Checking,
        currency: "EUR".to_owned(),
        initial_balance: 0,
    };

    let eu = evento::create()
        .routing_key("read-eu")
        .event(&open("eu"))
        .commit(executor)
        .await?;
    let us = evento::create()
        .routing_key("read-us")
        .event(&open("us"))
        .commit(executor)
        .await?;

    // Unset: every routing key is visible.
    assert_eq!(
        evento::read::<BankAccount>(&eu)
            .execute(executor)
            .await?
            .len(),
        1
    );
    assert_eq!(
        evento::read::<BankAccount>(&us)
            .execute(executor)
            .await?
            .len(),
        1
    );

    // Narrowed: the stream is invisible under the wrong key.
    assert_eq!(
        evento::read::<BankAccount>(&eu)
            .routing_key("read-eu")
            .execute(executor)
            .await?
            .len(),
        1,
        "the matching routing key must return the stream"
    );
    assert!(
        evento::read::<BankAccount>(&eu)
            .routing_key("read-us")
            .execute(executor)
            .await?
            .is_empty(),
        "a non-matching routing key must exclude the stream"
    );
    assert!(
        evento::read::<BankAccount>(&eu)
            .no_routing_key()
            .execute(executor)
            .await?
            .is_empty(),
        "no_routing_key() must match only events committed without a key"
    );

    Ok(())
}

/// Scenario: data registered with `.data(..)` is extractable in a handler under
/// the type it was registered with.
///
/// Guards the documented idiom (see `SubscriptionBuilder::data`): a bare value
/// comes back as `T`, a value registered as `Data<T>` comes back as `Data<T>`,
/// and a type that was never registered is a `try_extract` error rather than a
/// panic in the worker task.
pub async fn subscription_data<E: Executor + Clone>(executor: &E) -> anyhow::Result<()> {
    let cmd = bank::Command(executor.clone());

    let account_id = cmd
        .open_account(OpenAccount {
            owner_id: "owner_ctx_data".to_owned(),
            owner_name: "Context Data".to_owned(),
            account_type: AccountType::Checking,
            currency: "USD".to_owned(),
            initial_balance: 100,
        })
        .await?;

    context_data::subscription()
        .data(context_data::Smtp {
            host: "smtp.example.com".to_owned(),
        })
        .data(evento::context::Data::new(context_data::Templates {
            welcome: "welcome!".to_owned(),
        }))
        .no_retry()
        .run_once(executor)
        .await?;

    let rows = context_data::ROWS.read().unwrap();
    let row = rows
        .get(&account_id)
        .expect("the handler should have run for this account");
    assert_eq!(row, "smtp.example.com/welcome!");

    Ok(())
}

mod context_data {
    use std::{collections::HashMap, sync::RwLock};

    use bank::aggregator::AccountOpened;
    use evento::{
        context::Data,
        metadata::Event,
        subscription::{Context, SubscriptionBuilder},
        Executor,
    };
    use once_cell::sync::Lazy;

    pub static ROWS: Lazy<RwLock<HashMap<String, String>>> = Lazy::new(Default::default);

    /// Cheap to clone, so it is registered as itself.
    #[derive(Clone)]
    pub struct Smtp {
        pub host: String,
    }

    /// Not `Clone`, so it is registered wrapped in `Data`.
    pub struct Templates {
        pub welcome: String,
    }

    pub fn subscription<E: Executor>() -> SubscriptionBuilder<E> {
        SubscriptionBuilder::new("context-data").handler(handle_account_opened())
    }

    #[evento::subscription]
    async fn handle_account_opened<E: Executor>(
        context: &Context<'_, E>,
        event: Event<AccountOpened>,
    ) -> anyhow::Result<()> {
        // A bare value is extracted under its own type.
        let smtp: Smtp = context.extract();

        // A value registered as `Data<T>` is extracted as `Data<T>`.
        let templates: Data<Templates> = context.try_extract()?;

        // A type that was never registered is an error, not a panic.
        assert!(
            context.try_extract::<u64>().is_err(),
            "an unregistered type must not extract"
        );

        ROWS.write().unwrap().insert(
            event.aggregate_id.to_owned(),
            format!("{}/{}", smtp.host, templates.welcome),
        );

        Ok(())
    }
}

/// Scenario: a subscription that dies takes the reason with it.
///
/// Guards issue #246: with `continue_on_error` unset a failing handler stops
/// the worker for good, and the handle is the only way to notice. The worker
/// also logs, but `tracing` is a no-op until the application installs a
/// subscriber — so `stopped()` is what a supervisor can actually rely on.
pub async fn subscription_stop_reason<E: Executor + Clone>(executor: &E) -> anyhow::Result<()> {
    use std::time::Duration;

    use evento::subscription::StopReason;

    let cmd = bank::Command(executor.clone());

    cmd.open_account(OpenAccount {
        owner_id: "owner_stop_reason".to_owned(),
        owner_name: "Stop Reason".to_owned(),
        account_type: AccountType::Checking,
        currency: "USD".to_owned(),
        initial_balance: 100,
    })
    .await?;

    // A handler that always fails, with no retries: the worker must stop and
    // report why.
    let failing = stop_reason::subscription(format!("stop-reason-failing-{}", Ulid::generate()))
        .no_retry()
        .start(executor)
        .await?;

    // Bounded so a regression fails instead of hanging the suite.
    let reason = tokio::time::timeout(Duration::from_secs(10), failing.stopped()).await?;

    assert!(
        matches!(reason, StopReason::Failed(_)),
        "expected the handler error to stop the worker, got {reason:?}"
    );
    assert!(reason.is_failure(), "{reason}");
    assert!(
        reason.to_string().contains(stop_reason::FAILURE),
        "the handler's message should survive: {reason}"
    );
    assert!(reason.error().is_some(), "{reason}");

    // The same reason is readable without blocking, and the handle now reports
    // itself as finished.
    assert!(failing.is_finished());
    assert!(matches!(failing.stop_reason(), Some(StopReason::Failed(_))));

    // A healthy subscription is not finished, and a requested stop is reported
    // as a shutdown rather than a failure.
    let healthy = stop_reason::healthy(format!("stop-reason-healthy-{}", Ulid::generate()))
        .start(executor)
        .await?;

    assert!(!healthy.is_finished());
    assert!(healthy.stop_reason().is_none());

    healthy.stop();
    let reason = tokio::time::timeout(Duration::from_secs(10), healthy.stopped()).await?;

    assert!(
        matches!(reason, StopReason::Shutdown),
        "expected a graceful shutdown, got {reason:?}"
    );
    assert!(!reason.is_failure(), "{reason}");

    healthy.shutdown().await?;

    Ok(())
}

mod stop_reason {
    use bank::aggregator::AccountOpened;
    use evento::{
        metadata::Event,
        subscription::{Context, SubscriptionBuilder},
        Executor,
    };

    /// The handler's error message, asserted on by the scenario.
    pub const FAILURE: &str = "boom, the handler failed";

    pub fn subscription<E: Executor>(key: impl Into<String>) -> SubscriptionBuilder<E> {
        SubscriptionBuilder::new(key).handler(always_fails())
    }

    pub fn healthy<E: Executor>(key: impl Into<String>) -> SubscriptionBuilder<E> {
        SubscriptionBuilder::new(key).handler(never_fails())
    }

    #[evento::subscription]
    async fn always_fails<E: Executor>(
        _context: &Context<'_, E>,
        _event: Event<AccountOpened>,
    ) -> anyhow::Result<()> {
        anyhow::bail!(FAILURE)
    }

    #[evento::subscription]
    async fn never_fails<E: Executor>(
        _context: &Context<'_, E>,
        _event: Event<AccountOpened>,
    ) -> anyhow::Result<()> {
        Ok(())
    }
}

/// Scenario: a shutdown that lands while a handler is running waits for the
/// handler and acknowledges its event.
///
/// The worker selects the shutdown signal against the in-flight pass, and
/// that pass owns the cursor of every event it has already handled — flushed
/// when it sees the signal (before the next event) or ends. Dropping the pass
/// on shutdown discards that cursor, and the next start replays events whose
/// side effects already happened. Deterministic: the handler parks on a gate
/// the scenario holds until the shutdown has been requested and the worker
/// has had time to act on it.
pub async fn subscription_shutdown_acknowledges_in_flight<E: Executor + Clone>(
    executor: &E,
) -> anyhow::Result<()> {
    use std::time::Duration;

    use evento::subscription::StopReason;

    let key = format!("shutdown-ack-{}", Ulid::generate());
    let gate = in_flight::Gate::default();
    let running = in_flight::subscription(&key, &gate).start(executor).await?;
    assert!(
        executor.get_subscriber_cursor(key.clone()).await?.is_none(),
        "nothing acknowledged yet"
    );

    bank::Command(executor.clone())
        .open_account(OpenAccount {
            owner_id: "owner_shutdown_ack".to_owned(),
            owner_name: "Shutdown Ack".to_owned(),
            account_type: AccountType::Checking,
            currency: "USD".to_owned(),
            initial_balance: 100,
        })
        .await?;

    // The handler is inside: the pass holds an event it has not acknowledged.
    tokio::time::timeout(Duration::from_secs(10), gate.entered()).await?;
    running.stop();
    // Long enough for the worker to act on the signal before the handler is
    // let out. A worker that drops the pass on shutdown has done so by now;
    // one that waits for it is unaffected by the delay.
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert!(
        !running.is_finished(),
        "the worker must wait for the in-flight handler"
    );
    gate.release();

    let reason = tokio::time::timeout(Duration::from_secs(10), running.stopped()).await?;
    assert!(
        matches!(reason, StopReason::Shutdown),
        "expected a graceful shutdown, got {reason:?}"
    );
    running.shutdown().await?;

    assert!(
        executor.get_subscriber_cursor(key).await?.is_some(),
        "the event handled during shutdown must be acknowledged, or a restart replays it"
    );

    Ok(())
}

mod in_flight {
    use std::sync::Arc;

    use bank::aggregator::AccountOpened;
    use evento::{
        metadata::Event,
        subscription::{Context, SubscriptionBuilder},
        Executor,
    };
    use tokio::sync::watch;

    /// Shared by the scenario and the handler: the handler reports it is in,
    /// then waits to be let out.
    #[derive(Clone)]
    pub struct Gate {
        entered: Arc<watch::Sender<bool>>,
        release: Arc<watch::Sender<bool>>,
    }

    impl Default for Gate {
        fn default() -> Self {
            Self {
                entered: Arc::new(watch::channel(false).0),
                release: Arc::new(watch::channel(false).0),
            }
        }
    }

    impl Gate {
        /// Resolves once the handler is running.
        pub async fn entered(&self) {
            let mut rx = self.entered.subscribe();
            let _ = rx.wait_for(|entered| *entered).await;
        }

        /// Lets the handler return.
        pub fn release(&self) {
            self.release.send_replace(true);
        }
    }

    pub fn subscription<E: Executor>(key: &str, gate: &Gate) -> SubscriptionBuilder<E> {
        SubscriptionBuilder::new(key)
            .data(gate.clone())
            .handler(parked())
    }

    #[evento::subscription]
    async fn parked<E: Executor>(
        context: &Context<'_, E>,
        _event: Event<AccountOpened>,
    ) -> anyhow::Result<()> {
        let gate = context.extract::<Gate>();
        gate.entered.send_replace(true);
        let mut rx = gate.release.subscribe();
        rx.wait_for(|released| *released).await?;
        Ok(())
    }
}

/// Scenario: `start_from_latest` skips history on a brand-new key only.
///
/// Guards issue #248. Three things must hold, each asserted without a race:
///
/// - **A.** nothing to seed from → the cursor stays unset, so it is never
///   pinned to some other stream's head (which would skip this one);
/// - **B.** a fresh key with history behind it is seeded before the worker is
///   spawned, so that history is never delivered but live writes are;
/// - **C.** a key that already has a cursor resumes from it — this option must
///   not jump a restarting subscription forward.
pub async fn subscription_start_from_latest<E: Executor + Clone>(
    executor: &E,
) -> anyhow::Result<()> {
    use std::time::Duration;

    // Unique keys per run: the SQL backends reuse one database per test name
    // across `cargo test` invocations, so a fixed key would already carry a
    // cursor from the previous run and phase B would test nothing.
    let key_empty = format!("start-from-latest-empty-{}", Ulid::generate());
    let key = format!("start-from-latest-{}", Ulid::generate());

    let cmd = bank::Command(executor.clone());

    // ---- A. nothing to seed from -------------------------------------------
    // Scoped to an aggregate id that does not exist yet, so this holds whatever
    // a previous run left in the store.
    let scoped_id = Ulid::generate().to_string();
    let seen_empty = live_bridge::Seen::new();
    let sub_empty = live_bridge::subscription(&key_empty)
        .aggregate::<BankAccount>(&scoped_id)
        .data(seen_empty.clone())
        .start_from_latest()
        .no_retry()
        .start(executor)
        .await?;

    assert!(
        executor
            .get_subscriber_cursor(key_empty.clone())
            .await?
            .is_none(),
        "with no matching event there is no head to seed from, and cursor zero \
         already skips nothing"
    );

    evento::append(&scoped_id)
        .event(&bank::aggregator::AccountOpened {
            owner_id: "owner_sfl_scoped".to_owned(),
            owner_name: "Scoped".to_owned(),
            account_type: AccountType::Checking,
            currency: "USD".to_owned(),
            initial_balance: 10,
        })
        .commit(executor)
        .await?;

    seen_empty
        .wait_for(&scoped_id, Duration::from_secs(15))
        .await?;
    sub_empty.shutdown().await?;

    // ---- B. history behind a fresh key is skipped ---------------------------
    let old_id = cmd
        .open_account(OpenAccount {
            owner_id: "owner_sfl_old".to_owned(),
            owner_name: "Old".to_owned(),
            account_type: AccountType::Checking,
            currency: "USD".to_owned(),
            initial_balance: 100,
        })
        .await?;

    // The head probe is bounded by the watermark, so the history has to be
    // below it before the subscription starts — otherwise the probe cannot see
    // it and the history is delivered, which is what this phase asserts
    // against.
    wait_for_stable_watermark(executor).await?;

    let seen = live_bridge::Seen::new();
    let sub = live_bridge::subscription(&key)
        .data(seen.clone())
        .start_from_latest()
        .no_retry()
        .start(executor)
        .await?;

    // `start()` seeds before it spawns the worker, so this needs no polling.
    assert!(
        executor.get_subscriber_cursor(key.clone()).await?.is_some(),
        "a fresh key must be seeded at the head before the worker can read"
    );

    let live_id = cmd
        .open_account(OpenAccount {
            owner_id: "owner_sfl_live".to_owned(),
            owner_name: "Live".to_owned(),
            account_type: AccountType::Savings,
            currency: "EUR".to_owned(),
            initial_balance: 200,
        })
        .await?;

    // Generous: on a watermarked backend the live event is gated for up to the
    // stability margin before it becomes readable.
    seen.wait_for(&live_id, Duration::from_secs(15)).await?;
    sub.shutdown().await?;

    assert_eq!(
        seen.snapshot(),
        vec![live_id.clone()],
        "only the post-start event may be delivered; history must not be replayed"
    );

    // ---- C. an existing cursor wins over start_from_latest ------------------
    let after_id = cmd
        .open_account(OpenAccount {
            owner_id: "owner_sfl_after".to_owned(),
            owner_name: "After".to_owned(),
            account_type: AccountType::Checking,
            currency: "USD".to_owned(),
            initial_balance: 300,
        })
        .await?;

    // Pushed below the watermark first: an implementation that re-seeds despite
    // the stored cursor would then treat this event as history and skip it,
    // failing the wait below instead of passing by luck.
    wait_for_stable_watermark(executor).await?;

    let resumed_seen = live_bridge::Seen::new();
    let resumed = live_bridge::subscription(&key)
        .data(resumed_seen.clone())
        .start_from_latest()
        .no_retry()
        .start(executor)
        .await?;

    resumed_seen
        .wait_for(&after_id, Duration::from_secs(15))
        .await?;
    resumed.shutdown().await?;

    assert!(
        !resumed_seen.snapshot().contains(&old_id),
        "a resume must not reach back past the seeded position either"
    );

    Ok(())
}

/// Scenario: an ephemeral subscription writes nothing to the store, and
/// therefore resumes nothing.
///
/// Two halves, and the second is the one that matters: `ephemeral` on its own
/// is *not* "skip history" — it is "keep the cursor here". A reader who assumes
/// otherwise would wire an SSE bridge that replays the whole store into every
/// new connection.
pub async fn subscription_ephemeral<E: Executor + Clone>(executor: &E) -> anyhow::Result<()> {
    use std::time::Duration;

    let key = format!("ephemeral-{}", Ulid::generate());
    let cmd = bank::Command(executor.clone());

    let id = cmd
        .open_account(OpenAccount {
            owner_id: "owner_ephemeral".to_owned(),
            owner_name: "Ephemeral".to_owned(),
            account_type: AccountType::Checking,
            currency: "USD".to_owned(),
            initial_balance: 100,
        })
        .await?;

    wait_for_stable_watermark(executor).await?;

    let seen = live_bridge::Seen::new();
    let sub = live_bridge::subscription(&key)
        .data(seen.clone())
        .ephemeral()
        .no_retry()
        .start(executor)
        .await?;

    // Without `start_from_latest`, an ephemeral subscription starts at cursor
    // zero like any other subscription with no cursor.
    seen.wait_for(&id, Duration::from_secs(15)).await?;

    // Checked while the worker is still running, and race-free: the wait above
    // proves the event was handled *and* acknowledged, so an ack that was going
    // to reach the store would already be there.
    assert!(
        executor.get_subscriber_cursor(key.clone()).await?.is_none(),
        "an ephemeral subscription must not persist a cursor"
    );
    assert!(
        !executor.is_subscriber_running(key.clone(), sub.id).await?,
        "an ephemeral subscription must not register a subscriber row"
    );

    sub.shutdown().await?;

    // Nothing survived, so a second one replays from the beginning.
    let seen_again = live_bridge::Seen::new();
    let again = live_bridge::subscription(&key)
        .data(seen_again.clone())
        .ephemeral()
        .no_retry()
        .start(executor)
        .await?;

    seen_again.wait_for(&id, Duration::from_secs(15)).await?;
    again.shutdown().await?;

    Ok(())
}

/// Scenario: `ephemeral` + `start_from_latest` is the live-bridge shape — the
/// head is skipped to without a cursor ever reaching the store.
///
/// The `get_subscriber_cursor` assertion is what separates this from
/// `subscription_start_from_latest`, where the same line asserts `is_some()`.
pub async fn subscription_ephemeral_start_from_latest<E: Executor + Clone>(
    executor: &E,
) -> anyhow::Result<()> {
    use std::time::Duration;

    let key = format!("ephemeral-latest-{}", Ulid::generate());
    let cmd = bank::Command(executor.clone());

    let history_id = cmd
        .open_account(OpenAccount {
            owner_id: "owner_eph_history".to_owned(),
            owner_name: "History".to_owned(),
            account_type: AccountType::Checking,
            currency: "USD".to_owned(),
            initial_balance: 100,
        })
        .await?;

    // The head probe is bounded by the watermark, so the history must be below
    // it before the subscription starts — otherwise the probe cannot see it and
    // the history is delivered, which is exactly what this asserts against.
    wait_for_stable_watermark(executor).await?;

    let seen = live_bridge::Seen::new();
    let sub = live_bridge::subscription(&key)
        .data(seen.clone())
        .ephemeral()
        .start_from_latest()
        .no_retry()
        .start(executor)
        .await?;

    // `start()` seeds before it spawns the worker, so this needs no polling.
    assert!(
        executor.get_subscriber_cursor(key.clone()).await?.is_none(),
        "seeding at the head must not write a cursor when ephemeral"
    );

    let live_id = cmd
        .open_account(OpenAccount {
            owner_id: "owner_eph_live".to_owned(),
            owner_name: "Live".to_owned(),
            account_type: AccountType::Savings,
            currency: "EUR".to_owned(),
            initial_balance: 200,
        })
        .await?;

    seen.wait_for(&live_id, Duration::from_secs(15)).await?;
    sub.shutdown().await?;

    // Deterministic: edges arrive in ascending cursor order, so had history
    // been replayed it would already be recorded when the live event landed.
    assert_eq!(
        seen.snapshot(),
        vec![live_id],
        "history must not be delivered"
    );
    assert!(
        executor.get_subscriber_cursor(key).await?.is_none(),
        "nothing may reach the store, not even after acknowledging events"
    );
    assert!(
        !seen.snapshot().contains(&history_id),
        "the pre-start account must never be delivered"
    );

    Ok(())
}

/// Scenario: two ephemeral subscriptions sharing one key both receive every
/// event.
///
/// This is the per-connection SSE guarantee, and the assertion that would fail
/// for a persisted subscription: the key is normally a cursor identity, so one
/// of the two would be fenced out and stop with `LostOwnership`.
pub async fn subscription_ephemeral_concurrent_same_key<E: Executor + Clone>(
    executor: &E,
) -> anyhow::Result<()> {
    use std::time::Duration;

    // Deliberately one literal key for both.
    let key = format!("ephemeral-shared-{}", Ulid::generate());
    let cmd = bank::Command(executor.clone());

    let seen_a = live_bridge::Seen::new();
    let sub_a = live_bridge::subscription(&key)
        .data(seen_a.clone())
        .ephemeral()
        .start_from_latest()
        .no_retry()
        .start(executor)
        .await?;

    let seen_b = live_bridge::Seen::new();
    let sub_b = live_bridge::subscription(&key)
        .data(seen_b.clone())
        .ephemeral()
        .start_from_latest()
        .no_retry()
        .start(executor)
        .await?;

    // Committed after both `start()` calls returned, so both are already seeded
    // and neither can miss it.
    let id = cmd
        .open_account(OpenAccount {
            owner_id: "owner_eph_shared".to_owned(),
            owner_name: "Shared".to_owned(),
            account_type: AccountType::Checking,
            currency: "USD".to_owned(),
            initial_balance: 100,
        })
        .await?;

    seen_a.wait_for(&id, Duration::from_secs(15)).await?;
    seen_b.wait_for(&id, Duration::from_secs(15)).await?;

    assert!(
        sub_a.stop_reason().is_none(),
        "an ephemeral subscription takes no fence, so it cannot be taken over: {:?}",
        sub_a.stop_reason()
    );
    assert!(
        sub_b.stop_reason().is_none(),
        "the second worker must not have been fenced out either: {:?}",
        sub_b.stop_reason()
    );
    assert!(
        executor.get_subscriber_cursor(key).await?.is_none(),
        "neither worker may have written a cursor"
    );

    sub_a.shutdown().await?;
    sub_b.shutdown().await?;

    Ok(())
}

/// Scenario: `context.stop()` stops the worker, and the stopping event is still
/// acknowledged.
///
/// Run on a *persisted* subscription so the stop path is proved independently of
/// `ephemeral`, and so the ack can be observed at all: the second subscription
/// resumes from the stored cursor and must receive only what the first did not.
pub async fn subscription_context_stop<E: Executor + Clone>(executor: &E) -> anyhow::Result<()> {
    use std::time::Duration;

    use evento::subscription::StopReason;

    let key = format!("context-stop-{}", Ulid::generate());
    let cmd = bank::Command(executor.clone());

    let mut ids = Vec::new();
    for n in 0..3 {
        ids.push(
            cmd.open_account(OpenAccount {
                owner_id: format!("owner_ctx_stop_{n}"),
                owner_name: format!("Stop {n}"),
                account_type: AccountType::Checking,
                currency: "USD".to_owned(),
                initial_balance: 100,
            })
            .await?,
        );
    }

    // All three below the watermark, so they arrive in one chunk and the stop
    // happens mid-chunk rather than by luck of timing.
    wait_for_stable_watermark(executor).await?;

    let seen = live_bridge::Seen::new();
    let sub = live_bridge::stopping_subscription(&key)
        .data(seen.clone())
        .data(live_bridge::StopAfter(2))
        .no_retry()
        .start(executor)
        .await?;

    // A watch-channel await, so this is deterministic without sleeping.
    let reason = tokio::time::timeout(Duration::from_secs(15), sub.stopped()).await?;
    assert!(
        matches!(reason, StopReason::StoppedByHandler),
        "a handler that calls stop() must stop the worker for that reason, got {reason:?}"
    );
    assert!(
        !reason.is_failure(),
        "a bridge whose consumer went away ended normally: {reason}"
    );

    // Exactly two of the three were delivered. Which two is a property of the
    // store's cursor order, not of creation order: two accounts opened within
    // the same millisecond carry the same timestamp, and the id tie-break is a
    // random ULID suffix — so the assertion is on the count and membership,
    // and the rest of the scenario is phrased in terms of what was delivered.
    let delivered = seen.snapshot();
    assert_eq!(
        delivered.len(),
        2,
        "no event may be delivered after the handler asked to stop: {delivered:?}"
    );
    assert!(
        delivered.iter().all(|id| ids.contains(id)),
        "only this scenario's accounts may be delivered: {delivered:?}"
    );
    let stopped_on = delivered[1].clone();
    let remaining: Vec<String> = ids
        .iter()
        .filter(|id| !delivered.contains(id))
        .cloned()
        .collect();
    assert_eq!(remaining.len(), 1, "one account is left for the resume");

    // The stopping event *was* processed, so it must have been acknowledged:
    // a resume picks up at the remaining account, not the one stopped on.
    // Asserted through delivery rather than by comparing opaque cursor values,
    // so it holds on every backend.
    let resumed_seen = live_bridge::Seen::new();
    let resumed = live_bridge::subscription(&key)
        .data(resumed_seen.clone())
        .no_retry()
        .start(executor)
        .await?;

    resumed_seen
        .wait_for(&remaining[0], Duration::from_secs(15))
        .await?;
    resumed.shutdown().await?;

    assert!(
        !resumed_seen.snapshot().contains(&stopped_on),
        "the event the handler stopped on must have been acknowledged before stopping"
    );

    Ok(())
}

/// Scenario: `live()` is exactly `ephemeral()` + `start_from_latest()` +
/// `start()`, and the whole SSE shape works through it.
///
/// One scenario for all three properties, because a shortcut's failure mode is
/// quietly dropping one of them: history behind it is not delivered
/// (`start_from_latest`), no cursor reaches the store (`ephemeral`), and the
/// handler ends its own worker (`Context::stop`).
pub async fn subscription_live<E: Executor + Clone>(executor: &E) -> anyhow::Result<()> {
    use std::time::Duration;

    use evento::subscription::StopReason;

    let key = format!("live-{}", Ulid::generate());
    let cmd = bank::Command(executor.clone());

    let history_id = cmd
        .open_account(OpenAccount {
            owner_id: "owner_live_history".to_owned(),
            owner_name: "History".to_owned(),
            account_type: AccountType::Checking,
            currency: "USD".to_owned(),
            initial_balance: 100,
        })
        .await?;

    // Below the watermark, so the head probe can see it: otherwise a `live()`
    // that forgot `start_from_latest` would pass here by accident.
    wait_for_stable_watermark(executor).await?;

    let seen = live_bridge::Seen::new();
    let sub = live_bridge::stopping_subscription(&key)
        .data(seen.clone())
        .data(live_bridge::StopAfter(1))
        .no_retry()
        .live(executor)
        .await?;

    // `live()` seeds before it spawns the worker, so this needs no polling.
    assert!(
        executor.get_subscriber_cursor(key.clone()).await?.is_none(),
        "live() must imply ephemeral: seeding at the head may not write a cursor"
    );

    let live_id = cmd
        .open_account(OpenAccount {
            owner_id: "owner_live_now".to_owned(),
            owner_name: "Now".to_owned(),
            account_type: AccountType::Savings,
            currency: "EUR".to_owned(),
            initial_balance: 200,
        })
        .await?;

    let reason = tokio::time::timeout(Duration::from_secs(15), sub.stopped()).await?;
    assert!(
        matches!(reason, StopReason::StoppedByHandler),
        "got {reason:?}"
    );
    assert!(!reason.is_failure(), "{reason}");

    // The handler stops after one event, so had history been replayed this
    // would be the *old* account and the assertion would name it.
    assert_eq!(
        seen.snapshot(),
        vec![live_id],
        "live() must imply start_from_latest: history must not be delivered"
    );
    assert!(
        !seen.snapshot().contains(&history_id),
        "the pre-start account must never be delivered"
    );
    assert!(
        executor.get_subscriber_cursor(key).await?.is_none(),
        "a stopped live bridge leaves nothing behind"
    );

    Ok(())
}

/// Scenario: `run_once` under `ephemeral` carries its cursor across calls.
///
/// The `&mut self` path, and the only way an ephemeral `run_once` is usable
/// more than once: without the in-memory cursor the second call would replay
/// everything the first one just processed.
pub async fn subscription_ephemeral_run_once<E: Executor + Clone>(
    executor: &E,
) -> anyhow::Result<()> {
    let key = format!("ephemeral-run-once-{}", Ulid::generate());
    let cmd = bank::Command(executor.clone());

    let first = cmd
        .open_account(OpenAccount {
            owner_id: "owner_eph_once_1".to_owned(),
            owner_name: "Once One".to_owned(),
            account_type: AccountType::Checking,
            currency: "USD".to_owned(),
            initial_balance: 100,
        })
        .await?;

    wait_for_stable_watermark(executor).await?;

    let seen = live_bridge::Seen::new();
    let mut builder = live_bridge::subscription(&key)
        .data(seen.clone())
        .ephemeral()
        .no_retry();

    builder.run_once(executor).await?;
    assert_eq!(seen.snapshot(), vec![first.clone()]);

    // The cursor lives in the builder, so a second pass has nothing to do.
    builder.run_once(executor).await?;
    assert_eq!(
        seen.snapshot(),
        vec![first.clone()],
        "the in-memory cursor must carry across run_once calls"
    );

    let second = cmd
        .open_account(OpenAccount {
            owner_id: "owner_eph_once_2".to_owned(),
            owner_name: "Once Two".to_owned(),
            account_type: AccountType::Savings,
            currency: "EUR".to_owned(),
            initial_balance: 200,
        })
        .await?;

    wait_for_stable_watermark(executor).await?;

    builder.run_once(executor).await?;
    assert_eq!(seen.snapshot(), vec![first, second]);

    assert!(
        executor.get_subscriber_cursor(key).await?.is_none(),
        "run_once must not register a subscriber either"
    );

    Ok(())
}

mod live_bridge {
    use std::{
        sync::{Arc, Mutex},
        time::{Duration, Instant},
    };

    use bank::aggregator::AccountOpened;
    use evento::{
        metadata::Event,
        subscription::{Context, SubscriptionBuilder},
        Executor,
    };

    /// Per-subscription recorder, registered with `.data(..)` and read back with
    /// `context.extract()` so parallel scenarios never share state the way a
    /// `static` would.
    #[derive(Clone)]
    pub struct Seen(Arc<Mutex<Vec<String>>>);

    impl Seen {
        pub fn new() -> Self {
            Self(Arc::new(Mutex::new(Vec::new())))
        }

        pub fn snapshot(&self) -> Vec<String> {
            self.0.lock().unwrap().clone()
        }

        /// Waits for `id` to be delivered, rather than sleeping a fixed amount:
        /// the watermark makes delivery latency backend-dependent.
        pub async fn wait_for(&self, id: &str, within: Duration) -> anyhow::Result<()> {
            let deadline = Instant::now() + within;
            loop {
                if self.0.lock().unwrap().iter().any(|seen| seen == id) {
                    return Ok(());
                }
                if Instant::now() >= deadline {
                    anyhow::bail!("{id} was not delivered within {within:?}");
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        }
    }

    pub fn subscription<E: Executor>(key: impl Into<String>) -> SubscriptionBuilder<E> {
        SubscriptionBuilder::new(key).handler(record_opened())
    }

    #[evento::subscription]
    async fn record_opened<E: Executor>(
        context: &Context<'_, E>,
        event: Event<AccountOpened>,
    ) -> anyhow::Result<()> {
        let seen: Seen = context.extract();
        seen.0.lock().unwrap().push(event.aggregate_id.to_owned());

        Ok(())
    }

    /// How many events a handler accepts before calling `context.stop()`.
    /// Registered with `.data(..)` alongside a [`Seen`].
    #[derive(Clone)]
    pub struct StopAfter(pub usize);

    pub fn stopping_subscription<E: Executor>(key: impl Into<String>) -> SubscriptionBuilder<E> {
        SubscriptionBuilder::new(key).handler(record_then_stop())
    }

    /// Records like `record_opened`, then asks its own subscription to stop
    /// once it has seen `StopAfter` events — the SSE shape, where the handler
    /// is the first thing to learn its consumer is gone.
    #[evento::subscription]
    async fn record_then_stop<E: Executor>(
        context: &Context<'_, E>,
        event: Event<AccountOpened>,
    ) -> anyhow::Result<()> {
        let seen: Seen = context.extract();
        let StopAfter(limit) = context.extract();

        let count = {
            let mut guard = seen.0.lock().unwrap();
            guard.push(event.aggregate_id.to_owned());
            guard.len()
        };

        if count >= limit {
            context.stop();
        }

        Ok(())
    }
}

/// Scenario: a replication batch larger than one statement can bind (a
/// joining replica's snapshot) lands whole, and stays all-or-nothing when one
/// of its events conflicts.
pub async fn replicate_large_batch<E: Executor>(executor: &E) -> anyhow::Result<()> {
    const LEN: u16 = 5000;
    let aggregate_id = Ulid::generate().to_string();
    let batch = |from: u16, to: u16| -> Vec<Event> {
        (from..=to)
            .map(|version| Event {
                id: Ulid::generate(),
                aggregate_type: "test/Replicated".to_owned(),
                aggregate_id: aggregate_id.clone(),
                version,
                name: "Recorded".to_owned(),
                timestamp: 1_700_000_000 + u64::from(version),
                ..Default::default()
            })
            .collect()
    };
    let count = || async {
        let filter = EventFilter::by_id_raw("test/Replicated", aggregate_id.clone());
        let mut total = 0;
        let mut after = None;
        loop {
            let page = executor
                .read(
                    Some(vec![filter.clone()].into()),
                    None,
                    TenantFilter::All,
                    Args::forward(1000, after),
                    None,
                )
                .await?;
            total += page.edges.len();
            if !page.page_info.has_next_page {
                return anyhow::Ok(total);
            }
            after = page.page_info.end_cursor;
        }
    };

    executor.replicate(batch(1, LEN)).await?;
    assert_eq!(count().await?, usize::from(LEN));

    // The last event of this batch takes an existing version: nothing of it
    // is kept.
    let mut overlapping = batch(LEN + 1, LEN + 3500);
    overlapping.push(batch(LEN, LEN).remove(0));
    assert!(executor.replicate(overlapping).await.is_err());
    assert_eq!(count().await?, usize::from(LEN));

    Ok(())
}

// ---------------------------------------------------------------------------
// Tenants
// ---------------------------------------------------------------------------

/// Opens account `id` in `tenant`.
async fn open_in<E: Executor>(
    executor: &E,
    tenant: &str,
    id: &str,
    initial_balance: i64,
) -> Result<String, evento::WriteError> {
    evento::append(id)
        .tenant(tenant)
        .event(&bank::aggregator::AccountOpened {
            owner_id: "owner".to_owned(),
            owner_name: "Owner".to_owned(),
            account_type: AccountType::Checking,
            currency: "USD".to_owned(),
            initial_balance,
        })
        .commit(executor)
        .await
}

/// Deposits `amount` on account `id` of `tenant`, at `version`.
async fn deposit_in<E: Executor>(
    executor: &E,
    tenant: &str,
    id: &str,
    version: u16,
    amount: i64,
) -> Result<String, evento::WriteError> {
    evento::append(id)
        .tenant(tenant)
        .original_version(version)
        .event(&MoneyDeposited {
            amount,
            transaction_id: Ulid::generate().to_string(),
            description: "deposit".to_owned(),
        })
        .commit(executor)
        .await
}

/// A raw `AccountOpened` of account `id`, naming `tenant`.
fn raw_opened(id: &str, tenant: &str) -> Event {
    use evento::{Aggregate, AggregateEvent};
    use std::time::{SystemTime, UNIX_EPOCH};

    let now = SystemTime::now().duration_since(UNIX_EPOCH).unwrap();
    let opened = bank::aggregator::AccountOpened {
        owner_id: "owner".to_owned(),
        owner_name: "Owner".to_owned(),
        account_type: AccountType::Checking,
        currency: "USD".to_owned(),
        initial_balance: 1,
    };
    Event {
        id: Ulid::generate(),
        aggregate_id: id.to_owned(),
        aggregate_type: bank::aggregator::AccountOpened::aggregate_type().to_owned(),
        version: 1,
        name: bank::aggregator::AccountOpened::event_name().to_owned(),
        routing_key: None,
        tenant: tenant.to_owned(),
        data: bitcode::encode(&opened),
        metadata: Default::default(),
        timestamp: now.as_secs(),
        timestamp_subsec: now.subsec_millis(),
    }
}

/// Scenario: a stream is identified by `(tenant, type, id)`. The same
/// aggregate id opens an independent stream in each tenant — its own versions,
/// loads and reads — and the default tenant holds none of them.
pub async fn tenant_streams_are_isolated<E: Executor + Clone>(executor: &E) -> anyhow::Result<()> {
    let id = Ulid::generate().to_string();

    open_in(executor, "tenant-a", &id, 100).await?;
    open_in(executor, "tenant-b", &id, 200).await?;
    deposit_in(executor, "tenant-a", &id, 1, 50).await?;

    let load = |tenant: &'static str| {
        let id = id.clone();
        async move {
            tenant_view::projection::<E>()
                .load(id)
                .tenant(tenant)
                .execute(executor)
                .await
        }
    };
    let in_a = load("tenant-a").await?.expect("a's account");
    assert_eq!((in_a.balance, in_a.aggregate_version), (150, 2));
    let in_b = load("tenant-b").await?.expect("b's account");
    assert_eq!((in_b.balance, in_b.aggregate_version), (200, 1));
    assert!(
        load("").await?.is_none(),
        "the default tenant holds no such stream"
    );
    assert!(bank::Command(executor.clone()).load(&id).await?.is_none());

    // A read of one stream names one tenant: the default one unless the
    // builder names another.
    let events = evento::read::<BankAccount>(&id)
        .tenant("tenant-a")
        .execute(executor)
        .await?;
    assert_eq!(events.iter().map(|e| e.version).collect::<Vec<_>>(), [1, 2]);
    assert!(events.iter().all(|e| e.tenant == "tenant-a"));
    let events = evento::read::<BankAccount>(&id)
        .tenant("tenant-b")
        .execute(executor)
        .await?;
    assert_eq!(events.iter().map(|e| e.version).collect::<Vec<_>>(), [1]);
    assert!(events.iter().all(|e| e.tenant == "tenant-b"));
    assert!(evento::read::<BankAccount>(&id)
        .execute(executor)
        .await?
        .is_empty());
    assert!(!executor.has_event::<MoneyDeposited>(&id).await?);
    assert_eq!(
        executor
            .original_version::<bank::aggregator::AccountOpened>(&id)
            .await?,
        None
    );
    // The helpers answer for the tenant they are asked about.
    assert!(
        executor
            .has_event::<MoneyDeposited>(&id)
            .tenant("tenant-a")
            .await?
    );
    assert!(
        !executor
            .has_event::<MoneyDeposited>(&id)
            .tenant("tenant-b")
            .await?
    );
    assert_eq!(
        executor
            .original_version::<bank::aggregator::AccountOpened>(&id)
            .tenant("tenant-a")
            .await?,
        Some(2)
    );
    assert_eq!(
        executor
            .original_version::<bank::aggregator::AccountOpened>(&id)
            .tenant("tenant-b")
            .await?,
        Some(1)
    );

    // A version conflict is per stream: b is at version 1, whatever a holds.
    assert!(matches!(
        deposit_in(executor, "tenant-b", &id, 2, 1).await,
        Err(evento::WriteError::InvalidOriginalVersion)
    ));
    assert!(matches!(
        open_in(executor, "tenant-b", &id, 1).await,
        Err(evento::WriteError::InvalidOriginalVersion)
    ));
    deposit_in(executor, "tenant-b", &id, 1, 25).await?;
    let in_b = load("tenant-b").await?.expect("b's account");
    assert_eq!((in_b.balance, in_b.aggregate_version), (225, 2));

    // A raw event keeps the tenant it names.
    let raw = Ulid::generate().to_string();
    executor.write(vec![raw_opened(&raw, "tenant-c")]).await?;
    let events = evento::read::<BankAccount>(&raw)
        .tenant("tenant-c")
        .execute(executor)
        .await?;
    assert_eq!(events.len(), 1);
    assert_eq!(events[0].tenant, "tenant-c");

    Ok(())
}

/// Scenario: a subscription processes the events of every tenant from one
/// cursor, each event carrying its tenant.
pub async fn tenant_subscriptions<E: Executor + Clone>(executor: &E) -> anyhow::Result<()> {
    let id = Ulid::generate().to_string();
    open_in(executor, "", &id, 1).await?;
    open_in(executor, "sub-a", &id, 2).await?;
    open_in(executor, "sub-b", &id, 3).await?;

    let key = format!("tenants-{id}");
    tenant_seen::subscription(&key).run_once(executor).await?;
    assert_eq!(tenant_seen::take(&key, &id), ["", "sub-a", "sub-b"]);

    // The cursor moved past what it delivered, whatever the tenant.
    open_in(executor, "sub-c", &id, 4).await?;
    tenant_seen::subscription(&key).run_once(executor).await?;
    assert_eq!(tenant_seen::take(&key, &id), ["sub-c"]);

    Ok(())
}

/// Scenario: a subscription that names a tenant reads that tenant alone.
///
/// The same aggregate type and event name appended by another tenant's writer
/// never reaches its handlers, so a handler needs no `event.tenant` check of
/// its own; and its cursor advances only over what it reads, so a later event
/// of its tenant is delivered while later events of other tenants stay out.
pub async fn tenant_filtered_subscription<E: Executor + Clone>(executor: &E) -> anyhow::Result<()> {
    let id = Ulid::generate().to_string();
    open_in(executor, "", &id, 1).await?;
    open_in(executor, "flt-a", &id, 2).await?;
    open_in(executor, "flt-b", &id, 3).await?;

    // The default tenant, named: a platform subscription over a shared store.
    let platform = format!("tenant-platform-{id}");
    tenant_seen::subscription(&platform)
        .tenant("")
        .run_once(executor)
        .await?;
    assert_eq!(tenant_seen::take(&platform, &id), [""]);

    // One tenant among three.
    let only_a = format!("tenant-only-a-{id}");
    tenant_seen::subscription(&only_a)
        .tenant("flt-a")
        .run_once(executor)
        .await?;
    assert_eq!(tenant_seen::take(&only_a, &id), ["flt-a"]);

    // The cursor moved past what it delivered: a second pass redelivers
    // nothing, and of the new events only the tenant's own is delivered.
    let later = format!("{id}-later");
    open_in(executor, "flt-b", &later, 4).await?;
    open_in(executor, "", &later, 5).await?;
    open_in(executor, "flt-a", &later, 6).await?;
    tenant_seen::subscription(&only_a)
        .tenant("flt-a")
        .run_once(executor)
        .await?;
    assert_eq!(
        tenant_seen::take_all(&only_a),
        [("flt-a".to_owned(), later.clone())]
    );

    Ok(())
}

/// Scenario: an event whose payload does not decode is poison, not a failure.
///
/// Guards issue #485: on a shared store, a writer confined to its own tenant
/// can append an event of a handled aggregate type and name with bytes that
/// do not decode. The handler never runs on it and no retry would decode it,
/// so by default the pass logs it, acknowledges it and goes on — for every
/// tenant, instead of stopping on every node and again after each restart.
/// `.on_undecodable(Undecodable::Stop)` makes it the handler's error, typed.
pub async fn undecodable_event_is_skipped<E: Executor + Clone>(executor: &E) -> anyhow::Result<()> {
    use evento::subscription::Undecodable;

    let id = Ulid::generate().to_string();
    // Three streams, each at version 1: within one millisecond of the store's
    // clock they would be read in the order of their random ids, so the
    // writes are spaced for the poison event to sit between the two others.
    let apart = || tokio::time::sleep(std::time::Duration::from_millis(2));
    open_in(executor, "", &id, 1).await?;
    apart().await;
    let mut poison = raw_opened(&id, "poison-tenant");
    poison.data = vec![0xFF, 0xFF, 0xFF];
    executor.write(vec![poison]).await?;
    apart().await;
    open_in(executor, "after", &id, 2).await?;

    // Default: skipped, and the events on either side are delivered.
    let skip = format!("undecodable-skip-{id}");
    tenant_seen::subscription(&skip).run_once(executor).await?;
    assert_eq!(tenant_seen::take(&skip, &id), ["", "after"]);

    // Acknowledged: a second pass does not meet it again.
    open_in(executor, "later", &id, 3).await?;
    tenant_seen::subscription(&skip).run_once(executor).await?;
    assert_eq!(tenant_seen::take(&skip, &id), ["later"]);

    // Stop: the pass fails on it with the decode error, naming the event, and
    // what came before it was acknowledged.
    let stop = format!("undecodable-stop-{id}");
    let err = tenant_seen::subscription(&stop)
        .on_undecodable(Undecodable::Stop)
        .run_once(executor)
        .await
        .expect_err("a payload that does not decode must stop the pass");
    let decode = err
        .downcast_ref::<evento::DecodeError>()
        .unwrap_or_else(|| panic!("expected a DecodeError, got {err:#}"));
    assert_eq!(decode.aggregate_id, id);
    assert_eq!(decode.tenant, "poison-tenant");
    assert_eq!(decode.name, "AccountOpened");
    let delivered = tenant_seen::take(&stop, &id);
    assert!(
        !delivered.iter().any(|t| t == "after" || t == "later"),
        "nothing past the poison event is delivered: {delivered:?}"
    );

    Ok(())
}

/// The subscription of [`dead_letters`]: records the accounts it is
/// delivered, and fails the ones of tenant `refused` for as long as its key
/// is refusing.
mod saga {
    use std::collections::{HashMap, HashSet};
    use std::sync::RwLock;

    use bank::aggregator::AccountOpened;
    use evento::{
        metadata::Event,
        subscription::{Context, SubscriptionBuilder},
        Executor,
    };
    use once_cell::sync::Lazy;

    /// Subscription keys whose handler refuses the tenant `refused`.
    static REFUSING: Lazy<RwLock<HashSet<String>>> = Lazy::new(Default::default);

    /// Subscription key -> the tenants it handled, in order.
    static HANDLED: Lazy<RwLock<HashMap<String, Vec<String>>>> = Lazy::new(Default::default);

    /// A dead-lettering subscription under `key`, without retries.
    pub fn subscription<E: Executor>(key: &str) -> SubscriptionBuilder<E> {
        SubscriptionBuilder::new(key)
            .data(Key(key.to_owned()))
            .handler(on_opened())
            .no_retry()
            .dead_letter()
    }

    /// A subscription under `key` that stops at the event it fails on.
    pub fn stopping<E: Executor>(key: &str) -> SubscriptionBuilder<E> {
        SubscriptionBuilder::new(key)
            .data(Key(key.to_owned()))
            .handler(on_opened())
            .no_retry()
    }

    /// Whether `key`'s handler refuses the tenant `refused`.
    pub fn refuse(key: &str, refusing: bool) {
        let mut keys = REFUSING.write().unwrap();
        match refusing {
            true => keys.insert(key.to_owned()),
            false => keys.remove(key),
        };
    }

    /// Drains the tenants `key` handled, in order.
    pub fn take(key: &str) -> Vec<String> {
        HANDLED.write().unwrap().remove(key).unwrap_or_default()
    }

    #[derive(Clone)]
    struct Key(String);

    #[evento::subscription]
    async fn on_opened<E: Executor>(
        context: &Context<'_, E>,
        event: Event<AccountOpened>,
    ) -> anyhow::Result<()> {
        let Key(key) = context.extract();
        if event.tenant == "refused" && REFUSING.read().unwrap().contains(&key) {
            anyhow::bail!("the provider refused account {}", event.aggregate_id);
        }
        HANDLED
            .write()
            .unwrap()
            .entry(key)
            .or_default()
            .push(event.tenant.clone());
        Ok(())
    }
}

/// Scenario: a dead-lettering subscription records the event its handler
/// keeps failing on and goes on, and the record can be listed, redelivered
/// and removed.
///
/// Guards issue #509: a subscription's cursor serves every tenant, so one
/// event a handler cannot get past — an order a provider refuses — held back
/// every event behind it until someone stepped in. With `.dead_letter()` the
/// event is recorded beside the cursor, with its error, and acknowledged; an
/// event whose payload does not decode is recorded with it. The retries
/// themselves are `evento-core`'s to test; this is what a backend stores.
pub async fn dead_letters<E: Executor + Clone>(executor: &E) -> anyhow::Result<()> {
    let id = Ulid::generate().to_string();
    let key = format!("dead-letters-{id}");
    // The storage key: behind the executor's default routing key, if any.
    let stored = match executor.default_routing_key() {
        Some(prefix) => format!("{prefix}.{key}"),
        None => key.clone(),
    };
    // Four streams at version 1, spaced so they are read — and their ids
    // ordered — as written.
    let apart = || tokio::time::sleep(std::time::Duration::from_millis(2));
    open_in(executor, "", &id, 1).await?;
    apart().await;
    let mut poison = raw_opened(&id, "poison");
    poison.data = vec![0xFF, 0xFF, 0xFF];
    let poison_id = poison.id;
    executor.write(vec![poison]).await?;
    apart().await;
    open_in(executor, "refused", &id, 2).await?;
    apart().await;
    open_in(executor, "after", &id, 3).await?;

    assert_eq!(executor.dead_letter_count(stored.clone()).await?, 0);
    assert!(executor.dead_letters(stored.clone(), 10).await?.is_empty());

    // The pass gives up on two events and handles the ones around them.
    saga::refuse(&key, true);
    saga::subscription(&key).run_once(executor).await?;
    assert_eq!(saga::take(&key), ["", "after"]);

    let letters = executor.dead_letters(stored.clone(), 10).await?;
    assert_eq!(letters.len(), 2, "{letters:?}");
    assert_eq!(executor.dead_letter_count(stored.clone()).await?, 2);
    let (undecodable, refused) = (&letters[0], &letters[1]);
    assert_eq!(undecodable.event_id, poison_id, "in event-id order");
    assert_eq!(undecodable.tenant, "poison");
    assert_eq!(undecodable.attempts, 0, "the handler never ran");
    assert_eq!(refused.subscription, stored);
    assert_eq!(refused.aggregate_type, "bank/BankAccount");
    assert_eq!(refused.aggregate_id, id);
    assert_eq!(refused.name, "AccountOpened");
    assert_eq!(refused.tenant, "refused");
    assert_eq!(refused.routing_key, None);
    assert_eq!(refused.version, 1);
    assert_eq!(refused.attempts, 1);
    assert_eq!(refused.error, format!("the provider refused account {id}"));
    assert!(refused.timestamp > 0);
    assert_eq!(
        executor.dead_letters(stored.clone(), 1).await?,
        letters[..1]
    );

    // Both were acknowledged: a second pass meets neither again.
    open_in(executor, "later", &id, 4).await?;
    saga::subscription(&key).run_once(executor).await?;
    assert_eq!(saga::take(&key), ["later"]);
    assert_eq!(executor.dead_letter_count(stored.clone()).await?, 2);

    // Another subscription's dead letters are its own.
    assert_eq!(
        executor
            .dead_letter_count(format!("{stored}-other"))
            .await?,
        0
    );

    // Recording the same event again keeps one row, with what was learnt.
    executor
        .save_dead_letter(evento::DeadLetter {
            error: "refused again".to_owned(),
            attempts: 7,
            timestamp: refused.timestamp + 60,
            ..refused.clone()
        })
        .await?;
    let again = executor.dead_letters(stored.clone(), 10).await?;
    assert_eq!(again.len(), 2);
    assert_eq!(again[1].error, "refused again");
    assert_eq!(again[1].attempts, 7);
    assert_eq!(again[1].timestamp, refused.timestamp + 60);

    // Redelivered while the handler still fails: its error, and the row stays.
    let err = saga::subscription(&key)
        .redeliver(executor, refused)
        .await
        .expect_err("the handler still refuses");
    assert!(err.to_string().contains("refused account"), "{err:#}");
    assert_eq!(executor.dead_letter_count(stored.clone()).await?, 2);

    // Fixed: the one event runs again, in its tenant, and the row goes.
    saga::refuse(&key, false);
    saga::subscription(&key)
        .redeliver(executor, refused)
        .await?;
    assert_eq!(saga::take(&key), ["refused"]);
    let left = executor.dead_letters(stored.clone(), 10).await?;
    assert_eq!(left.len(), 1);
    assert_eq!(left[0].event_id, poison_id);

    // Dismissed by hand; removing it twice is not an error.
    executor
        .delete_dead_letter(stored.clone(), poison_id)
        .await?;
    executor
        .delete_dead_letter(stored.clone(), poison_id)
        .await?;
    assert_eq!(executor.dead_letter_count(stored).await?, 0);

    Ok(())
}

/// Scenario: a subscription is asked how far behind it is, and the store
/// answers by the events it follows.
///
/// Guards issue #583: the lag an acknowledgement records says nothing between
/// two of them, and the age of the store's newest event says nothing either —
/// it is seldom an event the subscription follows. Asked of the store with
/// the subscription's filters, a subscription held at an event shows that
/// event waiting, and one at the newest event it follows shows nothing,
/// whatever else was written since.
pub async fn subscription_lag<E: Executor + Clone>(executor: &E) -> anyhow::Result<()> {
    let id = Ulid::generate().to_string();
    let key = format!("lag-{id}");
    let now = || {
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map_or(0, |d| d.as_secs())
    };
    let started = now();

    let mut subscription = saga::stopping::<E>(&key);
    assert_eq!(
        subscription.lag(executor).await?,
        evento::subscription::Lag::default(),
        "nothing to follow yet"
    );

    open_in(executor, "", &id, 1).await?;
    tokio::time::sleep(std::time::Duration::from_millis(2)).await;
    open_in(executor, "refused", &id, 2).await?;

    // Never acknowledged: the first event waits.
    let lag = subscription.lag(executor).await?;
    assert!(!lag.is_caught_up());
    let since = lag.pending_since.expect("an event waits");
    assert!((started..=now()).contains(&since), "{lag:?}");

    // Held at the second event: that one waits, and goes on waiting.
    saga::refuse(&key, true);
    subscription
        .run_once(executor)
        .await
        .expect_err("the handler refuses the second event");
    assert_eq!(saga::take(&key), [""]);
    let held = subscription.lag(executor).await?;
    assert!(!held.is_caught_up());
    assert!(held.pending_since >= lag.pending_since, "{held:?}");

    // An event it does not follow, written later, changes nothing.
    tokio::time::sleep(std::time::Duration::from_millis(1100)).await;
    deposit_in(executor, "", &id, 1, 10).await?;
    assert_eq!(subscription.lag(executor).await?, held);

    // Past the event: at the newest it follows, though not at the newest.
    saga::refuse(&key, false);
    subscription.run_once(executor).await?;
    assert_eq!(saga::take(&key), ["refused"]);
    let lag = subscription.lag(executor).await?;
    assert_eq!(lag, evento::subscription::Lag::default());
    assert_eq!(lag.waiting(), std::time::Duration::ZERO);

    Ok(())
}

/// Scenario: a projection subscription loads each event's aggregate in the
/// event's own tenant — the same id in two tenants projects to two rows — and
/// the snapshots it persists stay in their tenant.
pub async fn tenant_projection_subscription<E: Executor + Clone>(
    executor: &E,
) -> anyhow::Result<()> {
    let id = Ulid::generate().to_string();
    open_in(executor, "proj-a", &id, 10).await?;
    open_in(executor, "proj-b", &id, 20).await?;
    deposit_in(executor, "proj-a", &id, 1, 5).await?;

    tenant_view::projection()
        .subscription(format!("tenant-view-{id}"))
        .no_retry()
        .run_once(executor)
        .await?;

    let balance_in = |tenant: &str| {
        tenant_view::ROWS
            .read()
            .unwrap()
            .get(&(tenant.to_owned(), id.clone()))
            .copied()
    };
    assert_eq!(balance_in("proj-a"), Some(15));
    assert_eq!(balance_in("proj-b"), Some(20));
    assert_eq!(balance_in(""), None);

    // Loads read back each tenant's own snapshot and events.
    let load = |tenant: &'static str| {
        let id = id.clone();
        async move {
            tenant_view::projection::<E>()
                .load(id)
                .tenant(tenant)
                .execute(executor)
                .await
        }
    };
    assert_eq!(load("proj-a").await?.map(|v| v.balance), Some(15));
    assert_eq!(load("proj-b").await?.map(|v| v.balance), Some(20));
    assert!(load("").await?.is_none());

    Ok(())
}

/// Scenario: a projection loaded in a tenant writes back into that tenant.
/// `write()` carries the tenant along with the id and the version, so a
/// command built on a tenant's view appends to the tenant's stream — never to
/// the default tenant's — and its version check is against that stream.
pub async fn tenant_projection_write_gateway<E: Executor + Clone>(
    executor: &E,
) -> anyhow::Result<()> {
    use evento::{ProjectionAggregate, ProjectionCursor};

    let id = Ulid::generate().to_string();
    open_in(executor, "gw-a", &id, 100).await?;
    open_in(executor, "gw-b", &id, 200).await?;
    deposit_in(executor, "gw-a", &id, 1, 50).await?;

    let load = |tenant: &'static str| {
        let id = id.clone();
        async move {
            tenant_view::projection::<E>()
                .load(id)
                .tenant(tenant)
                .execute(executor)
                .await
        }
    };
    let view = load("gw-a").await?.expect("a's account");
    assert_eq!(view.get_tenant(), "gw-a");
    assert_eq!((view.balance, view.aggregate_version), (150, 2));

    let deposit = MoneyDeposited {
        amount: 7,
        transaction_id: Ulid::generate().to_string(),
        description: "through the gateway".to_owned(),
    };
    view.write()?.event(&deposit).commit(executor).await?;

    let version_in = |tenant: &'static str| {
        executor
            .original_version::<bank::aggregator::AccountOpened>(&id)
            .tenant(tenant)
    };
    assert_eq!(version_in("gw-a").await?, Some(3), "the write landed in a");
    assert_eq!(version_in("gw-b").await?, Some(1), "b is untouched");
    assert_eq!(
        version_in("").await?,
        None,
        "the default tenant stays empty"
    );
    let in_a = load("gw-a").await?.expect("a's account");
    assert_eq!((in_a.balance, in_a.aggregate_version), (157, 3));

    // The version check is against the tenant's own stream: the view loaded
    // at version 2 is stale now that a is at 3, whatever b holds.
    assert!(matches!(
        view.write()?.event(&deposit).commit(executor).await,
        Err(evento::WriteError::InvalidOriginalVersion)
    ));

    // A view the default tenant hands out writes to the default tenant.
    open_in(executor, "", &id, 1).await?;
    let in_default = load("").await?.expect("the default tenant's account");
    assert_eq!(in_default.get_tenant(), "");
    in_default.write()?.event(&deposit).commit(executor).await?;
    assert_eq!(version_in("").await?, Some(2));
    assert_eq!(version_in("gw-a").await?, Some(3));

    Ok(())
}

/// Scenario: snapshots are kept per tenant. The same key in two tenants names
/// two snapshots, and deleting one leaves the other.
pub async fn tenant_snapshots_are_isolated<E: Executor + Clone>(
    executor: &E,
) -> anyhow::Result<()> {
    use evento::cursor::Value;

    let (agg, view, id) = ("evento/TenantSnap", "view::T", "snap-1");
    let save_in = |tenant: &str, data: Vec<u8>| {
        executor.save_snapshot(
            tenant.to_owned(),
            agg.to_owned(),
            view.to_owned(),
            "0".to_owned(),
            id.to_owned(),
            data,
            Value(String::new()),
        )
    };
    let get_in = |tenant: &str| {
        executor.get_snapshot(
            tenant.to_owned(),
            agg.to_owned(),
            view.to_owned(),
            "0".to_owned(),
            id.to_owned(),
        )
    };

    save_in("snap-a", vec![1]).await?;
    save_in("snap-b", vec![2, 2]).await?;
    assert_eq!(get_in("snap-a").await?.map(|s| s.0), Some(vec![1]));
    assert_eq!(get_in("snap-b").await?.map(|s| s.0), Some(vec![2, 2]));
    assert!(get_in("").await?.is_none(), "the default tenant has none");

    executor
        .delete_snapshot(
            "snap-a".to_owned(),
            agg.to_owned(),
            view.to_owned(),
            id.to_owned(),
        )
        .await?;
    assert!(get_in("snap-a").await?.is_none());
    assert_eq!(get_in("snap-b").await?.map(|s| s.0), Some(vec![2, 2]));

    Ok(())
}

/// What [`tenant_subscriptions`] observes: per subscription key, the tenant of
/// every `AccountOpened` delivered.
mod tenant_seen {
    use std::collections::HashMap;
    use std::sync::RwLock;

    use bank::aggregator::AccountOpened;
    use evento::{
        metadata::Event,
        subscription::{Context, SubscriptionBuilder},
        Executor,
    };
    use once_cell::sync::Lazy;

    /// `(tenant, aggregate id)` of a delivered event.
    type Delivered = (String, String);

    /// Subscription key -> what it was delivered.
    static SEEN: Lazy<RwLock<HashMap<String, Vec<Delivered>>>> = Lazy::new(Default::default);

    /// A subscription under `key` recording what it is delivered.
    pub fn subscription<E: Executor>(key: &str) -> SubscriptionBuilder<E> {
        SubscriptionBuilder::new(key)
            .data(Key(key.to_owned()))
            .handler(on_opened())
            .no_retry()
    }

    /// Drains the tenants `key` saw for aggregate `id`, sorted.
    pub fn take(key: &str, id: &str) -> Vec<String> {
        let mut seen: Vec<String> = take_all(key)
            .into_iter()
            .filter(|(_, aggregate_id)| aggregate_id == id)
            .map(|(tenant, _)| tenant)
            .collect();
        seen.sort();
        seen
    }

    /// Drains everything `key` saw, as `(tenant, aggregate id)`, sorted.
    pub fn take_all(key: &str) -> Vec<Delivered> {
        let mut seen = SEEN.write().unwrap().remove(key).unwrap_or_default();
        seen.sort();
        seen
    }

    #[derive(Clone)]
    struct Key(String);

    #[evento::subscription]
    async fn on_opened<E: Executor>(
        context: &Context<'_, E>,
        event: Event<AccountOpened>,
    ) -> anyhow::Result<()> {
        let Key(key) = context.extract();
        SEEN.write()
            .unwrap()
            .entry(key)
            .or_default()
            .push((event.tenant.clone(), event.aggregate_id.clone()));
        Ok(())
    }
}

/// The projection of [`tenant_projection_subscription`]: an account's balance,
/// per `(tenant, id)`.
mod tenant_view {
    use std::collections::HashMap;
    use std::sync::RwLock;

    use bank::aggregator::{AccountOpened, BankAccount, MoneyDeposited};
    use evento::{metadata::Event, projection::Projection, Executor};
    use once_cell::sync::Lazy;

    /// `(tenant, id)` -> balance, as the handlers last saw it.
    pub static ROWS: Lazy<RwLock<HashMap<(String, String), i64>>> = Lazy::new(Default::default);

    #[evento::projection(id = id, bitcode::Encode, bitcode::Decode)]
    pub struct View {
        pub id: String,
        pub balance: i64,
    }

    #[evento::handler]
    async fn on_opened(event: Event<AccountOpened>, view: &mut View) -> anyhow::Result<()> {
        view.id = event.aggregate_id.clone();
        view.balance = event.data.initial_balance;
        ROWS.write().unwrap().insert(
            (event.tenant.clone(), event.aggregate_id.clone()),
            view.balance,
        );
        Ok(())
    }

    #[evento::handler]
    async fn on_deposited(event: Event<MoneyDeposited>, view: &mut View) -> anyhow::Result<()> {
        view.balance += event.data.amount;
        ROWS.write().unwrap().insert(
            (event.tenant.clone(), event.aggregate_id.clone()),
            view.balance,
        );
        Ok(())
    }

    pub fn projection<E: Executor>() -> Projection<E, View> {
        Projection::new::<BankAccount>()
            .handler(on_opened())
            .handler(on_deposited())
    }
}

/// Scenario: `delete_stream` removes one stream — its events and every index
/// entry that led to them — and nothing else, so the stream can be written
/// again from its first version.
///
/// The stream's projection snapshots stay: events are immutable, so a snapshot
/// at version N is still a valid prefix of a stream copied back in.
pub async fn delete_stream<E: Executor + Clone>(executor: &E) -> anyhow::Result<()> {
    use evento::RoutingKey;

    let agg_type = "evento/DeleteStreamTest";
    let mk = |tenant: &str, id: &str, version: u16, name: &str, routing_key: Option<&str>| Event {
        id: Ulid::generate(),
        aggregate_id: id.to_owned(),
        aggregate_type: agg_type.to_owned(),
        version,
        name: name.to_owned(),
        routing_key: routing_key.map(str::to_owned),
        tenant: tenant.to_owned(),
        data: vec![],
        metadata: Default::default(),
        timestamp: 1_000 + u64::from(version),
        timestamp_subsec: 0,
    };
    let gone = vec![
        mk("", "gone", 1, "Opened", Some("rk")),
        mk("", "gone", 2, "Opened", Some("rk")),
        mk("", "gone", 3, "Closed", Some("rk")),
    ];
    // Survivors: another stream under the same key, and the same aggregate id
    // in another tenant (a different stream).
    let kept = mk("", "kept", 1, "Opened", Some("rk"));
    let other_tenant = mk("t2", "gone", 1, "Opened", None);
    executor.replicate(gone.clone()).await?;
    executor
        .replicate(vec![kept.clone(), other_tenant.clone()])
        .await?;
    executor
        .save_snapshot(
            String::new(),
            agg_type.to_owned(),
            "balance".to_owned(),
            "1".to_owned(),
            "gone".to_owned(),
            vec![1, 2, 3],
            cursor::Value("snap".to_owned()),
        )
        .await?;

    executor
        .delete_stream(String::new(), agg_type.to_owned(), "gone".to_owned())
        .await?;

    let ids = |r: ReadResult<Event>| r.edges.into_iter().map(|e| e.node.id).collect::<Vec<_>>();
    // `kept` and `other_tenant` share a stamp and a version, so a read orders
    // them by their random ids: compare those two as a set.
    let sorted = |mut ids: Vec<Ulid>| {
        ids.sort();
        ids
    };
    let read = |filters: Vec<EventFilter>, routing: Option<RoutingKey>, tenant: TenantFilter| {
        let executor = executor.clone();
        async move {
            executor
                .read(
                    (!filters.is_empty()).then(|| filters.into()),
                    routing,
                    tenant,
                    Args::forward(100, None),
                    None,
                )
                .await
                .map(ids)
        }
    };

    // Every way of reaching the stream finds nothing — only the other
    // tenant's stream of the same id, where a read of every tenant looks too.
    assert_eq!(
        read(
            vec![EventFilter::by_id_raw(agg_type, "gone")],
            None,
            TenantFilter::All
        )
        .await?,
        vec![other_tenant.id],
        "by aggregate id"
    );
    assert!(
        read(
            vec![EventFilter::by_id_raw(agg_type, "gone")],
            None,
            TenantFilter::Only(String::new())
        )
        .await?
        .is_empty(),
        "by aggregate id, in its tenant"
    );
    assert!(
        read(
            vec![EventFilter::exact_raw(agg_type, "gone", "Closed")],
            None,
            TenantFilter::All
        )
        .await?
        .is_empty(),
        "by aggregate id and name"
    );
    assert_eq!(
        sorted(
            read(
                vec![EventFilter::by_type_raw(agg_type)],
                None,
                TenantFilter::All
            )
            .await?
        ),
        sorted(vec![kept.id, other_tenant.id]),
        "by type: only the survivors"
    );
    assert_eq!(
        read(
            vec![EventFilter::by_type_raw(agg_type)],
            None,
            TenantFilter::Only(String::new())
        )
        .await?,
        vec![kept.id],
        "by type, in the default tenant"
    );
    assert_eq!(
        sorted(
            read(
                vec![EventFilter::by_event_raw(agg_type, "Opened")],
                None,
                TenantFilter::All
            )
            .await?
        ),
        sorted(vec![kept.id, other_tenant.id]),
        "by type and name"
    );
    assert_eq!(
        read(
            vec![EventFilter::by_type_raw(agg_type)],
            Some(RoutingKey::Value(Some("rk".to_owned()))),
            TenantFilter::All
        )
        .await?,
        vec![kept.id],
        "by routing key"
    );
    assert_eq!(
        executor
            .latest_version(String::new(), agg_type.to_owned(), "gone".to_owned())
            .await?,
        0,
        "the stream has no version left"
    );
    assert_eq!(
        executor
            .latest_version("t2".to_owned(), agg_type.to_owned(), "gone".to_owned())
            .await?,
        1,
        "the same id in another tenant is another stream"
    );
    assert!(
        executor
            .get_snapshot(
                String::new(),
                agg_type.to_owned(),
                "balance".to_owned(),
                "1".to_owned(),
                "gone".to_owned(),
            )
            .await?
            .is_some(),
        "snapshots stay"
    );

    // Deleting what is not there is not an error.
    executor
        .delete_stream(String::new(), agg_type.to_owned(), "gone".to_owned())
        .await?;

    // The stream can come back from its first version — what a replica that
    // regains a key range does.
    executor.replicate(gone.clone()).await?;
    assert_eq!(
        read(
            vec![EventFilter::by_id_raw(agg_type, "gone")],
            None,
            TenantFilter::Only(String::new())
        )
        .await?,
        gone.iter().map(|e| e.id).collect::<Vec<_>>(),
        "written again"
    );
    assert_eq!(
        executor
            .latest_version(String::new(), agg_type.to_owned(), "gone".to_owned())
            .await?,
        3
    );

    Ok(())
}

/// Scenario (`cluster` feature): the backend is a
/// [`ClusterBackend`](evento_cluster::ClusterBackend). Its journal opens over
/// the same database and keeps what it records; emptying the store for a
/// join removes the events, the snapshots and the subscription cursors and
/// nothing of the journal; discarding the journal removes its commands and
/// its clock bound. Both are idempotent and leave a store that takes writes
/// again.
#[cfg(feature = "cluster")]
pub async fn cluster_backend<E: evento_cluster::ClusterBackend>(
    executor: &E,
) -> anyhow::Result<()> {
    use evento_cluster::protocol::{Ballot, CommandState, Key, Status, Timestamp, TxnId};
    use evento_cluster::NodeId;

    let agg_type = "evento/ClusterBackend";
    let event = |id: &str| Event {
        id: Ulid::generate(),
        aggregate_id: id.to_owned(),
        aggregate_type: agg_type.to_owned(),
        version: 1,
        name: "Opened".to_owned(),
        routing_key: None,
        tenant: String::new(),
        data: vec![],
        metadata: Default::default(),
        timestamp: 0,
        timestamp_subsec: 0,
    };
    let read = |id: &str| {
        executor.read(
            Some([EventFilter::by_id_raw(agg_type, id)].into()),
            None,
            TenantFilter::All,
            Args::forward(10, None),
            None,
        )
    };
    let snapshot = || {
        executor.get_snapshot(
            String::new(),
            agg_type.to_owned(),
            "view".to_owned(),
            "0".to_owned(),
            "kept".to_owned(),
        )
    };

    // The journal opens over the store's database and holds what it records.
    let journal = executor.open_journal().await?;
    let txn = TxnId(Timestamp {
        micros: 1_000,
        logical: 0,
        node: NodeId(0),
    });
    journal
        .record(&CommandState {
            epoch: 0,
            txn,
            status: Status::Applied,
            promised: Ballot(txn.0),
            accepted: Ballot(txn.0),
            execute_at: txn.0,
            deps: vec![],
            keys: vec![Key("kept".into())],
            events: vec![event("kept")],
            reply_to: NodeId(0),
            decision: Some(true),
            applied_conflict: Some(false),
        })
        .await?;
    journal.save_clock_bound(5_000).await?;
    assert_eq!(journal.load_all().await?.len(), 1);
    // Opening it again is harmless (a `migrate` before a `serve`).
    let again = executor.open_journal().await?;
    assert_eq!(again.load_all().await?.len(), 1);

    // What a store holds: events, a snapshot, a subscription cursor and a
    // dead letter.
    executor.write(vec![event("kept")]).await?;
    executor
        .save_snapshot(
            String::new(),
            agg_type.to_owned(),
            "view".to_owned(),
            "0".to_owned(),
            "kept".to_owned(),
            vec![1, 2, 3],
            cursor::Value(String::new()),
        )
        .await?;
    let key = format!("cluster-backend-{}", Ulid::generate());
    let worker = Ulid::generate();
    executor.upsert_subscriber(key.clone(), worker).await?;
    executor
        .acknowledge(key.clone(), worker, cursor::Value("1".to_owned()), 0)
        .await?;
    executor
        .save_dead_letter(evento::DeadLetter {
            subscription: key.clone(),
            event_id: Ulid::generate(),
            aggregate_type: agg_type.to_owned(),
            aggregate_id: "kept".to_owned(),
            name: "Opened".to_owned(),
            tenant: String::new(),
            routing_key: None,
            version: 1,
            error: "refused".to_owned(),
            attempts: 1,
            timestamp: 1,
        })
        .await?;
    assert_eq!(read("kept").await?.edges.len(), 1);
    assert!(snapshot().await?.is_some());
    assert!(executor.get_subscriber_cursor(key.clone()).await?.is_some());
    assert_eq!(executor.dead_letter_count(key.clone()).await?, 1);

    // Emptied for a join: the store forgets, the journal does not.
    executor.empty_for_join().await?;
    assert!(read("kept").await?.edges.is_empty(), "the events go");
    assert!(snapshot().await?.is_none(), "the snapshots go");
    assert!(
        executor.get_subscriber_cursor(key.clone()).await?.is_none(),
        "the subscription cursors go"
    );
    assert_eq!(
        executor.dead_letter_count(key.clone()).await?,
        0,
        "the dead letters go with the cursors"
    );
    assert_eq!(journal.load_all().await?.len(), 1, "the journal stays");
    assert_eq!(journal.load_clock_bound().await?, Some(5_000));
    executor.empty_for_join().await?;

    // The store takes writes again, at version 1: the copied events arrive
    // through `replicate`, verbatim.
    executor.replicate(vec![event("kept")]).await?;
    assert_eq!(read("kept").await?.edges.len(), 1);

    // The journal discarded: nothing of it is left, and it still opens.
    executor.discard_journal().await?;
    assert!(journal.load_all().await?.is_empty(), "the commands go");
    assert_eq!(
        journal.load_clock_bound().await?,
        None,
        "the clock bound goes"
    );
    executor.discard_journal().await?;
    let fresh = executor.open_journal().await?;
    assert!(fresh.load_all().await?.is_empty());
    assert_eq!(read("kept").await?.edges.len(), 1, "the events stay");

    // Decided transactions that are ready together go in one write (#530):
    // all of them, or none.
    use evento_cluster::DataStore as _;
    let store = evento_cluster::ExecutorDataStore::new(executor.clone());
    let decided = |micros: u64, events: Vec<Event>, commit: bool| {
        let at = Timestamp {
            micros,
            logical: 0,
            node: NodeId(0),
        };
        evento_cluster::Decided {
            txn: TxnId(at),
            execute_at: at,
            events,
            commit,
        }
    };
    let next = |id: &str, version: u16| Event {
        version,
        ..event(id)
    };
    let batch = [
        decided(2_000, vec![next("batch-a", 1), next("batch-a", 2)], true),
        decided(3_000, vec![next("batch-b", 1)], true),
        decided(4_000, vec![next("batch-c", 1)], false),
    ];
    assert!(store.apply_all(&batch).await?, "the store takes the batch");
    assert_eq!(read("batch-a").await?.edges.len(), 2);
    assert_eq!(read("batch-b").await?.edges.len(), 1);
    assert!(
        read("batch-c").await?.edges.is_empty(),
        "an abort writes nothing"
    );
    // One of them applied before: the batch is refused whole, for `apply`
    // to take one at a time.
    let again = [
        decided(5_000, vec![next("batch-d", 1)], true),
        batch[1].clone(),
    ];
    assert!(store.apply_all(&again).await.is_err());
    assert!(
        read("batch-d").await?.edges.is_empty(),
        "nothing of a refused batch is written"
    );
    // And so is one that skips a version.
    let gap = [
        decided(6_000, vec![next("batch-d", 1)], true),
        decided(7_000, vec![next("batch-b", 3)], true),
    ];
    assert!(store.apply_all(&gap).await.is_err());
    assert!(read("batch-d").await?.edges.is_empty());

    Ok(())
}
