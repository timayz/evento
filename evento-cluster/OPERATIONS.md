# evento-cluster — Operations Runbook

How to deploy, configure, monitor, scale, and recover an `evento-cluster` cluster.
This is the *ops* companion to [`DESIGN.md`](./DESIGN.md) (which covers the protocol).

> **Status.** `evento-cluster` is a well-tested **reference implementation**
> (`2.0.0-alpha.*`), **not yet production-hardened** — it still lacks independent
> review and real-cluster soak (see the verdict in `DESIGN.md`). Treat this runbook as
> the path for prototypes, demos, and controlled/low-stakes deployments.

Worked, copy-pasteable deployments live in the examples:
- `examples/bank-axum-cluster` — a node opened from its settings through `Cluster::builder` (single-node or a 3-node localhost
  cluster), with `/metrics` and `/health` endpoints.
- `examples/jepsen-node` — a node over real TCP with a durable `FjallJournal`.

---

## 1. Cluster model

- **Replication:** events are replicated across `N = 2f + 1` nodes; the cluster
  tolerates `f` node failures (writes need an `f+1` quorum). Use **N = 3** (f=1) or
  **N = 5** (f=2). Even `N` gives no extra fault tolerance — always use odd `N`.
- **A node** = one process wiring six injected pieces (all `api`-trait objects):
  `Topology` (membership), `Clock` (`HybridLogicalClock`), `MessageSink` (transport),
  `DataStore` (the event store, via `ExecutorDataStore` over an evento backend),
  `Journal` (the durable consensus log), and a `NodeConfig`.
- **Sharding (optional):** `ShardedTopology` partitions the key space into disjoint
  shards, each its own `N=2f+1` replica set; a transaction reaches a quorum in every
  shard it touches.

---

## 2. Bootstrapping a cluster

**From settings.** `Cluster::builder` opens one node from the `[cluster]` section of
the deployment's configuration (`evento_cluster::Settings`: `node_id`, `peers`,
optional `founders`, `listen`, `absent_after_secs`, `write_backlog`,
`linearizable_reads`) over a
local store that implements `ClusterBackend` (`Turso`, `Sql`, `Fjall` under their
`cluster` feature); without a section it runs a node alone over the in-memory
transport, so one binary serves both deployments:

```rust
let (cluster, executor) = Cluster::builder(store)   // Turso / Sql / Fjall
    .settings(config.cluster)                        // Option<Settings>
    .state_dir(&config.data_dir)                     // the rejoin mark lives here
    .open()
    .await?;
// `executor`: a ClusterExecutor, the drop-in evento::Executor.
// `cluster.health()`: this node for a status page; `cluster.shutdown()`: stop.
```

The host does what the rest of this section and §7 describe: the transport, the
`NodeConfig` (linearizable reads and the absence limit only with peers), the journal
colocated with the store, `recover_state` — or, when the store is marked for a copy,
`empty_for_join` and the join through the other nodes — the inbox loop and the sweep,
and the watch on `rejoin_signal` / `rolled_back_signal` that marks the store
(`<state_dir>/rejoin`) and tells the operator to restart the node. A node told to
rejoin, a rolled-back journal, a lost store (`Cluster::mark_for_rejoin`) or a lost
journal (the open marks it itself) all come back the same way: restart. A store
marked as the one a new group begins with (`Cluster::mark_for_founding`,
`<state_dir>/found`) is opened through `Node::found_over_store` instead, the journal
that came with it discarded (§8, a group brought back from one node's store). `Builder::node_config`
adjusts the derived `NodeConfig`; `Builder::before_copy` runs what the application
derives from the events (read models next to them) once the store was emptied.

**Changing the members.** `peers` says where the nodes are reached; who counts is
what the cluster agreed on: the first `founders` of `peers` (all of them, unset),
then every change decided since, kept in each node's journal and read with
`cluster.members()`. A cluster that is to grow sets `founders` on every node, from
the start and for good (a cluster founded with three nodes says 3 however many it
has now), and changes its members with three calls, each made **once, on any
member**, none of which restarts a node:

```rust
cluster.add_node(NodeId(3), "10.0.0.4:7000".parse::<PeerAddr>()?).await?;
cluster.remove_node(NodeId(1)).await?;
cluster.replace_node(NodeId(2), NodeId(4), "10.0.0.5:7000".parse::<PeerAddr>()?).await?;
```

- **The new node** is a process started with its own `node_id`, past the founders,
  its own address at that place in `peers`, and the members' before it, over an
  **empty** store and state directory. Its `open()` finds it is no member, marks the
  store (`<state_dir>/rejoin` holding `new`), waits for a member to add it — saying so
  in the log every 30 s — copies the store from a member, and returns once it serves.
  It founds nothing, whether it starts before the call or after it; restarted while
  it waits or copies, it waits and copies again. The application starts its listeners
  and subscriptions after `open()` returns, so a readiness probe never takes a node
  that is still copying.
- **Addresses.** The address given to the call is written into the store
  (`evento_cluster::addresses`, one stream per node of type
  `evento-cluster/Address`), and every member dials the node there within a second,
  and after a restart onto settings that do not name it. The settings stand for the
  nodes they name: a node that moves has its peers restarted onto another `peers`, or is said
  again with `addresses::record` when no settings name it. Ids are places in `peers`,
  so a node that left keeps its entry.
- **Adding** installs at once: the members go on writing, and from that moment a
  majority counts the new node — three of four, with the fourth still copying. Add a
  node when it is about to start, not long before. The **next** node added takes a
  transition instead, as a removal does, with writes refused meanwhile: a majority of
  five need not hold one of a majority of the three the cluster began with, so the
  writes from before the first addition are finished first, on every member (#643).
  Start that node *before* asking for it. A change that took a transition — this one, a
  removal, a replacement — settles what came before it: the addition after it installs
  at once again.
- **Removing and replacing** take a transition (§6): decided at once, done a few
  seconds later for a removal, and once the new node copied the store for a
  replacement. **Writes are refused meanwhile** (`WriteError::Unavailable`) and tried
  again by the caller; reads are answered, linearizable ones included: start a replacement node *before* asking for the change, and
  the whole takes seconds. A majority of the members as they were must be up
  throughout: of three nodes with one dead, both others. The call returns once the
  change is done, or after six `collect_timeout`s (30 s) with the change left to the
  nodes; `members().change` then says what it waits for (`Wait::Drain`,
  `Wait::Copy(node)`) on every member, across restarts of any of them.
- **Work shared among the nodes** (`live`, `share`, the cover below) counts a node
  once it is heard from: one added and yet to start is in no count, and one still
  copying has not said what it serves, so the cover takes nothing on and hands
  nothing back until it has.
- **Said twice**, by one member or two, a change is made once. While one is in
  progress a change to other members is refused: ask again once it is done.
- **A removed node** that still runs takes no part: `health().member` is false,
  `serving()` with it, and the log says to stop it. It does not open again over its
  files (nothing is emptied on the word of a `node_id`); to bring that machine back,
  start it as a new node, under an id never used, over an empty directory.
- **One shard.** The host founds and keeps a cluster of one shard, every node
  holding every event. A cluster cut into shards is changed through
  `Node::change_topology` (§6).
- **Founded with one node.** A node opened with one address in `peers` reads its
  own writes without a consensus round, and waits for no peer. Once it has members
  besides itself its next start reads through the quorum like any node with peers;
  until that restart it keeps reading locally. Set `linearizable_reads = true`, and
  give it a state directory, from the start on a cluster that begins with one node
  and is to grow.

What stays with the application: starting the new process and giving it its address,
calling `add_node` once, keeping its balancer off the node until `open()` returned,
and whatever it keeps per node besides the events. `examples/bank-axum-cluster`
shows the three calls behind `/cluster/*` routes.

**Work shared among the nodes.** Every node holds every event, but a deployment may
give each node a routing key of its own (`default_routing_key`), so its subscriptions
follow what that node created. The node tells its peers which keys it follows with
its gossip: `Builder::serves(keys)` (left alone, the store's default routing key, or
the events written without one), `Builder::serves_no_key()` for the events without a
key besides. `Cluster::live(within)` lists the nodes heard from lately with what each
said (`LiveNode::serves(key)`); `Cluster::share(within)` is this node's place among
them and `Cluster::share_serving(key, within)` its place among those that follow one
key, as a `Share { index, of }` whose `owns(id)` hashes a work id the same on every
node and in every build (FNV-1a, `shard_of`). None of it goes through consensus: two
nodes that disagree for a moment on who is up do one piece twice or leave it for the
next look, so the work bears that (a claim written through the cluster, a handler
that may run twice).

Gossip tells only what the nodes up say: a node that starts while another is away, or
that copied its store after the other left, never heard that node's key. The keys
the nodes serve are therefore also kept in the store (`evento_cluster::keys`):
`keys::record(&executor, key)` writes a key through the cluster as a one-event stream
of the type `evento-cluster/RoutingKey` (default tenant, no routing key; a key
already there loses its version check, so nodes saying theirs side by side need no
retry), and `keys::known(&executor)` reads the list from the node's own copy. The
list is replicated, copied to a joining node and kept by a backup like any other
event. A subscription sees these events only if it asks for their type; an export of
the whole event table does.

**The key of a node that is away.** With a key per node, the events a node created
wait for it while it is down, and for ever once it is removed: a stream keeps the key
it was created with. `Cluster::cover` has the nodes up take such a key on:

```rust
let covering = cluster
    .cover(executor.local_reads())            // what the subscriptions run on
    .after(Duration::from_secs(60))           // a key this long without a node
    .every(Duration::from_secs(10))           // how often the node looks
    .lease(Duration::from_secs(30))           // how long a holder is in its right
    .own_keys()                               // the node's own keys run from here too
    .subscription("payments", |_key| payments())
    .subscription("mails", |_key| mails())
    .start();
// `covering.covered()`: the keys run now, for a status page.
// `covering.shutdown().await` before `cluster.shutdown()`.
```

Each node writes the keys it serves onto the list above and, every `every`, looks for
the keys on it that no node heard from within `after` serves: they are shared out
among the nodes up that serve a key (`Share::owns` of the key), so each falls to one.
That node takes the key's **lease** and starts a copy of every subscription it was
given, filtered on the key (`routing_key(key)`, applied by the cover). It stops them
once a node that serves the key is heard from again, or another node took the lease.
The events written without a key are not covered for, a node that serves no key takes
none on, and nothing is taken on or handed back while a node heard from has not said
what it serves yet.

**The lease: one node at a time.** Who is up is what each node heard, not something
agreed, so two nodes can each decide a key is theirs. What they agree on is the
key's lease (`evento_cluster::lease`): one stream per key, of the type
`evento-cluster/Lease`, under the key as its id and its routing key. Each event is a
term and names the node that took the key; taking it is a write through the cluster,
which one node wins (#565).

- Every `every` the holder asks the cluster whether the lease is still its own — a
  read barrier, answered only through a majority, with nothing written. Told yes, it
  is in its right for `lease` from the moment it asked. Told another node took the
  key, it stops. Not answered by then (it is cut off, or the cluster is that slow),
  it stops until it is answered again (`cover_lapses`).
- A node that takes the lease from another waits `lease` before it starts: the time
  the node before it may still think itself in its right. A key that had a holder
  therefore changes hands in `after` + `lease`; one never taken is started at once.
- A lease stays with its holder while that node is up and may run the key. The share
  only says who takes a lease that is free: a key covered for does not move when the
  nodes up change, and its node being away is the one thing that makes it move.
- Keep `lease` at a few `every`s (a holder that misses one answer is not out of time
  yet), and the same on every node. A stream holds 65 535 versions: as many terms per
  key.

**A node's own keys.** With `own_keys()` the keys a node serves go through the same
lease: the cover runs the subscriptions on them too, and the application starts none
on them itself. A node that returns takes its key back and starts once the node that
covered for it is done, `lease` later; of several nodes that serve one key, one runs
its subscriptions at a time. Without it a node's own subscriptions start as soon as
the node is up, and overlap with its cover until that one hears the node again. Set
it on every node, or on none.

**Where a node goes on from.** A subscription's cursor is kept in the store of the
node that runs it, under `<key>.<subscription>`. The nodes tell each other how far
these got (#566): every `every`, a node reads the cursors of the keys it serves and of
those it runs, and sends every other node the furthest it knows of each
(`Message::Cursors`) — its own and those it was told, so a node hears of a key from
whichever node is up. A node that stops a key's subscriptions says where they stopped
at once. Before it starts a key's subscriptions, a node moves each cursor forward to
the furthest it heard of (`cover_cursors_moved`), so it does not go through the key's
history. Nothing is agreed, and nothing is written but the node's own cursor.

- What a node heard is in memory: after a restart it learns again from the nodes up
  within an `every`. A node that heard nothing goes on from its own cursor, from the
  key's first event when it has none — as when every node restarted at once and the
  key falls to one that never ran it.
- A node that copied its store (a join) starts the keys it takes on from what it
  heard, like any other.
- The subscriptions an application starts itself on its own keys are read and told
  too, when it gives them to the cover under the same names: their cover goes on from
  where they stopped. The way back needs `own_keys()`: an application that starts
  them itself does so from the node's own cursor, over what its cover handled.

What it asks of the application:

- **Handlers that bear the event in hand when the lease is lost.** A subscription is
  stopped between two events: the handler running when its node's time is up runs to
  its end, however long that takes. What it writes through the cluster then is not
  fenced by the lease, and what it does outside the store (a mail sent, a call made)
  cannot be. The lease counts on the nodes' clocks running at the same pace, as any
  lease does.
- **Handlers that bear an event twice at a change of hands.** A node goes on from
  the last cursor it heard of (below), which trails the node before it by what that
  one handled since: up to an `every` of events when that node died.
- **An `after` above the silences between nodes that are up.** A node reports once
  its journal is flushed, so two idle nodes on a loaded disk may hear nothing from
  each other for seconds. Under `after` a key is taken from a node that is up, which
  stops and, when it runs its own keys from the cover, takes it back: no event is
  handled by two nodes at once, but each such round costs two `lease`s without the
  key's subscriptions. Keep `after` well above that, and above a restart for an
  update: tens of seconds.

**By hand.** Each node needs: its `NodeId`, the membership, a transport bound to its
address, a durable journal, and a local event store. Minimal shape (see
`examples/jepsen-node/src/main.rs`, which keeps its journal and store in separate
directories for the Jepsen nemesis to lose or roll back one without the other):

```rust
let topology = Arc::new(StaticTopology::new(id, all_ids));      // fixed membership
let sink     = Arc::new(TcpTransport::new(id, peer_addrs));     // outbound
serve(listener, inbox_tx);                                      // inbound accept loop
let store    = Arc::new(ExecutorDataStore::new(fjall.clone())); // evento backend
let journal  = Arc::new(FjallJournal::open(journal_path)?);     // durable (see §8)
let node = Node::new(id, topology, clock, sink, store, journal).with_config(cfg);
node.start(inbox_rx);        // inbox loop (consensus)
node.start_recovery();       // periodic recovery + anti-entropy + compaction sweep
let executor = ClusterExecutor::new(node, fjall);                // drop-in evento::Executor
```

- **Durable journal is required for production.** `InMemoryJournal` (for tests, and
  `Builder::journal` in a demo) loses consensus state on restart. Use `evento_fjall::FjallJournal` (`evento-fjall`'s
  `cluster` feature), `evento_sql::SqlJournal` (`evento-sql`'s) or
  `evento_turso::TursoJournal` (`evento-turso`'s). Each of those backends also
  implements `ClusterBackend` under that feature: `open_journal` opens the journal
  **colocated** with the store (same file or database), `empty_for_join` empties the
  store and keeps the journal (§7, [opening a node by joining](#opening-a-node-by-joining)),
  `discard_journal` drops the journal too (§7, a rolled-back journal). A host built on
  the trait never names a backend's tables.
- **App code is unchanged:** `ClusterExecutor` is a drop-in `evento_core::Executor`, so
  `evento::create()/append()`, reads, subscriptions, and snapshots work as usual.
  An event's stored `timestamp`/`timestamp_subsec` is its transaction's agreed
  execution time (milliseconds), the same on every replica — not the writing host's
  clock, so a skewed host cannot reorder an aggregate's versions.
- **The sweep is required, not optional:** besides recovery and compaction, it runs
  the anti-entropy rounds that prove what a node holds, and a node's subscriptions
  only process events below the window it has proven (§5). A node that never sweeps
  (`start_recovery`) never releases events to its subscriptions. A single-node
  cluster needs no proof.
- **Static vs dynamic membership:** use `StaticTopology` for a fixed cluster;
  `DynamicTopology` if you need online membership/shard changes (§6).

---

## 3. Configuration (`NodeConfig`)

`Node::with_config(NodeConfig { .. })`. Defaults target a low-latency LAN; **raise the
timeouts for geo/WAN** deployments.

| Field | Default | Raise when / meaning |
|-------|---------|----------------------|
| `fast_timeout` | 50 ms | Wait for the fast-path quorum before falling back to slow path. Keep ≳ one cross-region RTT for WAN. Also how much longer a recovery's first round waits for the replicas still to answer once a slow quorum has (§7). |
| `collect_timeout` | 5 s | Cap on the later phases (Accept/Read/Apply) and on a recovery's first round, which waits for the answers of a slow quorum (#452). Only bounds a genuinely stuck phase: a round whose quorum the refusals for a higher ballot put out of reach ends at once (§7, a coordinator overtaken), and one short of this node's own answer alone, while its store is still reading or enacting the transaction, waits on past it (`own_store_waits`, #475): a recovery would wait on the same store. |
| `recovery_interval` | 100 ms | How often the recovery/anti-entropy/compaction sweep runs. |
| `recovery_timeout` | 300 ms | A txn unapplied this long is presumed stalled and recovered. Keep well above normal write latency — the journal's fsync tail included: a replica flushes its vote before it answers, so on a disk whose fsync stalls a live write outlasts it. A sweep then leaves the write to its coordinator while its own node's flushes are slow, up to `recovery_patience`; where they are not, it takes the write over (§8, write latency), a round of recovery on top of the stall. |
| `recovery_patience` | 5 s | How long a transaction is left to its coordinator instead of `recovery_timeout` while this node's own journal flushes are slow (#560): one that took a quarter of `recovery_timeout` or more ended within the last `recovery_timeout`, or has been in flight that long (`cluster_journal_flush_seconds`, §5). Only for another node's transaction whose coordinator was heard from since it began and is not suspected by the failure detector: a coordinator that crashed is recovered when the detector says so (`acceptable_pause`), or at the patience's end where it cannot tell; a node recovers its own abandoned transactions at `recovery_timeout` whatever its disk. Counted in `recoveries_held`. At or below `recovery_timeout` (zero) the sweep goes by `recovery_timeout` alone. |
| `anti_entropy_interval` | 250 ms | Pace of the anti-entropy rounds (one peer per round, in turn; while each page of what the node misses brings something in, a round pulls the next from it, up to 16 pages and for one interval). Each round also proves the window a node holds, which both its compaction report and its subscriptions wait for: subscriptions trail the present by about `compaction_margin` plus `(slow quorum − 1)` rounds. Keep it well below `compaction_margin`. |
| `compaction_margin` | 1 s | Lag on the redundancy watermark, and the original coordinator's **deadline**: a node never votes for a coordinator's PreAccept, or its Accept at the transaction's own ballot, for a transaction it never witnessed whose `t0` is older than its clock less this margin (`votes_late`), and tells the coordinator so, which settles the write at once — recovered, and invalidated unless enough replicas hold it after all (`Invalidated`: nothing was written, `writes_invalidated`). `ClusterExecutor` writes it again as a fresh transaction, up to three attempts in all, and answers `WriteError::Unavailable` with the `Invalidated` cause only when the last is invalidated too (#521). A node's own replica is never late for a write the node is still coordinating: alone in its group, its inbox is the message delay, and its vouches never pass a write it coordinates (#466). A recovery past the deadline asks such a node twice: first, it answers that it is late; then the recovery asks it to refuse the transaction for good, when that proves it never committed — one only a minority holds, which the recovery then invalidates — or to vote, when the replies show it may have committed (a replica that accepted it lost its journal, §7). It votes unless the transaction is below its **vote fence**, what it vouched for (§5, `votes_fenced`), so one a slow quorum of its shard held unapplied all along is still decided, however late (#337). A multi-shard transaction a shard never saw is invalidated only past the deadline too, where that shard's replicas can be refused for good (#377): within it they only promise the ballot and wait to be handed its part. Keep it ≥ `recovery_timeout` + 2 × the clock-skew bound + worst-case message delay, so a coordinator's messages and a recovery of a transaction still in flight land inside it. |
| `max_journal_batch` | 128 | Messages drained per group-commit fsync (latency vs. fsync amortization). The applies a batch decides run on the node's applier task, not in the batch: no reply waits for a write to the data store (#475). |
| `max_apply_batch` | 128 | Decided transactions the applier enacts in one write to the data store: the ones ready together share the store's fsync (#530). `1` applies one at a time. |
| `lazy_flush` | 50 ms | How long journal records nothing waits on may stay staged. A batch that leaves nothing to send that waits on the journal (every batch of a write past its vote, on its coordinator since #530 and on the other replicas since #561) is not flushed at once; its records ride the next flush something waits on, or one within this delay. A crash meanwhile loses them as it loses a batch before its flush: the node recovers those transactions from its votes at the restart. `0` flushes every batch. |
| `phi_threshold` | 8.0 | Phi-accrual suspicion level; higher tolerates more latency variance before suspecting a coordinator. |
| `acceptable_pause` | 500 ms | How long a live peer may go quiet beyond its usual heartbeat interval (scheduler stall, slow fsync, loaded host) before suspicion starts to rise. |
| `linearizable_reads` | false | Opt-in linearizable reads (§9) — one consensus round per read. |
| `max_commands` | 100 000 | Backpressure: refuse *new* local writes (`BacklogAtCap`; `WriteError::Unavailable` through `ClusterExecutor`) once the un-compacted backlog hits this (e.g. compaction stalled under a partition, or a peer down with `peer_absence_limit` unset). |
| `peer_absence_limit` | none | Stop waiting for a same-shard peer silent this long: compaction then proceeds without it (§7, down node). Set it well above any restart or maintenance window; a peer given up on while writes went through must rejoin from a snapshot on return. Never leaves fewer than a slow quorum counted. |
| `snapshot_page_events` | 4096 | Most events this node puts in one snapshot page when a joiner bootstraps from it (§7, lost store). |
| `snapshot_page_bytes` | 4 MiB | Byte budget of one snapshot page, command page or anti-entropy reply (a single larger event or command still crosses alone). Keep it far below the transport's 64 MiB frame cap and small enough that a bootstrap does not hold the link for long. |
| `config_defer_step` | 100 ms | Control-plane anti-dueling delay for concurrent reconfigurations. |
| `fence_invalidation` | true | Lets a recovery invalidate a transaction one replica compacted past while the others fenced it or hold it uncommitted. Sound only when every replica fences its votes: during a rolling upgrade from a build without the vote fence, set it `false` until the last node is upgraded. |
| `amnesia_join_timeout` | 30 s | How long a node joining over a lost journal waits for its contact's watermark report to pass its amnesia fence before the join gives up with `FenceNotCovered` (§7, lost journal). Allow `compaction_margin` + three clock skews + a few anti-entropy rounds. |
| `stream_claims` | false | Makes every write that creates a stream also write the stream's **claim**: one more event, of the type `evento-cluster/Claim:<hash of the stream's type>`, under the stream's id and no routing key. Two creations of one stream under routing keys of two shards then meet in the shard of the stream's id, and the second gets a version conflict; without it each shard ends with a stream of that id (#570). Costs one event per stream created, and a second shard in the transaction when the routing key's shard is not the id's. Set it on every node, before the cluster has a second shard: a stream created without a claim is not covered. |

Clock-skew tolerance is on the clock: `HybridLogicalClock::with_max_skew(..)` (default
`MAX_SKEW_MICROS`); keep `recovery_timeout`/`compaction_margin` above it. The node
persists a clock bound in its journal (raised at most once per `max_skew` while it
mints or reports) and a restart starts its clock there, so a node never reuses a transaction id
or ballot across a restart, even if its wall clock stepped back. It also persists its
vote fence (§5, `votes_fenced`) before anything it vouches for leaves it, so the fence
never goes back either; a custom journal that keeps no fence (`Journal::save_vote_fence`
on its default) restarts it at the clock bound less the margin. A restart within
`max_skew` of the last write waits out at most `max_skew`; after a backward step the
node logs that its wall clock is behind its clock bound and its stamps lead the wall
clock until it catches up. Writes fail rather than use an id the bound does not cover
(the journal refused it). A node votes for no transaction whose `t0` lies more than two
skews past its clock (`cluster_votes_future_dated_total`): an honest coordinator's ids
never do, and the bound is what lets a node that lost its journal fence everything it
voted on (§7). A node whose clock runs further ahead than the bound gets no votes for its
writes until the others' clocks catch up.

---

## 4. Security (inter-node TLS)

Inter-node traffic is plaintext by default (fine for a network that is the nodes' alone).
Between regions, or on any network shared with others, give every node a certificate
and say where it is in the settings; the host does the rest:

```toml
[cluster.tls]
ca = "/etc/cluster/tls/ca.crt"      # the authority every node's certificate is issued by
cert = "/etc/cluster/tls/tls.crt"   # this node's certificate (and intermediates)
key = "/etc/cluster/tls/tls.key"    # its private key
```

The three files of a `kubernetes.io/tls` secret as cert-manager fills it. The same section
on every node, each over its own files; set on every node or on none (a node with TLS and
one without do not hear each other, and each says so). A certificate the application holds
otherwise goes to `Cluster::builder(store).tls(NodeTls::from_pem(ca, cert, key)?)`.

**Who is let in.** Every connection is mutual TLS, and a node is **who its certificate
names**: the certificate must be issued by the authority and be valid for the host (a DNS
SAN) or the address (an IP SAN) the node has in `peers`. A node dialling a peer checks the
peer's certificate against the name it dialled, as any TLS client does; a node dialled by a
peer is told which node it is and checks its certificate against the name it would dial
that node at, then stamps that id on everything the connection carries, whatever the frames
claim. So a certificate of the authority's lets a machine in as the nodes it names and no
other, and anything without one is refused in the handshake. One certificate valid for
several nodes' names (a wildcard, one Certificate for a whole StatefulSet) lets any of them
speak as another: issue one per node where that matters. A node known under two names (one
inside its region, one from the others) carries both in its certificate.

**A node added while the cluster runs** (`Cluster::add_node`, §2) needs a certificate of
the same authority for the address it is added with, and nothing else: the members are
handed its address, which is all they check it against.

**Renewal.** Replace the files on the node: it reads them again every few seconds and makes
its next connections with what they hold; the connections it has stay. No node is
restarted, the renewed one included. Files caught half replaced (the certificate without
its key yet) leave the node on the certificate it has, with a warning, until they go
together. The authority is changed the same way: list the old and the new one in every
node's `ca` file, renew each node's certificate under the new one, then drop the old one.

**A wrong file is not a node that is away.** A link a certificate keeps down is said apart,
in the log when it begins (`the link to a peer is refused, and the peer is not away`) and
in `cluster.health().peers[i].refused`:

| `refused` | Meaning | Look at |
|---|---|---|
| `PeerCertificate(why)` | this node does not accept the peer's certificate (another authority, expired, another node's name) | the peer's files; this node's `ca` when it says so of every peer |
| `OwnCertificate(why)` | the peer does not accept this node's | this node's files when every peer says so |
| `NotKnown` | the peer has no address for this node | a node not added yet, or added a moment ago |
| `Handshake(why)` | the handshake failed otherwise | a peer in clear among nodes over TLS |

A connection refused before it said which node it is (a certificate of no authority this
node trusts, dialling in) is logged with the address it came from, at most twice a minute;
the same node is named when this node dials it.

**By hand.** The host builds this from `TcpTransport::with_tls_named(id, peers, tls)` and
`serve_tls_named(listener, inbox, tls, transport)` over one `NodeTls`. A deployment that
would rather hand every node the others' certificates pins them instead:
`serve_tls_verified(listener, inbox, acceptor, peer_certs)` with
`TcpTransport::with_tls(id, peers, TlsClient::new(connector, name).with_peer_certs(pins))`
binds each connection to the `NodeId` whose pinned leaf it presents (`tests/tls_cluster.rs`).
Pinned, a renewal or a new node is a new map on every node.

**The application's own channel.** What the nodes of an application say to each other
besides the store's traffic (HTTP between them, say) can go over the same certificate
rather than a shared secret. Build the `NodeTls` yourself (`NodeTls::from_files(&settings)`),
hand a clone to `Cluster::builder(store).tls(..)`, which follows the files, and keep one:
`tls.acceptor()` and `tls.connector()` are what the node accepts and dials with, as last
read, and `.config()` of either is the rustls configuration an HTTP server or client takes
(`evento_cluster::tls::tokio_rustls` is the version they are of). After a renewal the
configuration is another `Arc`: take it at each connection, or build the client again when
`Arc::ptr_eq` says it changed. The acceptor lets in any certificate of the authority's;
`evento_cluster::tls::names(presented, &addr)` checks which node it names, as the store's
channel does.

---

## 5. Monitoring

**Metrics.** `node.metrics()` returns a `MetricsSnapshot`; `to_prometheus()` /
`to_prometheus_labeled(&[("node", id)])` render the Prometheus text exposition format.
Serve it on an HTTP endpoint (see `bank-axum-cluster`'s `/metrics`). Counters:

| `cluster_*_total` | Watch for |
|------------------|-----------|
| `writes_committed` / `writes_conflicted` | throughput; a high conflict ratio = contention on the same aggregate/version. A write a recovery invalidated counts as neither (`writes_invalidated`). |
| `fast_path` / `slow_path` | a rising `slow_path` share = conflicts or an electorate that can't form a local fast quorum (check placement/latency). |
| `recoveries` | should be ~0 in a healthy cluster; sustained > 0 = a coordinator is flapping/dead. |
| `recoveries_held` | transactions past `recovery_timeout` a sweep left to their coordinator because this node's own journal flushes were slow (`recovery_patience`, §3), each counted once. > 0 = the disk stalls: read it with `cluster_journal_flush_seconds`. With `recoveries` at rest beside it, the writes were slow and nothing was wrong with their coordinators. |
| `late_votes_asked` | recoveries that asked the replicas past a transaction's deadline to vote for it, every replica not heard from being suspected by the failure detector (#584). A write that reached its peers later than `compaction_margin` after it was minted — its coordinator's disk stalled in between — is refused by them as late; with a node down its coordinator alone holds it, and it is decided on the late replicas' votes instead of waiting for the node to be back. > 0 with a node down = writes outlive `compaction_margin` on their way: read it with `cluster_journal_flush_seconds`. |
| `compactions` | should advance over time; **flat** = compaction stalled (a partitioned/behind peer holds the watermark) → backlog grows toward `max_commands`. |
| `watermark_clamps` | reports held back by sync coverage: by more than `compaction_margin`, or by no coverage proven at all — > 0 while a node re-proves its window (post partition-heal/restart — compaction waits for anti-entropy to repair it); **sustained** growth = coverage never accrues (anti-entropy rounds failing) and compaction stays stalled. A report trailing its coverage by an anti-entropy round, as every report in a healthy cluster does, is not counted (#452). |
| `sync_contact_truncated` | anti-entropy contacts found truncated above what this node vouched for (its proven coverage, and everything below its durable vote fence): the window in between can no longer be shipped to it, and anti-entropy cannot repair it — compaction outran repair, a journal was rolled back unnoticed (§7), or an operator compacted by hand. Counted and logged, not acted on (#453): under a layout change a replica that copied its slots is in that position legitimately — it holds everything below the contact's floor while its fence, raised by its own reports alone, lies below it. A gap that is real surfaces at the next apply on the aggregate (`StoreBehind`, below), which does ask for a rejoin. Outside a layout change, any count = look at the node. Never after a healthy restart, whole-group restarts included: what a node vouched for is in its journal, and a peer compacts no further than the reports it heard (#452). |
| `journal_flushes` | group-commit activity; **0 while writing** = the journal can't fsync (see §8). How long they take is `cluster_journal_flush_seconds`, below. |
| `messages_handled` | liveness/traffic. |
| `messages_shed` | inbound backpressure drops; sustained > 0 = a node is overloaded or a peer is flooding. |
| `peers_absent` | shard peers this node stopped waiting for (`peer_absence_limit`); each is a node that was silent for that long. |
| `rejoins_required` | this node must rejoin: a peer told it to, having given it up while writes it never applied were compacted; its own recovery found it holding a transaction its peers compacted past, undecided, which no recovery can decide any more; or its store refused an apply as **behind** its journal — a version more than one past what it holds (`StoreBehind`, #453: an apply the store acknowledged and lost, or a store reopened over an older copy of itself). The node is stale until its host rejoins it (§7) — through `Node::rejoin_contact()`, the peer that compacted past what it holds, or any shard peer for a store behind. |
| `votes_fenced` | votes refused for a transaction this node never witnessed, below its vote fence — what it vouched for (a watermark report, sync coverage, a join's vouch, its subscriptions' stable point) or could vouch for now: typically a recovery by a replica that alone holds the transaction (§3, `compaction_margin`). It never vouches past a transaction a slow quorum of its shard holds unapplied, so such a one still gets its vote (#337). Spikes after a partition heals are expected. |
| `votes_late` | votes refused to another node's coordinator older than the compaction margin, for a transaction this node never witnessed (§3, `compaction_margin`); the coordinator is told, and settles the write at once. Spikes after a partition heals are expected; a steady rate means coordinators slower than the margin — their writes are invalidated (`writes_invalidated`), not judged version conflicts. A node's own writes never count here (#466). |
| `dependencies_learned` | decisions this node learned from its peers for a transaction it never witnessed, but a command committed here waited on (missed while it was cut off or restarting). Counts after a partition heals are expected; it keeps a stalled execution from waiting on anti-entropy for a transaction no replica can apply yet. |
| `orphan_judgments_deferred` | invalidations of a dependency no replica holds that this node put off (#447): before invalidating one, it reads the acceptors' state, and an epoch above the one it installed was accepted — the dependency may have been planned under a layout larger than the one the refusals were counted against — or too few acceptors answered. The next sweep tries again, once the epoch is installed here. A few while a node catches up on a layout change are expected; **steadily rising** = the node cannot install the epoch (its metadata fetches go unanswered) or hear a majority of the acceptors. |
| `votes_future_dated` | votes refused for a transaction dated more than two clock skews past this node's clock: its coordinator's clock runs beyond the skew bound (§3). Any count = a clock out of bounds; fix its time source. |
| `amnesia_fences` | times this node opened joining over an empty journal and fenced itself (§7, lost journal). |
| `amnesia_joins_refused` | joins over a lost journal that found no contact vouching past the fence (`FenceNotCovered`, nothing installed). A few while the contact's report catches up; **steadily rising** = a transaction below the fence no replica can decide any more (§7). |
| `founded_apart` | times this node found itself of another group than enough of its peers that the rest cannot make a quorum: its store is not the one their group was founded over (§8, #541). Any count = the node stopped: found it again over the group's store, or delete its journal and store and open it joining. |
| `journals_rolled_back` | times a peer found this node's journal rolled back to an older copy at its open, or found it reporting from another journal than the one it ran under — a fresh journal under a known node id (§7, #453). Any count = the node stopped: delete its journal and store, and open it joining. |
| `config_votes_withheld` | config-Paxos promises and accepts this node withheld: it lost a journal under its node id, and abstains from config Paxos until it restored its votes (§7). **Still rising** long after its join = it cannot hear a majority of the voting acceptors (a partition, or too many acceptors lost their journals at once). |
| `config_votes_restored` | times this node, back over a lost journal, read a majority of the other acceptors' state and voted in config Paxos again (§7). One per loss. |
| `snapshot_pages` | snapshot pages this node served to joining peers; a joiner pulls one per `snapshot_page_events` / `snapshot_page_bytes` of the contact's store. |
| `command_pages` | command pages this node served to joining peers: a joiner pulls the contact's un-compacted applied commands one page at a time, before its snapshot pages. |
| `joins_partial` | joins of this node that failed after a page was installed: the store holds a prefix no contact can complete, and must be emptied before the next join (§7). Steady > 0 = a contact that cannot read its backend, or a link losing pages faster than the per-page retries cover. |
| `cover_takes` / `cover_hand_backs` / `cover_lapses` | routing keys whose subscriptions this node started (`Cluster::cover`, §2: a key without a node, or its own with `own_keys`), and those it stopped: a node serving the key was heard from again, another node took the key's lease, the lease was not confirmed in time, or one of the subscriptions stopped on its own. Takes less hand-backs is what the node runs now (`Covering::covered`). A take per node stopped is expected; **both rising together** = nodes taking each other for gone and back (`after` too short for the silences between them), or a subscription that keeps failing (see the log). `cover_lapses` counts the hand-backs made because the cluster did not confirm a lease within `lease`: a node cut off from the majority, or a `lease` too short for the cluster's read latency. |
| `cover_cursors_moved` | subscriptions this node started for a routing key from a cursor another node told it, instead of its own (#566). One per subscription at each change of hands is expected; **none while keys change hands** = the nodes do not hear each other's cursors, and each take goes through the key's history. |
| `execution_failures` | data-store applies and commit-condition reads that failed. The transaction is neither marked applied nor acknowledged, and is retried on the next drive (a message, or the sweep). Occasional = transient lock contention; **sustained** = this replica's store cannot take writes (full disk, broken connection), so it falls behind until it can. |
| `own_store_waits` | phases of a write this node coordinated that waited on past `collect_timeout` because the quorum lacked only this node's own answer, and its store was still reading the version condition or enacting the transaction (or the decided ones ahead of it). The write completes in the store's time, and no recovery is started for it (#475). A rising count = this node's store has reads or fsyncs outlasting `collect_timeout` (§8, write latency); look at the disk. |
| `writes_invalidated` | writes this node coordinated that a recovery invalidated: too few replicas held them in time for them ever to commit — they reached the replicas late (`votes_late` on the replicas) or below a vote fence (`votes_fenced`), or never reached them — so nothing was written (#466). Counted here alone: not in `writes_committed` or `writes_conflicted`, nor on either path. `ClusterExecutor` writes each again as a fresh transaction, up to three attempts in all (#521), so the caller gets `WriteError::Unavailable` with the `Invalidated` cause only when all three were invalidated. Each took a recovery longer than it should; a steady rate means coordinators, or replicas' inboxes, slower than `compaction_margin` (§8, write latency). |
| `writes_settled` | writes this node coordinated whose coordination failed a phase — a quorum short at the deadline, a refusal for a higher ballot — and were settled by this node's own recovery (`write settled by recovery` at debug). Each took at least a `collect_timeout`, or a round of recovery, longer than it should; a healthy cluster settles none. |

Histograms, in seconds (#559), with buckets from 1 ms to 10 s
(`evento_cluster::HISTOGRAM_BOUNDS`); in a `MetricsSnapshot` each is a
`HistogramSnapshot` (`count`, `sum()`, `over(bound)`):

| `cluster_*_seconds` | Watch for |
|---------------------|-----------|
| `journal_flush` | the time of each journal flush, the lazy flusher's and the failed ones included: one sync of the journal's file where something was staged (a flush with nothing staged counts near zero). Every vote and acknowledgement waits on one. On a healthy disk the flushes stay within a few milliseconds; **flushes of 100 ms and more** = the disk stalls, and every write on the node waits that much at each step (§8, write latency). Look here first when writes stop for a second or two while `recoveries` and `slow_path` move: both follow a slow disk (#558), and every node whose journal is on that disk shows the same episodes. |
| `store_apply` | the time of each write of the applier to the data store: a batch taken in one write (`applies_batched`) or one transaction, the applies the store failed included. One commit of the store. Where the journal is in the store's database (Turso, SQL) it is the same disk, and the same stalls, as `journal_flush`; slow applies **alone** = the store itself (a checkpoint, lock contention, its own disk). |

As PromQL, the share of flushes over 100 ms:
`1 - rate(cluster_journal_flush_seconds_bucket{le="0.1"}[1m]) / rate(cluster_journal_flush_seconds_count[1m])`.

**Health/readiness.**
- *Liveness:* a simple `200` while the process is up (`bank-axum-cluster`'s `/health`).
- *Readiness* (is this node caught up enough to serve fresh reads?): derive from
  metrics — `recoveries` not climbing, `compactions` advancing, `messages_shed` ~0, and
  the local backend's applied version tracking the cluster. For strict freshness, use
  `linearizable_reads` (§9) rather than a readiness gate.
- *In touch with the others:* `health().peers` says of each peer how long since it was
  heard from (`silent_for`) and whether this node holds a connection to it (`reached`).
  Count a peer in touch when both hold: just back from a partition a node hears its
  peers a moment before it reaches them, as they dial it while it dials them. A message
  for a peer being dialled waits up to 2 s for the connection (`tcp::FRAME_HOLD`), so a
  request asked in that moment is answered when the links are up instead of running
  out `collect_timeout` (#603).
- *A link that stays down:* the node says `peer unreachable` when a dial of a peer
  first fails, with what it met, then `peer still unreachable` every 30 s
  (`tcp::DIAL_SAID`) with the last dial's error, for how long and over how many dials,
  until `peer reachable again`. Each step of a dial has its bound, and the error names
  the one that ran out: resolving the peer's name (5 s), the connect (2 s), the TLS
  handshake (10 s). A connect that is refused or times out is the network, or a peer
  that is down; **a handshake that times out dial after dial is a machine short of
  CPU**: the peer took the connection and did not get to answer. Give the nodes CPU of
  their own (a request, on Kubernetes) before looking at the network (#610).

**Subscription lag.** A node's subscriptions process events below its *stability
watermark*: the present less `compaction_margin`, below any un-applied transaction it
knows, and below the window anti-entropy has proven with enough peers (a slow quorum,
counting itself). A node cut off from part of its peers' writes cannot vouch for them,
so after a start, a restart or a heal its subscriptions wait for a sync round instead
of advancing past events still on their way. Sustained `watermark_clamps` growth
means those rounds keep failing, and the subscriptions on that node are stalled.

Suggested alerts: `recoveries` rate > 0 for several minutes; `compactions` flat while
`writes_committed` climbs; `messages_shed` rate > 0; backlog approaching `max_commands`;
`execution_failures` rate > 0 for more than a few seconds.

---

## 6. Scaling (membership & re-sharding)

A node opened through `Cluster::builder` changes its members with
`Cluster::add_node`, `remove_node` and `replace_node` (§2, "Changing the members"),
which run the sequences below; what follows is the node's own interface, and what a
change does underneath.

Requires `DynamicTopology`. Membership changes are decided by a durable, replicated
metadata log (config-Paxos); concurrent reconfigurations converge without a leader
(distinguished proposer + yield). A layout must have at least one shard, no empty
shard, and every node in exactly one shard (`validate_layout`): `change_topology`
refuses anything else before a vote, and a node never installs it.

- **Add a node:** start the new process (with `start_recovery`) and `begin_join()` it
  (it buffers consensus messages), drive `change_topology(epoch, new_layout)` from any
  current member, then, once that returns, call `join(contact)` on the new node with a
  contact of its shard. The new node may not have installed the new epoch yet: `join`
  fetches it from the contact and waits, failing if the node is still no replica after
  a few `collect_timeout`s. A node the change gave slots to copies them while the change
  drains, and its `join` then returns `Ok(0)`: call it either way. A replica that is
  still joining when a change gives its shard more slots — an addition installed at
  once whose `join` failed partway — copies nothing until it joins (#446): the change
  waits for its join, then its copy. Finish the join (over an emptied store after a
  `PartialSnapshot`, below) and the change goes on. (See `tests/membership.rs`,
  `tests/transitions.rs`, `tests/resharding.rs`.)
- **Remove a node:** `change_topology(epoch, smaller_layout)`; the smaller cluster keeps
  serving, once the change drained the writes in flight on the node's shard (below).
  Reconfiguration survives the coordinator crashing mid-change (another node
  completes it via `recover_topology`, and the recovery sweep) and works after founders
  have left (the acceptor set tracks current membership).
- **Replace a node** (a dead one included): one change, `change_topology(epoch,
  layout)`.
- **Re-shard:** add or remove shards, or move a node to another shard, with one change.
  Keys map to 4096 slots, and the layout's slot table maps slots to shards: a change
  rebalances it, moving only the slots a new shard needs or a removed one leaves (a
  split from two shards to three moves a third of the slots). Every node that gains
  slots copies their events while the change drains, from a replica that held them:
  plan for the copy's time on top of the drain. A node drops the slots a change takes
  from it once the change installs (`Executor::delete_stream`, stream by stream: watch
  `cluster_streams_dropped_total`), and before copying a slot it gains, drops whatever
  it still holds for it — so a change may give a node back slots it replicated before
  (a merge after a split, a replica moved back). A node restarted over its journal
  drops again what it had not finished dropping, and replays no write of a slot it
  lost into its store (`cluster_applies_not_owned_total` counts the applies that left
  such events out). With a slot it lost go the votes the node still held on its keys
  for writes that never completed (`cluster_votes_forgotten_total`): kept, one would
  pin the node's watermark report for good, and with it the next change that waits
  for that report. A node that gains slots copies their events with their original
  stamps: its own subscriptions do not see them if they already read past those
  stamps (below).
- **What a change does with writes in flight.** Every transaction is voted on and
  recovered under the layout it was coordinated under. A change that only adds a node
  to a shard installs at once, and writes go on — unless the shard gained another node
  at once before and no transition drained it since (#643). Any other change —
  removing or replacing a node, adding two at once, moving slots or nodes between shards
  — takes two epochs (two removals at once in a row could leave a write in flight from
  before them without a read quorum of the replicas that stay): a *transition* keeps the old layout live
  while the writes in flight on the keys it moves drain, and the nodes that gain slots
  copy them; then the next epoch installs the new layout. Meanwhile, writes to the
  moving keys fail with `TopologyChanging` (`WriteError::Unavailable` through
  `ClusterExecutor`): plan for about `compaction_margin` + two clock skews + a few
  `anti_entropy_interval`s — about 2 s with the defaults — plus the tail of the
  copies. Before it proposes the change, `change_topology` has every node that
  gains slots copy them while writes still flow (a *pre-seed*, up to
  `preseed_timeout`, 10 s by default: raise it for a large range), so the copy under
  the fence brings only what landed since, from the sources' stable point on. A
  gainer that does not answer in time does not hold the change back: the fenced copy
  brings its slots whole. Watch `cluster_preseed_events_total` against
  `cluster_range_copy_events_total`. A pre-seed for an epoch another change took
  — the activation of a transition in progress, usually — ends, and what it
  brought in is dropped (`cluster_copies_voided_total`); the change, if it is
  proposed again, pre-seeds again. A node that gains slots in a transition in
  progress declines a pre-seed for a change proposed meanwhile
  (`cluster_preseeds_declined_total`): it keeps what it copied for the
  transition, and the change, if it wins, copies its slots under the fence.
- **Subscriptions on a node that gains slots.** The copied events keep their
  original stamps, and a subscription reads forward from a stamp cursor: one on the
  gainer that already read past those stamps never sees the gained history (writes
  after the activation are stamped above it, so the gap is the history alone). The
  node warns at each copy (`copied history lies below this node's stable point`) and
  counts the events in `cluster_copied_below_stable_total`. A projection on that node
  that must hold the gained range is rebuilt, or its cursor rewound below the lowest
  copied stamp (the log line gives the range) and run again. Today a subscription
  that must see every key runs on a single-shard cluster, where no node gains slots;
  this is settled with cross-shard subscriptions (#374). The
  transition is driven by the recovery sweep's watermark gossip, anti-entropy and
  copies: run `start_recovery` on every node, new ones included. It waits for a slow
  quorum of every shard, for every node that gains slots, and for every node that
  keeps a slot the change moves (a replacement's other replicas). A dead node the new
  layout drops does not hold it back, with the default `peer_absence_limit` too; a
  dead one it gives or keeps slots does: replace it too, with another change.
  `change_topology` returns once the new layout is
  installed, or fails after a while, leaving the sweep to install it. While a
  transition drains, a change to another layout replaces it, and a change back to the
  live layout cancels it.
- A change must be for the next epoch: `change_topology` refuses one that skips an
  epoch.
- A `join` goes through a replica of the joiner's own shard only.

---

## 7. Recovery & failure handling

- **Automatic:** `start_recovery()` runs a sweep that (a) takes over any transaction
  stalled past `recovery_timeout` or whose coordinator the phi-accrual detector
  suspects (past `recovery_patience` instead while the node's own journal
  flushes are slow, §3), and first any stalled one its read waits on, (b) pulls committed
  transactions a peer missed (anti-entropy), and (c) compacts redundant state. A
  healthy cluster recovers nothing. A recovery's first round waits for the answers
  of a slow quorum of the shards it asks — up to `collect_timeout`, like every
  later phase, asking the replicas yet to answer again every `recovery_interval`
  under the same ballot, so a partition healed meanwhile is used at once — then
  `fast_timeout` more for the rest (#452): a replica flushes its promise before it
  answers, and a round that gave up at `fast_timeout` decided nothing on a cluster
  whose disks take longer, while leaving a higher promise on the replicas that
  answered late. `recovery quorum not reached for shard N` is
  the error of a round too few replicas answered; `transaction unknown to recovery
  quorum`, of one that a quorum answered without any of them holding the
  transaction.
- **Restart a crashed node:** rebuild the `Node` against the **same durable journal**
  and call `node.recover_state().await?` *before* serving — it restores the replica
  (status/ballots/decision), replays committed transactions into the data store, and
  restores the metadata-log/acceptor state and redundancy watermark. Then
  `start()`/`start_recovery()`. Build a `DynamicTopology` as at the first start, with
  the same start epoch and layout: the metadata log the journal holds brings it to the
  epoch the node had installed, a transition in progress included. Built at a later
  epoch, over the layout decided for it, the node replays the journal's entries at and
  below that epoch too (#455), and comes back the same: the transition in progress at
  that epoch under the fence it journaled, the point the live layout became live at,
  the ended fences and the activations' floors. Built over another layout than the one
  decided for that epoch, it warns and keeps the built one. In-flight
  transactions resume via the sweep, and anti-entropy catches the node up. A replayed transaction the store neither holds
  nor can take — it lost the write (§8), or misses an earlier one the journal never
  recorded — is handed back decided but un-applied and applied again once what
  precedes it is in place. The sweep retries that apply, and never takes the
  transaction over: its peers may have compacted past it, and the node holds
  their decision (#351). (See `tests/restart.rs`.) Over a journal that holds
  something, in a group of more than one node, the node first asks every other node
  to confirm the journal is no older copy of itself (#339, below): until a slow
  quorum of its shard, itself included, confirmed it, and every other node answered
  or `collect_timeout` passed, it buffers consensus messages, refuses writes
  (`OpenUnconfirmed`), and mints, votes and vouches for nothing (`Node::confirmed()`).
  A node whose peers are down stays unconfirmed until enough of them are back; a
  full-cluster restart confirms every node, each answering the others from the marks
  its own journal kept.
- **Whole-group restart** (every node stopped, then every node started — or a cold
  copy of the whole group restored, §8): nothing to do but the above on each node.
  The nodes confirm one another within a round trip of the last one starting. Each
  node's sync coverage starts over, so its reports are clamped (`watermark_clamps`)
  and compaction waits until its first anti-entropy rounds re-prove its window —
  about a second, not minutes. The transactions in flight at the stop are decided
  by the sweep. What a node vouched for before the stop is in its journal: a peer
  whose floor is above its own is no divergence (`sync_contact_truncated` stays 0,
  #452). A tail of slow writes longer than a few seconds after the restart is the
  disks, not the protocol: the restarted processes (and whatever else restarts with
  them — read models catching up, a WAL checkpoint) load the disk, and the journal
  flushes every vote waits on stall with it (§8, write latency).
- **A write the caller abandons** (a client that hung up, a `timeout`) is not undone:
  its coordinator may already have reached the replicas. The node stops coordinating
  it, and the transaction is finished by recovery, like one whose coordinator
  vanished. A retry is a new write: if the abandoned one committed, the retry loses
  the version condition — unless it carries the very same events (same ids and
  payloads), which then read as already applied: the retry commits, changing
  nothing.
- **A coordinator overtaken by recovery:** a node can take over a write whose
  coordinator is alive but slow or wrongly suspected, or which reached it late. The
  coordinator's own rounds then fail — and end as soon as the replicas yet to
  answer can no longer make the quorum: a PreAccept or Accept the replicas a
  recovery took over refuse (`Nack`) is not waited out for `collect_timeout`
  (#452), while a quorum that still accepts at the coordinator's ballot commits
  the write whatever one replica promised — but the write
  may still commit. Before `Node::write` reports such a failure, the coordinator
  waits for the recovery that outbid it to land its decision here (where it holds
  the transaction, as a replica of its shard; a second recovery racing the first
  was itself load), failing that recovers its own transaction, or failing that
  waits for it to apply locally, and
  returns the outcome the cluster decided. An error from `write` therefore means the
  outcome could not be established, not that a decided write was lost. No replica
  compacts a transaction while its coordinator is still settling it.
- **Multi-shard transactions** (`ShardedTopology`, a write spanning shards) carry
  their **route** — every key they touch — on PreAccept/Accept/Commit and on
  recovery (`Message::Routed`), and each replica journals it with the command
  (`Journal::save_route`). A recovery therefore hears from every shard the
  transaction touches, waiting up to `collect_timeout` for a slow one rather than
  deciding on the shards that answered first. A replica that never witnessed the
  transaction promises the recovery's ballot and, handed its shard's part from a
  holder's report, votes for it — past the coordinator's deadline
  (`compaction_margin`) only once the recovery asks it to, as for a single-shard
  transaction (#337, #377). If a slow quorum of some shard never witnessed the
  transaction (its coordinator died mid-broadcast), it never committed: past the
  deadline, the recovery has that shard's replicas refuse it for good and
  **invalidates** it — every replica records it aborted, and a write still
  waiting on it comes back invalidated (`Invalidated`), never as a version
  conflict (#466): `ClusterExecutor` writes it again (#521). Fewer refusals do the same beside a replica of that shard that lost
  its journal and a holder that never accepted the transaction: no quorum could
  have committed it, and none can ever vote for it (#386). A recovery that cannot hear a slow quorum of every route shard decides
  nothing and the sweep retries — a multi-shard transaction whose coordinator died
  waits for the shard's replicas to come back rather than guessing. A replica's
  promise and refusal are journaled (`Journal::save_promise`), so after a restart it
  still refuses the original coordinator's late PreAccept. A shard can
  compact a transaction its other shards have not applied yet (each shard's
  watermark is its own), so compaction keeps a small **decision record** of every
  applied multi-shard transaction (`Journal::save_decision`, journaled before the
  truncate that deletes the command): a recovery on another shard learns the
  decision from it. A record is dropped once every replica of every other shard the
  transaction touched reports a watermark above it. A replica of such a shard that
  never reports again (down for good) keeps that shard's records on its peers in
  other shards until it is removed from the topology (`change_topology`); a joiner
  does not import records, since its shard peers still hold them. Single-shard
  traffic is unchanged on the wire. **Rolling upgrade:** a node predating routes
  sheds routed frames, so a multi-shard write needs a slow quorum of upgraded nodes
  in every shard it touches while the upgrade is in progress; single-shard writes
  are unaffected. A custom `Journal` that does not implement `save_route` /
  `save_promise` / `save_decision` loses them on restart (the fjall and SQL journals
  implement them, in their existing keyspace/tables — no migration).
- **Down node:** with `f+1` survivors, writes continue; the down node catches up on
  return. Lose more than `f` and writes block (by design — no split-brain) until enough
  return.
  A down node also holds compaction back: peers compact only below the minimum
  watermark every shard peer has reported, so the backlog grows until it returns
  (watch it against `max_commands`) — unless `peer_absence_limit` is set. Then a
  peer silent that long is **given up on** (`cluster_peers_absent_total`, a warning
  names it) and compaction proceeds below the minimum of the peers still heard
  from; a node never gives up so many peers that fewer than a slow quorum stay
  counted, so a stranded minority keeps waiting. Back, the absent node is counted
  again as soon as it reports a watermark above everything compacted past its last
  report (it was merely quiet, or down while nothing was written). If writes it
  never applied were compacted meanwhile, every message it sends is answered with
  `Message::Rejoin` instead: it logs an error, drops every message, refuses writes
  (`RejoinRequired`; `WriteError::Unavailable` through `ClusterExecutor`) and stays
  like that until its host rejoins it. A node opened through `Cluster::builder` does
  the rest itself: it marks its store (`<state_dir>/rejoin`, keep the journal), logs
  that the node must be restarted, and its next open copies the store from a peer.
  By hand: watch `Node::rejoin_signal()` (or poll
  `rejoin_required()`); when it turns `true`, `retire()` the node, abort **and await**
  its inbox loop and recovery task (the handles `start` and `start_recovery`
  returned), so nothing touches its store or journal any more, discard its event
  store — **keep its journal** — and open it by joining over that journal
  ([below](#opening-a-node-by-joining)), listing `Node::rejoin_contact()` first among
  the contacts: the peer that told it
  to rejoin (or that its recovery found compacted past a transaction it holds)
  compacted past what it holds, so joining through it drops everything
  below that floor, where a contact whose floor lags could leave the node holding a
  transaction the others compacted past (and have it told to rejoin again). The bound a given-up peer must
  report above is persisted (`Journal::save_rejoin_bounds`), so it holds across a
  restart of the node that gave it up — and across its own rejoin: a node joining
  over its kept journal through a contact it still holds under a bound first asks
  that contact to prove it holds what was compacted (a `Message::Rejoin`; a contact
  that caught up answers with its report at once, a round trip). It copies nothing
  from a contact that cannot: that one is told to rejoin, and the join fails within
  `collect_timeout`, so the host goes on to its next contact. A rejoin streams the snapshot in pages
  (`snapshot_page_bytes`), so a node of any store size can be given up on and
  rejoined. The rejoined node is counted again from its first report, at any store
  size: the
  contact vouches for the state it copied. While the joiner pulls pages, the contact
  holds its own watermark report at that vouch, so the shard's compaction pauses
  for the length of the join (it resumes on the joiner's first report, or a few
  `collect_timeout`s after its last page request if it gives up); size
  `max_commands` for the writes a join of your largest store spans.
- **Node back with a lost store** (new disk, deleted file, a store restored from a
  backup older than its peers' compaction), its journal intact: anti-entropy can
  ship only the commands peers still hold, and the compacted prefix never comes
  back — the `sync contact truncated above this node's proven coverage` warning
  names this case. Empty the store, **keep the journal**, and open the node by
  **joining** instead ([below](#opening-a-node-by-joining)): it recovers the
  journal without replaying it into the store, installs a contact's data-store
  snapshot page by page, adopts and persists its floor, replays the traffic
  buffered meanwhile, and applies again what it had applied that the contact had
  not. The journal keeps the node's votes, recovery promises, config-Paxos
  promises and clock bound, so the rejoined node never votes against them. When
  the store and journal share a database (one SQLite file through `evento-sql`, or
  Fjall through `FjallJournal::from_database`), empty only the event store:
  `ClusterBackend::empty_for_join` does exactly that on every local backend (with
  `evento-sql`, its `event`, `snapshot` and `subscriber` tables go; the `cluster_*`
  tables are the journal, and stay). Kept in files of their own (the events in one
  SQLite file, the journal through `SqlJournal` in another), the store goes with its
  file and the journal stays. Contacts are tried in order; one
  that is itself joining does not answer. Join only over an empty store (`join`
  refuses otherwise): a page that overlaps existing events is skipped whole as an
  idempotent re-apply, which would leave a gap. For the same reason a join that
  fails after a page was installed (a contact that cannot read its backend, a link
  that keeps losing pages) is not retried on the next contact: the error carries
  `PartialSnapshot` (`cluster_joins_partial_total`), and the store (not the journal)
  must be emptied before joining again.
- **Node back with a lost journal** (a dead disk that held it, a deleted or corrupt
  journal file, with or without its store): the node forgot the votes, recovery
  promises, config-Paxos promises and watermark reports it made, and the ids it
  minted. Voting again on what it forgot, or on new writes without what it forgot
  among their dependencies, it could split the stores. It comes back **under its own
  node id, by joining** (#312): empty its event store and open it by joining
  ([below](#opening-a-node-by-joining)). Over an empty journal the node sets an
  **amnesia fence**: its wall
  clock plus three clock skews, above everything it voted on, promised or reported
  before, journaled before anything else (`Journal::save_amnesia_fence`; the fjall and
  SQL journals keep it — a custom journal on the default no-op is refused, and such a
  node must come back under a new node id), with its clock floored past every id it
  can have minted (`cluster_amnesia_fences_total`).
  - **The join waits for a contact past the fence.** It asks for a contact's header
    only once the contact's own watermark report passes the fence, and installs
    nothing unless the vouch that comes with the header does too, under the same
    epoch and from the same shard: every write that committed before the loss is
    then in the state it copies, and none that did not can commit any more. That
    takes about `compaction_margin` plus three skews and a few anti-entropy rounds; a
    contact that cannot vouch within `amnesia_join_timeout` fails the join with
    `FenceNotCovered`, nothing installed — open joining again, through it or another
    (`cluster_amnesia_joins_refused_total`).
  - **Until then it takes no part**: it votes on nothing, serves no read and
    coordinates no write (`Joining`; `WriteError::Unavailable` through
    `ClusterExecutor`), as any node still joining (#388). A
    recovery of a transaction below its fence gets `Message::Amnesiac` — it holds
    nothing of it, may have voted for it before, and never will — which lets the
    recovery rule out a transaction only the lost replica could have helped decide
    (a write that reached only a minority while the replica was away). One of a
    transaction above the fence that it does not hold it answers at once as a
    **late** replica would, as does any node still joining (#390): a journaled
    promise and `Late` when asked, a refusal for good (`NotWitnessed`) when the
    recovery asks for one, and a vote only once joined (a `Vote` round waits for
    the snapshot). Buffered until the join, the question would wait on the
    watermark the transaction pins, which the join itself waits on.
  - **Once joined it is an ordinary replica**, and a restart opens it plainly. It never
    votes for a transaction below its fence that it does not hold, and it **abstains
    from config Paxos** under this node id (`cluster_config_votes_withheld_total`)
    **until it restored its votes** (`cluster_config_votes_restored_total`, #338): a
    `collect_timeout` after its fence, it reads every other acceptor's state and
    adopts it, once a majority of all the acceptors among the *voting* ones
    answered — about a `collect_timeout` plus a sweep after the join. Config
    changes meanwhile need a majority of the other acceptors. An acceptor that
    itself lost a journal and has not restored its votes counts for nothing in that
    read, so **acceptors that lose their journals at once** — a majority of them,
    or two of three — never restore: bring those back under new node ids (the
    withheld counter keeps rising on every config change). Losses one after
    another, each restored before the next, cost nothing.
  - **A plain open refuses a lost journal**: `recover_state` over an empty
    journal and a store that holds events fails with `LostJournal`
    (or `LostJournal { join_pending: true }` after a join over a lost
    journal that never completed) — empty the store and open joining. A cluster of a
    single node is exempt: no peer holds its votes, and it reopens over its store.
  - **What the node cannot tell**: an empty journal over an empty store, opened
    plainly, is a fresh replica (its first open leaves its clock bound in the journal,
    so the journal is never empty again while the store holds anything). A host that
    lost a node's journal *and* store must therefore know, from elsewhere, that it
    was a member, and open it joining — or bring the node back under a new node id,
    as before: remove the old id from the topology (`change_topology`) and add the new
    one, which joins with an empty store and journal.
  - **Decided below the fence**: a transaction still undecided at the loss — accepted
    by the lost replica and by fewer than a slow quorum of the others, its coordinator
    gone — needs the vote of a replica that never saw it, however long ago its
    compaction margin passed. That replica never vouched past it: the replicas holding
    it unapplied, the lost one's last gossip included, keep their shard's applied floor
    below it, and no replica hands out sync coverage past that floor (#337). A recovery
    gets its vote and decides the transaction, and the join goes through. One no
    quorum could have committed in some shard, and too few replicas could ever vote for
    in some other, is invalidated — the proof may be split across the shards of a
    multi-shard transaction, a commit needing a quorum of every shard (#451). One only the
    lost replica held, which a write committed with as a dependency, is invalidated by
    the replicas that wait on it: past its deadline nothing can vote for it, so it never
    committed. They prove it under every layout it may have been planned under — after a
    replica was added to their shard at once, the replicas it had before must refuse it
    too — and a node that does not know those layouts (its `DynamicTopology` was built
    past epoch 0) leaves it to its holders instead (#443). The layout it installed must
    also be the newest decided: it reads the acceptors' state first, and an epoch above
    its own accepted anywhere puts the invalidation off until it installs that epoch
    (#447, `orphan_judgments_deferred`).
  - **Stuck below the fence**: one case can still never be decided — a transaction
    whose lost replica voted for it only in a recovery and lost its journal before its
    next report showed it holding the transaction. (A **multi-shard** transaction of
    the decided shape is decided too: the routed recovery hands the late replica its
    shard's part, #377.) The join then never finds a contact past its fence
    (`cluster_amnesia_joins_refused_total` keeps rising), and the transaction holds
    compaction back; bringing the node back under a new id leaves it just as
    undecided.
  - **Assumes** the host's wall clock did not step back across the loss by more than
    the skew bound (NTP), and that every clock stays within `max_skew` of the others
    (a node votes for no transaction dated past its clock's bound, §3).
- **Node back with a rolled-back journal** (restored from a backup or a VM snapshot, or
  a disk that lost writes it had acknowledged): its peers catch it at its open (#339).
  Every watermark report carries the node's **durable mark** — its journaled clock
  bound and vote fence, which only rise, and the journal's **identity**, the moment
  it was first opened (`Journal::save_born`, #453) — and every node keeps the highest
  it saw from each peer, journaled with its reports. Reopened over a journal below the
  mark a peer saw, the node is told so (`RolledBack`) and stops taking part:
  `Node::rolled_back()` and `rolled_back_signal()` turn on, writes fail with
  `JournalRolledBack`, and `cluster_journals_rolled_back_total` counts it. **Retire it,
  delete its journal and its store**, and bring it back as above (lost journal). A
  node opened through `Cluster::builder` marks its store for that
  (`<state_dir>/rejoin`, `discard-journal`) and logs that it must be restarted; the
  next open discards the journal, empties the store and joins.
  - **Another journal under the node's id** is caught the same way, at its first
    report (#453): a node started plainly over an empty journal and store takes
    itself for a fresh replica and asks nobody, but its mark names a journal its
    peers never saw under that id, of the same life — a bound and a fence, both
    cut from the wall clock, could not tell it apart. It happens when a directory
    is emptied and the node started again while a process of that id still
    serves over the deleted files (timada's load test, #453): two processes
    under one id, the orphan holding the group's history and the newcomer none
    of it. The newcomer is stopped; find and stop the orphan. Never run two
    processes under one node id; a journal that locks its files (fjall) refuses
    the second, one that does not (SQLite over deleted files) cannot.
  - **A store behind its journal** — the files a node reopened over hold the
    journal but not every apply it made (a store that acknowledged before it
    persisted, an older copy of the store beside the journal) — is caught at the
    next apply on an aggregate with a hole: the store refuses a version more than
    one past what it holds (`StoreBehind`), nothing is served over the hole, and
    the node asks to be rejoined (`rejoins_required`, through any shard peer).
    An anti-entropy contact found truncated above what the node vouched for
    (`sync_contact_truncated`) is only a sign of it: a replica that copied its
    slots under a layout change is in that position too, holding everything.
  - **What escapes it:** a copy that lost only what the node did after the last
    report its peers heard — about a sweep (`recovery_interval`); a copy taken before
    the node first journaled its vote fence, which a restore puts back at the clock
    bound less the margin, that lost only what followed the bound's last rise (two
    clock skews at most); and any copy when the journal keeps no clock bound
    (`Journal::save_clock_bound` on its default; the node logs it at open). So
    `fsync` must stay honest (§8), and a journal is never restored on purpose.

### Opening a node by joining

A node that rejoins, or comes back with a lost store or journal, is built over its
kept (or empty) journal and an **empty** event store, and opened by joining instead
of `recover_state`. `Cluster::builder` does this whenever the store is marked
(`RejoinMark`: by the host itself, or by `Cluster::mark_for_rejoin` for a lost
store), emptying the store through `ClusterBackend::empty_for_join` first; the mark
stays when the copy fails, so the next open tries again. By hand:

```rust,ignore
let node = Node::new(id, topology, clock, sink, store, journal).with_config(config);
node.recover_state_for_join().await?; // the journal, without replaying it into the store
node.begin_join(); // before the inbox loop: nothing is processed ahead of the snapshot
let inbox_task = node.start(inbox);
let mut outcome = Err(anyhow::anyhow!("no contact to join through"));
for &contact in &contacts {
    outcome = node.join(contact).await;
    match &outcome {
        Ok(_) => break,
        // Part of the snapshot is installed: another contact's pages would overlap
        // it and be skipped, leaving a gap. Stop here.
        Err(err) if err.is::<PartialSnapshot>() => break,
        // FenceNotCovered, an unreachable contact, a contact itself joining: next.
        Err(_) => {}
    }
}
if let Err(err) = outcome {
    inbox_task.abort();
    let _ = inbox_task.await;
    // Retry later; after a PartialSnapshot, empty the store first (keep the journal).
    return Err(err);
}
let recovery_task = node.start_recovery();
```

To rejoin a node that is running (told to rejoin, or a store found lost), first
`retire()` it, abort and await `inbox_task` and `recovery_task` — once both
returned, nothing touches its store or journal — then empty the store and open it as
above. A retired node mints nothing more: a clone the application still holds fails
to write with `NodeClosed` (`WriteError::Unavailable` through `ClusterExecutor`), so it
can never mint an id the reopened node mints too.

**Sizes.** A join pulls the contact's un-compacted commands as `CommandPage`s and
then its log as `SnapshotPage`s, each of at most `snapshot_page_events` /
`snapshot_page_bytes` (4096 / 4 MiB), far below the transport's 64 MiB frame cap, and
an anti-entropy reply is bounded the same way (a peer back from a long partition
repairs its backlog over several rounds, its proven coverage trailing what is still on
its way), so a store of any size — and any backlog — can be bootstrapped and repaired,
a page at a time. A frame over the cap is shed and counted (`messages_shed`, with a
warning) instead of being handed to the codec, whose refusal would tear the connection
down and take the frames batched with it. (A write that fails on a stale connection —
the peer restarted — is retried once over a fresh one.) The one unit no page can split
is a single transaction: `Node::write` refuses one whose events weigh more than
`MAX_COMMAND_BYTES` (half the frame cap) with `CommandTooLarge` (`WriteError::Unknown`
through `ClusterExecutor`) — split it into several writes.

---

## 8. Durability & backups

- **Quorum durability:** a write is durable once `f+1` nodes have fsynced it. A single
  node's journal is not a single point of failure.
- **Per-node durability — group commit:** `stage` + one `flush` (fsync) per batch. If a
  flush **fails** (disk error/full disk) the node *withholds* that batch's acks — it
  never claims durability it doesn't have — so a node that can't fsync stops acking
  (treat a node logging `journal flush failed` as failed; investigate its disk).
- **Write latency is the journal's:** what a replica answers for with its
  journal — its vote, its accept, its promise to a recovery — is staged and
  **flushed** (one fsync) before the reply leaves. Its answer to a commit and
  its acknowledgement of an apply are not held for a flush (#561): the commit
  is what a quorum of durable votes already determines, and the
  acknowledgement says the store took the write, which it did. Their records
  ride the next flush, or the lazy flusher's (`lazy_flush`). So a write costs
  a replica two syncs it waits on, its vote's and the store's, where it cost
  four. The sweep adds a flush per
  `recovery_interval` (the vote fence its report rests on) and a clock-bound save
  about every two clock skews (§3). On SQLite one writer connection carries all of
  it, and the store's applies. A disk whose fsync stalls stalls every write with
  it; past `recovery_timeout` the peers' sweeps take the stalled writes over, each
  a round of recovery on top of the stall — correct, and what the 3–10 s writes
  of #452 were. A sweep whose own node's flushes are slow holds off (#560): it
  leaves such a write to its coordinator, up to `recovery_patience` (§3,
  `recoveries_held`), since the recovery would decide nothing the coordinator
  does not and add its flushes to the same disk. The stall itself stays: the
  disk causes it. The store's applies run on an applier task of their own (#475):
  a stalled fsync of the store delays that apply's acknowledgement, not the
  votes and reads of the batch behind it, and a node whose own store is the slow
  one waits for it rather than time its own writes out (`own_store_waits`) — a
  node alone in its group commits in its store's time, never in
  `collect_timeout`. Keep the journal on a disk whose fsync tail stays under
  `recovery_timeout`, away from what else restarts or rebuilds beside it; measure
  (`cluster_journal_flush_seconds` and `cluster_store_apply_seconds`, §5, and
  `journal_flushes` against the write rate). `synchronous = NORMAL` on SQLite cuts the fsyncs but lets a power loss
  take acknowledged writes back (a crash of the process alone does not): weigh it
  against `f` — the group acknowledges a write once `f + 1` journals hold it.
- **The event store must persist an apply before it returns:** evento-fjall's
  default (`PersistMode::SyncAll` per write), SQL with synchronous commits. The
  journal records a transaction applied once the store took it, and that record is
  the node's promise that the effect is stored. A store that acknowledges first
  (`Fjall::persist_mode(PersistMode::Buffer)`) can come back from a crash behind its
  journal: the node applies again what its journal still holds, and what
  anti-entropy can ship, but a gap older than both is found at the next apply on
  that aggregate — the store refuses a version more than one past what it holds
  (`StoreBehind`, #453), nothing is served over the hole, and the node asks to be
  rejoined over its journal (§7, lost store).
- **What to back up:** the **event store** (Fjall dir / SQL `event` table — the
  materialized state and read source), per node. A store restored from a backup
  re-syncs its missing tail from peers via anti-entropy — unless its peers have
  compacted past the backup, in which case empty it and rejoin over the node's
  journal (§7, lost store). **Never restore the journal** (Fjall `cluster_*`
  keyspaces, or the `cluster_*` SQL tables) from a backup: an older journal forgets
  the votes and promises the node made since. Its peers catch it at the node's next
  open and stop it (§7, rolled-back journal) — unless it lost only the node's last
  moments, which go unnoticed — and it must come back over an empty journal anyway.
  Delete it instead, and bring the node back over an empty journal by joining (§7,
  lost journal). **The one copy that may be restored is a cold copy of the whole
  group**: every node's store and journal copied while every node is stopped, and
  all of them put back before any node starts — or one node's store alone, as a new
  group (below) — (a load test starting over from one
  state, #452). It is the group as it was at the stop — a whole-group restart (§7)
  — and what it forgets, every node forgets alike; a node that ran on after the
  copy and is then put back alone, or a copy of some nodes only, is the rolled-back
  journal above. The journal is bounded by
  compaction; the event store grows with history.
- **A group brought back from one node's store** (#541): a copy of **one** node's
  store taken while the group served — Turso's or SQLite's `VACUUM INTO`, which gives
  one file holding the events, the cursors and the `cluster_*` tables as they stood
  at one moment — restores nowhere as it is: its journal is that node's alone. It is
  what a **new group** begins with instead. Stop every node, put the same copy under
  each, mark each (`Cluster::mark_for_founding(state_dir)`, the file
  `<state_dir>/found`) and start them. Each node discards the journal that came with
  the copy, reads the whole store, journals a digest of its events as its **group**
  (`Journal::save_foundation`; the `cluster_meta` row / Fjall `meta` key `foundation`,
  no migration), and starts its clock above the newest event; the mark is removed.
  By hand: `discard_journal`, then `Node::found_over_store()` in place of
  `recover_state()`, once. What follows is a group like any other, and its next opens
  are plain. Subscriptions go on from the cursors the copy holds; what the application
  derives from the events and keeps elsewhere is rebuilt or restored with them.
  - **What is lost** is what any backup loses: every write the old group
    acknowledged after the copy was taken.
  - **Every node opens over the same events, or does not serve.** A founded node
    takes no part until a slow quorum of its shard, itself included, opened over the
    same group (the open handshake of §7, `Node::confirmed()`); two of three are
    enough, and the third may be founded later, or come back by joining. Every
    watermark report and every open carries its sender's group (`DurableMark::group`:
    the digest, 0 for a group that began empty). A node of another group — founded
    over another copy, left out of the restore, or still running for the old group —
    is told so (`Message::FoundedApart`) and counted for nothing: no vote of the open
    handshake, no report, and none of the marks it holds against the old nodes'
    ids stops a founded one. Once the nodes of its own group can no longer make a slow
    quorum of its shard, a node stops: `Node::founded_apart()` and
    `founded_apart_signal()` turn on, it drops every message, writes fail with
    `FoundedApart` (`WriteError::Unavailable` through `ClusterExecutor`),
    `NodeHealth::founded_apart` shows it and `cluster_founded_apart_total` counts it.
    So of three nodes founded over two copies, the two alike serve and the third
    stops; over three different copies, all three stop.
  - **A node founded apart, or left out**, comes back one of two ways: stopped, the
    group's copy put under it and marked for founding again; or its journal and its
    store discarded and the store copied from the group (`<state_dir>/rejoin` holding
    `discard-journal`, §7, lost journal). The host does neither by itself: when no
    majority was founded alike, a copy would empty the stores the group is to begin
    with. A node that joins takes its contact's group with the state it copies
    (`Message::JoinProof`), journaled before anything is installed; one whose kept
    journal names another group copies nothing (keep-journal is for a node of the
    group).
  - **Stop the old group first.** A node founded while a majority of the old group
    still runs is the one of another group, and stops; nothing is lost, start it
    again once the others are founded.
  - **Refused:** a journal that holds anything (a group is founded once; the next
    restore discards the journal again, which the mark does); a layout of several
    shards (a node's store holds its own shards alone); a store whose newest event
    is dated past the node's clock by more than the skew bound (check the clock: a
    write is dated above every stored one); a journal that cannot keep the group
    (`Journal::save_foundation` on its default). A node alone founds its group and
    serves at once.
  - **What the digest is:** each event's id, stream, version and stamp, hashed and
    summed, with their count — the same on every node whatever order its backend
    pages in. Two stores holding the same events under those names are one group; it
    is no checksum of the payloads. Reading it costs one pass over the store.
- **SQL backend:** run the schema via `evento-sql-migrator` with its `cluster` feature
  (the `cluster_commands/meta/metadata_log/acceptors` tables), alongside your event
  schema — one migrator for both.
- **Clock bound:** the journal holds the node's clock bound (Fjall `meta` key /
  `cluster_meta` row `clock_bound`), so a restarted or rejoined node never mints an
  id it minted before, even after its wall clock stepped back. A journal written
  before the bound existed starts the clock past the node's own journaled
  transactions on its first restart. (A journal restored from a backup holds an
  older bound, among everything else it forgets: its peers catch it, and it must be
  deleted, §7.)
- **Upgrading past the apply-time re-stamp** (release note; the journal and wire
  formats are unchanged): a build before it stored each event with the stamp its
  writing host gave it, and later builds stamp it from the transaction's agreed
  execution time. Events a store already holds keep their old stamps — so an
  aggregate written by skewed hosts before the upgrade can still read with versions
  out of stamp order — and nothing re-stamps them, not even a rejoin (a join copies
  the contact's stamps). Do not mix builds in one cluster: an old and a new replica
  applying the same transaction stamp it differently, and their subscription cursors
  stop lining up for good. Upgrade a cluster's nodes together (stop all, upgrade, start).
  If a rolling upgrade let both builds apply, pick one upgraded replica and rejoin
  every other from an empty store, keeping its journal, against it (§7, lost
  store), so all share its stamps.
- **Tenants** (record format 2): events carry their tenant, a stream is
  `(tenant, type, id)`, and a key lives in its tenant — the default tenant's keys
  are the bare routing key or aggregate id. A node of format 2 refuses journals and
  frames of format 1: evento-cluster is unreleased, so a cluster of an older build is
  wiped and re-bootstrapped. A replica applies — and a joiner copies — every
  tenant's events.
- **Paged joins only** (record format 3): the inline join paths are gone. A join
  is always the paged header followed by command pages and snapshot pages, so no
  join frame grows with the store or the backlog. A node of format 3 refuses
  journals and frames of format 2, so upgrade a cluster's nodes together, or wipe
  and re-bootstrap it as for format 2.
- **A journaled vote fence** (record format 9): each watermark report gossips its
  sender's applied-through, the journal keeps the vote fence (`cluster_meta` row /
  Fjall `meta` key `vote_fence`, no migration), and a recovery settles a replica past
  the original coordinator's deadline in two rounds (`BeginRecovery` names its round,
  a new `Late` answer; a refusal for good is a journaled promise at the highest
  ballot). A node of format 9 refuses journals and frames of format 8: wipe and
  re-bootstrap, as for format 2.
- **A confirmed open** (record format 10): each watermark report carries its sender's
  durable mark, every node journals the highest mark it saw from each peer
  (`cluster_meta` row / Fjall `meta` key `peer_marks`, no migration), and a node opened
  over a journal that holds something asks the others to confirm it (`Opened`,
  answered `OpenedOk` or `RolledBack`). A node of format 10 refuses journals and
  frames of format 9: wipe and re-bootstrap, as for format 2.
- **Conflicts per aggregate, shards per routing key** (record format 15, #483): a
  key is `tenant ␟ routing-key ␞ aggregate-id` (the id alone for a stream without
  a routing key). Two writes conflict only when they touch the same aggregate; a
  region's streams still share a slot, so they stay in one shard and move together
  on a re-sharding. Before, every write under a routing key conflicted with every
  other, so a region took the slow path for everything and one stalled transaction
  held up the region. A node of format 15 refuses journals and frames of format 14:
  wipe and re-bootstrap, as for format 2.
- **A group's identity** (record format 18, #541): a durable mark names its
  replica's group, a join's vouch carries the contact's, a replica of another group
  is answered `FoundedApart`, and the journal keeps the group. A node of format 18
  refuses journals and frames of format 17: wipe and re-bootstrap, as for format 2.
- **The keys a node serves** (record format 19, #562): each watermark report
  carries the routing keys the sender's subscriptions follow
  (`Cluster::builder(..).serves(..)`, `Node::with_serves`); every node keeps the
  latest from each peer (`LiveNode::keys`, `PeerState::keys`). A node of format 19
  refuses journals and frames of format 18: wipe and re-bootstrap, as for format 2.
- **A node's label** (record format 16): each watermark report carries the word the
  host gave its node (`Cluster::builder(..).label(..)`, `Node::with_label`), which
  region it serves, say; every node keeps the latest from each peer
  (`PeerState::label`, `Cluster::live`). Opaque to the cluster. A node of format 16
  refuses journals and frames of format 15: wipe and re-bootstrap, as for format 2.

---

## 9. Linearizable reads

Reads are served locally and are **serializable** by default, but a read off a lagging
replica can break real-time order (a non-linearizable read). Set
`NodeConfig.linearizable_reads = true` for a **read-index barrier** (`Node::read_barrier`):
it probes a quorum for the deps a read would witness and waits for them to apply locally
before serving — making reads linearizable (Jepsen-validated strict-serializable under a
quorum-preserving partition). Cost: one consensus round per read. Leave it off where
serializable-but-possibly-stale reads are acceptable; turn it on for read-your-writes /
real-time guarantees across nodes. The `Cluster` host turns it on wherever there are
peers (`Settings::linearizable_reads` unset).

A read the node cannot confirm fails rather than serve a stale store, after
`collect_timeout` at most: the node reaches no majority of the key's replicas (cut off, or
just back), a write ahead of the read is not applied here yet, or the node is still
joining. The error carries the type `ReadUnconfirmed` under its sentence (#604): found by
`downcast_ref` on the `anyhow` error the read returns, and in the `source` chain of a
host's error that wraps it transparently. It is the read's counterpart of
`WriteError::Unavailable`: nothing is wrong with the request, so a host answers it as the
store being away for the moment (a 503), not as a failure.

The setting is the node's default; each **handle** picks for itself.
`ClusterExecutor::local_reads()` is a handle over the same node and backend whose reads
of one aggregate skip the barrier, and `linearizable_reads()` one whose reads fence
whatever the node's default; both are cheap (the node and backend are shared) and write
through the cluster like the original. Keep the barrier for the paths that read the
aggregate they just wrote, whichever node answers; serve everything else — streams the
application caches or version-checks, and subscription handlers' loads (a handler reads
streams that are by construction behind the event it is handling) — through a
`local_reads()` handle, by building the subscription over it.

The barrier fences the key the aggregate's **writes** conflict on: its routing key and
its id when the stream has one, else its id alone (#483: two streams under one routing
key share a shard, not a conflict). A read by id (a projection load) looks the stream's
routing key up in the local store first. A stream the node has not seen yet is fenced
where that node would create it — under the default routing key of the backend it
wraps — so set the default on the wrapped backend (`ClusterExecutor::new(node,
Evento::new(store).default_routing_key(..))`), not around the `ClusterExecutor`, for
nodes sharing a default to see each other's brand-new streams. A stream just created
under *another* node's default is the one read a by-id load cannot fence: pass its
routing key. A read with an explicit routing key fences each aggregate id its filters
name under it, or — a scan of the region, no id named — the routing key itself, which
waits on every write under it.

A stream's shard is its routing key's, so two nodes that create one stream at once
under routing keys of **two shards** each commit: the stream then exists once in each
shard, with another first event, and a uniqueness claim made with
`original_version(0)` does not hold across shards (#570). Name such a stream under one
routing key everywhere (or none), or set `NodeConfig::stream_claims`: a creation then
also writes the stream's claim in the shard of its id, the same for every creator, and
the second creation gets a version conflict. Claims are events of the cluster's own
(`evento-cluster/Claim:…`): no subscription reads them, a read of the whole event table
does.

---

## 10. Pre-production checklist

- [ ] Odd `N` (3 or 5); replicas in independent failure domains.
- [ ] **Durable** journal (`FjallJournal`/`SqlJournal`), not `InMemoryJournal`.
- [ ] Timeouts tuned for your network (raise for WAN/geo).
- [ ] mutual TLS (`[cluster.tls]`, §4) on any network that is not the nodes' alone, one
      certificate per node, and an alert on `health().peers[i].refused`.
- [ ] `/metrics` scraped + alerts on recoveries / compaction-stall / shed / backlog.
- [ ] `peer_absence_limit` decided: unset keeps a down node's writes shippable on
      return but lets the backlog grow toward `max_commands`; set, a node away
      longer rejoins from a snapshot (the host watches `rejoin_signal` and rejoins
      it, §7).
- [ ] `snapshot_page_bytes` sized for the link (default 4 MiB): a rejoin moves a
      page per round trip, so a WAN link wants larger pages and a shared, busy
      link smaller ones.
- [ ] Backups of the event store (and journal) per node; restore drill rehearsed.
- [ ] `linearizable_reads` decision made (freshness vs. read latency).
- [ ] Load/soak test on representative hardware before trusting it — and note the
      project's verdict: independent review + multi-day soak are still outstanding.

**CPU-bound test rigs.** Every committed write is two fsynced SQLite transactions per
replica (journal flush, event apply) on the SQL backends, and a debug build multiplies
the encode and query-building cost roughly tenfold — six or more replicas in one debug
process can exceed `collect_timeout` under load. Measure in release before tuning; for
a load-test project, `[profile.dev.package."*"] opt-level = 2` builds dependencies
optimized while your own code stays debuggable.
