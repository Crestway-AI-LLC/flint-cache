// SPDX-License-Identifier: Elastic-2.0
//! Backend connections owned by ONE worker (ADR-0021).
//!
//! # What this replaces and why
//!
//! `crate::pool` — removed with ADR-0021 stage 2 (36412e2e), which is why this
//! is not a link — shared each backend connection between every proxy thread
//! routing to that node. Measured on a fleet 2026-08-17, that is where the
//! design falls over — everything degrades in the ratio
//! `proxy threads / pooled connections`, which is 1 at 8 clients and 8 at 64:
//!
//! | client conns | shared pool | + staging | p99.9 |
//! |---|---|---|---|
//! | 8 | 92,008 | 186,735 | 1.27 ms |
//! | 32 | 134,847 | 47,780 | 2,162 ms |
//! | 64 | 105,792 | 12,266 | 10,027 ms |
//!
//! Three effects compound in that ratio: a lock convoy (four mutexes per
//! command, with TLS encryption inside one of them), failure amplification
//! (one death fails every in-flight caller, each of which then re-probed the
//! topology — 198 routing transitions against 0 on the serial arm), and
//! head-of-line blocking behind strangers' requests.
//!
//! # The fix is ownership, not tuning
//!
//! Envoy's Redis client avoids all three because its upstream connection is
//! owned by one worker and shared with nobody. It is tempting to call that
//! "thread-local" and copy it, but Envoy reaches few owners by having FEW
//! THREADS, each multiplexing many clients; copying thread-locality into a
//! thread-per-client proxy yields one backend connection per client, which is
//! the socket explosion ADR-0020 removed.
//!
//! So this module assumes ADR-0021's model: a bounded set of workers, each a
//! single-threaded runtime owning its own connections. Two consequences:
//!
//! - **State needs no synchronisation.** `Rc`/`RefCell`/`Cell` express the
//!   real invariant — one accessor at a time — with none of the convoy. Every
//!   borrow ends before an await, enforced by
//!   `deny(clippy::await_holding_refcell_ref)` at the crate root.
//! - **Writes still need mutual exclusion**, because several client tasks on
//!   the SAME worker may flush concurrently and a half-written frame would
//!   desynchronise the stream. That is a `tokio::sync::Mutex` — async-aware,
//!   so holding it across the write is correct rather than a hazard — and it
//!   is contended only by that one worker's tasks, never by 32 OS threads.
//!
//! Correlation needs no request ids: RESP replies arrive in request order, so
//! position is the whole correspondence. True of the shared pool, of
//! twemproxy, and of Envoy.

use std::cell::{Cell, RefCell};
use std::collections::{BTreeMap, VecDeque};
use std::rc::Rc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, LazyLock, Mutex};

use flint_resp::{Decoded, Value, decode};
use flint_tls::aio::AsyncStream;
use tokio::io::{AsyncReadExt, AsyncWriteExt, WriteHalf};
use tokio::sync::oneshot;

/// Observability, process-wide across all workers.
///
/// `batch_mean` (commands/batches) is the load-bearing one: it says whether a
/// client's pipeline actually reached the node as a pipeline. It sat at 1.0
/// through two implementations that looked correct, and reading it is what
/// finally showed the batching had been disabled. Names match the previous
/// pool's exactly, so existing harnesses and drills keep working.
pub(crate) static BATCHES: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
pub(crate) static COMMANDS: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
pub(crate) static INFLIGHT_MAX: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
pub(crate) static DIAL_FAILURES: std::sync::atomic::AtomicU64 =
    std::sync::atomic::AtomicU64::new(0);
pub(crate) static LIVE_CONNS: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

/// Commands forwarded, PER BACKEND. `COMMANDS` above is one number for the
/// whole pool, which cannot answer "did traffic reach node X" — see BUG-0040,
/// where a host-termination gate turned out to be unbuildable without this,
/// and where the naive version passed automatically for every dead host.
///
/// WHY A REGISTRY AND NOT A FIELD ON THE CONNECTION. Connections live in
/// per-worker thread-locals, so nothing outside a worker can enumerate them,
/// and the admin command answering this runs on another thread. Keying the
/// counters by address instead makes them reachable, and makes them survive
/// connection churn — a backend that drops and redials keeps one running
/// total, which is what a counter means.
///
/// WHY THE LOCK IS FREE. It is taken once per CONNECTION, in `AsyncConn::new`,
/// which already dials a socket; the per-command path holds an `Arc` resolved
/// at that moment and does the same relaxed `fetch_add` it did before. Putting
/// a mutex on the command path would rebuild the convoy ADR-0021 removed.
static PER_NODE: LazyLock<Mutex<BTreeMap<String, Arc<AtomicU64>>>> =
    LazyLock::new(|| Mutex::new(BTreeMap::new()));

/// The counter for one backend, created on first use. Called at connection
/// setup, never per command.
fn node_counter(addr: &str) -> Arc<AtomicU64> {
    let mut m = PER_NODE.lock().unwrap_or_else(|e| e.into_inner());
    if let Some(c) = m.get(addr) {
        return c.clone();
    }
    let c = Arc::new(AtomicU64::new(0));
    m.insert(addr.to_string(), c.clone());
    c
}

/// Every backend this proxy has forwarded to, with its running total.
///
/// Includes backends whose connections are all gone: a zero-traffic answer for
/// a node that HAS a counter is evidence, where the absence of a counter is
/// only ignorance, and BUG-0040 turns on being able to tell those apart.
pub(crate) fn per_node_commands() -> Vec<(String, u64)> {
    let m = PER_NODE.lock().unwrap_or_else(|e| e.into_inner());
    m.iter()
        .map(|(a, c)| (a.clone(), c.load(Ordering::Relaxed)))
        .collect()
}

/// Replies outstanding on one connection, in request order.
type Pending = Rc<RefCell<VecDeque<oneshot::Sender<std::io::Result<Value>>>>>;

pub(crate) struct AsyncConn {
    /// Serialises writers on this worker. Async-aware on purpose: it is held
    /// across the socket write, which is exactly what a std mutex must never
    /// do and what this one is for.
    w: tokio::sync::Mutex<WriteHalf<AsyncStream>>,
    /// Frames staged but not yet written. A whole client pipeline is staged
    /// and written once — the batching ADR-0020 wanted, here costing no
    /// coordination beyond one worker-local borrow.
    staged: RefCell<Vec<u8>>,
    pending: Pending,
    dead: Rc<Cell<bool>>,
    /// This backend's running command total, shared with every other
    /// connection to the same address and with the admin read path. Resolved
    /// once here so the hot path never touches the registry lock.
    node_commands: Arc<AtomicU64>,
    /// The reader task, so a connection can be retired deliberately.
    ///
    /// Dropping the write half does not end the reader: it parks on a socket
    /// the peer may hold open indefinitely. Without this handle a connection
    /// discarded by a dial race — or by a routing change — leaves a task
    /// reading forever on a worker that will never use it again, which is a
    /// leak that only shows up as a slow drift in task count.
    reader: RefCell<Option<tokio::task::JoinHandle<()>>>,
}

impl AsyncConn {
    /// Split the stream, keep the write half, and hand the read half to a
    /// local task that completes the pending FIFO — Envoy's `onRespValue`.
    pub(crate) fn new(stream: AsyncStream, addr: String) -> Rc<Self> {
        let (mut rd, wr) = tokio::io::split(stream);
        let pending: Pending = Rc::new(RefCell::new(VecDeque::new()));
        let dead = Rc::new(Cell::new(false));
        let conn = Rc::new(AsyncConn {
            w: tokio::sync::Mutex::new(wr),
            staged: RefCell::new(Vec::with_capacity(16 * 1024)),
            pending: pending.clone(),
            dead: dead.clone(),
            node_commands: node_counter(&addr),
            reader: RefCell::new(None),
        });

        let handle = tokio::task::spawn_local(async move {
            let mut acc: Vec<u8> = Vec::with_capacity(64 * 1024);
            let mut chunk = [0u8; 64 * 1024];
            let why = 'read: loop {
                // Drain every complete reply already buffered before reading
                // again — a pipelined batch arrives in one or two reads.
                loop {
                    let step = decode(&acc);
                    match step {
                        Ok(Decoded::Complete(v, used)) => {
                            acc.drain(..used);
                            let slot = pending.borrow_mut().pop_front();
                            match slot {
                                Some(tx) => {
                                    let _ = tx.send(Ok(v));
                                }
                                None => {
                                    break 'read "backend sent an unsolicited reply".to_string();
                                }
                            }
                        }
                        Ok(Decoded::NeedMore) => break,
                        Err(e) => break 'read format!("backend protocol error: {e:?}"),
                    }
                }
                match rd.read(&mut chunk).await {
                    Ok(0) => break "backend closed".to_string(),
                    Ok(n) => acc.extend_from_slice(&chunk[..n]),
                    Err(e) => break format!("backend read failed: {e}"),
                }
            };
            // Drain and fail everything pending, as Envoy's close path does.
            // A shared connection's failure takes down N callers where a
            // private socket took one, so each must be TOLD rather than left
            // to a timeout.
            dead.set(true);
            let mut n = 0;
            loop {
                let slot = pending.borrow_mut().pop_front();
                let Some(tx) = slot else { break };
                let _ = tx.send(Err(std::io::Error::other(format!(
                    "{why} ({n} earlier replies delivered)"
                ))));
                n += 1;
            }
            // The trigger, not just the storm. The shared pool logged neither,
            // so a fleet collapse could be observed but never explained.
            elog!("apool: backend {addr} died: {why} (failed={n} in flight)");
        });
        *conn.reader.borrow_mut() = Some(handle);
        LIVE_CONNS.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        conn
    }

    /// Retire this connection: mark it dead, fail anyone still waiting, and
    /// stop its reader.
    ///
    /// Callers that lose a dial race, or hold a connection to an address that
    /// is no longer a master, must call this rather than just dropping their
    /// handle — see the `reader` field for why a drop alone is not enough.
    pub(crate) fn shutdown(&self) {
        self.dead.set(true);
        loop {
            let slot = self.pending.borrow_mut().pop_front();
            let Some(tx) = slot else { break };
            let _ = tx.send(Err(std::io::Error::other("backend connection retired")));
        }
        if let Some(h) = self.reader.borrow_mut().take() {
            h.abort();
            LIVE_CONNS.fetch_sub(1, std::sync::atomic::Ordering::Relaxed);
        }
    }

    /// Stage one command and return immediately — Envoy's
    /// `makeRequestInternal`. Nothing awaits, so one caller can put a whole
    /// pipeline in flight before collecting any of it.
    pub(crate) fn stage(
        &self,
        frame: &[u8],
    ) -> std::io::Result<oneshot::Receiver<std::io::Result<Value>>> {
        if self.dead.get() {
            return Err(std::io::Error::other("backend connection is down"));
        }
        let (tx, rx) = oneshot::channel();
        // Slot pushed and frame appended together, so FIFO order IS wire
        // order. Both borrows end here; neither can reach an await.
        self.pending.borrow_mut().push_back(tx);
        self.staged.borrow_mut().extend_from_slice(frame);
        let depth = self.pending.borrow().len() as u64;
        COMMANDS.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        self.node_commands.fetch_add(1, Ordering::Relaxed);
        INFLIGHT_MAX.fetch_max(depth, std::sync::atomic::Ordering::Relaxed);
        Ok(rx)
    }

    /// Write everything staged. Whoever gets the write lock first carries
    /// every frame staged so far, so concurrent stagers on this worker
    /// coalesce into one syscall rather than queueing behind each other.
    pub(crate) async fn flush(&self) -> std::io::Result<()> {
        let buf = {
            let mut s = self.staged.borrow_mut();
            if s.is_empty() {
                return Ok(());
            }
            std::mem::take(&mut *s)
        };
        BATCHES.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let mut w = self.w.lock().await;
        w.write_all(&buf).await
    }

    pub(crate) fn is_dead(&self) -> bool {
        self.dead.get()
    }

    #[cfg(test)]
    pub(crate) fn inflight(&self) -> usize {
        self.pending.borrow().len()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use flint_resp::encode;
    use tokio::net::TcpListener;

    fn get_frame(key: &str) -> Vec<u8> {
        let mut v = Vec::new();
        encode(
            &Value::Array(Some(vec![
                Value::Bulk(Some(b"GET".to_vec())),
                Value::Bulk(Some(key.as_bytes().to_vec())),
            ])),
            &mut v,
        );
        v
    }

    /// A backend that answers NOTHING until it has received `n` complete
    /// commands, then echoes each key back in order.
    ///
    /// This is the discriminating fixture. An implementation that parks after
    /// each command cannot finish: command 0's reply only exists once command
    /// n-1 has been written. It is exactly the shape the proxy's first pooled
    /// backend failed, and the shape a client's pipeline actually has.
    async fn withholding_backend(n: usize) -> String {
        let l = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let addr = l.local_addr().expect("addr").to_string();
        tokio::spawn(async move {
            let (mut sock, _) = l.accept().await.expect("accept");
            let mut buf: Vec<u8> = Vec::new();
            let mut chunk = [0u8; 16 * 1024];
            let mut keys: Vec<Vec<u8>> = Vec::new();
            while keys.len() < n {
                let r = match sock.read(&mut chunk).await {
                    Ok(0) | Err(_) => return,
                    Ok(r) => r,
                };
                buf.extend_from_slice(&chunk[..r]);
                while let Ok(Decoded::Complete(v, used)) = decode(&buf) {
                    buf.drain(..used);
                    if let Value::Array(Some(items)) = v
                        && let Some(Value::Bulk(Some(k))) = items.get(1)
                    {
                        keys.push(k.clone());
                    }
                }
            }
            let mut out = Vec::new();
            for k in &keys {
                encode(&Value::Bulk(Some(k.clone())), &mut out);
            }
            let _ = sock.write_all(&out).await;
        });
        addr
    }

    fn run<F: std::future::Future<Output = ()> + 'static>(f: F) {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("rt");
        tokio::task::LocalSet::new().block_on(&rt, f);
    }

    /// BUG-0288: a backend that accepts the connection and never answers its
    /// handshake, as a frozen process's kernel does, fails the dial within
    /// the budget instead of holding it for as long as it stays frozen.
    #[test]
    fn a_dial_to_a_backend_that_never_answers_fails_within_the_budget() {
        run(async {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
                .await
                .expect("bind");
            let addr = listener.local_addr().expect("addr").to_string();
            tokio::task::spawn_local(async move {
                let mut held = Vec::new();
                while let Ok((s, _)) = listener.accept().await {
                    held.push(s);
                }
            });
            let key = Key {
                addr,
                ns: b"0".to_vec(),
                async_writes: false,
                whole: false,
                channel: false,
                lane: Lane::Write,
            };
            let t0 = std::time::Instant::now();
            let dialed = dial(&key, &None).await;
            let took = t0.elapsed();
            assert!(
                matches!(&dialed, Err(e) if e.kind() == std::io::ErrorKind::TimedOut),
                "{:?}",
                dialed.as_ref().err()
            );
            assert!(
                took >= crate::BACKEND_TIMEOUT
                    && took < crate::BACKEND_TIMEOUT + std::time::Duration::from_secs(2),
                "the dial gave up after {took:?}"
            );
        });
    }

    #[test]
    fn one_caller_holds_its_whole_pipeline_in_flight() {
        const N: usize = 16;
        run(async {
            let addr = withholding_backend(N).await;
            let s = flint_tls::aio::connect(&addr, &None).await.expect("dial");
            let conn = AsyncConn::new(s, addr);

            let mut rxs = Vec::new();
            for i in 0..N {
                rxs.push((
                    format!("k{i}"),
                    conn.stage(&get_frame(&format!("k{i}"))).expect("stage"),
                ));
            }
            assert_eq!(
                conn.inflight(),
                N,
                "one caller must hold all {N} commands in flight; a lower depth \
                 means it parked between commands and the pipeline was \
                 serialised into round trips"
            );
            conn.flush().await.expect("flush");

            for (key, rx) in rxs {
                match rx.await.expect("reply") {
                    Ok(Value::Bulk(Some(b))) => assert_eq!(
                        b,
                        key.as_bytes(),
                        "reply for {key} went to the wrong caller — FIFO order \
                         and wire order disagreed"
                    ),
                    other => panic!("{key}: {other:?} — not every staged command reached the node"),
                }
            }
        });
    }

    /// A backend that completes the handshake (RESP3 map, then +OK for
    /// FLINTNS) and then stays silent, holding the connection open.
    async fn handshake_backend() -> String {
        let l = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let addr = l.local_addr().expect("addr").to_string();
        tokio::spawn(async move {
            loop {
                let Ok((mut sock, _)) = l.accept().await else {
                    return;
                };
                tokio::spawn(async move {
                    let mut buf: Vec<u8> = Vec::new();
                    let mut chunk = [0u8; 4096];
                    let mut done = 0;
                    while done < 2 {
                        let Ok(n) = sock.read(&mut chunk).await else {
                            return;
                        };
                        if n == 0 {
                            return;
                        }
                        buf.extend_from_slice(&chunk[..n]);
                        while let Ok(Decoded::Complete(_, used)) = decode(&buf) {
                            buf.drain(..used);
                            let reply: &[u8] = if done == 0 { b"%0\r\n" } else { b"+OK\r\n" };
                            if sock.write_all(reply).await.is_err() {
                                return;
                            }
                            done += 1;
                        }
                    }
                    // Hold the socket open so the connection stays live.
                    let _ = sock.read(&mut chunk).await;
                });
            }
        });
        addr
    }

    /// A backend that answers the handshake as a node from before
    /// `FLINTCHANNEL` would (an unknown command), and sends each command name
    /// it read down `seen`.
    async fn recording_backend(seen: tokio::sync::mpsc::UnboundedSender<Vec<u8>>) -> String {
        let l = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let addr = l.local_addr().expect("addr").to_string();
        tokio::spawn(async move {
            let Ok((mut sock, _)) = l.accept().await else {
                return;
            };
            let mut buf: Vec<u8> = Vec::new();
            let mut chunk = [0u8; 4096];
            loop {
                let Ok(n) = sock.read(&mut chunk).await else {
                    return;
                };
                if n == 0 {
                    return;
                }
                buf.extend_from_slice(&chunk[..n]);
                while let Ok(Decoded::Complete(v, used)) = decode(&buf) {
                    buf.drain(..used);
                    let name = match v {
                        Value::Array(Some(parts)) => match parts.into_iter().next() {
                            Some(Value::Bulk(Some(n))) => n,
                            _ => Vec::new(),
                        },
                        _ => Vec::new(),
                    };
                    let reply: &[u8] = match name.as_slice() {
                        b"HELLO" => b"%0\r\n",
                        b"FLINTNS" => b"+OK\r\n",
                        _ => b"-ERR unknown command\r\n",
                    };
                    let _ = seen.send(name);
                    if sock.write_all(reply).await.is_err() {
                        return;
                    }
                }
            }
        });
        addr
    }

    /// BUG-0265: a co-processor channel's connection marks itself with
    /// `FLINTCHANNEL` after the namespace pin, and a node that predates it
    /// (`unknown command`) still gets a working connection. A tenant's
    /// connection never sends it.
    #[test]
    fn a_channel_connection_marks_itself_and_an_older_node_still_serves_it() {
        for channel in [true, false] {
            run(async move {
                let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
                let addr = recording_backend(tx).await;
                let key = Key {
                    lane: Lane::Write,
                    addr,
                    ns: b"t".to_vec(),
                    whole: false,
                    channel,
                    async_writes: false,
                };
                dial_private(&key, &None)
                    .await
                    .expect("an older node's unknown command does not fail the dial");
                let mut names = Vec::new();
                while let Ok(n) = rx.try_recv() {
                    names.push(n);
                }
                let marked = names.iter().any(|n| n == b"FLINTCHANNEL");
                assert_eq!(marked, channel, "sent: {names:?}");
                assert_eq!(names.first().map(|n| n.as_slice()), Some(&b"HELLO"[..]));
            });
        }
    }

    /// A worker reuses its connection, and retiring it really replaces it.
    ///
    /// Reuse is the point of the registry: if every command dialled, this
    /// would be worse than the per-client sockets ADR-0020 removed. Retire
    /// must genuinely evict, or a stale connection to a demoted master would
    /// be handed out forever.
    #[test]
    fn a_worker_reuses_its_connection_and_retire_replaces_it() {
        run(async {
            let addr = handshake_backend().await;
            let key = Key {
                lane: Lane::Write,
                addr: addr.clone(),
                ns: b"0".to_vec(),
                whole: false,
                channel: false,
                async_writes: false,
            };

            let a = conn_for(&key, &None).await.expect("dial a");
            let b = conn_for(&key, &None).await.expect("dial b");
            assert!(
                Rc::ptr_eq(&a, &b),
                "a second lookup must reuse this worker's connection, not dial again"
            );

            retire(&key);
            assert!(a.is_dead(), "retire must mark the evicted connection dead");
            let c = conn_for(&key, &None).await.expect("dial c");
            assert!(
                !Rc::ptr_eq(&a, &c),
                "after retire the worker must dial a fresh connection"
            );
        });
    }

    #[test]
    fn a_dead_backend_fails_every_caller_rather_than_hanging_them() {
        run(async {
            // Accepts, then drops the connection without replying.
            let l = TcpListener::bind("127.0.0.1:0").await.expect("bind");
            let addr = l.local_addr().expect("addr").to_string();
            tokio::spawn(async move {
                let _ = l.accept().await;
            });
            let s = flint_tls::aio::connect(&addr, &None).await.expect("dial");
            let conn = AsyncConn::new(s, addr);

            let rxs: Vec<_> = (0..8)
                .map(|i| conn.stage(&get_frame(&format!("k{i}"))).expect("stage"))
                .collect();
            let _ = conn.flush().await;
            for rx in rxs {
                // Every caller is TOLD. Pooling widens a failure from one
                // request to all of them, so silence here would become a
                // timeout for each and a stall for the worker.
                assert!(
                    rx.await.expect("caller must be woken").is_err(),
                    "a dead backend must fail its callers, not hang them"
                );
            }
            assert!(conn.is_dead(), "the connection must be marked dead");
        });
    }
}

/// Which of a worker's two queues to a backend a command belongs on
/// (ADR-0029).
///
/// RESP correlates by POSITION, so one connection is a strict FIFO and a slow
/// command delays everything behind it whatever kind it is. Measured on the
/// gate box: behind a stalled write, read p99 stayed flat at 0.239 ms while
/// one read in 230 waited 555 ms. Two queues, so a stalled write cannot be in
/// front of a read.
///
/// This is a DIMENSION ON AN EXISTING KEY, not a second pool: connections are
/// already per worker per (address, namespace, async-writes) and dialled on
/// demand, so a namespace that only ever reads never opens a write lane.
#[derive(PartialEq, Eq, Hash, Clone, Copy, Debug)]
pub(crate) enum Lane {
    Read,
    Write,
}

/// A backend connection's identity within one worker. Namespace and the
/// async-writes flag are part of it because `FLINTNS` pins the connection at
/// open: a connection is only ever reusable for the SAME pair. Lane is part
/// of it for ADR-0029.
#[derive(PartialEq, Eq, Hash, Clone)]
pub(crate) struct Key {
    pub addr: String,
    pub ns: Vec<u8>,
    pub async_writes: bool,
    /// A placed tenant's connection (ADR-0053): pinned with `FLINTWHOLE`.
    pub whole: bool,
    /// A co-processor channel's connection (ADR-0060, BUG-0265): marked with
    /// `FLINTCHANNEL`, so the node lets it write the rows reserved to the
    /// co-processor. Part of the key, so a tenant's own connection in the
    /// same namespace is never one of these.
    pub channel: bool,
    pub lane: Lane,
}

thread_local! {
    /// THIS worker's backend connections, shared with no other worker. That
    /// is the whole design (ADR-0021): a thread-local map needs no lock, and
    /// a connection's death reaches only the clients this worker owns.
    static REGISTRY: RefCell<std::collections::HashMap<Key, Rc<AsyncConn>>> =
        RefCell::new(std::collections::HashMap::new());
}

/// Write one frame and read exactly one reply. Handshake use only — the data
/// path stages and collects instead of round-tripping.
async fn exchange(s: &mut AsyncStream, frame: &[u8]) -> std::io::Result<Value> {
    s.write_all(frame).await?;
    let mut acc = Vec::new();
    let mut chunk = [0u8; 4096];
    loop {
        match decode(&acc) {
            Ok(Decoded::Complete(v, _)) => return Ok(v),
            Ok(Decoded::NeedMore) => {}
            Err(e) => return Err(std::io::Error::other(format!("handshake decode: {e:?}"))),
        }
        match s.read(&mut chunk).await? {
            0 => return Err(std::io::Error::other("backend closed during handshake")),
            n => acc.extend_from_slice(&chunk[..n]),
        }
    }
}

/// Dial and hand-shake a backend connection, within `BACKEND_TIMEOUT`
/// (BUG-0288).
///
/// The reply budget starts only once a connection exists, and the dial had
/// none of its own: neither the TCP connect nor the handshake's reads were
/// bounded. A backend that is frozen rather than dead (a stalled disk, a
/// paused VM, SIGSTOP) still completes the TCP handshake in its kernel, so a
/// dial to it waited as long as the freeze lasted. Every request that timed
/// out on a live connection retires it and redials, so the proxy could not
/// chase a promotion the controller had already made: measured, the replica
/// promoted 7 s into a 40 s freeze, and the client was answered `ERR backend
/// unavailable` at 13 s, when the frozen node was killed. Bounded, a failed
/// dial is an error like any other, and `forward` rediscovers and retries.
async fn dial(
    key: &Key,
    tls: &Option<std::sync::Arc<flint_tls::ReloadableClientConfig>>,
) -> std::io::Result<AsyncStream> {
    match tokio::time::timeout(crate::BACKEND_TIMEOUT, dial_unbounded(key, tls)).await {
        Ok(dialed) => dialed,
        Err(_) => Err(std::io::Error::new(
            std::io::ErrorKind::TimedOut,
            format!(
                "backend {} did not complete its connection handshake within {:?}",
                key.addr,
                crate::BACKEND_TIMEOUT
            ),
        )),
    }
}

/// Dial and hand-shake a backend connection: RESP3, then the namespace pin.
/// The namespace MUST be pinned before any data command can travel, or a
/// connection could carry one tenant's command under another's binding: the
/// handshake is the tenant boundary, not a formality.
async fn dial_unbounded(
    key: &Key,
    tls: &Option<std::sync::Arc<flint_tls::ReloadableClientConfig>>,
) -> std::io::Result<AsyncStream> {
    let mut s = flint_tls::aio::connect_reloadable(&key.addr, tls).await?;

    let mut hello = Vec::new();
    flint_resp::encode(
        &Value::Array(Some(vec![
            Value::Bulk(Some(b"HELLO".to_vec())),
            Value::Bulk(Some(b"3".to_vec())),
        ])),
        &mut hello,
    );
    match exchange(&mut s, &hello).await? {
        Value::Map(_) => {}
        other => {
            return Err(std::io::Error::other(format!(
                "backend refused RESP3: {other:?}"
            )));
        }
    }

    let mut args = vec![
        Value::Bulk(Some(b"FLINTNS".to_vec())),
        Value::Bulk(Some(key.ns.clone())),
    ];
    if key.async_writes {
        args.push(Value::Bulk(Some(b"a".to_vec())));
    }
    let mut hs = Vec::new();
    flint_resp::encode(&Value::Array(Some(args)), &mut hs);
    match exchange(&mut s, &hs).await? {
        Value::Simple(_) => {}
        other => {
            return Err(std::io::Error::other(format!(
                "namespace handshake rejected: {other:?}"
            )));
        }
    }
    // ADR-0053: a placed tenant's connection tells its seat the namespace
    // lives wholly on that seat's pair. A seat that predates placement
    // answers `unknown command`, and the connection stays as it was: its
    // transactions and scripts keep to one slot, and nothing is misrouted.
    if key.whole {
        let mut whole = Vec::new();
        flint_resp::encode(
            &Value::Array(Some(vec![Value::Bulk(Some(b"FLINTWHOLE".to_vec()))])),
            &mut whole,
        );
        exchange(&mut s, &whole).await?;
    }
    // ADR-0060's amendment and BUG-0265: a co-processor channel's connection
    // tells its seat so, and the seat lets it write the rows reserved to the
    // co-processor. A seat that predates this answers `unknown command`, and
    // reserves nothing, so the connection serves as before. Not a FLINTNS
    // flag: FLINTNS refuses a flag it does not know, which would fail the
    // dial to every seat older than this proxy.
    if key.channel {
        let mut mark = Vec::new();
        flint_resp::encode(
            &Value::Array(Some(vec![Value::Bulk(Some(b"FLINTCHANNEL".to_vec()))])),
            &mut mark,
        );
        exchange(&mut s, &mark).await?;
    }
    Ok(s)
}

/// This worker's connection for `key`, dialing if absent or dead.
pub(crate) async fn conn_for(
    key: &Key,
    tls: &Option<std::sync::Arc<flint_tls::ReloadableClientConfig>>,
) -> std::io::Result<Rc<AsyncConn>> {
    // Fast path: a live connection costs one borrow and no await at all.
    let existing = REGISTRY.with(|r| r.borrow().get(key).cloned());
    if let Some(c) = existing
        && !c.is_dead()
    {
        return Ok(c);
    }
    let stream = dial(key, tls).await.inspect_err(|_| {
        DIAL_FAILURES.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    })?;
    let fresh = AsyncConn::new(stream, key.addr.clone());
    // Another task on this worker may have dialed the same key while we were
    // awaiting. Whoever is installed wins, and the loser is RETIRED rather
    // than dropped: dropping leaves its reader parked on a socket forever.
    let winner = REGISTRY.with(|r| {
        let mut m = r.borrow_mut();
        match m.get(key) {
            Some(c) if !c.is_dead() => c.clone(),
            _ => {
                m.insert(key.clone(), fresh.clone());
                fresh.clone()
            }
        }
    });
    if !Rc::ptr_eq(&winner, &fresh) {
        fresh.shutdown();
    }
    Ok(winner)
}

/// A connection for ONE client's exclusive use — handshaken like any other,
/// but never entered into the registry.
///
/// Transactions need this: MULTI's queue and WATCH's watches are per-
/// connection state on the node, so a queued command that travelled on a
/// shared connection would EXECUTE instead of queueing.
pub(crate) async fn dial_private(
    key: &Key,
    tls: &Option<std::sync::Arc<flint_tls::ReloadableClientConfig>>,
) -> std::io::Result<Rc<AsyncConn>> {
    Ok(AsyncConn::new(dial(key, tls).await?, key.addr.clone()))
}

/// Forget this worker's connection to `key`, retiring it.
pub(crate) fn retire(key: &Key) {
    let gone = REGISTRY.with(|r| r.borrow_mut().remove(key));
    if let Some(c) = gone {
        c.shutdown();
    }
}

#[cfg(test)]
mod per_node_tests {
    use super::*;

    /// The whole point of BUG-0040: a zero row and a missing row mean
    /// different things, and a termination gate turns on telling them apart.
    #[test]
    fn a_backend_with_no_traffic_reports_zero_not_nothing() {
        let c = node_counter("10.0.0.1:7001");
        assert_eq!(c.load(Ordering::Relaxed), 0);
        let seen = per_node_commands();
        let row = seen.iter().find(|(a, _)| a == "10.0.0.1:7001");
        assert!(
            row.is_some(),
            "a dialed backend must appear with 0, not be absent — absent is \
             what a proxy reports about a node it has never seen, and reading \
             that as 'no traffic' is the defect this exists to prevent"
        );
        assert_eq!(row.expect("row asserted present above").1, 0);
        assert!(
            !seen.iter().any(|(a, _)| a == "10.0.0.99:7001"),
            "a backend never dialed must NOT appear at all"
        );
    }

    #[test]
    fn counts_are_attributed_to_the_backend_that_served_them() {
        let a = node_counter("10.0.0.2:7001");
        let b = node_counter("10.0.0.3:7001");
        for _ in 0..7 {
            a.fetch_add(1, Ordering::Relaxed);
        }
        b.fetch_add(1, Ordering::Relaxed);
        let seen: BTreeMap<_, _> = per_node_commands().into_iter().collect();
        assert_eq!(seen.get("10.0.0.2:7001"), Some(&7));
        assert_eq!(seen.get("10.0.0.3:7001"), Some(&1));
    }

    /// A counter keyed by address outlives the connections to it, so a
    /// backend that drops and redials keeps one running total. A per-
    /// connection counter would reset on every reconnect, which is the one
    /// thing a counter must not do — and reconnects are most frequent exactly
    /// when a node is unhealthy.
    #[test]
    fn a_reconnect_does_not_reset_the_total() {
        let first = node_counter("10.0.0.4:7001");
        first.fetch_add(5, Ordering::Relaxed);
        drop(first);
        let after_redial = node_counter("10.0.0.4:7001");
        assert_eq!(after_redial.load(Ordering::Relaxed), 5);
    }
}
