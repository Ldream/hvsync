//! Wire-session machinery shared by the Host and Guest engines: per-connection I/O tasks,
//! heartbeat liveness, and the timers/barriers/waits that run on every engine tick.

use super::{
    DeferredWait, LastRx, PendingBarrier, SharedState, WaitState, HANDSHAKE_TIMEOUT,
    HEARTBEAT_IDLE, HEARTBEAT_INTERVAL, HEARTBEAT_MISSES, OUT_QUEUE_CAPACITY, RECONCILE_TIMEOUT,
    WRITE_TIMEOUT,
};
use crate::watcher::WatchBatch;
use anyhow::anyhow;
use hvsync_protocol::{
    framing::{read_message, write_message},
    message::{PeerRole, WireMessage},
    transport::TransportStream,
};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use tokio::sync::mpsc;

/// Writer/reader tasks for one wire connection and the state the engine loop inspects.
pub(super) struct SessionIo {
    pub(super) out_tx: mpsc::Sender<WireMessage>,
    pub(super) msg_rx: mpsc::UnboundedReceiver<WireMessage>,
    pub(super) last_rx: LastRx,
    pub(super) writer_dead: Arc<AtomicBool>,
    pub(super) tasks: Vec<tokio::task::JoinHandle<()>>,
}

/// Split a connected stream and start its writer and reader tasks. The reader answers peer
/// Pings directly so liveness replies do not depend on the engine loop being free.
pub(super) fn spawn_session_io(
    stream: TransportStream,
    tx_counter: Arc<AtomicU64>,
    rx_counter: Arc<AtomicU64>,
) -> SessionIo {
    let (out_tx, mut out_rx) = mpsc::channel::<WireMessage>(OUT_QUEUE_CAPACITY);
    let (msg_tx, msg_rx) = mpsc::unbounded_channel::<WireMessage>();
    let (mut rd, mut wr) = tokio::io::split(stream);
    let last_rx: LastRx = Arc::new(Mutex::new(Instant::now()));
    let writer_dead = Arc::new(AtomicBool::new(false));
    let reader_last_rx = Arc::clone(&last_rx);
    let writer_dead_task = Arc::clone(&writer_dead);
    let ping_reply_tx = out_tx.clone();

    let writer = tokio::spawn(async move {
        while let Some(msg) = out_rx.recv().await {
            match tokio::time::timeout(WRITE_TIMEOUT, write_message(&mut wr, &msg)).await {
                Ok(Ok(n)) => {
                    tx_counter.fetch_add(n as u64, Ordering::Relaxed);
                }
                _ => {
                    writer_dead_task.store(true, Ordering::SeqCst);
                    break;
                }
            }
        }
    });
    let reader = tokio::spawn(async move {
        let mut peer_hello_seen = false;
        loop {
            match read_message::<_, WireMessage>(&mut rd).await {
                Ok(Some(WireMessage::Ping { seq, sent_at_ms })) if peer_hello_seen => {
                    rx_counter.fetch_add(1, Ordering::Relaxed);
                    *reader_last_rx.lock().unwrap() = Instant::now();
                    let _ = ping_reply_tx.try_send(WireMessage::Pong { seq, sent_at_ms });
                }
                Ok(Some(msg)) => {
                    if matches!(&msg, WireMessage::Hello { .. }) {
                        peer_hello_seen = true;
                    }
                    rx_counter.fetch_add(1, Ordering::Relaxed);
                    *reader_last_rx.lock().unwrap() = Instant::now();
                    if msg_tx.send(msg).is_err() {
                        break;
                    }
                }
                _ => break,
            }
        }
    });

    SessionIo {
        out_tx,
        msg_rx,
        last_rx,
        writer_dead,
        tasks: vec![writer, reader],
    }
}

pub(super) enum HeartbeatOutcome {
    Alive,
    HandshakeTimeout,
    WriterDead,
    PingTimeout,
}

/// Liveness state for one connection. `tick` is driven by the engine loop's periodic tick and
/// decides when a stalled handshake, writer, or peer requires tearing the session down.
pub(super) struct SessionHeartbeat {
    last_rx: LastRx,
    writer_dead: Arc<AtomicBool>,
    started_at: Instant,
    last_ping: Option<Instant>,
    pings_without_rx: u32,
}

impl SessionHeartbeat {
    pub(super) fn new(io: &SessionIo) -> Self {
        Self {
            last_rx: Arc::clone(&io.last_rx),
            writer_dead: Arc::clone(&io.writer_dead),
            started_at: Instant::now(),
            last_ping: None,
            pings_without_rx: 0,
        }
    }

    pub(super) fn tick(
        &mut self,
        handshake_done: bool,
        out_tx: &mpsc::Sender<WireMessage>,
    ) -> HeartbeatOutcome {
        if !handshake_done && self.started_at.elapsed() >= HANDSHAKE_TIMEOUT {
            return HeartbeatOutcome::HandshakeTimeout;
        }
        if self.writer_dead.load(Ordering::SeqCst) {
            return HeartbeatOutcome::WriterDead;
        }
        let silent = self.last_rx.lock().unwrap().elapsed();
        if silent >= HEARTBEAT_IDLE {
            if self
                .last_ping
                .is_none_or(|t| t.elapsed() >= HEARTBEAT_INTERVAL)
            {
                if self.pings_without_rx >= HEARTBEAT_MISSES {
                    return HeartbeatOutcome::PingTimeout;
                }
                if out_tx
                    .try_send(WireMessage::Ping {
                        seq: 0,
                        sent_at_ms: 0,
                    })
                    .is_ok()
                {
                    self.last_ping = Some(Instant::now());
                    self.pings_without_rx += 1;
                }
            }
        } else {
            self.last_ping = None;
            self.pings_without_rx = 0;
        }
        HeartbeatOutcome::Alive
    }
}

impl SharedState {
    /// Shared part of an engine tick: expire abandoned barriers, run due send retries, answer
    /// peer barriers once local work drained, and advance `wait` callers. Returns true when the
    /// wire session must be closed. `disconnect_msg` is reported to pending `wait` callers.
    pub(super) async fn run_session_tick(
        &mut self,
        out_tx: &mpsc::Sender<WireMessage>,
        batch_rx: &mpsc::UnboundedReceiver<WatchBatch>,
        deferred_waits: &mut Vec<DeferredWait>,
        disconnect_msg: &str,
        mut session_dead: bool,
    ) -> bool {
        let expired: Vec<u64> = self
            .pending_barriers
            .iter()
            .filter(|(_, b)| b.started.elapsed() >= b.timeout)
            .map(|(id, _)| *id)
            .collect();
        for bid in expired {
            if let Some(b) = self.pending_barriers.remove(&bid) {
                let _ = b.reply.send(Err(anyhow!("等待同步超时 ({:?})", b.timeout)));
            }
        }

        if self.session_phase.data_ready() && !session_dead {
            if self.role == PeerRole::Host {
                self.expire_stale_reconciles(RECONCILE_TIMEOUT);
            }
            self.run_due_retries(out_tx).await;
        }

        if self.session_phase.data_ready() && !session_dead {
            // Acknowledge remote barriers only after our own local work drained.
            let barriers = std::mem::take(&mut self.incoming_barriers);
            let mut still_waiting = Vec::new();
            for (barrier_id, prof_filter) in barriers {
                match self.barrier_result(&prof_filter, batch_rx) {
                    Some(Ok(())) => {
                        for p in self.profiles.values() {
                            p.save_baseline();
                        }
                        if out_tx
                            .send(WireMessage::SyncBarrierAck {
                                barrier_id,
                                ok: true,
                                error: None,
                            })
                            .await
                            .is_err()
                        {
                            session_dead = true;
                            break;
                        }
                    }
                    Some(Err(err)) => {
                        if out_tx
                            .send(WireMessage::SyncBarrierAck {
                                barrier_id,
                                ok: false,
                                error: Some(err),
                            })
                            .await
                            .is_err()
                        {
                            session_dead = true;
                            break;
                        }
                    }
                    None => still_waiting.push((barrier_id, prof_filter)),
                }
            }
            if !session_dead {
                self.incoming_barriers = still_waiting;
            }
        }

        if self.session_phase.data_ready() && !session_dead {
            // Process deferred `wait` requests once local queues are idle.
            let mut pending = std::mem::take(deferred_waits);
            let mut remaining = Vec::new();
            while let Some((prof_filter, started, timeout, reply)) = pending.pop() {
                if started.elapsed() >= timeout {
                    let _ = reply.send(Err(anyhow!("等待同步超时 ({:?})", timeout)));
                    continue;
                }
                match self.wait_state(&prof_filter, batch_rx) {
                    WaitState::NotFound => {
                        let _ = reply.send(Err(anyhow!(
                            "未找到同步工程: {}",
                            prof_filter.clone().unwrap_or_default()
                        )));
                    }
                    WaitState::Failed => {
                        let _ = reply.send(Err(anyhow!(
                            "{}",
                            self.wait_failure_reason(&prof_filter)
                                .unwrap_or_else(|| "同步工程状态异常".into())
                        )));
                    }
                    WaitState::Idle if started.elapsed() >= Duration::from_millis(120) => {
                        let bid = self.next_barrier_id;
                        self.next_barrier_id += 1;
                        if out_tx
                            .send(WireMessage::SyncBarrier {
                                profile_id: prof_filter,
                                barrier_id: bid,
                            })
                            .await
                            .is_err()
                        {
                            let _ = reply.send(Err(anyhow!("{}", disconnect_msg)));
                            session_dead = true;
                            break;
                        }
                        self.pending_barriers.insert(
                            bid,
                            PendingBarrier {
                                started,
                                timeout,
                                reply,
                            },
                        );
                    }
                    _ => remaining.push((prof_filter, started, timeout, reply)),
                }
            }
            if session_dead {
                for (_, _, _, reply) in pending.into_iter().chain(remaining) {
                    let _ = reply.send(Err(anyhow!("{}", disconnect_msg)));
                }
            } else {
                *deferred_waits = remaining;
            }
        }

        session_dead
    }
}
