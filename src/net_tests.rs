//! End-to-end tests of network streaming over real iroh endpoints: QUIC, TLS identities,
//! datagrams, the whole handshake, talking to each other over loopback (no relay, no
//! DNS). Only the sound card is replaced, by a thread that pulls audio the way a device
//! callback would.

use crate::net::{self, read_framed, write_framed, NetHandle, NetOptions, ALPN};
use crate::netout::{NetConnector, NetSender, NetStats, PATH_DIRECT};
use crate::proto::{self, Packet, Status};
use crate::receiver::{self, ReceiverConfig, RxStatus, StartOutput};
use crate::slave::Settings;
use crate::supervisor::Connector;
use bytes::Bytes;
use iroh::endpoint::Connection;
use iroh::{EndpointAddr, EndpointId, SecretKey, TransportAddr};
use ringbuf::traits::{Producer, Split};
use ringbuf::HeapRb;
use std::sync::atomic::{AtomicBool, AtomicU32, Ordering};
use std::sync::{Arc, Mutex};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

fn wait_until(what: &str, mut cond: impl FnMut() -> bool) {
    let end = Instant::now() + Duration::from_secs(10);
    while !cond() {
        assert!(Instant::now() < end, "timed out waiting for: {what}");
        thread::sleep(Duration::from_millis(10));
    }
}

fn loopback(accept: bool, name: Option<&str>, key: SecretKey) -> Arc<NetHandle> {
    NetHandle::start(NetOptions {
        secret_key: Some(key),
        accept,
        advertise_name: name.map(String::from),
        lan_only: true,
        loopback_only: true,
        mdns: false,
        ..Default::default()
    })
    .expect("start loopback endpoint")
}

/// How to reach an endpoint that is only listening on loopback.
fn direct_addr(net: &NetHandle) -> EndpointAddr {
    EndpointAddr::from_parts(net.id(), net.endpoint.bound_sockets().into_iter().map(TransportAddr::Ip))
}

/// A receiver whose "sound card" records the peak level of every 10 ms it plays.
struct Rx {
    net: Arc<NetHandle>,
    status: Arc<RxStatus>,
    settings: Arc<Settings>,
    peaks: Arc<Mutex<Vec<f32>>>,
    stop: Arc<AtomicBool>,
    task: Option<tokio::task::JoinHandle<()>>,
}

impl Rx {
    fn start(peer_timeout_ms: u64, allow: Vec<EndpointId>) -> Rx {
        let net = loopback(true, Some("Test Receiver"), SecretKey::generate());
        let status = Arc::new(RxStatus::default());
        let settings = Arc::new(Settings::new(0, 0));
        let peaks = Arc::new(Mutex::new(Vec::new()));
        let stop = Arc::new(AtomicBool::new(false));

        let p2 = peaks.clone();
        let start_output: StartOutput = Box::new(move |slave, out_stop, stats| {
            let peaks = p2.clone();
            thread::spawn(move || {
                stats.connected.store(true, Ordering::Relaxed);
                let mut buf = vec![0.0f32; 480 * 2]; // 10 ms of 48 kHz stereo
                while !out_stop.load(Ordering::Relaxed) {
                    slave.lock().unwrap().fill(&mut buf);
                    let pk = buf.iter().fold(0.0f32, |m, s| m.max(s.abs()));
                    peaks.lock().unwrap().push(pk);
                    thread::sleep(Duration::from_millis(10));
                }
                stats.connected.store(false, Ordering::Relaxed);
            })
        });

        let cfg = ReceiverConfig {
            name: "Test Receiver".into(),
            jitter_ms: 20,
            peer_timeout: Duration::from_millis(peer_timeout_ms),
        };
        let master = Arc::new(AtomicU32::new(1.0f32.to_bits()));
        let task = net.spawn(receiver::serve(
            net.clone(),
            cfg,
            master,
            settings.clone(),
            start_output,
            status.clone(),
            allow,
            stop.clone(),
        ));
        Rx { net, status, settings, peaks, stop, task: Some(task) }
    }

    fn addr(&self) -> EndpointAddr {
        direct_addr(&self.net)
    }

    fn recent_peak(&self, n: usize) -> f32 {
        let p = self.peaks.lock().unwrap();
        p[p.len().saturating_sub(n)..].iter().fold(0.0f32, |m, s| m.max(*s))
    }
}

impl Drop for Rx {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::Relaxed);
        if let Some(t) = self.task.take() {
            let _ = self.net.block_on(t);
        }
    }
}

/// A broadcaster's view of one receiver, with a feeder thread that "captures" a sine.
struct Tx {
    connector: NetConnector,
    settings: Arc<Settings>,
    stats: Arc<NetStats>,
    feeder_stop: Arc<AtomicBool>,
    feeder: Option<JoinHandle<()>>,
}

impl Tx {
    fn new(rx: EndpointAddr) -> Tx {
        let net = loopback(false, None, SecretKey::generate());
        let (mut prod, cons) = HeapRb::<f32>::new(48_000 * 2 * 2).split();
        let settings = Arc::new(Settings::new(0, 100));
        let stats = Arc::new(NetStats::default());
        let connector = NetConnector {
            net,
            addr: rx,
            sender: Arc::new(Mutex::new(NetSender::new(cons, 2))),
            settings: settings.clone(),
            stats: stats.clone(),
            rate: 48_000,
            channels: 2,
            handshake_timeout: Duration::from_secs(5),
        };
        let feeder_stop = Arc::new(AtomicBool::new(false));
        let fs = feeder_stop.clone();
        let feeder = thread::spawn(move || {
            let mut phase = 0.0f32;
            let mut next = Instant::now();
            while !fs.load(Ordering::Relaxed) {
                let mut chunk = Vec::with_capacity(960);
                for _ in 0..480 {
                    let s = phase.sin() * 0.5;
                    phase += 0.1;
                    chunk.push(s);
                    chunk.push(s);
                }
                let _ = prod.push_slice(&chunk);
                next += Duration::from_millis(10);
                thread::sleep(next.saturating_duration_since(Instant::now()));
            }
        });
        Tx { connector, settings, stats, feeder_stop, feeder: Some(feeder) }
    }
}

impl Drop for Tx {
    fn drop(&mut self) {
        self.feeder_stop.store(true, Ordering::Relaxed);
        if let Some(j) = self.feeder.take() {
            let _ = j.join();
        }
    }
}

/// Speak the handshake by hand, as any other client could. Keeps the connection open.
fn raw_handshake(
    net: &NetHandle,
    to: EndpointAddr,
    session: u32,
    rate: u32,
    ch: u16,
    frames: u16,
) -> Result<(Connection, Status), String> {
    net.block_on(async {
        let conn = net.endpoint.connect(to, ALPN).await.map_err(|e| format!("connect: {e}"))?;
        let (mut send, mut recv) = conn.open_bi().await.map_err(|e| format!("open_bi: {e}"))?;
        let mut b = Vec::new();
        proto::encode_hello(&mut b, session, rate, ch, frames, "raw");
        write_framed(&mut send, &b).await.map_err(|e| format!("write: {e}"))?;
        send.finish().map_err(|e| format!("finish: {e}"))?;
        let ack = read_framed(&mut recv).await.map_err(|e| format!("read: {e}"))?;
        match proto::decode(&ack) {
            Some(Packet::Ack { session: s, status, .. }) if s == session => Ok((conn, status)),
            other => Err(format!("unexpected reply: {other:?}")),
        }
    })
}

#[test]
fn audio_and_every_control_flow_over_iroh() {
    let rx = Rx::start(1500, vec![]);
    let mut tx = Tx::new(rx.addr());
    let conn = tx.connector.connect().expect("connect to receiver");

    wait_until("session starts", || rx.status.active.load(Ordering::Relaxed));
    wait_until("audio is audible at the receiver", || rx.recent_peak(20) > 0.4);

    // volume set on the broadcaster changes what the receiver plays
    tx.settings.adjust_volume(-50);
    wait_until("volume halves", || (0.2..0.3).contains(&rx.recent_peak(20)));

    // mute and unmute
    tx.settings.toggle_mute();
    wait_until("muted", || rx.recent_peak(20) < 0.001);
    tx.settings.toggle_mute();
    wait_until("unmuted", || rx.recent_peak(20) > 0.2);

    // delay is carried across (its audible effect is covered by the slave tests)
    tx.settings.adjust_delay(100);
    wait_until("delay arrives", || rx.settings.delay_ms.load(Ordering::Relaxed) == 100);

    // the broadcaster learns how the receiver is doing, and how it is connected
    wait_until("stats flow back", || tx.stats.received.load(Ordering::Relaxed) > 50);
    assert_eq!(tx.stats.lost.load(Ordering::Relaxed), 0, "loopback must not lose packets");
    let rtt = tx.stats.rtt_us.load(Ordering::Relaxed);
    assert!(rtt < 50_000, "rtt {rtt} us");
    assert!(tx.stats.playing.load(Ordering::Relaxed), "receiver reports a working output");
    assert!(tx.stats.packets_sent.load(Ordering::Relaxed) > 50);
    wait_until("path reported", || tx.stats.path.load(Ordering::Relaxed) == PATH_DIRECT);

    // a clean disconnect frees the receiver at once
    drop(conn);
    wait_until("receiver sees the close", || !rx.status.active.load(Ordering::Relaxed));

    // reconnecting starts a fresh session and audio resumes (volume 50%, delay 100 ms kept)
    let _conn2 = tx.connector.connect().expect("reconnect");
    wait_until("second session", || rx.status.sessions.load(Ordering::Relaxed) == 2);
    wait_until("audio resumes after reconnect", || rx.recent_peak(20) > 0.15);
    assert!(rx.recent_peak(20) < 0.3, "volume setting survived the reconnect");
}

#[test]
fn a_ticket_is_enough_to_connect() {
    let rx = Rx::start(1500, vec![]);
    // what `--receive` prints, and what the broadcaster pastes
    let ticket = rx.net.ticket();
    let addr = net::parse_target(&ticket).expect("ticket parses");
    assert_eq!(addr.id, rx.net.id());
    let mut tx = Tx::new(addr);
    let _conn = tx.connector.connect().expect("connect with a ticket");
    wait_until("audio flows", || rx.recent_peak(20) > 0.4);
}

#[test]
fn a_dead_receiver_is_noticed_and_connecting_fails_clearly() {
    let rx = Rx::start(1500, vec![]);
    let mut tx = Tx::new(rx.addr());
    let mut conn = tx.connector.connect().expect("connect");
    assert!(tx.connector.is_alive(&mut conn));

    drop(rx); // the receiver goes away
    wait_until("broadcaster notices", || !tx.connector.is_alive(&mut conn));
    drop(conn);
    // while it is gone, connecting fails with a clear message instead of hanging
    tx.connector.handshake_timeout = Duration::from_millis(1500);
    let err = tx.connector.connect().err().expect("nobody home").to_string();
    assert!(err.contains("cannot reach") || err.contains("no answer"), "{err}");
}

#[test]
fn the_receiver_gives_up_on_a_silent_broadcaster() {
    let rx = Rx::start(400, vec![]);
    let client = loopback(false, None, SecretKey::generate());
    let (_conn, status) = raw_handshake(&client, rx.addr(), 11, 48_000, 2, 120).expect("handshake");
    assert_eq!(status, Status::Ok);
    wait_until("session active", || rx.status.active.load(Ordering::Relaxed));
    // connected but sending nothing: the session must end by timeout, not hang forever
    wait_until("session times out", || !rx.status.active.load(Ordering::Relaxed));
    // and the receiver is free again for a new one
    let (_c2, status) = raw_handshake(&client, rx.addr(), 12, 48_000, 2, 120).expect("second handshake");
    assert_eq!(status, Status::Ok);
    assert_eq!(rx.status.sessions.load(Ordering::Relaxed), 2);
}

#[test]
fn handshake_edge_cases() {
    let rx = Rx::start(5_000, vec![]);
    let a = loopback(false, None, SecretKey::generate());

    // impossible formats are refused and start nothing
    for (rate, ch, frames) in [(48_000, 0, 120), (5, 2, 120), (48_000, 2, 150), (48_000, 2, 9_000)] {
        let (_c, st) = raw_handshake(&a, rx.addr(), 1, rate, ch, frames).expect("handshake");
        assert_eq!(st, Status::Unsupported, "{rate} Hz {ch} ch {frames} frames");
    }
    assert_eq!(rx.status.sessions.load(Ordering::Relaxed), 0);

    // a good HELLO starts a session
    let (conn1, st) = raw_handshake(&a, rx.addr(), 20, 48_000, 2, 120).expect("handshake");
    assert_eq!(st, Status::Ok);
    wait_until("session active", || rx.status.active.load(Ordering::Relaxed));

    // junk datagrams and datagrams for another session are ignored; the session survives
    conn1.send_datagram(Bytes::from_static(b"definitely not audio")).unwrap();
    let mut b = Vec::new();
    proto::encode_audio_start(&mut b, 999, 0, 1);
    proto::push_samples(&mut b, &[1.0, 1.0]);
    conn1.send_datagram(Bytes::copy_from_slice(&b)).unwrap();
    thread::sleep(Duration::from_millis(200));
    assert!(rx.status.active.load(Ordering::Relaxed), "junk must not end the session");

    // a DIFFERENT identity is told the receiver is busy, and the session is undisturbed
    let other = loopback(false, None, SecretKey::generate());
    let (_c, st) = raw_handshake(&other, rx.addr(), 30, 48_000, 2, 120).expect("handshake");
    assert_eq!(st, Status::Busy);
    assert_eq!(rx.status.sessions.load(Ordering::Relaxed), 1);
    assert!(rx.status.active.load(Ordering::Relaxed));

    // the SAME identity coming back (restarted broadcaster) takes the session over
    let (_conn2, st) = raw_handshake(&a, rx.addr(), 21, 48_000, 2, 120).expect("handshake");
    assert_eq!(st, Status::Ok);
    wait_until("takeover", || rx.status.sessions.load(Ordering::Relaxed) == 2);
}

#[test]
fn the_allow_list_keeps_strangers_out() {
    let friend_key = SecretKey::generate();
    let rx = Rx::start(5_000, vec![friend_key.public()]);
    let friend = loopback(false, None, friend_key);
    let stranger = loopback(false, None, SecretKey::generate());

    let (_c, st) = raw_handshake(&friend, rx.addr(), 1, 48_000, 2, 120).expect("friend is let in");
    assert_eq!(st, Status::Ok);
    assert_eq!(rx.status.sessions.load(Ordering::Relaxed), 1);

    let denied = raw_handshake(&stranger, rx.addr(), 2, 48_000, 2, 120);
    assert!(denied.is_err(), "a stranger must not get past the handshake: {denied:?}");
    assert_eq!(rx.status.sessions.load(Ordering::Relaxed), 1);
}

/// mDNS needs working multicast on a real network interface, which CI sandboxes and
/// some firewalls do not provide, so this one is opt-in: `cargo test -- --ignored mdns`.
#[test]
#[ignore = "needs multicast on the local network"]
fn mdns_discovers_a_receiver_by_name() {
    let rx = NetHandle::start(NetOptions {
        secret_key: Some(SecretKey::generate()),
        accept: true,
        advertise_name: Some("Kitchen".into()),
        lan_only: true,
        mdns: true,
        ..Default::default()
    })
    .unwrap();
    let bc = NetHandle::start(NetOptions { secret_key: Some(SecretKey::generate()), lan_only: true, mdns: true, ..Default::default() })
        .unwrap();
    wait_until("receiver discovered", || bc.receivers().iter().any(|p| p.id == rx.id() && p.name == "Kitchen"));
    rx.set_busy(true);
    wait_until("busy flag follows", || bc.receivers().iter().any(|p| p.id == rx.id() && p.busy));
}
