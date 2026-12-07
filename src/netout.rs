//! Broadcaster side of network streaming: one [`NetConnector`] per receiver, supervised
//! exactly like a local output (connect, watch, reconnect with backoff).
//!
//! The broadcaster does no timing work: it forwards the audio it captures as it
//! arrives and sends the user's per-output settings (delay, volume, mute) to the
//! receiver, which applies them with the same playback pipeline a local output uses.
//! So every control behaves as it does for a local device.
//!
//! Transport: an iroh QUIC connection. The handshake runs on a reliable stream; audio,
//! settings and statistics are QUIC datagrams (unreliable: a lost packet never stalls
//! the stream behind a retransmission).

use crate::net::{read_framed, write_framed, NetHandle, ALPN};
use crate::proto::{self, Packet, Status};
use crate::slave::Settings;
use crate::supervisor::Connector;
use anyhow::{anyhow, bail, Result};
use bytes::Bytes;
use iroh::endpoint::{Connection, SendDatagramError};
use iroh::EndpointAddr;
use ringbuf::traits::{Consumer, Observer};
use ringbuf::HeapCons;
use std::sync::atomic::{AtomicBool, AtomicU32, AtomicU64, AtomicU8, Ordering};
use std::sync::{Arc, Mutex};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

/// No answer from the receiver for this long means it is gone. Wi-Fi reconnects can
/// take several seconds, so give iroh time to migrate the existing QUIC connection
/// before tearing down the audio session and starting a fresh handshake.
pub const PEER_TIMEOUT: Duration = Duration::from_secs(5);
const HEARTBEAT: Duration = Duration::from_millis(250);

/// Which path the connection currently uses.
pub const PATH_UNKNOWN: u8 = 0;
pub const PATH_DIRECT: u8 = 1;
pub const PATH_RELAY: u8 = 2;

/// What the receiver last told us about itself, plus the link. Read by the UI.
#[derive(Default)]
pub struct NetStats {
    pub rtt_us: AtomicU32,
    pub remote_fill_ms: AtomicU32,
    pub remote_target_ms: AtomicU32,
    pub received: AtomicU32,
    pub lost: AtomicU32,
    pub underruns: AtomicU32,
    pub playing: AtomicBool, // the receiver has a working output device
    pub packets_sent: AtomicU64,
    /// `PATH_DIRECT` after a successful hole punch (or on one LAN), `PATH_RELAY` while
    /// traffic still goes through a relay server.
    pub path: AtomicU8,
}

impl NetStats {
    pub fn loss_pct(&self) -> f32 {
        let (r, l) = (self.received.load(Ordering::Relaxed) as f32, self.lost.load(Ordering::Relaxed) as f32);
        if r + l == 0.0 {
            0.0
        } else {
            100.0 * l / (r + l)
        }
    }
}

/// Turns captured audio into packets. Pure logic: no network, so it is testable.
pub struct NetSender {
    cons: HeapCons<f32>,
    ch: usize,
    fpp: usize, // frames per packet
    session: u32,
    seq: u32,
    buf: Vec<u8>,
    scratch: Vec<f32>,
}

impl NetSender {
    pub fn new(cons: HeapCons<f32>, ch: usize) -> Self {
        let fpp = proto::packet_frames(ch);
        NetSender { cons, ch, fpp, session: 0, seq: 0, buf: Vec::with_capacity(1100), scratch: vec![0.0; fpp * ch] }
    }

    pub fn frames_per_packet(&self) -> usize {
        self.fpp
    }

    /// Bytes of one full audio packet on the wire.
    pub fn packet_bytes(&self) -> usize {
        proto::HEADER_LEN + 2 + self.fpp * self.ch * 4
    }

    fn buffered_packets(&self) -> usize {
        self.cons.occupied_len() / (self.fpp * self.ch)
    }

    /// Begin a new session: audio buffered while nobody was listening is stale, drop it.
    pub fn start_session(&mut self, session: u32) {
        let n = self.cons.occupied_len();
        self.cons.skip(n);
        self.session = session;
        self.seq = 0;
    }

    /// Send at most one packet, letting the network thread pace the stream instead of
    /// dumping an entire capture callback into the socket as one burst.
    pub fn pump_one(&mut self, send: impl FnMut(&[u8])) -> bool {
        self.pump_limit(1, send) == 1
    }

    fn pump_limit(&mut self, limit: usize, mut send: impl FnMut(&[u8])) -> usize {
        let need = self.fpp * self.ch;
        let mut n = 0;
        while n < limit && self.cons.occupied_len() >= need {
            self.cons.pop_slice(&mut self.scratch[..need]);
            proto::encode_audio_start(&mut self.buf, self.session, self.seq, self.fpp as u16);
            proto::push_samples(&mut self.buf, &self.scratch[..need]);
            send(&self.buf);
            self.seq = self.seq.wrapping_add(1);
            n += 1;
        }
        n
    }
}

pub fn local_name() -> String {
    std::env::var("COMPUTERNAME")
        .or_else(|_| std::env::var("HOSTNAME"))
        .or_else(|_| std::env::var("HOST"))
        .unwrap_or_else(|_| "audio-fanout".to_string())
}

pub fn new_session_id() -> u32 {
    static COUNTER: AtomicU32 = AtomicU32::new(1);
    let nanos = SystemTime::now().duration_since(UNIX_EPOCH).map(|d| d.subsec_nanos()).unwrap_or(0);
    (nanos ^ COUNTER.fetch_add(1, Ordering::Relaxed).wrapping_mul(2_654_435_761)).max(1)
}

pub struct NetConnector {
    pub net: Arc<NetHandle>,
    pub addr: EndpointAddr,
    pub sender: Arc<Mutex<NetSender>>,
    pub settings: Arc<Settings>,
    pub stats: Arc<NetStats>,
    pub rate: u32,
    pub channels: u16,
    /// Connecting can take a few seconds: finding the peer, hole punching, or going
    /// through a relay first.
    pub handshake_timeout: Duration,
}

pub struct NetConn {
    stop: Arc<AtomicBool>,
    alive: Arc<AtomicBool>,
    join: Option<JoinHandle<()>>,
    conn: Connection,
    desc: String,
}

impl Drop for NetConn {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::Relaxed);
        if let Some(j) = self.join.take() {
            let _ = j.join();
        }
        self.conn.close(0u32.into(), b"bye"); // tells the receiver at once
    }
}

impl Connector for NetConnector {
    type Conn = NetConn;

    fn connect(&mut self) -> Result<NetConn> {
        let (rate, channels) = (self.rate, self.channels);
        let (fpp, need) = {
            let s = self.sender.lock().map_err(|_| anyhow!("sender lock poisoned"))?;
            (s.frames_per_packet(), s.packet_bytes())
        };
        let session = new_session_id();
        let endpoint = self.net.endpoint.clone();
        let (addr, timeout) = (self.addr.clone(), self.handshake_timeout);

        let (conn, peer_name) = self.net.block_on(async move {
            tokio::time::timeout(timeout, async {
                let conn = endpoint
                    .connect(addr, ALPN)
                    .await
                    .map_err(|e| anyhow!("cannot reach the receiver: {e}"))?;
                let (mut send, mut recv) = conn.open_bi().await?;
                let mut out = Vec::new();
                proto::encode_hello(&mut out, session, rate, channels, fpp as u16, &local_name());
                write_framed(&mut send, &out).await?;
                send.finish()?;
                let ack = read_framed(&mut recv).await?;
                match proto::decode(&ack) {
                    Some(Packet::Ack { session: s, status, name }) if s == session => match status {
                        Status::Ok => Ok((conn, name.to_string())),
                        Status::Busy => bail!("receiver is busy with another broadcaster"),
                        Status::Unsupported => bail!("receiver does not support this audio format"),
                    },
                    _ => bail!("unexpected reply from the receiver"),
                }
            })
            .await
            .map_err(|_| anyhow!("no answer from the receiver (is it running? is it reachable?)"))?
        })?;

        let max = conn.max_datagram_size().ok_or_else(|| anyhow!("receiver does not accept datagrams"))?;
        if need > max {
            bail!("this network path only carries {max}-byte datagrams, audio packets need {need}");
        }

        self.sender.lock().map_err(|_| anyhow!("sender lock poisoned"))?.start_session(session);
        let (stop, alive) = (Arc::new(AtomicBool::new(false)), Arc::new(AtomicBool::new(true)));
        let epoch = Instant::now();
        let last_pong = Arc::new(AtomicU64::new(0)); // ms since epoch

        // Reader: PONGs (statistics) and the connection closing.
        {
            let (conn, stats, alive, stop, last_pong) =
                (conn.clone(), self.stats.clone(), alive.clone(), stop.clone(), last_pong.clone());
            self.net.spawn(async move {
                loop {
                    tokio::select! {
                        dg = conn.read_datagram() => match dg {
                            Ok(b) => {
                                if let Some(Packet::Pong { session: s, t_us, fill_ms, target_ms, received, lost, underruns, playing }) =
                                    proto::decode(&b)
                                {
                                    if s == session {
                                        last_pong.store(epoch.elapsed().as_millis() as u64, Ordering::Relaxed);
                                        let rtt = (epoch.elapsed().as_micros() as u64).saturating_sub(t_us);
                                        stats.rtt_us.store(rtt.min(u32::MAX as u64) as u32, Ordering::Relaxed);
                                        stats.remote_fill_ms.store(fill_ms as u32, Ordering::Relaxed);
                                        stats.remote_target_ms.store(target_ms as u32, Ordering::Relaxed);
                                        stats.received.store(received, Ordering::Relaxed);
                                        stats.lost.store(lost, Ordering::Relaxed);
                                        stats.underruns.store(underruns, Ordering::Relaxed);
                                        stats.playing.store(playing, Ordering::Relaxed);
                                    }
                                }
                            }
                            Err(_) => {
                                alive.store(false, Ordering::Relaxed); // closed by the peer, or lost
                                break;
                            }
                        },
                        _ = tokio::time::sleep(Duration::from_millis(100)) => {
                            if stop.load(Ordering::Relaxed) { break; }
                        }
                    }
                }
            });
        }

        let join = {
            let (sender, settings, stats) = (self.sender.clone(), self.settings.clone(), self.stats.clone());
            let (stop, alive, conn, last_pong) = (stop.clone(), alive.clone(), conn.clone(), last_pong.clone());
            let packet_period = Duration::from_secs_f64(fpp as f64 / rate.max(1) as f64);
            thread::Builder::new()
                .name("fanout-net-send".into())
                .spawn(move || send_loop(conn, session, sender, settings, stats, stop, alive, epoch, last_pong, packet_period, need))
                .map_err(|e| anyhow!("cannot start sender thread: {e}"))?
        };
        Ok(NetConn { stop, alive, join: Some(join), conn, desc: format!("{peer_name} (iroh, {rate} Hz, {channels} ch)") })
    }

    fn is_alive(&mut self, c: &mut NetConn) -> bool {
        c.alive.load(Ordering::Relaxed)
    }

    fn describe(&self, c: &NetConn) -> String {
        c.desc.clone()
    }
}

fn path_of(conn: &Connection) -> u8 {
    conn.paths()
        .iter()
        .find(|p| p.is_selected())
        .map(|p| if p.is_relay() { PATH_RELAY } else { PATH_DIRECT })
        .unwrap_or(PATH_UNKNOWN)
}

/// Forward audio and send settings the moment they change (and as a heartbeat). Audio
/// is paced at its sample duration: capture callbacks commonly contain several packets,
/// and queueing all of them at once needlessly bursts into Wi-Fi and QUIC buffers.
#[allow(clippy::too_many_arguments)]
fn send_loop(
    conn: Connection,
    session: u32,
    sender: Arc<Mutex<NetSender>>,
    settings: Arc<Settings>,
    stats: Arc<NetStats>,
    stop: Arc<AtomicBool>,
    alive: Arc<AtomicBool>,
    epoch: Instant,
    last_pong: Arc<AtomicU64>,
    packet_period: Duration,
    packet_bytes: usize,
) {
    let mut out = Vec::with_capacity(64);
    let mut last_sent: Option<(u16, u8, bool)> = None;
    let mut last_state_at = Instant::now();
    let mut last_path_at = Instant::now() - Duration::from_secs(1);
    let mut next_audio_at = Instant::now();
    let mut state_seq = 0u32;
    // the receiver has had no chance to answer yet: count from now
    last_pong.store(epoch.elapsed().as_millis() as u64, Ordering::Relaxed);

    while !stop.load(Ordering::Relaxed) && alive.load(Ordering::Relaxed) {
        let now = Instant::now();
        let mut dead = false;
        if now >= next_audio_at {
            let mut sent = false;
            let mut buffered = 0;
            // send_datagram discards older queued audio when its buffer is full. Leave the
            // samples in our own ring instead, so iroh never silently reorders that policy.
            if conn.datagram_send_buffer_space() >= packet_bytes {
                if let Ok(mut s) = sender.lock() {
                    sent = s.pump_one(|pkt| {
                        if let Err(e) = conn.send_datagram(Bytes::copy_from_slice(pkt)) {
                            if matches!(e, SendDatagramError::ConnectionLost(_)) {
                                dead = true;
                            }
                        }
                    });
                    buffered = s.buffered_packets();
                }
            }
            if sent {
                stats.packets_sent.fetch_add(1, Ordering::Relaxed);
                next_audio_at += packet_period;
                // Permit a small amount of catch-up after scheduling jitter, but never a
                // long burst. A backlog remains buffered instead of hammering the receiver.
                if now.saturating_duration_since(next_audio_at) > Duration::from_millis(10) {
                    next_audio_at = now + packet_period;
                }
                // The capture clock is not necessarily the same as Instant's clock. If it
                // runs slightly fast, drain the backlog at bounded 2x speed rather than
                // letting it grow until the source ring fills after a long session.
                if buffered > 8 {
                    next_audio_at = next_audio_at.min(now + packet_period / 2);
                }
            } else {
                next_audio_at = now + Duration::from_millis(1);
            }
        }
        if dead {
            break;
        }

        let cur = (
            settings.delay_ms.load(Ordering::Relaxed) as u16,
            settings.volume_pct.load(Ordering::Relaxed) as u8,
            settings.muted.load(Ordering::Relaxed),
        );
        if last_sent != Some(cur) || last_state_at.elapsed() >= HEARTBEAT {
            proto::encode_state(&mut out, session, state_seq, cur.0, cur.1, cur.2, epoch.elapsed().as_micros() as u64);
            if conn.datagram_send_buffer_space() >= out.len() {
                match conn.send_datagram(Bytes::copy_from_slice(&out)) {
                    Ok(()) => {
                        state_seq = state_seq.wrapping_add(1);
                        last_sent = Some(cur);
                        last_state_at = Instant::now();
                    }
                    Err(SendDatagramError::ConnectionLost(_)) => break,
                    Err(_) => {} // retry on the next pass without dropping queued audio
                }
            }
        }

        if last_path_at.elapsed() >= Duration::from_secs(1) {
            stats.path.store(path_of(&conn), Ordering::Relaxed);
            last_path_at = Instant::now();
        }

        let silent_for = (epoch.elapsed().as_millis() as u64).saturating_sub(last_pong.load(Ordering::Relaxed));
        if Duration::from_millis(silent_for) > PEER_TIMEOUT {
            break; // receiver gone: let the supervisor reconnect
        }
        // Some channel counts need packets less than 1 ms apart. Sleep only to the next
        // deadline; an overdue deadline then runs again immediately instead of under-sending.
        let wait = next_audio_at.saturating_duration_since(Instant::now());
        thread::sleep(wait.min(Duration::from_millis(1)));
    }
    alive.store(false, Ordering::Relaxed);
}

#[cfg(test)]
mod tests {
    use super::*;
    use ringbuf::traits::{Producer, Split};
    use ringbuf::HeapRb;

    #[test]
    fn pump_packetizes_exactly_and_keeps_the_remainder() {
        let rb = HeapRb::<f32>::new(48_000 * 2);
        let (mut prod, cons) = rb.split();
        let mut tx = NetSender::new(cons, 2);
        assert_eq!(tx.frames_per_packet(), 120);
        assert!(tx.packet_bytes() < 1100);
        tx.start_session(77);

        // 1000 frames of a ramp: 8 whole packets (960 frames), 40 left over
        let samples: Vec<f32> = (0..2000).map(|i| i as f32 / 2000.0).collect();
        prod.push_slice(&samples);
        let mut packets: Vec<Vec<u8>> = Vec::new();
        let sent = tx.pump_limit(usize::MAX, |p| packets.push(p.to_vec()));
        assert_eq!(sent, 8);
        for (i, p) in packets.iter().enumerate() {
            match proto::decode(p) {
                Some(Packet::Audio { session: 77, seq, frames: 120, data }) => {
                    assert_eq!(seq, i as u32);
                    let got: Vec<f32> = data.chunks_exact(4).map(|c| f32::from_le_bytes(c.try_into().unwrap())).collect();
                    assert_eq!(got, &samples[i * 240..(i + 1) * 240]);
                }
                other => panic!("{other:?}"),
            }
        }
        // the remainder waits for more audio, then goes out in order
        assert_eq!(tx.pump_limit(usize::MAX, |_| panic!("nothing complete yet")), 0);
        prod.push_slice(&samples[..160]); // 80 more frames: 40 + 80 = one full packet
        let mut next = Vec::new();
        assert_eq!(tx.pump_limit(usize::MAX, |p| next.push(p.to_vec())), 1);
        assert!(matches!(proto::decode(&next[0]), Some(Packet::Audio { seq: 8, .. })));
    }

    #[test]
    fn pump_one_limits_a_capture_burst_to_one_packet() {
        let rb = HeapRb::<f32>::new(48_000 * 2);
        let (mut prod, cons) = rb.split();
        let mut tx = NetSender::new(cons, 2);
        tx.start_session(9);
        prod.push_slice(&vec![0.25f32; 960 * 2]); // eight packets arrive in one callback

        let mut packets = Vec::new();
        assert!(tx.pump_one(|p| packets.push(p.to_vec())));
        assert_eq!(packets.len(), 1);
        assert!(matches!(proto::decode(&packets[0]), Some(Packet::Audio { session: 9, seq: 0, .. })));
        assert_eq!(tx.buffered_packets(), 7);
        assert_eq!(tx.pump_limit(usize::MAX, |_| {}), 7, "the rest remains queued for later deadlines");
    }

    #[test]
    fn a_new_session_drops_stale_audio() {
        let rb = HeapRb::<f32>::new(48_000 * 2);
        let (mut prod, cons) = rb.split();
        let mut tx = NetSender::new(cons, 2);
        prod.push_slice(&vec![0.5f32; 10_000]); // piled up while the receiver was away
        tx.start_session(1);
        assert_eq!(tx.pump_limit(usize::MAX, |_| panic!("stale audio must not be sent")), 0);
    }

    #[test]
    fn loss_percentage() {
        let s = NetStats::default();
        assert_eq!(s.loss_pct(), 0.0);
        s.received.store(990, Ordering::Relaxed);
        s.lost.store(10, Ordering::Relaxed);
        assert!((s.loss_pct() - 1.0).abs() < 1e-4);
    }
}
