//! Receiver side: a "network speaker". Accepts a connection from a broadcaster, turns
//! its packets into audio, and plays it on a local device through the same
//! drift-correcting pipeline as every other output. All controls (delay, volume, mute)
//! come from the broadcaster; the receiver's own system volume is applied on top.
//!
//! One broadcaster at a time. The same broadcaster reconnecting (same identity) takes
//! over its old session; a different one is told the receiver is busy. With `--allow`,
//! only the listed identities may connect at all.

use crate::connectors::OutputConnector;
use crate::log::log;
use crate::net::{read_framed, write_framed, NetHandle, NetOptions};
use crate::netout::{local_name, PEER_TIMEOUT};
use crate::proto::{self, Packet, Status};
use crate::slave::{Settings, Slave, Stats};
use crate::supervisor::{self, Timing};
use crate::volume;
use anyhow::{anyhow, Result};
use iroh::endpoint::Connection;
use iroh::EndpointId;
use ringbuf::traits::{Producer, Split};
use ringbuf::{HeapProd, HeapRb};
use std::sync::atomic::{AtomicBool, AtomicU32, Ordering};
use std::sync::{Arc, Mutex};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

/// Short gaps are filled with silence so the timeline (and therefore every output's
/// delay) stays put. Longer ones are left to the playback pipeline to re-prime.
pub const MAX_FILL_PACKETS: u32 = 20;
/// QUIC datagrams are unordered. Give a missing sequence number this long to arrive
/// before calling it lost; 20 ms is short enough to fit inside the jitter cushion.
const REORDER_WINDOW: Duration = Duration::from_millis(20);
/// Bound both memory use and the sequence-number jump accepted from one datagram.
const MAX_PENDING_PACKETS: i32 = 64;

struct PendingPacket {
    seq: u32,
    frames: u16,
    data: Vec<u8>,
}

/// Turns packets into ring-buffer samples and keeps the loss books. Pure logic.
pub struct Ingest {
    ch: usize,
    expected: Option<u32>,
    pending: Vec<PendingPacket>,
    gap_since: Option<Instant>,
    scratch: Vec<f32>,
    pub received: u32,
    pub lost: u32,
    pub late: u32,
}

impl Ingest {
    pub fn new(ch: usize) -> Self {
        Ingest {
            ch,
            expected: None,
            pending: Vec::new(),
            gap_since: None,
            scratch: Vec::with_capacity(2048),
            received: 0,
            lost: 0,
            late: 0,
        }
    }

    pub fn on_audio(&mut self, seq: u32, frames: u16, data: &[u8], prod: &mut impl Producer<Item = f32>) {
        self.on_audio_at(Instant::now(), seq, frames, data, prod);
    }

    /// Give delayed packets another chance to arrive even if no newer datagram arrives.
    pub fn flush(&mut self, prod: &mut impl Producer<Item = f32>) {
        self.flush_at(Instant::now(), prod);
    }

    fn on_audio_at(
        &mut self,
        now: Instant,
        seq: u32,
        frames: u16,
        data: &[u8],
        prod: &mut impl Producer<Item = f32>,
    ) {
        let n = frames as usize * self.ch;
        if frames == 0 || data.len() != n * 4 {
            return; // does not match the session's format
        }
        let exp = *self.expected.get_or_insert(seq);
        let mut diff = seq.wrapping_sub(exp) as i32; // wrap-safe ordering
        if diff < 0 {
            self.late += 1; // duplicate or arrived after its slot was already skipped
            return;
        }
        if self.pending.iter().any(|p| p.seq == seq) {
            self.late += 1;
            return;
        }
        if diff > MAX_PENDING_PACKETS {
            // A very large jump is a real discontinuity, not ordinary reordering. Finish
            // the old sequence first, then resume at the new one without allocating for it.
            self.drain(now, true, prod);
            let exp = self.expected.expect("an initial sequence was set");
            diff = seq.wrapping_sub(exp) as i32;
            if diff < 0 {
                self.late += 1;
                return;
            }
            if diff > MAX_PENDING_PACKETS {
                self.note_gap(diff as u32, frames, prod);
                self.expected = Some(seq);
            }
        }
        self.pending.push(PendingPacket { seq, frames, data: data.to_vec() });
        self.drain(now, false, prod);
    }

    fn flush_at(&mut self, now: Instant, prod: &mut impl Producer<Item = f32>) {
        self.drain(now, false, prod);
    }

    /// Release contiguous audio immediately. Only expire a gap after the reorder window,
    /// so receiving sequence 0, 2, 1 produces 0, 1, 2 rather than a false packet loss.
    fn drain(&mut self, now: Instant, force: bool, prod: &mut impl Producer<Item = f32>) {
        loop {
            let Some(exp) = self.expected else { return };
            if let Some(pos) = self.pending.iter().position(|p| p.seq == exp) {
                let packet = self.pending.remove(pos);
                self.expected = Some(exp.wrapping_add(1));
                self.gap_since = None;
                self.write_packet(&packet, prod);
                continue;
            }

            let nearest = self
                .pending
                .iter()
                .filter_map(|p| {
                    let ahead = p.seq.wrapping_sub(exp) as i32;
                    (ahead > 0).then_some((ahead, p.seq, p.frames))
                })
                .min_by_key(|(ahead, _, _)| *ahead);
            let Some((ahead, seq, frames)) = nearest else {
                self.gap_since = None;
                return;
            };
            if !force {
                let since = *self.gap_since.get_or_insert(now);
                if now.saturating_duration_since(since) < REORDER_WINDOW {
                    return;
                }
            }
            self.note_gap(ahead as u32, frames, prod);
            self.expected = Some(seq);
            self.gap_since = None;
        }
    }

    fn note_gap(&mut self, missing: u32, frames: u16, prod: &mut impl Producer<Item = f32>) {
        self.lost = self.lost.saturating_add(missing);
        if missing <= MAX_FILL_PACKETS {
            let silence = missing as usize * frames as usize * self.ch;
            if prod.vacant_len() >= silence {
                prod.push_iter(std::iter::repeat_n(0.0f32, silence));
            }
        }
    }

    fn write_packet(&mut self, packet: &PendingPacket, prod: &mut impl Producer<Item = f32>) {
        let n = packet.frames as usize * self.ch;
        if prod.vacant_len() < n {
            return; // consumer stalled (e.g. output device unplugged): drop, don't count as loss
        }
        self.scratch.clear();
        self.scratch.extend(packet.data.as_chunks::<4>().0.iter().map(|c| f32::from_le_bytes(*c)));
        prod.push_slice(&self.scratch);
        self.received = self.received.saturating_add(1);
    }
}

/// Shared with the outside world (the announcer, tests).
#[derive(Default)]
pub struct RxStatus {
    pub active: AtomicBool,
    pub sessions: AtomicU32,
}

pub struct ReceiverConfig {
    pub name: String,
    /// Jitter cushion of the playback pipeline, on top of any delay the broadcaster sets.
    pub jitter_ms: u32,
    /// Silence from the broadcaster for this long ends the session.
    pub peer_timeout: Duration,
}

/// Starts playback for a session: given the pipeline, a stop flag and a stats block,
/// returns the thread that plays it. Real receivers run a supervised cpal output.
pub type StartOutput = Box<dyn FnMut(Arc<Mutex<Slave>>, Arc<AtomicBool>, Arc<Stats>) -> JoinHandle<()> + Send>;

/// One broadcaster's stream: sockets excluded, so it can be driven and tested directly.
pub struct Session {
    id: u32,
    prod: HeapProd<f32>,
    ingest: Ingest,
    stats: Arc<Stats>,
    rate: u32,
    out_stop: Arc<AtomicBool>,
    out_join: Option<JoinHandle<()>>,
    pub last_rx: Instant,
}

impl Session {
    /// Handle one datagram. Returns true if `out` now holds a reply to send.
    pub fn on_datagram(&mut self, b: &[u8], settings: &Settings, out: &mut Vec<u8>) -> bool {
        match proto::decode(b) {
            Some(Packet::Audio { session, seq, frames, data }) if session == self.id => {
                self.last_rx = Instant::now();
                self.ingest.on_audio(seq, frames, data, &mut self.prod);
                false
            }
            Some(Packet::State { session, delay_ms, volume_pct, muted, t_us, .. }) if session == self.id => {
                self.last_rx = Instant::now();
                settings.apply_remote(delay_ms as u32, volume_pct as u32, muted);
                let rate = self.rate.max(1) as u64;
                proto::encode_pong(
                    out,
                    self.id,
                    t_us,
                    (self.stats.fill_frames.load(Ordering::Relaxed) as u64 * 1000 / rate) as u16,
                    (self.stats.target_frames.load(Ordering::Relaxed) as u64 * 1000 / rate) as u16,
                    self.ingest.received,
                    self.ingest.lost,
                    self.stats.underruns.load(Ordering::Relaxed),
                    self.stats.connected.load(Ordering::Relaxed),
                );
                true
            }
            _ => false, // junk, or for another session: ignore
        }
    }

    fn flush(&mut self) {
        self.ingest.flush(&mut self.prod);
    }

    pub fn report(&self) -> String {
        let rate = self.rate.max(1) as u64;
        format!(
            "buffer {}/{} ms, packets {} received / {} lost / {} late, underruns {}",
            self.stats.fill_frames.load(Ordering::Relaxed) as u64 * 1000 / rate,
            self.stats.target_frames.load(Ordering::Relaxed) as u64 * 1000 / rate,
            self.ingest.received,
            self.ingest.lost,
            self.ingest.late,
            self.stats.underruns.load(Ordering::Relaxed)
        )
    }

    pub fn end(mut self) {
        self.out_stop.store(true, Ordering::Relaxed);
        if let Some(j) = self.out_join.take() {
            let _ = j.join();
        }
    }
}

fn valid_format(rate: u32, channels: u16, frames: u16) -> bool {
    (8_000..=192_000).contains(&rate)
        && (1..=8).contains(&channels)
        && frames >= 1
        && frames as usize * channels as usize * 4 <= 1000
}

struct Shared {
    net: Arc<NetHandle>,
    cfg: ReceiverConfig,
    master: Arc<AtomicU32>,
    settings: Arc<Settings>,
    start_output: Mutex<StartOutput>,
    status: Arc<RxStatus>,
    allow: Vec<EndpointId>,
    /// Who is streaming now, and the flag that asks that session to end.
    active: Mutex<Option<(EndpointId, Arc<AtomicBool>)>>,
    stop: Arc<AtomicBool>,
}

fn short(id: &EndpointId) -> String {
    id.to_string().chars().take(10).collect()
}

/// Send the ACK. For a refusal (`final_reply`) the connection is about to close, and a
/// QUIC close can discard data still in flight, so wait until the peer has the reply.
async fn reply(
    send: &mut iroh::endpoint::SendStream,
    status: Status,
    name: &str,
    session: u32,
    final_reply: bool,
) -> Result<()> {
    let mut b = Vec::new();
    proto::encode_ack(&mut b, session, status, name);
    write_framed(send, &b).await?;
    send.finish()?;
    if final_reply {
        let _ = tokio::time::timeout(Duration::from_secs(2), send.stopped()).await;
    }
    Ok(())
}

async fn handle_conn(conn: Connection, sh: Arc<Shared>) {
    let remote = conn.remote_id();
    if let Err(e) = handle_inner(&conn, &sh, remote).await {
        log(format!("[receiver] connection from {} ended: {e}", short(&remote)));
    }
    conn.close(0u32.into(), b"done");
}

async fn handle_inner(conn: &Connection, sh: &Arc<Shared>, remote: EndpointId) -> Result<()> {
    if !sh.allow.is_empty() && !sh.allow.contains(&remote) {
        log(format!("[receiver] rejected {} (not in the allow-list)", short(&remote)));
        conn.close(1u32.into(), b"not allowed");
        return Ok(());
    }

    // 1. handshake, on a reliable stream
    let (mut send, mut recv) = tokio::time::timeout(Duration::from_secs(5), conn.accept_bi())
        .await
        .map_err(|_| anyhow!("no handshake"))??;
    let hello = tokio::time::timeout(Duration::from_secs(5), read_framed(&mut recv))
        .await
        .map_err(|_| anyhow!("no HELLO"))??;
    let Some(Packet::Hello { session, rate, channels, frames, .. }) = proto::decode(&hello) else {
        return Err(anyhow!("first message was not a HELLO"));
    };

    // 2. one broadcaster at a time; the same identity coming back takes over
    let cancel = Arc::new(AtomicBool::new(false));
    let mut waited = 0;
    loop {
        let verdict = {
            let mut a = sh.active.lock().map_err(|_| anyhow!("lock poisoned"))?;
            match &*a {
                None => {
                    *a = Some((remote, cancel.clone()));
                    Some(true)
                }
                Some((id, flag)) if *id == remote => {
                    flag.store(true, Ordering::Relaxed); // ask the old session to end
                    None
                }
                Some(_) => Some(false),
            }
        };
        match verdict {
            Some(true) => break,
            Some(false) => {
                reply(&mut send, Status::Busy, &sh.cfg.name, session, true).await?;
                log(format!("[receiver] {} turned away: busy", short(&remote)));
                return Ok(());
            }
            None => {
                waited += 1;
                if waited > 150 {
                    return Err(anyhow!("old session did not end"));
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        }
    }
    let release = |sh: &Arc<Shared>| {
        if let Ok(mut a) = sh.active.lock() {
            *a = None;
        }
    };

    if !valid_format(rate, channels, frames) {
        release(sh);
        reply(&mut send, Status::Unsupported, &sh.cfg.name, session, true).await?;
        return Ok(());
    }

    // 3. start the session
    let ch = channels as usize;
    let (prod, cons) = HeapRb::<f32>::new(rate as usize * ch * 2).split(); // 2 s headroom
    let stats = Arc::new(Stats::default());
    sh.settings.apply_remote(0, 0, false); // silent until the first STATE arrives (a few ms)
    let slave = match Slave::new(cons, ch, rate, sh.settings.clone(), sh.master.clone(), stats.clone()) {
        Ok(s) => s.with_cushion_ms(sh.cfg.jitter_ms),
        Err(e) => {
            release(sh);
            reply(&mut send, Status::Unsupported, &sh.cfg.name, session, true).await?;
            return Err(e);
        }
    };
    let out_stop = Arc::new(AtomicBool::new(false));
    let out_join = {
        let mut f = sh.start_output.lock().map_err(|_| anyhow!("lock poisoned"))?;
        f(Arc::new(Mutex::new(slave)), out_stop.clone(), stats.clone())
    };
    let mut s = Session {
        id: session,
        prod,
        ingest: Ingest::new(ch),
        stats,
        rate,
        out_stop,
        out_join: Some(out_join),
        last_rx: Instant::now(),
    };
    reply(&mut send, Status::Ok, &sh.cfg.name, session, false).await?;
    sh.status.active.store(true, Ordering::Relaxed);
    sh.status.sessions.fetch_add(1, Ordering::Relaxed);
    sh.net.set_busy(true);
    log(format!("[receiver] streaming from {} ({rate} Hz, {channels} ch)", short(&remote)));

    // 4. stream until the connection closes, the broadcaster goes silent, or we are asked to stop
    let (mut out, mut tick, mut last_report) =
        (Vec::with_capacity(64), tokio::time::interval(Duration::from_millis(5)), Instant::now());
    let why = loop {
        tokio::select! {
            dg = conn.read_datagram() => match dg {
                Ok(b) => {
                    if s.on_datagram(&b, &sh.settings, &mut out) {
                        let _ = conn.send_datagram(bytes::Bytes::copy_from_slice(&out));
                    }
                }
                Err(_) => break "broadcaster disconnected",
            },
            _ = tick.tick() => {
                s.flush();
                if sh.stop.load(Ordering::Relaxed) || cancel.load(Ordering::Relaxed) { break "session replaced or receiver stopping"; }
                if s.last_rx.elapsed() > sh.cfg.peer_timeout { break "lost the broadcaster (no packets)"; }
                if last_report.elapsed() >= Duration::from_secs(5) {
                    last_report = Instant::now();
                    log(format!("[receiver] {}", s.report()));
                }
            }
        }
    };
    log(format!("[receiver] {why}"));

    // 5. clean up (joining the output thread blocks, so keep it off the async workers)
    let _ = tokio::task::spawn_blocking(move || s.end()).await;
    sh.status.active.store(false, Ordering::Relaxed);
    sh.net.set_busy(false);
    release(sh);
    Ok(())
}

/// Accept connections until `stop`.
#[allow(clippy::too_many_arguments)]
pub async fn serve(
    net: Arc<NetHandle>,
    cfg: ReceiverConfig,
    master: Arc<AtomicU32>,
    settings: Arc<Settings>,
    start_output: StartOutput,
    status: Arc<RxStatus>,
    allow: Vec<EndpointId>,
    stop: Arc<AtomicBool>,
) {
    let sh = Arc::new(Shared {
        net: net.clone(),
        cfg,
        master,
        settings,
        start_output: Mutex::new(start_output),
        status,
        allow,
        active: Mutex::new(None),
        stop: stop.clone(),
    });
    while !stop.load(Ordering::Relaxed) {
        let incoming = tokio::select! {
            i = net.endpoint.accept() => match i { Some(i) => i, None => break },
            _ = tokio::time::sleep(Duration::from_millis(100)) => continue,
        };
        let sh2 = sh.clone();
        tokio::spawn(async move {
            let accepting = match incoming.accept() {
                Ok(a) => a,
                Err(_) => return,
            };
            match accepting.await {
                Ok(conn) => handle_conn(conn, sh2).await,
                Err(e) => log(format!("[receiver] incoming connection failed: {e}")),
            }
        });
    }
    // let an active session wind down before returning
    for _ in 0..150 {
        if sh.active.lock().map(|a| a.is_none()).unwrap_or(true) {
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

pub struct ReceiveOptions {
    pub name: String,
    /// Output device name (part of it); empty = the system default output.
    pub device: String,
    pub jitter_ms: u32,
    pub follow_volume: bool,
    /// Broadcaster IDs allowed to connect; empty = anyone who can reach us.
    pub allow: Vec<String>,
    pub lan_only: bool,
    pub relay_url: Option<String>,
}

/// `audio-fanout --receive`: run until `stop`.
pub fn run_receiver(o: ReceiveOptions, stop: Arc<AtomicBool>) -> Result<()> {
    let allow: Vec<EndpointId> = o
        .allow
        .iter()
        .map(|s| s.trim().parse::<EndpointId>().map_err(|e| anyhow!("--allow {s:?} is not an endpoint ID: {e}")))
        .collect::<Result<_>>()?;
    let name = if o.name.is_empty() { local_name() } else { o.name.clone() };

    let net = NetHandle::start(NetOptions {
        key_role: "receiver".into(),
        accept: true,
        advertise_name: Some(name.clone()),
        lan_only: o.lan_only,
        relay_url: o.relay_url.clone(),
        mdns: true,
        ..Default::default()
    })?;
    if !o.lan_only && !net.wait_online(Duration::from_secs(8)) {
        log("[receiver] could not reach a relay yet: reachable on this network only for now");
    }

    let follow = Arc::new(AtomicBool::new(o.follow_volume));
    let master = volume::start(stop.clone(), follow);
    let settings = Arc::new(Settings::new(0, 0));
    let device = o.device.clone();
    let start_output: StartOutput = Box::new(move |slave, out_stop, stats| {
        let device = device.clone();
        supervisor::spawn(
            "output".into(),
            move || OutputConnector { needle: device, slave, source_name: String::new() },
            out_stop,
            stats,
            Timing::default(),
        )
    });

    println!("Receiver \"{name}\" is ready.");
    println!("  endpoint ID : {}", net.id());
    println!("  ticket      : {}", net.ticket());
    println!(
        "  playing on  : {}",
        if o.device.is_empty() { "the default output device" } else { &o.device }
    );
    if allow.is_empty() {
        println!("  access      : OPEN to any broadcaster that can reach it (restrict with --allow <broadcaster ID>)");
    } else {
        println!("  access      : only {} allowed broadcaster(s)", allow.len());
    }
    println!("On the broadcaster, pick this receiver in the dropdown (same network), or add it with its ticket.");

    let cfg = ReceiverConfig { name, jitter_ms: o.jitter_ms, peer_timeout: PEER_TIMEOUT };
    let n2 = net.clone();
    net.block_on(serve(n2, cfg, master, settings, start_output, Arc::new(RxStatus::default()), allow, stop.clone()));
    stop.store(true, Ordering::Relaxed);
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use ringbuf::traits::{Consumer, Observer};

    fn bytes(samples: &[f32]) -> Vec<u8> {
        samples.iter().flat_map(|s| s.to_le_bytes()).collect()
    }

    fn rig(ch: usize) -> (Ingest, HeapProd<f32>, ringbuf::HeapCons<f32>) {
        let (p, c) = HeapRb::<f32>::new(48_000 * ch).split();
        (Ingest::new(ch), p, c)
    }

    fn drain(c: &mut ringbuf::HeapCons<f32>) -> Vec<f32> {
        let mut v = vec![0.0; c.occupied_len()];
        c.pop_slice(&mut v);
        v
    }

    #[test]
    fn in_order_packets_pass_through() {
        let (mut ing, mut p, mut c) = rig(2);
        ing.on_audio(0, 2, &bytes(&[1.0, 2.0, 3.0, 4.0]), &mut p);
        ing.on_audio(1, 2, &bytes(&[5.0, 6.0, 7.0, 8.0]), &mut p);
        assert_eq!(drain(&mut c), vec![1.0, 2.0, 3.0, 4.0, 5.0, 6.0, 7.0, 8.0]);
        assert_eq!((ing.received, ing.lost, ing.late), (2, 0, 0));
    }

    #[test]
    fn reordered_packets_are_resequenced_without_false_loss() {
        let (mut ing, mut p, mut c) = rig(1);
        let t = Instant::now();
        ing.on_audio_at(t, 0, 2, &bytes(&[1.0, 1.0]), &mut p);
        ing.on_audio_at(t + Duration::from_millis(1), 2, 2, &bytes(&[3.0, 3.0]), &mut p);
        assert_eq!(drain(&mut c), vec![1.0, 1.0], "packet 2 waits briefly for packet 1");
        ing.on_audio_at(t + Duration::from_millis(2), 1, 2, &bytes(&[2.0, 2.0]), &mut p);
        assert_eq!(drain(&mut c), vec![2.0, 2.0, 3.0, 3.0]);
        assert_eq!((ing.received, ing.lost, ing.late), (3, 0, 0));
    }

    /// A lost packet becomes silence of the same length, so later audio stays on its
    /// slot of the timeline and the delay does not drift. Loss is declared only after
    /// the reorder window has elapsed.
    #[test]
    fn a_gap_is_filled_with_silence_of_the_same_length() {
        let (mut ing, mut p, mut c) = rig(2);
        let t = Instant::now();
        ing.on_audio_at(t, 0, 2, &bytes(&[1.0; 4]), &mut p);
        ing.on_audio_at(t + Duration::from_millis(1), 3, 2, &bytes(&[9.0; 4]), &mut p); // 1 and 2 missing
        assert_eq!(drain(&mut c), vec![1.0; 4]);
        ing.flush_at(t + Duration::from_millis(10), &mut p);
        assert!(drain(&mut c).is_empty(), "the gap still has time to recover");
        assert_eq!(ing.lost, 0);
        ing.flush_at(t + Duration::from_millis(22), &mut p);
        let got = drain(&mut c);
        assert_eq!(got.len(), 8 + 4);
        assert_eq!(&got[..8], &[0.0; 8]);
        assert_eq!(&got[8..], &[9.0; 4]);
        assert_eq!((ing.received, ing.lost), (2, 2));
    }

    #[test]
    fn late_and_duplicate_packets_are_dropped() {
        let (mut ing, mut p, mut c) = rig(1);
        ing.on_audio(5, 2, &bytes(&[1.0, 1.0]), &mut p);
        ing.on_audio(6, 2, &bytes(&[2.0, 2.0]), &mut p);
        ing.on_audio(6, 2, &bytes(&[2.0, 2.0]), &mut p); // duplicate
        ing.on_audio(4, 2, &bytes(&[7.0, 7.0]), &mut p); // late
        assert_eq!(drain(&mut c), vec![1.0, 1.0, 2.0, 2.0]);
        assert_eq!((ing.received, ing.lost, ing.late), (2, 0, 2));
    }

    #[test]
    fn sequence_numbers_wrap_around() {
        let (mut ing, mut p, mut c) = rig(1);
        ing.on_audio(u32::MAX - 1, 1, &bytes(&[1.0]), &mut p);
        ing.on_audio(u32::MAX, 1, &bytes(&[2.0]), &mut p);
        ing.on_audio(0, 1, &bytes(&[3.0]), &mut p);
        ing.on_audio(1, 1, &bytes(&[4.0]), &mut p);
        assert_eq!(drain(&mut c), vec![1.0, 2.0, 3.0, 4.0]);
        assert_eq!((ing.received, ing.lost, ing.late), (4, 0, 0));
    }

    #[test]
    fn a_huge_gap_does_not_flood_the_buffer_with_silence() {
        let (mut ing, mut p, mut c) = rig(1);
        ing.on_audio(0, 1, &bytes(&[1.0]), &mut p);
        ing.on_audio(10_000, 1, &bytes(&[2.0]), &mut p);
        assert_eq!(drain(&mut c), vec![1.0, 2.0], "left to the pipeline to re-prime");
        assert_eq!(ing.lost, 9_999);
    }

    #[test]
    fn malformed_packets_and_full_buffers_are_survived() {
        let (mut ing, mut p, mut c) = rig(2);
        ing.on_audio(0, 2, &bytes(&[1.0; 3]), &mut p); // wrong length for 2 frames x 2 ch
        ing.on_audio(0, 0, &[], &mut p); // zero frames
        assert!(drain(&mut c).is_empty());
        // consumer stalled: the buffer fills, extra packets are dropped quietly
        let chunk = bytes(&vec![0.5f32; 2 * 100]);
        for seq in 0..2_000u32 {
            ing.on_audio(seq, 100, &chunk, &mut p);
        }
        assert!(c.occupied_len() <= 48_000 * 2);
        assert_eq!(ing.lost, 0, "dropping into a full buffer is not network loss");
    }

    #[test]
    fn format_validation() {
        assert!(valid_format(48_000, 2, 120));
        assert!(!valid_format(48_000, 2, 150), "1200 bytes would not fit a QUIC datagram");
        assert!(!valid_format(48_000, 0, 120));
        assert!(!valid_format(48_000, 9, 10));
        assert!(!valid_format(1, 2, 120));
        assert!(!valid_format(48_000, 2, 0));
        assert!(!valid_format(48_000, 2, 5000));
    }
}
