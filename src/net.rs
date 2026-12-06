//! The network layer, built on iroh (QUIC): identity keys, one shared endpoint per
//! process, local-network discovery of receivers, and parsing of "who to connect to".
//!
//! What iroh provides, and so this project no longer implements itself:
//!   * every connection is encrypted and authenticated to the peer's public key
//!   * NAT traversal (hole punching) with a relay as fallback
//!   * address lookup: mDNS on the LAN, DNS (pkarr) across the internet
//!   * QUIC datagrams: unreliable delivery, which is what real-time audio wants

use crate::log::log;
use anyhow::{anyhow, bail, Context, Result};
use iroh::address_lookup::UserData;
use iroh::endpoint::{presets, RecvStream, SendStream};
use iroh::{Endpoint, EndpointAddr, EndpointId, RelayMode, SecretKey};
use iroh_mdns_address_lookup::{DiscoveryEvent, MdnsAddressLookup};
use iroh_tickets::endpoint::EndpointTicket;
use n0_future::StreamExt;
use std::collections::HashMap;
use std::future::Future;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::Duration;

/// Protocol identifier negotiated inside the QUIC handshake. A peer that does not speak
/// it cannot even open a connection to us.
pub const ALPN: &[u8] = b"audio-fanout/1";

/// mDNS service name. Only audio-fanout peers use it, so unrelated iroh apps on the
/// same network never show up in the dropdown.
pub const MDNS_SERVICE: &str = "audio-fanout";

// ---- identity ---------------------------------------------------------------------

/// Where identity keys live: `%APPDATA%\audio-fanout` on Windows, else
/// `$XDG_CONFIG_HOME/audio-fanout` or `~/.config/audio-fanout`.
pub fn config_dir() -> PathBuf {
    if let Some(d) = std::env::var_os("AUDIO_FANOUT_CONFIG_DIR") {
        return PathBuf::from(d);
    }
    #[cfg(windows)]
    let base = std::env::var_os("APPDATA").map(PathBuf::from);
    #[cfg(not(windows))]
    let base = std::env::var_os("XDG_CONFIG_HOME")
        .map(PathBuf::from)
        .or_else(|| std::env::var_os("HOME").map(|h| PathBuf::from(h).join(".config")));
    base.unwrap_or_else(|| PathBuf::from(".")).join("audio-fanout")
}

/// The persistent secret key for a role ("broadcaster" or "receiver"), created on first
/// use. The matching public key is this machine's endpoint ID: what a receiver puts in
/// its allow-list and what a broadcaster dials. Separate files per role so one machine
/// can run both without the two having the same identity.
pub fn load_or_create_key(role: &str) -> Result<SecretKey> {
    load_or_create_key_in(&config_dir(), role)
}

pub fn load_or_create_key_in(dir: &Path, role: &str) -> Result<SecretKey> {
    let path = dir.join(format!("{role}.key"));
    if let Ok(text) = std::fs::read_to_string(&path) {
        let bytes = parse_hex32(text.trim()).with_context(|| format!("corrupt key file {}", path.display()))?;
        return Ok(SecretKey::from_bytes(&bytes));
    }
    let key = SecretKey::generate();
    std::fs::create_dir_all(dir).with_context(|| format!("cannot create {}", dir.display()))?;
    let hex: String = key.to_bytes().iter().map(|b| format!("{b:02x}")).collect();
    std::fs::write(&path, hex).with_context(|| format!("cannot write {}", path.display()))?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let _ = std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o600));
    }
    Ok(key)
}

fn parse_hex32(s: &str) -> Result<[u8; 32]> {
    if s.len() != 64 || !s.is_ascii() {
        bail!("expected 64 hex characters");
    }
    let mut out = [0u8; 32];
    for (i, o) in out.iter_mut().enumerate() {
        *o = u8::from_str_radix(&s[2 * i..2 * i + 2], 16)?;
    }
    Ok(out)
}

// ---- who to connect to --------------------------------------------------------------

/// A ticket (the receiver prints one: it carries its ID, relay and addresses, so it works
/// across networks) or a bare endpoint ID (found through mDNS or DNS lookup).
pub fn parse_target(text: &str) -> Result<EndpointAddr> {
    let t = text.trim();
    if t.is_empty() {
        bail!("empty address");
    }
    if let Ok(ticket) = t.parse::<EndpointTicket>() {
        return Ok(ticket.endpoint_addr().clone());
    }
    if let Ok(id) = t.parse::<EndpointId>() {
        return Ok(EndpointAddr::new(id));
    }
    bail!("not a receiver ticket or endpoint ID (the receiver prints both when it starts)")
}

/// Key that identifies an output in the engine and the UI.
pub fn target_key(id: &EndpointId) -> String {
    format!("net:{id}")
}

// ---- handshake framing -----------------------------------------------------------

/// The handshake (HELLO/ACK) runs on a reliable QUIC stream as length-prefixed messages.
pub async fn write_framed(send: &mut SendStream, bytes: &[u8]) -> Result<()> {
    send.write_all(&(bytes.len() as u16).to_le_bytes()).await?;
    send.write_all(bytes).await?;
    Ok(())
}

pub async fn read_framed(recv: &mut RecvStream) -> Result<Vec<u8>> {
    let mut len = [0u8; 2];
    recv.read_exact(&mut len).await?;
    let n = u16::from_le_bytes(len) as usize;
    if n > 512 {
        bail!("handshake message too large ({n} bytes)");
    }
    let mut b = vec![0u8; n];
    recv.read_exact(&mut b).await?;
    Ok(b)
}

// ---- the endpoint -------------------------------------------------------------------

#[derive(Clone, Default)]
pub struct NetOptions {
    /// Selects the key file ("broadcaster" / "receiver") unless `secret_key` is given.
    pub key_role: String,
    pub secret_key: Option<SecretKey>,
    /// Accept incoming connections (receivers).
    pub accept: bool,
    /// Name announced over mDNS (receivers).
    pub advertise_name: Option<String>,
    /// No relay, no internet lookups: this network only.
    pub lan_only: bool,
    /// Use this relay instead of n0's public ones (self-hosted `iroh-relay`).
    pub relay_url: Option<String>,
    /// Discover peers on the local network.
    pub mdns: bool,
    /// Tests: bind loopback only.
    pub loopback_only: bool,
}

/// A receiver seen on the local network.
#[derive(Clone, Debug, PartialEq)]
pub struct Peer {
    pub id: EndpointId,
    pub name: String,
    pub busy: bool,
}

pub struct NetHandle {
    rt: Option<tokio::runtime::Runtime>,
    pub endpoint: Endpoint,
    peers: Arc<Mutex<HashMap<EndpointId, (String, bool)>>>,
    name: Option<String>,
}

/// mDNS user data: the receiver's display name, with a `|busy` suffix while it is in use.
fn encode_user_data(name: &str, busy: bool) -> Option<UserData> {
    let mut s = name.chars().take(60).collect::<String>().replace('|', "/");
    if busy {
        s.push_str("|busy");
    }
    UserData::try_from(s).ok()
}

fn decode_user_data(s: &str) -> (String, bool) {
    match s.strip_suffix("|busy") {
        Some(n) => (n.to_string(), true),
        None => (s.to_string(), false),
    }
}

impl NetHandle {
    pub fn start(o: NetOptions) -> Result<Arc<NetHandle>> {
        let rt = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .thread_name("fanout-net")
            .enable_all()
            .build()
            .context("cannot start the async runtime")?;
        let peers: Arc<Mutex<HashMap<EndpointId, (String, bool)>>> = Arc::new(Mutex::new(HashMap::new()));
        let p2 = peers.clone();
        let o2 = o.clone();
        let endpoint = rt.block_on(async move {
            let key = match o2.secret_key.clone() {
                Some(k) => k,
                None => load_or_create_key(&o2.key_role)?,
            };
            let mut b = if o2.lan_only { Endpoint::builder(presets::Minimal) } else { Endpoint::builder(presets::N0) }
                .secret_key(key);
            if o2.accept {
                b = b.alpns(vec![ALPN.to_vec()]);
            }
            if o2.lan_only {
                b = b.relay_mode(RelayMode::Disabled);
            } else if let Some(url) = &o2.relay_url {
                let url = url.parse().map_err(|e| anyhow!("bad relay URL {url:?}: {e}"))?;
                b = b.relay_mode(RelayMode::custom([url]));
            }
            if o2.loopback_only {
                b = b
                    .clear_ip_transports()
                    .bind_addr("127.0.0.1:0")
                    .map_err(|e| anyhow!("cannot bind loopback: {e:?}"))?;
            }
            if let Some(name) = &o2.advertise_name {
                if let Some(ud) = encode_user_data(name, false) {
                    b = b.user_data_for_address_lookup(ud);
                }
            }
            let endpoint = b.bind().await.map_err(|e| anyhow!("cannot start the network endpoint: {e}"))?;

            if o2.mdns {
                match MdnsAddressLookup::builder()
                    .service_name(MDNS_SERVICE)
                    .advertise(o2.accept)
                    .build(endpoint.id())
                {
                    Ok(mdns) => {
                        if let Ok(lookup) = endpoint.address_lookup() {
                            lookup.add(mdns.clone());
                        }
                        let me = endpoint.id();
                        tokio::spawn(async move {
                            let mut events = mdns.subscribe().await;
                            while let Some(ev) = events.next().await {
                                match ev {
                                    DiscoveryEvent::Discovered { endpoint_info, .. } => {
                                        let id = endpoint_info.endpoint_id;
                                        if id == me {
                                            continue;
                                        }
                                        let (name, busy) = match endpoint_info.data.user_data() {
                                            Some(u) => decode_user_data(&u.to_string()),
                                            None => (String::new(), false),
                                        };
                                        if let Ok(mut m) = p2.lock() {
                                            m.insert(id, (name, busy));
                                        }
                                    }
                                    DiscoveryEvent::Expired { endpoint_id } => {
                                        if let Ok(mut m) = p2.lock() {
                                            m.remove(&endpoint_id);
                                        }
                                    }
                                    _ => {}
                                }
                            }
                        });
                    }
                    Err(e) => log(format!("local discovery unavailable: {e}")),
                }
            }
            Ok::<_, anyhow::Error>(endpoint)
        })?;
        Ok(Arc::new(NetHandle { rt: Some(rt), endpoint, peers, name: o.advertise_name }))
    }

    pub fn id(&self) -> EndpointId {
        self.endpoint.id()
    }

    pub fn block_on<F: Future>(&self, f: F) -> F::Output {
        self.rt.as_ref().expect("runtime is alive until drop").block_on(f)
    }

    pub fn spawn<F>(&self, f: F) -> tokio::task::JoinHandle<F::Output>
    where
        F: Future + Send + 'static,
        F::Output: Send + 'static,
    {
        self.rt.as_ref().expect("runtime is alive until drop").spawn(f)
    }

    /// Receivers currently announcing themselves on the local network, by name.
    pub fn receivers(&self) -> Vec<Peer> {
        let mut v: Vec<Peer> = match self.peers.lock() {
            Ok(m) => m.iter().map(|(id, (n, b))| Peer { id: *id, name: n.clone(), busy: *b }).collect(),
            Err(_) => Vec::new(),
        };
        v.sort_by(|a, b| a.name.cmp(&b.name).then_with(|| a.id.to_string().cmp(&b.id.to_string())));
        v
    }

    /// Receivers: tell the network whether we are in use.
    pub fn set_busy(&self, busy: bool) {
        if let Some(name) = &self.name {
            self.endpoint.set_user_data_for_address_lookup(encode_user_data(name, busy));
        }
    }

    /// The ticket others can paste to reach this endpoint from anywhere.
    pub fn ticket(&self) -> String {
        EndpointTicket::new(self.endpoint.addr()).to_string()
    }

    /// Wait (bounded) until the endpoint has found its relay, so its ticket is complete.
    pub fn wait_online(&self, max: Duration) -> bool {
        self.block_on(async { tokio::time::timeout(max, self.endpoint.online()).await.is_ok() })
    }
}

impl Drop for NetHandle {
    fn drop(&mut self) {
        if let Some(rt) = self.rt.take() {
            rt.block_on(async {
                let _ = tokio::time::timeout(Duration::from_secs(2), self.endpoint.close()).await;
            });
            rt.shutdown_background();
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn keys_persist_and_roles_are_separate() {
        let dir = std::env::temp_dir().join(format!("af-keys-{}", crate::netout::new_session_id()));
        let a = load_or_create_key_in(&dir, "receiver").unwrap();
        let again = load_or_create_key_in(&dir, "receiver").unwrap();
        assert_eq!(a.public(), again.public(), "same identity on every run");
        let other = load_or_create_key_in(&dir, "broadcaster").unwrap();
        assert_ne!(a.public(), other.public(), "roles must not share an identity");
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let mode = std::fs::metadata(dir.join("receiver.key")).unwrap().permissions().mode();
            assert_eq!(mode & 0o077, 0, "key file must not be readable by others");
        }
        std::fs::write(dir.join("receiver.key"), "not hex").unwrap();
        assert!(load_or_create_key_in(&dir, "receiver").is_err(), "a corrupt key is an error, not a silent new identity");
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn targets_parse_from_ids_and_tickets_and_reject_junk() {
        let key = SecretKey::generate();
        let id = key.public();
        let by_id = parse_target(&id.to_string()).unwrap();
        assert_eq!(by_id.id, id);
        assert!(by_id.is_empty(), "a bare ID carries no addresses: found via lookup");

        let addr = EndpointAddr::new(id).with_ip_addr("192.168.1.5:7000".parse().unwrap());
        let ticket = EndpointTicket::new(addr).to_string();
        let by_ticket = parse_target(&format!("  {ticket}\n")).unwrap();
        assert_eq!(by_ticket.id, id);
        assert_eq!(by_ticket.ip_addrs().count(), 1);

        assert_eq!(target_key(&id), format!("net:{id}"));
        assert!(parse_target("").is_err());
        assert!(parse_target("192.168.1.5").is_err(), "an IP address alone cannot identify a peer");
        assert!(parse_target("definitely not a ticket").is_err());
    }

    #[test]
    fn user_data_carries_name_and_busy_flag() {
        for (name, busy) in [("Kitchen", false), ("Den", true), ("a|b", true)] {
            let ud = encode_user_data(name, busy).unwrap().to_string();
            let (n, b) = decode_user_data(&ud);
            assert_eq!(b, busy);
            assert_eq!(n, name.replace('|', "/"));
        }
        assert_eq!(decode_user_data("plain"), ("plain".to_string(), false));
        assert!(encode_user_data(&"x".repeat(500), false).is_some(), "long names are cut, not rejected");
    }

    #[test]
    fn an_endpoint_starts_offline_on_loopback_and_has_a_stable_identity() {
        let key = SecretKey::generate();
        let net = NetHandle::start(NetOptions {
            secret_key: Some(key.clone()),
            lan_only: true,
            loopback_only: true,
            accept: true,
            ..Default::default()
        })
        .unwrap();
        assert_eq!(net.id(), key.public());
        assert!(net.endpoint.bound_sockets().iter().all(|a| a.ip().is_loopback()));
        assert!(net.receivers().is_empty());
    }
}
