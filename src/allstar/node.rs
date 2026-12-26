// The node itself: its IAX2 links, their audio, and who may link in

use super::directory::{is_node_number, Directory};
use super::iax2::{self, command, control, ie, Datagram, Event, FullFrame, Ies, Session, FORMAT_ULAW, PROTOCOL_VERSION};
use super::mixer::{mix, Buffer};
use super::tokens::Tokens;
use super::{network, Command, LinkMode};
use crate::codec::{ulaw, Audio, SAMPLES_PER_FRAME};
use crate::config::Allstar;
use crate::live::Event as LiveEvent;
use crate::speech::{self, Speaker};
use crate::state::{self, PeerStatus, Shared};
use anyhow::Context;
use std::collections::HashSet;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;
use tokio::net::UdpSocket;
use tokio::sync::mpsc;
use tokio::time::{interval, Instant, MissedTickBehavior};

const TICK: Duration = Duration::from_millis(20);
const MAX_INBOUND_LINKS: usize = 32;
const MAX_RETRIES: u32 = 5;
const RETRY_DELAY: Duration = Duration::from_secs(5);
const CONNECT_TIMEOUT: Duration = Duration::from_secs(10);
const DISCONNECT_DELAY: Duration = Duration::from_millis(200);
const CLOSE_TIMEOUT: Duration = Duration::from_secs(3);
const NEWKEY_WINDOW: Duration = Duration::from_secs(2);
const REDUNDANT_INTERVAL: Duration = Duration::from_secs(2);
const REDUNDANT_TIMEOUT: Duration = Duration::from_secs(10);
const LINK_LIST_INTERVAL: Duration = Duration::from_secs(30);
const LINK_LIST_SOON: Duration = Duration::from_millis(200);

// Keeps a link list inside one unfragmented datagram
const MAX_LINK_LIST_LENGTH: usize = 1200;

// A link that stays quiet this long without a key-up is treated as unkeyed, since
// app_rpt's own 50 ms assumes its jitter buffer
const RX_LINGER: Duration = Duration::from_millis(300);
const TALKER_TIMEOUT: Duration = Duration::from_millis(500);

const NEWKEY: &str = "!NEWKEY!";
const NEWKEY_ONE: &str = "!NEWKEY1!";
const DISCONNECT: &str = "!!DISCONNECT!!";

// Nodes that send !NEWKEY1! key by their voice, and older ones with explicit key
// and unkey frames
#[derive(Debug, Clone, Copy, PartialEq)]
enum NewKey {
    NotAllowed,
    Allowed,
    AllowedRedundant,
}

// Where audio in the mix comes from, with links named by their index in the list
// for one mixing pass
#[derive(Debug, Clone, Copy, PartialEq)]
enum Source {
    Link(usize),
    DStar,
}

struct Link {
    node: String,
    mode: LinkMode,
    outbound: bool,
    permanent: bool,
    wanted: bool,
    session: Option<Session>,
    up: bool,
    resolving: bool,
    retries: u32,
    attempt_started: Instant,
    redial_at: Option<Instant>,
    hangup_at: Option<Instant>,
    closing_since: Option<Instant>,
    newkey: NewKey,
    newkey_deadline: Option<Instant>,
    rx_keyed: bool,
    rx_last_heard: Instant,
    rx_refresh_deadline: Option<Instant>,
    rx_samples: Vec<i16>,
    rx_buffer: Buffer,
    tx_keyed: bool,
    tx_refreshed: Instant,
    remote_list: String,
    next_list: Instant,
}

impl Link {
    fn new(node: &str, mode: LinkMode, outbound: bool, permanent: bool, now: Instant) -> Self {
        Link {
            node: node.to_string(),
            mode,
            outbound,
            permanent,
            wanted: true,
            session: None,
            up: false,
            resolving: false,
            retries: 0,
            attempt_started: now,
            redial_at: None,
            hangup_at: None,
            closing_since: None,
            newkey: NewKey::NotAllowed,
            newkey_deadline: None,
            rx_keyed: false,
            rx_last_heard: now,
            rx_refresh_deadline: None,
            rx_samples: Vec::new(),
            rx_buffer: Buffer::default(),
            tx_keyed: false,
            tx_refreshed: now,
            remote_list: String::new(),
            next_list: now,
        }
    }

    fn mode_letter(&self) -> char {
        match (self.up, self.mode) {
            (false, _) => 'C',
            (true, LinkMode::Monitor) => 'R',
            (true, LinkMode::Transceive) => 'T',
        }
    }
}

// Work that finished off to the side and needs the node's attention
enum Internal {
    Resolved { node: String, addresses: anyhow::Result<Vec<SocketAddr>> },
    Verified { address: SocketAddr, frame: FullFrame, calling: String, verdict: Result<(), String> },
}

// How the node's links sound when read out
fn spoken_links(node: u32, peers: &[PeerStatus]) -> String {
    let linked: Vec<String> = peers.iter().filter(|peer| peer.connected).map(|peer| peer.id.clone()).collect();
    let node = speech::spelled(&node.to_string());
    match linked.len() {
        0 => format!("All Star node {node} has no links."),
        1 => format!("All Star node {node} is linked to node {}.", speech::spoken_list(&linked)),
        _ => format!("All Star node {node} is linked to nodes {}.", speech::spoken_list(&linked)),
    }
}

struct Node {
    allstar: Allstar,
    shared: Shared,
    socket: Arc<UdpSocket>,
    directory: Arc<Directory>,
    internal: mpsc::Sender<Internal>,
    to_bridge: mpsc::Sender<Audio>,
    speaker: Option<Speaker>,
    links: Vec<Link>,
    dstar_buffer: Buffer,
    dstar_keyed: bool,
    dstar_heard: Instant,
    bridge_active: bool,
    next_call: u16,
    tokens: Tokens,
    verifying: HashSet<(SocketAddr, u16)>,
}

fn adjust_listed_mode(through: char, entry: &str) -> String {
    // Lower the mode to that of the node in between
    let mut characters = entry.chars();
    let mode = characters.next().unwrap_or('T');
    let adjusted = match (through, mode) {
        ('R', 'T') => 'R',
        ('C', 'T' | 'R') => 'C',
        _ => mode,
    };
    format!("{adjusted}{}", characters.as_str())
}

// List a node's other links, then the nodes behind each, without repeats, the
// target or the node itself
fn build_link_list(own_node: &str, target: &str, links: &[Link]) -> String {
    let listed_links: Vec<&Link> = links.iter().filter(|link| link.node != target && !link.node.starts_with('0')).collect();
    let mut candidates: Vec<String> = listed_links.iter().map(|link| format!("{}{}", link.mode_letter(), link.node)).collect();
    for link in &listed_links {
        candidates.extend(link.remote_list.split(',').filter(|entry| !entry.is_empty()).map(|entry| adjust_listed_mode(link.mode_letter(), entry)));
    }
    let mut seen_nodes = HashSet::from([own_node.to_string(), target.to_string()]);
    let mut entries = Vec::new();
    let mut length = 2;
    for candidate in candidates {
        let mut characters = candidate.chars();
        characters.next();
        let listed_node = characters.as_str();
        if !is_node_number(listed_node) || !seen_nodes.insert(listed_node.to_string()) {
            continue;
        }
        if length + candidate.len() + 1 > MAX_LINK_LIST_LENGTH {
            break;
        }
        length += candidate.len() + 1;
        entries.push(candidate);
    }
    format!("L {}", entries.join(","))
}

impl Node {
    fn index_of(&self, node: &str) -> Option<usize> {
        self.links.iter().position(|link| link.node == node)
    }

    fn own_node(&self) -> String {
        self.allstar.node.to_string()
    }

    // Send what every session has queued, and forget sessions that are finished
    async fn flush(&mut self) {
        // Send the queued packets of each session
        for index in 0..self.links.len() {
            let Some(session) = self.links[index].session.as_mut() else { continue };
            let (address, outbox, finished) = (session.addr, session.take_outbox(), session.destroyed);
            for bytes in outbox {
                if let Err(error) = self.socket.send_to(&bytes, address).await {
                    log::debug!("IAX2 send to {address} failed: {error}");
                }
            }
            if finished {
                self.links[index].session = None;
            }
        }

        // Redial wanted links once their hangup is done, and forget the rest
        let redialing: Vec<String> = self.links.iter().filter(|link| link.wanted && link.closing_since.is_some() && link.session.is_none()).map(|link| link.node.clone()).collect();
        for node in redialing {
            self.link_lost(&node, "hung up", Instant::now());
        }
        let before = self.links.len();
        self.links.retain(|link| !(link.closing_since.is_some() && link.session.is_none()));
        if self.links.len() != before {
            self.after_links_changed(Instant::now());
        }
    }

    fn reply_without_session(&self, address: SocketAddr, received: &FullFrame, command: u8, ies: Ies) {
        let frame = FullFrame { source_call: 1, dest_call: received.source_call, retransmission: false, timestamp: received.timestamp, oseq: 0, iseq: received.oseq.wrapping_add(1), frame_type: iax2::frame_type::IAX, subclass: command as u64, payload: ies.to_bytes() };
        let _ = self.socket.try_send_to(&frame.to_bytes(), address);
    }

    fn reject_without_session(&self, address: SocketAddr, received: &FullFrame, cause: &str) {
        log::warn!("Refusing a call from {address}: {cause}");
        self.reply_without_session(address, received, command::REJECT, Ies::default().add_text(ie::CAUSE, cause));
    }

    fn allocate_call(&mut self) -> u16 {
        loop {
            self.next_call = if self.next_call >= 32766 { 2 } else { self.next_call + 1 };
            if !self.links.iter().any(|link| link.session.as_ref().is_some_and(|session| session.local_call == self.next_call)) {
                return self.next_call;
            }
        }
    }

    fn publish(&self) {
        // Update the status, and announce finished transmissions
        let peers: Vec<PeerStatus> = self
            .links
            .iter()
            .map(|link| PeerStatus { id: link.node.clone(), mode: if link.mode == LinkMode::Monitor { "monitor" } else { "transceive" }, outbound: link.outbound, connected: link.up, keyed: link.rx_keyed || link.tx_keyed, talking: link.rx_keyed })
            .collect();
        let spoken = spoken_links(self.allstar.node, &peers);
        let mut finished = Vec::new();
        state::update(&self.shared, |snapshot| {
            finished = state::sync_link_peers(snapshot, super::LINK_KIND, &peers);
            let status = state::link_mut(snapshot, super::LINK_NAME, super::LINK_KIND);
            (status.connected, status.peers, status.spoken) = (peers.iter().any(|peer| peer.connected), peers, spoken);
        });
        for transmission in finished {
            self.shared.emit(LiveEvent::Transmission { source: transmission.source, callsign: transmission.callsign, started_at: transmission.started_at, seconds: transmission.seconds });
        }
    }

    // ---- Packets in ----

    fn handle_datagram(&mut self, data: &[u8], address: SocketAddr, now: Instant) {
        let Some(datagram) = iax2::parse(data) else { return };
        match datagram {
            Datagram::Mini { source_call, timestamp, payload } => {
                if let Some(index) = self.links.iter().position(|link| link.session.as_ref().is_some_and(|session| session.addr == address && session.peer_call == source_call)) {
                    let events = self.links[index].session.as_mut().map(|session| session.handle_mini(now, timestamp, payload)).unwrap_or_default();
                    let node = self.links[index].node.clone();
                    self.process_events(&node, events, now);
                }
            }
            Datagram::Full(frame) => {
                let found = self.links.iter().position(|link| {
                    link.session.as_ref().is_some_and(|session| session.addr == address && if frame.dest_call != 0 { session.local_call == frame.dest_call } else { session.peer_call == frame.source_call })
                });
                match found {
                    Some(index) => {
                        let node = self.links[index].node.clone();
                        let events = self.links[index].session.as_mut().map(|session| session.handle_full(now, frame)).unwrap_or_default();
                        self.process_events(&node, events, now);
                    }
                    None => self.handle_unknown(frame, address),
                }
            }
        }
    }

    // Frames that belong to no call: new calls, pokes, and strays
    fn handle_unknown(&mut self, frame: FullFrame, address: SocketAddr) {
        let is_iax = frame.frame_type == iax2::frame_type::IAX;
        let command = frame.subclass as u8;
        if is_iax && command == command::POKE && frame.dest_call == 0 {
            self.reply_without_session(address, &frame, command::PONG, Ies::default());
        } else if is_iax && command == command::NEW && frame.dest_call == 0 {
            self.handle_new(frame, address);
        } else if !(is_iax && matches!(command, command::INVAL | command::TXCNT | command::TXACC)) {
            log::debug!("IAX2 frame for an unknown call from {address}");
            let invalid = FullFrame { source_call: frame.dest_call & 0x7FFF, dest_call: frame.source_call, retransmission: false, timestamp: 0, oseq: 0, iseq: 0, frame_type: iax2::frame_type::IAX, subclass: command::INVAL as u64, payload: Vec::new() };
            let _ = self.socket.try_send_to(&invalid.to_bytes(), address);
        }
    }

    // Check that a calling node is who it says, which takes a DNS lookup
    fn handle_new(&mut self, frame: FullFrame, address: SocketAddr) {
        let Some(ies) = Ies::parse(&frame.payload) else { return };
        match ies.get(ie::CALLTOKEN) {
            Some([]) => {
                let token = self.tokens.issue(address);
                return self.reply_without_session(address, &frame, command::CALLTOKEN, Ies::default().add(ie::CALLTOKEN, &token));
            }
            Some(token) if !self.tokens.valid(token, address) => return self.reject_without_session(address, &frame, "Call token is invalid"),
            _ => {}
        }
        let (called, calling) = (ies.get_text(ie::CALLED_NUMBER).unwrap_or_default(), ies.get_text(ie::CALLING_NUMBER).unwrap_or_default());
        if called != self.own_node() {
            return self.reject_without_session(address, &frame, "No such node here");
        }
        if !is_node_number(&calling) || calling == called {
            return self.reject_without_session(address, &frame, "Caller isn't a node");
        }
        if ies.get_codec(ie::CAPABILITY2, ie::CAPABILITY).is_none_or(|capability| capability & FORMAT_ULAW == 0) {
            return self.reject_without_session(address, &frame, "No common codec");
        }
        if self.links.iter().filter(|link| link.session.is_some()).count() >= MAX_INBOUND_LINKS {
            return self.reject_without_session(address, &frame, "Too many links");
        }
        if !self.verifying.insert((address, frame.source_call)) {
            return;
        }
        let (directory, internal) = (self.directory.clone(), self.internal.clone());
        tokio::spawn(async move {
            let verdict = match directory.lookup(&calling).await {
                Ok(addresses) if addresses.iter().any(|candidate| candidate.ip() == address.ip()) => Ok(()),
                Ok(_) => Err(format!("{address} isn't where node {calling} is registered")),
                Err(error) => Err(format!("couldn't find node {calling}: {error:#}")),
            };
            let _ = internal.send(Internal::Verified { address, frame, calling, verdict }).await;
        });
    }

    fn accept_inbound(&mut self, frame: FullFrame, address: SocketAddr, node: &str, now: Instant) {
        // When two nodes call each other at once, keep the lower-numbered node's call
        let existing = self.index_of(node).map(|index| &self.links[index]);
        if existing.is_some_and(|link| link.outbound && link.wanted && link.session.is_some()) &&node.parse::<u32>().is_ok_and(|calling| self.allstar.node < calling) {
            return self.reject_without_session(address, &frame, "Already calling that node");
        }
        let call = self.allocate_call();
        let mut session = Session::new(call, frame.source_call, address, now);

        // Sequence and acknowledge the NEW, then accept and answer it
        session.handle_full(now, frame);
        session.start(FORMAT_ULAW);
        session.send_iax(now, command::ACCEPT, Ies::default().add_u32(ie::FORMAT, FORMAT_ULAW as u32).add_versioned_u64(ie::FORMAT2, FORMAT_ULAW));
        session.send_control(now, control::ANSWER);

        // A node calling again replaces its stale link, keeping how it was wanted
        let mut link = Link::new(node, LinkMode::Transceive, false, false, now);
        if let Some(index) = self.index_of(node) {
            let mut old = self.links.remove(index);
            if old.wanted {
                (link.mode, link.outbound, link.permanent) = (old.mode, old.outbound, old.permanent);
            }
            if let Some(old_session) = old.session.as_mut() {
                old_session.hangup(now, "Replaced by a new link");
                for bytes in old_session.take_outbox() {
                    let _ = self.socket.try_send_to(&bytes, old_session.addr);
                }
            }
        }
        link.session = Some(session);
        self.links.push(link);
        log::info!("AllStar: node {node} linked in from {address}");
        self.link_up(node, now);
    }

    // ---- Links ----

    fn handle_command(&mut self, command: Command, now: Instant) {
        match command {
            Command::Link { node, mode, permanent } => {
                if node == self.own_node() {
                    return log::warn!("AllStar: node {node} can't link to itself");
                }
                if let Some(index) = self.index_of(&node) {
                    let link = &mut self.links[index];
                    (link.mode, link.permanent, link.wanted) = (mode, permanent, true);
                    return log::info!("AllStar: already linked to {node}");
                }
                log::info!("AllStar: linking to {node}{}", if permanent { " permanently" } else { "" });
                self.links.push(Link::new(&node, mode, true, permanent, now));
                self.begin_dial(&node, now);
                self.publish();
            }
            Command::Unlink { node } => {
                let nodes: Vec<String> = match node {
                    Some(node) => vec![node],
                    None => self.links.iter().map(|link| link.node.clone()).collect(),
                };
                for node in nodes {
                    self.disconnect(&node, now);
                }
            }
        }
    }

    // Tell the far end we're done, give it a moment to read that, then hang up
    fn disconnect(&mut self, node: &str, now: Instant) {
        let Some(index) = self.index_of(node) else { return };
        let link = &mut self.links[index];
        link.wanted = false;
        link.redial_at = None;
        if link.up {
            log::info!("AllStar: disconnecting {node}");
            if let Some(session) = link.session.as_mut() {
                session.send_text(now, DISCONNECT);
            }
            link.hangup_at = Some(now + DISCONNECT_DELAY);
        } else if link.session.is_some() {
            self.close(node, now);
        } else {
            self.links.remove(index);
            self.publish();
        }
    }

    fn close(&mut self, node: &str, now: Instant) {
        // Release both directions before hanging up
        let Some(index) = self.index_of(node) else { return };
        let link = &mut self.links[index];
        if link.up {
            speech::say(&self.speaker, format!("Node {} disconnected.", speech::spelled(node)));
        }
        link.up = false;
        link.hangup_at = None;
        link.rx_keyed = false;
        link.tx_keyed = false;
        link.closing_since = Some(now);
        if let Some(session) = link.session.as_mut() {
            session.hangup(now, "Disconnected");
        }
        self.after_links_changed(now);
    }

    fn begin_dial(&mut self, node: &str, now: Instant) {
        // Look up the address without holding up audio
        let Some(index) = self.index_of(node) else { return };
        let link = &mut self.links[index];
        (link.resolving, link.attempt_started, link.redial_at) = (true, now, None);
        let (directory, internal, node) = (self.directory.clone(), self.internal.clone(), node.to_string());
        tokio::spawn(async move {
            let addresses = directory.lookup(&node).await;
            let _ = internal.send(Internal::Resolved { node, addresses }).await;
        });
    }

    fn handle_internal(&mut self, internal: Internal, now: Instant) {
        match internal {
            Internal::Resolved { node, addresses } => {
                let Some(index) = self.index_of(&node).filter(|index| self.links[*index].resolving) else { return };
                self.links[index].resolving = false;
                match addresses.map(|addresses| addresses.into_iter().next()) {
                    Ok(Some(address)) if self.links[index].wanted => self.start_call(&node, address, now),
                    Ok(Some(_)) => {}
                    Ok(None) => self.link_lost(&node, "no address", now),
                    Err(error) => self.link_lost(&node, &format!("{error:#}"), now),
                }
            }
            Internal::Verified { address, frame, calling, verdict } => {
                self.verifying.remove(&(address, frame.source_call));
                match verdict {
                    Ok(()) => self.accept_inbound(frame, address, &calling, now),
                    Err(reason) => self.reject_without_session(address, &frame, &reason),
                }
            }
        }
    }

    fn start_call(&mut self, node: &str, address: SocketAddr, now: Instant) {
        // Start the call with μ-law as the only format
        let call = self.allocate_call();
        let Some(index) = self.index_of(node) else { return };
        let mut session = Session::new(call, 0, address, now);
        let elements = Ies::default()
            .add_u16(ie::VERSION, PROTOCOL_VERSION)
            .add_text(ie::CALLED_NUMBER, node)
            .add_text(ie::CALLING_NUMBER, &self.allstar.node.to_string())
            .add_text(ie::USERNAME, "radio")
            .add_u32(ie::FORMAT, FORMAT_ULAW as u32)
            .add_versioned_u64(ie::FORMAT2, FORMAT_ULAW)
            .add_u32(ie::CAPABILITY, FORMAT_ULAW as u32)
            .add_versioned_u64(ie::CAPABILITY2, FORMAT_ULAW);
        session.start_call(now, elements);
        log::info!("AllStar: calling node {node} at {address}");
        self.links[index].session = Some(session);
    }

    // The far end answered, and both ends announce that they key by voice within a
    // couple of seconds
    fn link_up(&mut self, node: &str, now: Instant) {
        let Some(index) = self.index_of(node) else { return };
        let link = &mut self.links[index];
        (link.up, link.retries) = (true, 0);
        link.newkey = NewKey::NotAllowed;
        link.newkey_deadline = Some(now + NEWKEY_WINDOW);
        if let Some(session) = link.session.as_mut() {
            session.send_text(now, NEWKEY_ONE);
        }
        log::info!("AllStar: linked to node {node} ({})", if link.outbound { "outbound" } else { "inbound" });
        speech::say(&self.speaker, format!("Node {} connected.", speech::spelled(node)));
        self.kick_link_lists(now);
        self.after_links_changed(now);
    }

    // The call ended unasked, so redial outbound and permanent links and drop the rest
    fn link_lost(&mut self, node: &str, reason: &str, now: Instant) {
        // Unkey the link, and announce that it's gone
        let Some(index) = self.index_of(node) else { return };
        if self.links[index].rx_keyed {
            self.rx_unkey(node, now);
        }
        let link = &mut self.links[index];
        let was_up = link.up;
        if was_up {
            speech::say(&self.speaker, format!("Node {} disconnected.", speech::spelled(node)));
        }

        // Send what the call still owes the peer, like the acknowledgement of its hangup
        if let Some(mut session) = link.session.take() {
            for bytes in session.take_outbox() {
                let _ = self.socket.try_send_to(&bytes, session.addr);
            }
        }
        (link.up, link.tx_keyed, link.rx_keyed, link.resolving, link.closing_since, link.hangup_at) = (false, false, false, false, None, None);
        link.remote_list.clear();
        let redial = link.wanted && (link.outbound || link.permanent) && (link.permanent || link.retries < MAX_RETRIES);
        if redial {
            link.retries += 1;
            link.redial_at = Some(now + RETRY_DELAY);
            log::warn!("AllStar: lost node {node} ({reason}), trying again in {}s", RETRY_DELAY.as_secs());
        } else {
            self.links.remove(index);
            if was_up || reason != "disconnected" {
                log::info!("AllStar: node {node} is no longer linked ({reason})");
            }
        }
        self.after_links_changed(now);
    }

    // Update the status, which the web UI and stats are built from
    fn after_links_changed(&mut self, _now: Instant) {
        self.publish();
    }

    // ---- What links tell us ----

    fn process_events(&mut self, node: &str, events: Vec<Event>, now: Instant) {
        for event in events {
            if self.index_of(node).is_none() {
                return;
            }
            match event {
                Event::Iax { command: command::ACCEPT, ies } => {
                    let format = ies.get_codec(ie::FORMAT2, ie::FORMAT).unwrap_or(FORMAT_ULAW);
                    if format != FORMAT_ULAW {
                        self.hang_up_with(node, "Unsupported codec", now);
                    } else if let Some(session) = self.link_session(node) {
                        session.start(format);
                    }
                }
                Event::Iax { command: command::AUTHREQ, .. } => self.hang_up_with(node, "Authentication isn't supported", now),
                Event::Iax { command: command::REJECT, ies } => {
                    let cause = ies.get_text(ie::CAUSE).unwrap_or_default();
                    self.link_lost(node, &format!("refused: {cause}"), now);
                }
                Event::Iax { command: command::HANGUP, .. } | Event::Control(control::HANGUP) => self.link_lost(node, "disconnected", now),
                Event::Iax { .. } => {}
                Event::Control(control::ANSWER) => {
                    if !self.links[self.index_of(node).unwrap_or(0)].up {
                        self.link_up(node, now);
                    }
                }
                Event::Control(control::RADIO_KEY) => self.handle_radio_key(node, now),
                Event::Control(control::RADIO_UNKEY) => {
                    self.refresh_redundant_receive(node, now);
                    self.rx_unkey(node, now);
                }
                Event::Control(_) | Event::Cng => {}
                Event::Text(text) => self.handle_text(node, &text, now),
                Event::Voice { format, payload } => {
                    if format == FORMAT_ULAW {
                        self.handle_voice(node, &payload, now);
                    }
                }
                Event::Timeout => self.link_lost(node, "no response", now),
                Event::Invalid => self.link_lost(node, "the far end doesn't know the call", now),
            }
        }
    }

    fn link_session(&mut self, node: &str) -> Option<&mut Session> {
        let index = self.index_of(node)?;
        self.links[index].session.as_mut()
    }

    fn hang_up_with(&mut self, node: &str, cause: &str, now: Instant) {
        // Try again only if the link is permanent
        log::warn!("AllStar: hanging up on node {node}: {cause}");
        if let Some(index) = self.index_of(node) {
            self.links[index].wanted = self.links[index].wanted && self.links[index].outbound && self.links[index].permanent;
        }
        self.close(node, now);
    }

    fn refresh_redundant_receive(&mut self, node: &str, now: Instant) {
        if let Some(index) = self.index_of(node)
            && self.links[index].newkey == NewKey::AllowedRedundant
        {
            self.links[index].rx_refresh_deadline = Some(now + REDUNDANT_TIMEOUT);
        }
    }

    fn handle_radio_key(&mut self, node: &str, now: Instant) {
        // Ignore the old way to key if the node uses the new one
        let Some(index) = self.index_of(node) else { return };
        if self.links[index].newkey == NewKey::NotAllowed {
            return;
        }
        self.refresh_redundant_receive(node, now);
        self.rx_key(node, now);
    }

    fn handle_text(&mut self, node: &str, text: &str, now: Instant) {
        // Handle each kind of message
        let Some(index) = self.index_of(node) else { return };
        let link = &mut self.links[index];
        match text {
            DISCONNECT => {
                log::info!("AllStar: node {node} is disconnecting");
                link.wanted = false;
                link.hangup_at = Some(now + DISCONNECT_DELAY);
            }
            NEWKEY_ONE => (link.newkey, link.newkey_deadline) = (NewKey::NotAllowed, None),
            NEWKEY => {
                if link.newkey == NewKey::Allowed || (link.newkey == NewKey::NotAllowed && link.newkey_deadline.is_some()) {
                    (link.newkey, link.newkey_deadline, link.rx_refresh_deadline) = (NewKey::AllowedRedundant, None, Some(now + REDUNDANT_TIMEOUT));
                    if let Some(session) = link.session.as_mut() {
                        session.send_text(now, NEWKEY);
                    }
                }
            }
            _ if text.starts_with("L ") || text == "L" => link.remote_list = text[1..].trim().to_string(),
            // Commands from the network are never run, and telemetry and messages are ignored
            _ => log::trace!("AllStar: ignoring {text:?} from node {node}"),
        }
    }

    fn rx_key(&mut self, node: &str, _now: Instant) {
        let Some(index) = self.index_of(node) else { return };
        if !self.links[index].rx_keyed {
            self.links[index].rx_keyed = true;
            log::info!("AllStar: node {node} keyed");
            self.publish();
        }
    }

    fn rx_unkey(&mut self, node: &str, _now: Instant) {
        let Some(index) = self.index_of(node) else { return };
        if self.links[index].rx_keyed {
            self.links[index].rx_keyed = false;
            self.links[index].rx_samples.clear();
            log::info!("AllStar: node {node} unkeyed");
            self.publish();
        }
    }

    fn handle_voice(&mut self, node: &str, payload: &[u8], now: Instant) {
        // Key the link if needed, then pass on whole frames
        let Some(index) = self.index_of(node) else { return };
        let link = &mut self.links[index];
        link.rx_last_heard = now;
        if link.newkey == NewKey::NotAllowed && !link.rx_keyed {
            self.rx_key(node, now);
        }
        let link = &mut self.links[index];
        if !link.rx_keyed {
            return;
        }
        link.rx_samples.extend(ulaw::decode(payload));
        while self.links[index].rx_samples.len() >= SAMPLES_PER_FRAME {
            let frame: Vec<i16> = self.links[index].rx_samples.drain(..SAMPLES_PER_FRAME).collect();
            self.links[index].rx_buffer.push(frame);
        }
    }

    // ---- Audio ----

    // Take a frame from everyone talking, and send each destination all but its own
    fn mix_tick(&mut self, now: Instant) {
        // Collect a frame from each source that's talking
        let mut sources: Vec<(Source, Option<Vec<i16>>)> = Vec::new();
        for (index, link) in self.links.iter_mut().enumerate() {
            let keyed = link.rx_keyed;
            let frame = link.rx_buffer.next(keyed);
            if link.rx_buffer.active(keyed) {
                sources.push((Source::Link(index), frame));
            }
        }
        let dstar_frame = self.dstar_buffer.next(self.dstar_keyed);
        if self.dstar_buffer.active(self.dstar_keyed) {
            sources.push((Source::DStar, dstar_frame));
        }

        // Each transceive link hears everyone else, and is keyed while they talk
        for (index, link) in self.links.iter_mut().enumerate() {
            let Some(session) = link.session.as_mut().filter(|_| link.up && link.mode == LinkMode::Transceive) else { continue };
            let others: Vec<&(Source, Option<Vec<i16>>)> = sources.iter().filter(|(source, _)| *source != Source::Link(index)).collect();
            if others.is_empty() {
                if link.tx_keyed {
                    link.tx_keyed = false;
                    session.send_control(now, control::RADIO_UNKEY);
                    session.send_cng(now);
                }
                continue;
            }
            if !link.tx_keyed {
                (link.tx_keyed, link.tx_refreshed) = (true, now);
                if link.newkey != NewKey::NotAllowed {
                    session.send_control(now, control::RADIO_KEY);
                }
            }
            let frames: Vec<&Vec<i16>> = others.iter().filter_map(|(_, frame)| frame.as_ref()).collect();
            session.send_voice(now, FORMAT_ULAW, &ulaw::encode(&mix(&frames)));
        }

        // The hotspot hears all the links, and is told when the last one stops
        let link_frames: Vec<&Vec<i16>> = sources.iter().filter(|(source, _)| matches!(source, Source::Link(_))).filter_map(|(_, frame)| frame.as_ref()).collect();
        if sources.iter().any(|(source, _)| matches!(source, Source::Link(_))) {
            self.bridge_active = true;
            if !link_frames.is_empty() {
                let _ = self.to_bridge.try_send(Audio::Voice(mix(&link_frames)));
            }
        } else if self.bridge_active {
            self.bridge_active = false;
            let _ = self.to_bridge.try_send(Audio::End);
        }
    }

    fn handle_bridge_audio(&mut self, audio: Audio, now: Instant) {
        match audio {
            Audio::Voice(samples) => {
                self.dstar_keyed = true;
                self.dstar_heard = now;
                self.dstar_buffer.push(samples);
            }
            Audio::End => self.dstar_keyed = false,
        }
    }

    // ---- Link lists ----

    fn link_list(&self, target: &str) -> String {
        build_link_list(&self.own_node(), target, &self.links)
    }

    // New links show up in everyone's lists within a fraction of a second
    fn kick_link_lists(&mut self, now: Instant) {
        for link in &mut self.links {
            link.next_list = link.next_list.min(now + LINK_LIST_SOON);
        }
    }

    // ---- Time ----

    fn tick(&mut self, now: Instant) {
        // Update every link, then send audio
        let nodes: Vec<String> = self.links.iter().map(|link| link.node.clone()).collect();
        for node in nodes {
            self.tick_link(&node, now);
        }
        if self.dstar_keyed && now.duration_since(self.dstar_heard) > TALKER_TIMEOUT {
            self.dstar_keyed = false;
        }
        self.mix_tick(now);
    }

    fn tick_link(&mut self, node: &str, now: Instant) {
        // Handle the session's timers, which may drop the link
        let Some(index) = self.index_of(node) else { return };
        let events = self.links[index].session.as_mut().map(|session| session.poll(now)).unwrap_or_default();
        self.process_events(node, events, now);
        let Some(index) = self.index_of(node) else { return };
        let link = &mut self.links[index];

        // Close, hang up, redial or give up on the link when it's time
        if link.closing_since.is_some_and(|since| now.duration_since(since) > CLOSE_TIMEOUT) {
            link.session = None;
            return;
        }
        if link.hangup_at.is_some_and(|at| now >= at) {
            return self.close(node, now);
        }
        if link.redial_at.is_some_and(|at| now >= at) && link.wanted {
            return self.begin_dial(node, now);
        }
        if !link.up && link.session.is_some() && link.closing_since.is_none() && now.duration_since(link.attempt_started) > CONNECT_TIMEOUT {
            return self.hang_up_with_retry(node, "no answer", now);
        }

        // Nodes that never say how they key are assumed to use key and unkey frames
        if link.newkey_deadline.is_some_and(|deadline| now >= deadline) {
            if link.up && link.newkey == NewKey::NotAllowed {
                log::warn!("AllStar: node {node} never said how it keys, expecting key and unkey frames");
                link.newkey = NewKey::Allowed;
                link.newkey_deadline = None;
                return self.rx_unkey(node, now);
            }
            link.newkey_deadline = if link.up { None } else { Some(now + NEWKEY_WINDOW) };
        }
        if link.newkey == NewKey::NotAllowed && link.rx_keyed && now.duration_since(link.rx_last_heard) > RX_LINGER {
            return self.rx_unkey(node, now);
        }
        if link.newkey == NewKey::AllowedRedundant {
            if link.rx_keyed && link.rx_refresh_deadline.is_some_and(|deadline| now >= deadline) {
                log::info!("AllStar: node {node} stopped refreshing its key");
                return self.rx_unkey(node, now);
            }
            if now.duration_since(link.tx_refreshed) >= REDUNDANT_INTERVAL {
                link.tx_refreshed = now;
                let state = if link.tx_keyed { control::RADIO_KEY } else { control::RADIO_UNKEY };
                if let Some(session) = link.session.as_mut() {
                    session.send_control(now, state);
                }
            }
        }
        if link.up && now >= link.next_list {
            link.next_list = now + LINK_LIST_INTERVAL;
            let list = self.link_list(node);
            if let Some(session) = self.link_session(node) {
                session.send_text(now, &list);
            }
        }
    }

    // A call that never connected is hung up on, then retried like any other loss
    fn hang_up_with_retry(&mut self, node: &str, reason: &str, now: Instant) {
        if let Some(session) = self.link_session(node) {
            session.hangup(now, "No answer");
        }
        self.link_lost(node, reason, now);
    }
}

/// Run the node: accept and place IAX2 calls, mix link audio with the bridge, and handle commands
pub async fn run(allstar: Allstar, shared: Shared, speaker: Option<Speaker>, mut from_bridge: mpsc::Receiver<Audio>, to_bridge: mpsc::Sender<Audio>, mut commands: mpsc::Receiver<Command>) -> anyhow::Result<()> {
    // Open the socket, and start the registration and stats posts
    let socket = Arc::new(UdpSocket::bind(("0.0.0.0", allstar.iax_port)).await.with_context(|| format!("couldn't bind IAX2 port {}", allstar.iax_port))?);
    let directory = Arc::new(Directory::new(&allstar.dns_domain, &allstar.nodes)?);
    log::info!("AllStar node {} listening for IAX2 on port {}", allstar.node, allstar.iax_port);
    if let Some(registration) = allstar.registration.clone() {
        tokio::spawn(network::register(allstar.node, allstar.iax_port, registration, shared.clone()));
    }
    if let Some(statpost) = allstar.statpost.clone() {
        tokio::spawn(network::statpost(allstar.node, statpost, shared.clone()));
    }

    // Set up the node
    let (internal, mut internal_receiver) = mpsc::channel(64);
    let now = Instant::now();
    let mut node = Node {
        allstar,
        shared,
        socket: socket.clone(),
        directory,
        internal,
        to_bridge,
        speaker,
        links: Vec::new(),
        dstar_buffer: Buffer::default(),
        dstar_keyed: false,
        dstar_heard: now,
        bridge_active: false,
        next_call: 1,
        tokens: Tokens::new(),
        verifying: HashSet::new(),
    };
    node.publish();
    let mut tick = interval(TICK);
    tick.set_missed_tick_behavior(MissedTickBehavior::Skip);
    let mut buffer = vec![0u8; 2048];
    loop {
        tokio::select! {
            received = socket.recv_from(&mut buffer) => {
                if let Ok((length, address)) = received {
                    let data = buffer[..length].to_vec();
                    node.handle_datagram(&data, address, Instant::now());
                }
            }
            command = commands.recv() => match command {
                Some(command) => node.handle_command(command, Instant::now()),
                None => return Ok(()),
            },
            Some(internal) = internal_receiver.recv() => node.handle_internal(internal, Instant::now()),
            audio = from_bridge.recv() => match audio {
                Some(audio) => node.handle_bridge_audio(audio, Instant::now()),
                None => return Ok(()),
            },
            _ = tick.tick() => node.tick(Instant::now()),
        }
        node.flush().await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::allstar::testing::{has_no_links, heard_frames, heard_levels, linked, start_node, start_node_speaking, transmit, transmit_level, wait_for};
    use crate::speech::Announcement;

    #[test]
    fn test_listed_modes_are_downgraded_through_weaker_links() {
        assert_eq!(adjust_listed_mode('T', "T2000"), "T2000");
        assert_eq!(adjust_listed_mode('R', "T2000"), "R2000");
        assert_eq!(adjust_listed_mode('R', "R2000"), "R2000");
        assert_eq!(adjust_listed_mode('C', "T2000"), "C2000");
        assert_eq!(adjust_listed_mode('C', "R2000"), "C2000");
    }

    #[test]
    fn test_link_lists_name_each_node_once_and_leave_out_the_target_and_this_node() {
        let now = Instant::now();
        let mut left = Link::new("2000", LinkMode::Transceive, true, false, now);
        let mut right = Link::new("3000", LinkMode::Transceive, false, false, now);
        (left.up, right.up) = (true, true);
        left.remote_list = "T1000,T3000,T4000,T4000,Tjunk".to_string();
        right.remote_list = "T2000,T4000,T5000".to_string();
        assert_eq!(build_link_list("1000", "9000", &[left, right]), "L T2000,T3000,T4000,T5000");
    }

    #[test]
    fn test_link_lists_stay_short_however_big_the_network_behind_them() {
        let mut hub = Link::new("2000", LinkMode::Transceive, true, false, Instant::now());
        hub.up = true;
        hub.remote_list = (10_000..12_000).map(|node| format!("T{node}")).collect::<Vec<_>>().join(",");
        let list = build_link_list("1000", "9000", &[hub]);
        assert!(list.len() <= MAX_LINK_LIST_LENGTH && list.starts_with("L T2000,T10000,"), "{} bytes", list.len());
    }

    // Two nodes that call each other at once end up with one link
    #[tokio::test]
    async fn test_nodes_calling_each_other_at_once_keep_one_link() {
        let first = start_node(10031, 24576, &[(10032, "127.0.0.1:24577".into())]);
        let second = start_node(10032, 24577, &[(10031, "127.0.0.1:24576".into())]);
        let link = |node: &str| crate::config::Action { link: Some(node.into()), permanent: true, ..Default::default() };
        let (to_second, to_first) = (link("10032"), link("10031"));
        let (first_linked, second_linked) = tokio::join!(first.handle.run_action(&to_second), second.handle.run_action(&to_first));
        first_linked.unwrap();
        second_linked.unwrap();
        wait_for("both nodes to show the link", || linked(&first, "10032") && linked(&second, "10031")).await;
        tokio::time::sleep(Duration::from_secs(2)).await;
        assert!(linked(&first, "10032") && linked(&second, "10031"), "the link didn't last");
        assert_eq!((state::read(&first.shared).links.iter().map(|link| link.peers.len()).sum::<usize>(), state::read(&second.shared).links.iter().map(|link| link.peers.len()).sum::<usize>()), (1, 1));
    }

    // A permanent link dropped over an unsupported request is dialled again after
    #[tokio::test]
    async fn test_a_permanent_link_hung_up_on_dials_again() {
        let far_end = UdpSocket::bind("127.0.0.1:24579").await.unwrap();
        let node = start_node(10041, 24578, &[(10042, "127.0.0.1:24579".into())]);
        node.handle.run_action(&crate::config::Action { link: Some("10042".into()), permanent: true, ..Default::default() }).await.unwrap();

        // Ask for authentication, which isn't supported, and acknowledge what it sends
        let mut buffer = [0u8; 2048];
        let mut calls = 0;
        let mut far_end_oseq = 0u8;
        let deadline = Instant::now() + Duration::from_secs(10);
        while calls < 2 {
            let (length, address) = tokio::time::timeout_at(deadline, far_end.recv_from(&mut buffer)).await.expect("The node to call again").unwrap();
            let Some(Datagram::Full(frame)) = iax2::parse(&buffer[..length]) else { continue };
            let is_iax = frame.frame_type == iax2::frame_type::IAX;
            if is_iax && frame.subclass == command::ACK as u64 {
                continue;
            }
            let reply = |subclass: u8, oseq: u8| FullFrame { source_call: 5, dest_call: frame.source_call, retransmission: false, timestamp: frame.timestamp, oseq, iseq: frame.oseq.wrapping_add(1), frame_type: iax2::frame_type::IAX, subclass: subclass as u64, payload: Vec::new() };
            if is_iax && frame.subclass == command::NEW as u64 {
                calls += 1;
                far_end_oseq = 0;
                far_end.send_to(&reply(command::AUTHREQ, far_end_oseq).to_bytes(), address).await.unwrap();
                far_end_oseq += 1;
            } else {
                far_end.send_to(&reply(command::ACK, far_end_oseq).to_bytes(), address).await.unwrap();
            }
        }
    }

    #[tokio::test]
    async fn test_two_nodes_link_over_iax2_and_pass_audio_both_ways() {
        let mut first = start_node(10001, 24569, &[(10002, "127.0.0.1:24570".into())]);
        let mut second = start_node(10002, 24570, &[(10001, "127.0.0.1:24569".into())]);
        first.handle.run_action(&crate::config::Action { link: Some("10002".into()), ..Default::default() }).await.unwrap();
        wait_for("both nodes to show the link", || linked(&first, "10002") && linked(&second, "10001")).await;

        // Audio from the first node's bridge reaches the second's, and ends cleanly
        transmit(&first.to_node, 30).await;
        let heard = heard_frames(&mut second.from_node, Duration::from_secs(3)).await.expect("The transmission to end");
        assert!((25..=35).contains(&heard), "second node heard {heard} of 30 frames");

        // The node that spoke is now a peer, and isn't talking any more
        let peers = state::read(&second.shared).peers;
        assert_eq!((peers.len(), peers[0].callsign.as_str(), peers[0].via, peers[0].transmissions, peers[0].talking, peers[0].linked), (1, "10001", "allstar", 1, false, Some(true)));

        // And the traffic chart is told it was that node who spoke
        let history = state::read(&second.shared).history;
        assert_eq!(history.iter().map(|transmission| (transmission.source, transmission.callsign.as_str())).collect::<Vec<_>>(), [("allstar", "10001")]);

        // And back the other way, over the same link
        transmit(&second.to_node, 30).await;
        let heard = heard_frames(&mut first.from_node, Duration::from_secs(3)).await.expect("The transmission to end");
        assert!((25..=35).contains(&heard), "first node heard {heard} of 30 frames");

        // Unlinking from one end drops it at both
        first.handle.run_action(&crate::config::Action { unlink: Some("10002".into()), ..Default::default() }).await.unwrap();
        wait_for("both nodes to drop the link", || has_no_links(&first) && has_no_links(&second)).await;
    }

    async fn next_announcement(announcements: &mut mpsc::Receiver<Announcement>) -> Option<Announcement> {
        tokio::time::timeout(Duration::from_secs(5), announcements.recv()).await.expect("An announcement")
    }

    // Links coming and going are announced once each, whichever end drops them
    #[tokio::test]
    async fn test_links_coming_and_going_are_announced() {
        let (speaker, mut announcements) = mpsc::channel(8);
        let first = start_node_speaking(10021, 24574, &[(10022, "127.0.0.1:24575".into())], Some(speaker));
        let second = start_node(10022, 24575, &[(10021, "127.0.0.1:24574".into())]);
        let said = |text: &str| Announcement::Text(text.to_string());
        let action = |link: Option<&str>, unlink: Option<&str>| crate::config::Action { link: link.map(Into::into), unlink: unlink.map(Into::into), ..Default::default() };

        // Linking, and then unlinking from this end
        first.handle.run_action(&action(Some("10022"), None)).await.unwrap();
        assert_eq!(next_announcement(&mut announcements).await, Some(said("Node 1 0 0 2 2 connected.")));
        first.handle.run_action(&action(None, Some("10022"))).await.unwrap();
        assert_eq!(next_announcement(&mut announcements).await, Some(said("Node 1 0 0 2 2 disconnected.")));
        wait_for("both ends to let go", || has_no_links(&first) && has_no_links(&second)).await;

        // Linking again, and then the far end unlinking
        first.handle.run_action(&action(Some("10022"), None)).await.unwrap();
        assert_eq!(next_announcement(&mut announcements).await, Some(said("Node 1 0 0 2 2 connected.")));
        second.handle.run_action(&action(None, Some("10021"))).await.unwrap();
        assert_eq!(next_announcement(&mut announcements).await, Some(said("Node 1 0 0 2 2 disconnected.")));
        assert!(tokio::time::timeout(Duration::from_millis(500), announcements.recv()).await.is_err(), "a disconnect was announced twice");
    }

    // When two linked nodes talk at once, the hub hears the mix and each node hears
    // only the other
    #[tokio::test]
    async fn test_a_hub_mixes_simultaneous_talkers_and_hears_everyone_but_itself() {
        let mut hub = start_node(10010, 24572, &[(10011, "127.0.0.1:24571".into()), (10012, "127.0.0.1:24573".into())]);
        let mut left = start_node(10011, 24571, &[(10010, "127.0.0.1:24572".into())]);
        let mut right = start_node(10012, 24573, &[(10010, "127.0.0.1:24572".into())]);
        for node in ["10011", "10012"] {
            hub.handle.run_action(&crate::config::Action { link: Some(node.into()), ..Default::default() }).await.unwrap();
        }
        wait_for("both nodes to link to the hub", || linked(&hub, "10011") && linked(&hub, "10012") && linked(&left, "10010") && linked(&right, "10010")).await;

        // Both talk together, at different levels, and the hub's bridge hears the sum
        tokio::join!(transmit_level(&left.to_node, 1000, 50), transmit_level(&right.to_node, 2000, 50));
        let (heard_by_hub, heard_by_left, heard_by_right) = (heard_levels(&mut hub.from_node, Duration::from_secs(3)).await, heard_levels(&mut left.from_node, Duration::from_secs(3)).await, heard_levels(&mut right.from_node, Duration::from_secs(3)).await);
        let steady = |levels: &[i32], level: i32| levels.iter().filter(|heard| (**heard - level).abs() < level / 10).count();
        assert!(steady(&heard_by_hub, 3000) >= 30, "the hub should hear the mix of both: {heard_by_hub:?}");

        // Neither hears itself, only the other through the hub
        assert!(steady(&heard_by_left, 2000) >= 30, "the first node should hear only the second: {heard_by_left:?}");
        assert!(steady(&heard_by_right, 1000) >= 30, "the second node should hear only the first: {heard_by_right:?}");
        assert!(heard_by_left.iter().all(|heard| *heard < 2500), "the first node heard more than the second: {heard_by_left:?}");
    }
}
