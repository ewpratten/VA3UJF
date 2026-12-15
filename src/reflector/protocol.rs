// What differs between the reflector protocols, so the link itself doesn't have to know which one it's speaking

use crate::config::Protocol;
use crate::dstar::Header;
use std::time::Duration;

/// The two ends of a link, as the protocols name them
pub struct Endpoint<'a> {
    /// Our station callsign
    pub callsign: &'a str,
    /// Module letter on our side of the link
    pub local_module: u8,
    /// Reflector name, such as `DCS001`
    pub reflector: &'a str,
    /// Module letter on the reflector
    pub module: u8,
}

/// A frame of voice heard from a reflector. Protocols that open a stream with a header of its own send it with a header sequence number
pub struct Voice {
    /// Identifier shared by every frame of one stream
    pub stream_id: u16,
    /// Stream header, when the packet carried one
    pub header: Option<Header>,
    /// Frame sequence number, possibly with the header or last-frame flag set
    pub sequence: u8,
    /// AMBE voice data
    pub ambe: [u8; 9],
    /// Slow data carried alongside the voice
    pub slow_data: [u8; 3],
}

/// Where a stream being sent to the reflector has got to
#[derive(Default)]
pub struct Transmit {
    /// Stream identifier
    pub id: u16,
    /// Sequence number of the next voice frame
    pub sequence: u8,
    /// Voice frames sent so far in this stream
    pub count: u32,
    /// Header of the stream, or `None` when no transmission is in progress
    pub header: Option<Header>,
}

/// Packet formats and timing of one reflector protocol
pub trait ReflectorProtocol: Send + Sync {
    fn default_port(&self) -> u16;
    fn poll_interval(&self) -> Duration;
    fn connect_packet(&self, endpoint: &Endpoint, unlink: bool) -> Vec<u8>;
    fn poll_packet(&self, endpoint: &Endpoint) -> Vec<u8>;

    // Whether a packet is a keepalive from the reflector, and if so, whether it wants one back
    fn keepalive(&self, packet: &[u8]) -> Option<bool>;

    // What announces a new stream. Some protocols don't, since every frame of voice says so
    fn header_packets(&self, transmit: &Transmit) -> Vec<Vec<u8>>;
    fn voice_packet(&self, transmit: &Transmit, sequence: u8, ambe: [u8; 9], slow_data: [u8; 3]) -> Vec<u8>;
    fn decode_voice(&self, packet: &[u8]) -> Option<Voice>;
}

/// Protocol implementation for a configured protocol
pub fn implementation(protocol: Protocol) -> Box<dyn ReflectorProtocol> {
    match protocol {
        Protocol::Dcs => Box::new(super::dcs::Dcs),
        Protocol::Dextra => Box::new(super::dextra::Dextra),
    }
}
