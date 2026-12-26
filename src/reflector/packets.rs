// Wire formats of the DCS and DExtra reflector protocols

use crate::dstar::{pad, Header, HeaderWithCrc};
use zerocopy::byteorder::{LittleEndian, U16};
use zerocopy::{FromBytes, FromZeros, Immutable, IntoBytes, KnownLayout, Unaligned};

/// Sequence number that marks a stream header rather than voice
pub const HEADER_SEQUENCE: u8 = 0x80;
/// Sequence flag marking the last frame of a stream
pub const LAST_FRAME_FLAG: u8 = 0x40;
/// AMBE frame sent to close a stream
pub const END_AMBE: [u8; 9] = [0x55, 0x55, 0x55, 0x55, 0xC8, 0x7A, 0x00, 0x00, 0x00];

const DSVT_MAGIC: [u8; 4] = *b"DSVT";
const DSVT_HEADER_KIND: u8 = 0x10;
const DSVT_VOICE_KIND: u8 = 0x20;
const DCS_MAGIC: [u8; 4] = *b"0001";
const DCS_MARKER: u8 = 0x01;
const DCS_TEXT_LENGTH: u8 = 0x21;
const DCS_CONNECT_HTML: &str = "<table border=\"0\" width=\"95%\"><tr><td width=\"4%\"><img border=\"0\" src=hotspot.jpg></td><td width=\"96%\"><font size=\"2\"><b>HOTSPOT</b> va3ujf</font></td></tr></table>";

/// The station callsign (cut to 7 characters), local module, remote module, NUL. Both protocols open a link and close it with this
#[derive(Debug, Clone, Copy, PartialEq, FromBytes, IntoBytes, Immutable, KnownLayout, Unaligned)]
#[repr(C)]
pub struct ConnectPacket {
    /// Station callsign, space padded to eight bytes
    pub callsign: [u8; 8],
    /// Our module letter
    pub local_module: u8,
    /// Reflector module letter, or a space to unlink
    pub remote_module: u8,
    /// Always zero
    pub terminator: u8,
}

impl ConnectPacket {
    /// Build a connect packet, cutting the callsign to seven characters
    pub fn new(callsign: &str, local_module: u8, remote_module: u8) -> Self {
        let mut callsign = pad::<8>(callsign);
        callsign[7] = b' ';
        ConnectPacket { callsign, local_module, remote_module, terminator: 0 }
    }
}

/// DCS unlink request, which also names the reflector
///
/// DCS names the reflector it's calling, and a link request also carries a page describing the station
#[derive(Debug, Clone, Copy, PartialEq, FromBytes, IntoBytes, Immutable, KnownLayout, Unaligned)]
#[repr(C)]
pub struct DcsUnlinkPacket {
    /// The shared connect fields
    pub connect: ConnectPacket,
    /// Reflector name, space padded
    pub reflector: [u8; 8],
}

/// DCS link request, carrying an HTML snippet describing the station
#[derive(Debug, Clone, Copy, PartialEq, FromBytes, IntoBytes, Immutable, KnownLayout, Unaligned)]
#[repr(C)]
pub struct DcsLinkPacket {
    /// The unlink packet fields this extends
    pub unlink: DcsUnlinkPacket,
    /// NUL-padded HTML shown on the reflector's dashboard
    pub html: [u8; 500],
}

impl DcsLinkPacket {
    /// Build a link request with the station's dashboard HTML
    pub fn new(unlink: DcsUnlinkPacket) -> Self {
        let mut html = [0; 500];
        html[..DCS_CONNECT_HTML.len()].copy_from_slice(DCS_CONNECT_HTML.as_bytes());
        DcsLinkPacket { unlink, html }
    }
}

/// DExtra keepalive
///
/// Keepalives: DCS says who it's from and who it's for, DExtra only who it's from
#[derive(Debug, Clone, Copy, PartialEq, FromBytes, IntoBytes, Immutable, KnownLayout, Unaligned)]
#[repr(C)]
pub struct DextraPoll {
    /// Station callsign, space padded
    pub callsign: [u8; 8],
    /// Always zero
    pub terminator: u8,
}

/// DCS keepalive
#[derive(Debug, Clone, Copy, PartialEq, FromBytes, IntoBytes, Immutable, KnownLayout, Unaligned)]
#[repr(C)]
pub struct DcsPoll {
    /// The DExtra keepalive fields this extends
    pub poll: DextraPoll,
    /// Reflector name, space padded
    pub reflector: [u8; 8],
}

/// DExtra streams are DSVT packets: this prefix, then a header or one frame of voice
#[derive(Debug, Clone, Copy, PartialEq, FromBytes, IntoBytes, Immutable, KnownLayout, Unaligned)]
#[repr(C)]
pub struct DsvtPrefix {
    /// Always `DSVT`
    pub magic: [u8; 4],
    /// Whether a header or voice follows
    pub kind: u8,
    /// Unused
    pub reserved_a: [u8; 3],
    /// Configuration byte, always `0x20` when sent
    pub config: u8,
    /// Unused
    pub reserved_b: [u8; 3],
    /// Stream identifier
    pub stream_id: U16<LittleEndian>,
    /// Frame sequence number, or `HEADER_SEQUENCE` for a header
    pub sequence: u8,
}

impl DsvtPrefix {
    fn new(kind: u8, stream_id: u16, sequence: u8) -> Self {
        DsvtPrefix { magic: DSVT_MAGIC, kind, reserved_a: [0; 3], config: 0x20, reserved_b: [0; 3], stream_id: stream_id.into(), sequence }
    }

    /// Whether the packet carries the DSVT magic
    pub fn is_valid(&self) -> bool {
        self.magic == DSVT_MAGIC
    }
}

/// DSVT packet opening a stream with its header
#[derive(Debug, Clone, Copy, PartialEq, FromBytes, IntoBytes, Immutable, KnownLayout, Unaligned)]
#[repr(C)]
pub struct DsvtHeaderPacket {
    /// DSVT prefix
    pub prefix: DsvtPrefix,
    /// Stream header with its CRC
    pub header: HeaderWithCrc,
}

impl DsvtHeaderPacket {
    /// Build a header packet for stream `stream_id`
    pub fn new(stream_id: u16, header: Header) -> Self {
        DsvtHeaderPacket { prefix: DsvtPrefix::new(DSVT_HEADER_KIND, stream_id, HEADER_SEQUENCE), header: header.with_crc() }
    }
}

/// DSVT packet carrying one frame of voice
#[derive(Debug, Clone, Copy, PartialEq, FromBytes, IntoBytes, Immutable, KnownLayout, Unaligned)]
#[repr(C)]
pub struct DsvtVoicePacket {
    /// DSVT prefix
    pub prefix: DsvtPrefix,
    /// AMBE voice data
    pub ambe: [u8; 9],
    /// Slow data carried alongside the voice
    pub slow_data: [u8; 3],
}

impl DsvtVoicePacket {
    /// Build a voice packet for stream `stream_id`
    pub fn new(stream_id: u16, sequence: u8, ambe: [u8; 9], slow_data: [u8; 3]) -> Self {
        DsvtVoicePacket { prefix: DsvtPrefix::new(DSVT_VOICE_KIND, stream_id, sequence), ambe, slow_data }
    }
}

/// DCS carries the whole header in every frame of voice
#[derive(Debug, Clone, Copy, PartialEq, FromBytes, IntoBytes, Immutable, KnownLayout, Unaligned)]
#[repr(C)]
pub struct DcsVoicePacket {
    /// Always `0001`
    pub magic: [u8; 4],
    /// Stream header, without a CRC
    pub header: Header,
    /// Stream identifier
    pub stream_id: U16<LittleEndian>,
    /// Frame sequence number, with the last-frame flag on the final frame
    pub sequence: u8,
    /// AMBE voice data
    pub ambe: [u8; 9],
    /// Slow data carried alongside the voice
    pub slow_data: [u8; 3],
    /// Little-endian 24-bit count of frames sent in the stream
    pub frame_count: [u8; 3],
    /// Always `0x01` when sent
    pub marker: u8,
    /// Unused
    pub reserved: u8,
    /// Always `0x21` when sent
    pub text_length: u8,
    /// Unused text field, left zeroed
    pub text: [u8; 36],
}

impl DcsVoicePacket {
    /// Build a voice packet with the header repeated and the running frame count
    pub fn new(header: Header, stream_id: u16, sequence: u8, ambe: [u8; 9], slow_data: [u8; 3], frame_count: u32) -> Self {
        let mut packet = Self::new_zeroed();
        packet.magic = DCS_MAGIC;
        packet.header = header;
        packet.stream_id = stream_id.into();
        packet.sequence = sequence;
        packet.ambe = ambe;
        packet.slow_data = slow_data;
        packet.frame_count.copy_from_slice(&frame_count.to_le_bytes()[..3]);
        packet.marker = DCS_MARKER;
        packet.text_length = DCS_TEXT_LENGTH;
        packet
    }

    /// Whether the packet carries the DCS magic
    pub fn is_valid(&self) -> bool {
        self.magic == DCS_MAGIC
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_packets_have_the_sizes_the_reflectors_expect() {
        assert_eq!(size_of::<ConnectPacket>(), 11);
        assert_eq!(size_of::<DcsUnlinkPacket>(), 19);
        assert_eq!(size_of::<DcsLinkPacket>(), 519);
        assert_eq!(size_of::<DcsPoll>(), 17);
        assert_eq!(size_of::<DsvtHeaderPacket>(), 56);
        assert_eq!(size_of::<DsvtVoicePacket>(), 27);
        assert_eq!(size_of::<DcsVoicePacket>(), 100);
    }

    #[test]
    fn test_dsvt_voice_lays_out_the_stream_id_and_sequence() {
        let packet = DsvtVoicePacket::new(0x1234, 0x41, [1; 9], [2; 3]);
        let bytes = packet.as_bytes();
        assert_eq!(&bytes[..12], b"DSVT\x20\x00\x00\x00\x20\x00\x00\x00");
        assert_eq!(&bytes[12..15], [0x34, 0x12, 0x41]);
    }

    #[test]
    fn test_dcs_voice_round_trips() {
        let header = Header { flags: [0; 3], repeater_2: pad("DCS405 A"), repeater_1: pad("VA3UJF B"), your_call: pad("CQCQCQ"), my_call: pad("VA3UJF"), my_suffix: pad("") };
        let packet = DcsVoicePacket::new(header, 7, 3, [9; 9], [8; 3], 0x010203);
        let bytes = packet.as_bytes();
        assert_eq!((bytes[58..61].to_vec(), bytes[61], bytes[63]), (vec![3, 2, 1], 0x01, 0x21));
        assert_eq!(DcsVoicePacket::read_from_bytes(bytes).unwrap(), packet);
    }
}
