// D-STAR header and voice frame types, shared by the modem driver, the reflector links and the bridges

use crc::{Crc, CRC_16_IBM_SDLC};
use zerocopy::byteorder::{LittleEndian, U16};
use zerocopy::{FromBytes, Immutable, IntoBytes, KnownLayout, Unaligned};

const CRC_X25: Crc<u16> = Crc::<u16>::new(&CRC_16_IBM_SDLC);
/// Slow data that marks the end of a transmission
pub const END_SLOW_DATA: [u8; 3] = [0x55, 0x55, 0x55];
/// Voice frames in one superframe, the first of which carries the sync pattern
pub const FRAMES_PER_SUPERFRAME: u8 = 21;

/// A frame of voice that's silence, as a radio would be sent it
pub const SILENT_AMBE: [u8; 9] = [0x9E, 0x8D, 0x32, 0x88, 0x26, 0x1A, 0x3F, 0x61, 0xE8];

/// The 39 bytes the CRC covers, which is also the layout DCS and DExtra carry
#[derive(Debug, Clone, Copy, PartialEq, FromBytes, IntoBytes, Immutable, KnownLayout, Unaligned)]
#[repr(C)]
pub struct Header {
    /// Control flags
    pub flags: [u8; 3],
    /// Destination repeater, usually the gateway
    pub repeater_2: [u8; 8],
    /// Departure repeater
    pub repeater_1: [u8; 8],
    /// Callsign being called, such as `CQCQCQ`
    pub your_call: [u8; 8],
    /// Callsign of the station transmitting
    pub my_call: [u8; 8],
    /// Four-character suffix after the caller's callsign
    pub my_suffix: [u8; 4],
}

/// A header followed by its CRC, as the modem and DExtra carry it
#[derive(Debug, Clone, Copy, PartialEq, FromBytes, IntoBytes, Immutable, KnownLayout, Unaligned)]
#[repr(C)]
pub struct HeaderWithCrc {
    /// The header the CRC covers
    pub header: Header,
    /// CRC-16/X-25 of the header
    pub crc: U16<LittleEndian>,
}

/// One piece of a D-STAR transmission
#[derive(Debug, Clone, PartialEq)]
pub enum Frame {
    Header(Header),
    Voice { sequence: u8, ambe: [u8; 9], slow_data: [u8; 3] },
    End,
}

/// Slow data sent in the first frame of each superframe
pub const SYNC_SLOW_DATA: [u8; 3] = [0x55, 0x2D, 0x16];
/// Slow data sent when there's nothing to say
pub const NULL_SLOW_DATA: [u8; 3] = [0x16, 0x29, 0xF5];
const SLOW_DATA_SCRAMBLER: [u8; 3] = [0x70, 0x4F, 0x93];

/// Lay the text message out over the first 8 frames of each superframe, then idle
pub fn build_slow_data_blocks(message: &str) -> Vec<[u8; 3]> {
    let mut text = [b' '; 20];
    for (slot, byte) in text.iter_mut().zip(message.bytes()) {
        *slot = byte;
    }
    let mut blocks = vec![SYNC_SLOW_DATA];
    for (index, chunk) in text.chunks(5).enumerate() {
        for block in [[0x40 + index as u8, chunk[0], chunk[1]], [chunk[2], chunk[3], chunk[4]]] {
            blocks.push([block[0] ^ SLOW_DATA_SCRAMBLER[0], block[1] ^ SLOW_DATA_SCRAMBLER[1], block[2] ^ SLOW_DATA_SCRAMBLER[2]]);
        }
    }
    blocks.resize(FRAMES_PER_SUPERFRAME as usize, NULL_SLOW_DATA);
    blocks
}

/// Space-pad a callsign out to a fixed field width
pub fn pad<const N: usize>(text: &str) -> [u8; N] {
    let mut field = [b' '; N];
    for (slot, byte) in field.iter_mut().zip(text.bytes()) {
        *slot = byte.to_ascii_uppercase();
    }
    field
}

/// Field text with its trailing padding removed
pub fn field_text(field: &[u8]) -> String {
    String::from_utf8_lossy(field).trim_end().to_string()
}

/// CRC-16/X-25 of `data`, as D-STAR headers use
pub fn crc_ccitt(data: &[u8]) -> u16 {
    CRC_X25.checksum(data)
}

impl Header {
    /// Append this header's CRC
    pub fn with_crc(self) -> HeaderWithCrc {
        HeaderWithCrc { header: self, crc: crc_ccitt(self.as_bytes()).into() }
    }

    /// The caller's callsign, with the suffix after a slash if there is one
    pub fn my_call_text(&self) -> String {
        let suffix = field_text(&self.my_suffix);
        let call = field_text(&self.my_call);
        if suffix.is_empty() { call } else { format!("{call}/{suffix}") }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn test_header() -> Header {
        Header { flags: [0; 3], repeater_2: pad("DCS405 A"), repeater_1: pad("VA3UJF B"), your_call: pad("CQCQCQ"), my_call: pad("VA3UJF"), my_suffix: pad("TEST") }
    }

    #[test]
    fn header_round_trips_through_its_wire_form() {
        let header = test_header();
        let framed = header.with_crc();
        assert_eq!(framed.as_bytes().len(), 41);
        assert_eq!(HeaderWithCrc::read_from_prefix(framed.as_bytes()).unwrap().0, framed);
        assert_eq!(framed.crc.get(), crc_ccitt(header.as_bytes()));
    }

    #[test]
    fn crc_matches_the_ccitt_check_value() {
        // CRC-16/X-25 of "123456789" is 0x906E
        assert_eq!(crc_ccitt(b"123456789"), 0x906E);
    }

    #[test]
    fn slow_data_matches_the_layout_of_the_python_bridge() {
        let blocks = build_slow_data_blocks("AllStar 54207");
        assert_eq!(blocks.len(), 21);
        assert_eq!(blocks[..9], [[0x55, 0x2D, 0x16], [0x30, 0x0E, 0xFF], [0x1C, 0x1C, 0xE7], [0x31, 0x2E, 0xE1], [0x50, 0x7A, 0xA7], [0x32, 0x7D, 0xA3], [0x47, 0x6F, 0xB3], [0x33, 0x6F, 0xB3], [0x50, 0x6F, 0xB3]]);
        assert!(blocks[9..].iter().all(|block| *block == NULL_SLOW_DATA));
    }
}
