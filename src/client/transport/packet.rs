//! Packet types and framing — mirrors `teamspeak-js/src/transport/packet.ts`

#![allow(non_upper_case_globals)]

#[repr(u8)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PacketType {
    Voice = 0,
    VoiceWhisper = 1,
    Command = 2,
    CommandLow = 3,
    Ping = 4,
    Pong = 5,
    Ack = 6,
    AckLow = 7,
    Init1 = 8,
}

impl PacketType {
    pub const fn from_u8(v: u8) -> Option<Self> {
        match v {
            0 => Some(Self::Voice),
            1 => Some(Self::VoiceWhisper),
            2 => Some(Self::Command),
            3 => Some(Self::CommandLow),
            4 => Some(Self::Ping),
            5 => Some(Self::Pong),
            6 => Some(Self::Ack),
            7 => Some(Self::AckLow),
            8 => Some(Self::Init1),
            _ => None,
        }
    }
}

pub struct PacketFlags;

impl PacketFlags {
    pub const Fragmented: u8 = 0x10;
    pub const NewProtocol: u8 = 0x20;
    pub const Compressed: u8 = 0x40;
    pub const Unencrypted: u8 = 0x80;
}

#[derive(Debug, Clone)]
pub struct Packet {
    pub type_flagged: u8,
    pub id: u16,
    pub client_id: u16,
    pub generation_id: u32,
    pub data: Vec<u8>,
    pub received_at: std::time::Instant,
}

/// Extract the raw 4-bit wire packet type nibble (`0..=15`), including undefined
/// values `9..=15` read off the wire (mirrors JS `packetTypeOfByte`).
pub const fn packet_type_raw_of_byte(type_byte: u8) -> u8 {
    type_byte & 0x0f
}

/// Extract the raw 4-bit wire packet type nibble from a packet's `type_flagged` byte.
pub const fn packet_type_raw(p: &Packet) -> u8 {
    packet_type_raw_of_byte(p.type_flagged)
}

/// Extract the [`PacketType`] from the low nibble of a wire type byte.
/// Returns `None` for undefined nibble values `9..=15`.
pub const fn packet_type_of_byte(type_byte: u8) -> Option<PacketType> {
    PacketType::from_u8(packet_type_raw_of_byte(type_byte))
}

/// Extract the [`PacketType`] from a packet's `type_flagged` byte.
pub const fn packet_type(p: &Packet) -> Option<PacketType> {
    packet_type_of_byte(p.type_flagged)
}

pub fn packet_flags(p: &Packet) -> u8 {
    p.type_flagged & 0xf0
}

pub fn is_unencrypted(p: &Packet) -> bool {
    packet_flags(p) & PacketFlags::Unencrypted != 0
}

pub fn build_c2s_header(p: &Packet) -> Vec<u8> {
    let mut header = vec![0u8; 5];
    header[..2].copy_from_slice(&p.id.to_be_bytes());
    header[2..4].copy_from_slice(&p.client_id.to_be_bytes());
    header[4] = p.type_flagged;
    header
}

pub fn parse_s2c_header(raw: &[u8]) -> (u16, u8) {
    let id = u16::from_be_bytes([raw[0], raw[1]]);
    let type_flagged = raw[2];
    (id, type_flagged)
}

#[allow(dead_code, reason = "never called; kept to mirror JS parseC2SHeader")]
pub fn parse_c2s_header(raw: &[u8]) -> (u16, u16, u8) {
    let id = u16::from_be_bytes([raw[0], raw[1]]);
    let client_id = u16::from_be_bytes([raw[2], raw[3]]);
    let type_flagged = raw[4];
    (id, client_id, type_flagged)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn make_packet(type_flagged: u8) -> Packet {
        Packet {
            type_flagged,
            id: 1,
            client_id: 0,
            generation_id: 0,
            data: Vec::new(),
            received_at: std::time::Instant::now(),
        }
    }

    #[test]
    fn packet_type_safely_maps_valid_nibbles_and_rejects_9_to_15() {
        let valid = [
            (0u8, PacketType::Voice),
            (1, PacketType::VoiceWhisper),
            (2, PacketType::Command),
            (3, PacketType::CommandLow),
            (4, PacketType::Ping),
            (5, PacketType::Pong),
            (6, PacketType::Ack),
            (7, PacketType::AckLow),
            (8, PacketType::Init1),
        ];
        for (nibble, expected) in valid {
            for flags in [0x00u8, 0x10, 0x20, 0x40, 0x80, 0xf0] {
                let b = flags | nibble;
                assert_eq!(packet_type_raw_of_byte(b), nibble);
                assert_eq!(packet_type_raw(&make_packet(b)), nibble);
                assert_eq!(packet_type_of_byte(b), Some(expected));
                assert_eq!(packet_type(&make_packet(b)), Some(expected));
            }
        }
        for invalid_nibble in 9u8..=15 {
            for flags in [0x00u8, 0x20, 0x80, 0xf0] {
                let b = flags | invalid_nibble;
                assert_eq!(packet_type_raw_of_byte(b), invalid_nibble);
                assert_eq!(packet_type_raw(&make_packet(b)), invalid_nibble);
                assert_eq!(packet_type_of_byte(b), None);
                assert_eq!(packet_type(&make_packet(b)), None);
            }
        }
    }
}
