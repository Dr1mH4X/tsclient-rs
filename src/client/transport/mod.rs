//! UDP transport — packet framing, ACK, QuickLZ

mod generation_window;
mod handler;
mod packet;
mod quicklz;
mod traffic;

#[allow(
    unused_imports,
    reason = "kept for JS parity; mod transport is crate-private"
)]
pub use generation_window::GenerationWindow;
#[allow(
    unused_imports,
    reason = "kept for JS parity; mod transport is crate-private"
)]
pub use handler::{
    DatagramSocket, MAX_DATAGRAM_SIZE, MAX_QUEUED_BYTES, MAX_REASSEMBLED_SIZE,
    MAX_VOICE_FRAME_SIZE, MAX_WHISPER_CHANNELS, MAX_WHISPER_CLIENTS, OnClose, OnOpen, OnPacket,
    OnReceiveError, PacketHandler, PacketSender, SocketFactory,
};
#[allow(
    unused_imports,
    reason = "kept for JS parity; mod transport is crate-private"
)]
pub use packet::{
    Packet, PacketFlags, PacketType, build_c2s_header as buildC2SHeader,
    is_unencrypted as isUnencrypted, packet_flags as packetFlags, packet_type,
    packet_type as packetType, packet_type_of_byte, packet_type_raw, packet_type_raw_of_byte,
    parse_c2s_header as parseC2SHeader, parse_s2c_header as parseS2CHeader,
};
#[allow(
    unused_imports,
    reason = "kept for JS parity; mod transport is crate-private"
)]
pub use quicklz::{MAX_DECOMPRESSED_SIZE, Qlz};
#[cfg(test)]
pub(crate) use traffic::TrafficMeter;
pub use traffic::{
    PacketLoss, RoundTrip, TrafficClass, TrafficCounters, TrafficFigures, TrafficSnapshot,
};
