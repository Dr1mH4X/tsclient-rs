//! Inbound UDP datagram decryption, replay/generation windows, fragmentation reassembly, and ACK/Ping handling.

use std::any::Any;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::Arc;
use std::time::Instant;

use parking_lot::Mutex;

use crate::Error;
use crate::core::types::Logger;

use super::super::packet::{
    Packet, PacketFlags, PacketType, is_unencrypted, packet_flags, packet_type_raw_of_byte,
    parse_s2c_header,
};
use super::super::quicklz::Qlz;
use super::{
    HandlerCore, MAX_DATAGRAM_SIZE, MAX_QUEUED_BYTES, MAX_REASSEMBLED_SIZE, OnPacket,
    OnReceiveError, TAG_SIZE,
};

/// Packet types the server may legitimately send with `PacketFlags::Unencrypted`.
/// `Command`, `CommandLow`, and unknown nibbles `9..=15` must never be accepted unencrypted.
const fn is_unencrypted_allowed(p_type_raw: u8) -> bool {
    matches!(
        PacketType::from_u8(p_type_raw),
        Some(
            PacketType::Voice
                | PacketType::VoiceWhisper
                | PacketType::Ping
                | PacketType::Pong
                | PacketType::Ack
                | PacketType::AckLow
                | PacketType::Init1
        )
    )
}

pub(super) struct PostReceiveAck {
    target_type: PacketType,
    ack_id: u16,
}

pub(super) struct CollectedReceive {
    pub(super) packets: Vec<Packet>,
    pub(super) post_receive: Option<PostReceiveAck>,
}

impl CollectedReceive {
    const fn empty() -> Self {
        Self {
            packets: Vec::new(),
            post_receive: None,
        }
    }
}

#[cfg(test)]
pub(super) fn handle_raw_packet(
    c: &mut HandlerCore,
    raw: &[u8],
    received_at: Instant,
    on_packet: &Arc<Mutex<Option<OnPacket>>>,
) {
    if let Ok(outcome) = handle_raw_packet_collect(c, raw, received_at)
        && deliver_packets(on_packet, outcome.packets).is_ok()
        && let Some(post) = outcome.post_receive
    {
        update_post_receive_state(c, post);
    }
}

fn panic_payload_to_error(payload: Box<dyn Any + Send>) -> Error {
    if let Some(msg) = payload.downcast_ref::<&str>() {
        Error::Teamspeak((*msg).to_string())
    } else if let Some(msg) = payload.downcast_ref::<String>() {
        Error::Teamspeak(msg.clone())
    } else {
        Error::Teamspeak("receive callback panicked".to_string())
    }
}

pub(super) fn deliver_packets(
    on_packet: &Arc<Mutex<Option<OnPacket>>>,
    packets: Vec<Packet>,
) -> Result<(), Error> {
    if packets.is_empty() {
        return Ok(());
    }
    let mut cb_opt = on_packet.lock().take();
    let res = if let Some(ref mut f) = cb_opt {
        catch_unwind(AssertUnwindSafe(|| {
            for pkt in packets {
                f(pkt);
            }
        }))
        .map_err(panic_payload_to_error)
    } else {
        Ok(())
    };
    if let Some(cb) = cb_opt {
        let mut slot = on_packet.lock();
        if slot.is_none() {
            *slot = Some(cb);
        }
    }
    res
}

pub(super) fn deliver_receive_error(
    core: &Arc<Mutex<HandlerCore>>,
    on_receive_error: &Arc<Mutex<Option<OnReceiveError>>>,
    err: Error,
) {
    let mut cb_opt = on_receive_error.lock().take();
    if let Some(ref mut f) = cb_opt {
        f(err);
        let mut slot = on_receive_error.lock();
        if slot.is_none() {
            *slot = cb_opt;
        }
    } else {
        let msg = err.to_string();
        core.lock()
            .logger
            .debug("dropped a malformed packet", &[&msg]);
    }
}

pub(super) fn handle_raw_packet_collect(
    c: &mut HandlerCore,
    raw: &[u8],
    received_at: Instant,
) -> Result<CollectedReceive, Error> {
    if raw.len() < 11 {
        return Ok(CollectedReceive::empty());
    }
    if raw.len() > MAX_DATAGRAM_SIZE {
        c.logger
            .debug("dropped an oversized datagram", &[&raw.len()]);
        return Ok(CollectedReceive::empty());
    }

    let tag = &raw[..TAG_SIZE];
    let header = &raw[TAG_SIZE..TAG_SIZE + 3];
    let ciphertext = &raw[TAG_SIZE + 3..];

    let (parsed_id, parsed_type_flagged) = parse_s2c_header(header);
    let p_type_raw = packet_type_raw_of_byte(parsed_type_flagged);
    if p_type_raw == PacketType::Init1 as u8 && c.crypt.crypto_init_complete() {
        return Ok(CollectedReceive::empty());
    }

    let generation_id = resolve_generation(c, parsed_id, p_type_raw);

    let mut p = Packet {
        type_flagged: parsed_type_flagged,
        id: parsed_id,
        client_id: 0,
        generation_id,
        data: Vec::new(),
        received_at,
    };

    let decrypted = decrypt_packet_data(c, &p, p_type_raw, header, ciphertext, tag);
    let (plaintext, dummy_used) = match decrypted {
        Some(v) => v,
        None => return Ok(CollectedReceive::empty()),
    };
    p.data = plaintext;

    // Only authenticated packets prove the server is still alive.
    c.last_message_received = received_at;
    advance_receive_generation(c, p_type_raw, p.id);
    let now_ms = c.elapsed_ms(p.received_at);
    c.traffic.record_received_raw(p_type_raw, raw.len(), now_ms);
    if let Some(p_type) = PacketType::from_u8(p_type_raw) {
        c.packet_loss.record_received(p_type, p.id, now_ms);
    }

    if p_type_raw == PacketType::Pong as u8 && p.data.len() >= 2 {
        let acked = u16::from_be_bytes([p.data[0], p.data[1]]);
        let matched = if let Some(pos) = c.pings_sent.iter().position(|&(id, _)| id == acked) {
            if let Some((_, sent_at)) = c.pings_sent.remove(pos) {
                let rtt_ms = p
                    .received_at
                    .saturating_duration_since(sent_at)
                    .as_secs_f64()
                    * 1000.0;
                c.round_trip.add(rtt_ms);
            }
            true
        } else {
            false
        };
        c.packet_loss.record_pong_received(acked, matched, now_ms);
    }

    if p_type_raw == PacketType::Ping as u8 {
        send_pong(c, p.id, dummy_used)?;
        return Ok(CollectedReceive::empty());
    }

    if !handle_command_window_and_ack(c, &p, p_type_raw, dummy_used)? {
        return Ok(CollectedReceive::empty());
    }

    let post_receive = extract_post_receive_ack(&p, p_type_raw);
    let mut packets = Vec::new();
    handle_packet_queue(c, p, p_type_raw, &mut packets);
    Ok(CollectedReceive {
        packets,
        post_receive,
    })
}

fn resolve_generation(c: &HandlerCore, id: u16, p_type_raw: u8) -> u32 {
    match PacketType::from_u8(p_type_raw) {
        Some(PacketType::Voice) => c.recv_window_voice.get_generation(id as u32),
        Some(PacketType::VoiceWhisper) => c.recv_window_voice_whisper.get_generation(id as u32),
        Some(PacketType::Command) => c.recv_window_command.get_generation(id as u32),
        Some(PacketType::CommandLow) => c.recv_window_command_low.get_generation(id as u32),
        Some(PacketType::Ping) => c.recv_window_ping.get_generation(id as u32),
        Some(PacketType::Pong) => c.recv_window_pong.get_generation(id as u32),
        Some(PacketType::Ack) => c.send_window_command.get_generation(id as u32),
        Some(PacketType::AckLow) => c.send_window_command_low.get_generation(id as u32),
        Some(PacketType::Init1) | None => 0,
    }
}

fn advance_receive_generation(c: &mut HandlerCore, p_type_raw: u8, id: u16) {
    match PacketType::from_u8(p_type_raw) {
        Some(PacketType::Voice) => c.recv_window_voice.advance_after(id as u32),
        Some(PacketType::VoiceWhisper) => c.recv_window_voice_whisper.advance_after(id as u32),
        Some(PacketType::Ping) => c.recv_window_ping.advance_after(id as u32),
        Some(PacketType::Pong) => c.recv_window_pong.advance_after(id as u32),
        _ => {}
    }
}

fn decrypt_packet_data(
    c: &mut HandlerCore,
    p: &Packet,
    p_type_raw: u8,
    header: &[u8],
    ciphertext: &[u8],
    tag: &[u8],
) -> Option<(Vec<u8>, bool)> {
    let unencrypted = is_unencrypted(p);
    let dummy = !c.crypt.crypto_init_complete();
    let generation = p.generation_id;

    if unencrypted && !is_unencrypted_allowed(p_type_raw) {
        c.logger.debug(
            "dropped an unencrypted packet of a type that must be encrypted",
            &[&p_type_raw, &p.id],
        );
        return None;
    }

    if let Ok(plaintext) = c.crypt.decrypt(
        p_type_raw,
        p.id,
        generation,
        header,
        ciphertext,
        tag,
        dummy,
        unencrypted,
    ) {
        return Some((plaintext, dummy));
    }

    if dummy {
        return None;
    }

    // Only the acknowledgement of a command sent under the dummy key (clientek)
    // may still arrive encrypted with the dummy key after crypto init completes.
    if p_type_raw == PacketType::Ack as u8 && !unencrypted {
        if let Ok(plaintext) = c.crypt.decrypt(
            p_type_raw, p.id, generation, header, ciphertext, tag, true, false,
        ) {
            if plaintext.len() >= 2 {
                let acked = u16::from_be_bytes([plaintext[0], plaintext[1]]);
                if c.dummy_command_ids.remove(&acked) {
                    return Some((plaintext, true));
                }
            }
        }
    }

    None
}

fn handle_command_window_and_ack(
    c: &mut HandlerCore,
    p: &Packet,
    p_type_raw: u8,
    dummy_used: bool,
) -> Result<bool, Error> {
    let is_command = match PacketType::from_u8(p_type_raw) {
        Some(PacketType::Command) => true,
        Some(PacketType::CommandLow) => false,
        _ => return Ok(true),
    };

    let ack_type = if is_command {
        PacketType::Ack
    } else {
        PacketType::AckLow
    };
    let (in_window, old_packet) = {
        let win = if is_command {
            &c.recv_window_command
        } else {
            &c.recv_window_command_low
        };
        (
            win.is_in_window(p.id as u32),
            win.is_old_packet(p.id as u32),
        )
    };

    if !in_window {
        if old_packet {
            send_ack(c, p.id, ack_type, dummy_used)?;
        }
        return Ok(false);
    }

    let (held, needed) = {
        let queue = if is_command {
            &c.command_queue
        } else {
            &c.command_low_queue
        };
        let held = queue.get(&p.id).map_or(0, |existing| existing.data.len());
        let mut needed = if is_command {
            c.next_command_id
        } else {
            c.next_command_low_id
        };
        for _ in 0..queue.len() {
            if !queue.contains_key(&needed) {
                break;
            }
            needed = needed.wrapping_add(1);
        }
        (held, needed)
    };

    if p.id != needed && c.queued_bytes.saturating_sub(held) + p.data.len() > MAX_QUEUED_BYTES {
        c.logger.debug(
            "dropped a command packet: the receive queues are full",
            &[&p.id],
        );
        return Ok(false);
    }

    send_ack(c, p.id, ack_type, dummy_used)?;
    Ok(true)
}

fn send_ack(
    c: &mut HandlerCore,
    packet_id: u16,
    ack_type: PacketType,
    dummy_used: bool,
) -> Result<(), Error> {
    let mut ack_data = vec![0u8; 2];
    ack_data[..2].copy_from_slice(&packet_id.to_be_bytes());
    let bytes = c.build_and_track_packet(ack_type, ack_data, 0, dummy_used)?;
    c.queue_send(bytes);
    Ok(())
}

fn send_pong(c: &mut HandlerCore, p_id: u16, dummy_used: bool) -> Result<(), Error> {
    let mut pong_data = vec![0u8; 2];
    pong_data[..2].copy_from_slice(&p_id.to_be_bytes());
    let bytes = c.build_and_track_packet(
        PacketType::Pong,
        pong_data,
        PacketFlags::Unencrypted,
        dummy_used,
    )?;
    c.queue_send(bytes);
    Ok(())
}

fn handle_packet_queue(c: &mut HandlerCore, p: Packet, p_type_raw: u8, out: &mut Vec<Packet>) {
    let is_command = match PacketType::from_u8(p_type_raw) {
        Some(PacketType::Command) => true,
        Some(PacketType::CommandLow) => false,
        _ => {
            out.push(p);
            return;
        }
    };
    c.hold_packet(is_command, p);

    loop {
        let current = if is_command {
            c.next_command_id
        } else {
            c.next_command_low_id
        };
        let has_current = if is_command {
            c.command_queue.contains_key(&current)
        } else {
            c.command_low_queue.contains_key(&current)
        };
        if !has_current {
            break;
        }

        let Some((reassembled, new_next)) = try_reassemble(c, is_command, current) else {
            break;
        };

        if is_command {
            c.next_command_id = new_next;
        } else {
            c.next_command_low_id = new_next;
        }

        let Some(mut assembled) = reassembled else {
            c.logger
                .debug("dropped a command over the reassembly limit", &[&current]);
            continue;
        };
        if !try_decompress(&c.logger, &mut assembled) {
            continue;
        }

        out.push(assembled);
    }
}

fn try_reassemble(
    c: &mut HandlerCore,
    is_command: bool,
    next_id: u16,
) -> Option<(Option<Packet>, u16)> {
    let is_standalone = {
        let queue = if is_command {
            &c.command_queue
        } else {
            &c.command_low_queue
        };
        queue
            .get(&next_id)
            .map(|p| packet_flags(p) & PacketFlags::Fragmented == 0)
            .unwrap_or(false)
    };
    if is_standalone {
        let pkt = c.release_packet(is_command, next_id)?;
        let win = if is_command {
            &mut c.recv_window_command
        } else {
            &mut c.recv_window_command_low
        };
        win.advance(1);
        return Some((Some(pkt), next_id.wrapping_add(1)));
    }

    // Fragmented sequence — collect fragment IDs until we find the closing terminator.
    let (fragment_ids, total_size) = {
        let queue = if is_command {
            &c.command_queue
        } else {
            &c.command_low_queue
        };
        let mut fragment_ids: Vec<u16> = Vec::new();
        let mut total_size: usize = 0;
        let mut curr_id = next_id;
        let mut start_seen = false;

        loop {
            let frag = queue.get(&curr_id)?;
            fragment_ids.push(curr_id);
            total_size = total_size.saturating_add(frag.data.len());

            let fragmented = packet_flags(frag) & PacketFlags::Fragmented != 0;
            if !start_seen {
                start_seen = true;
                if !fragmented {
                    break;
                }
            } else if fragmented {
                break;
            }
            curr_id = curr_id.wrapping_add(1);
        }
        (fragment_ids, total_size)
    };

    if total_size > MAX_REASSEMBLED_SIZE {
        let mut new_next = next_id;
        for frag_id in fragment_ids {
            c.release_packet(is_command, frag_id);
            let win = if is_command {
                &mut c.recv_window_command
            } else {
                &mut c.recv_window_command_low
            };
            win.advance(1);
            new_next = frag_id.wrapping_add(1);
        }
        return Some((None, new_next));
    }

    let mut combined = Vec::with_capacity(total_size);
    let first_frag = c.release_packet(is_command, next_id)?;
    combined.extend_from_slice(&first_frag.data);
    {
        let win = if is_command {
            &mut c.recv_window_command
        } else {
            &mut c.recv_window_command_low
        };
        win.advance(1);
    }
    let mut new_next = next_id.wrapping_add(1);

    for &frag_id in &fragment_ids[1..] {
        if let Some(frag) = c.release_packet(is_command, frag_id) {
            combined.extend_from_slice(&frag.data);
            let win = if is_command {
                &mut c.recv_window_command
            } else {
                &mut c.recv_window_command_low
            };
            win.advance(1);
            new_next = frag_id.wrapping_add(1);
        }
    }

    let mut reassembled = first_frag;
    reassembled.data = combined;
    reassembled.type_flagged &= !PacketFlags::Fragmented;

    Some((Some(reassembled), new_next))
}

fn try_decompress(logger: &Arc<dyn Logger>, packet: &mut Packet) -> bool {
    if packet_flags(packet) & PacketFlags::Compressed == 0 {
        return true;
    }
    let mut qlz = Qlz::new();
    match qlz.decompress(&packet.data) {
        Ok(data) => {
            packet.data = data;
            packet.type_flagged &= !PacketFlags::Compressed;
            true
        }
        Err(err) => {
            logger.debug("decompression failed", &[&packet.id, &format!("{err:?}")]);
            false
        }
    }
}

fn extract_post_receive_ack(p: &Packet, p_type_raw: u8) -> Option<PostReceiveAck> {
    let target_type = match PacketType::from_u8(p_type_raw) {
        Some(PacketType::Ack) => PacketType::Command,
        Some(PacketType::AckLow) => PacketType::CommandLow,
        _ => return None,
    };
    if p.data.len() < 2 {
        return None;
    }
    Some(PostReceiveAck {
        target_type,
        ack_id: u16::from_be_bytes([p.data[0], p.data[1]]),
    })
}

pub(super) fn update_post_receive_state(c: &mut HandlerCore, post: PostReceiveAck) {
    let key = ((post.target_type as i64) << 16) | post.ack_id as i64;
    c.ack_manager.remove(&key);
}
