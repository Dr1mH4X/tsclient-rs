//! Outbound packet construction, fragmentation, voice/whisper framing, and traffic recording.

use std::sync::{Arc, Mutex};
use std::time::Instant;

use tokio::sync::mpsc;

use crate::Error;

use super::super::packet::{Packet, PacketFlags, PacketType, build_c2s_header};
use super::super::traffic::{PacketLoss, RoundTrip, TrafficSnapshot};
use super::{
    GROUP_WHISPER_HEADER_SIZE, HEADER_SIZE, HandlerCore, MAX_DATAGRAM_SIZE, MAX_OUT_PACKET_SIZE,
    MAX_VOICE_FRAME_SIZE, MAX_WHISPER_CHANNELS, MAX_WHISPER_CLIENTS, RESEND_BASE_INTERVAL_MS,
    ResendPacket, TAG_SIZE, VOICE_HEADER_SIZE, WHISPER_HEADER_SIZE,
};

impl HandlerCore {
    pub(super) fn build_and_track_packet(
        &mut self,
        p_type: PacketType,
        data: Vec<u8>,
        flags: u8,
        dummy: bool,
    ) -> Result<Vec<u8>, Error> {
        let flags = apply_protocol_flags(p_type, flags);

        let p_id = self.packet_counter[p_type as usize];
        let p_gen = self.generation_counter[p_type as usize];

        if p_type != PacketType::Init1 {
            self.packet_counter[p_type as usize] = p_id.wrapping_add(1);
            if self.packet_counter[p_type as usize] == 0 {
                self.generation_counter[p_type as usize] =
                    self.generation_counter[p_type as usize].wrapping_add(1);
            }
        }

        let p = Packet {
            type_flagged: (p_type as u8) | flags,
            id: p_id,
            client_id: self.client_id,
            generation_id: p_gen,
            data,
            received_at: Instant::now(),
        };

        if p_type == PacketType::Command {
            self.send_window_command.advance_to_excluded(p.id as u32);
        } else if p_type == PacketType::CommandLow {
            self.send_window_command_low
                .advance_to_excluded(p.id as u32);
        }

        let unencrypted = (flags & PacketFlags::Unencrypted) != 0;
        let header = build_c2s_header(&p);
        let (ciphertext, tag) = self.crypt.encrypt(
            p_type as u8,
            p.id,
            p.generation_id,
            &header,
            &p.data,
            dummy,
            unencrypted,
        )?;

        let mut final_bytes = Vec::with_capacity(TAG_SIZE + HEADER_SIZE + ciphertext.len());
        final_bytes.extend_from_slice(&tag[..TAG_SIZE.min(tag.len())]);
        final_bytes.extend_from_slice(&header);
        final_bytes.extend_from_slice(&ciphertext);

        if dummy && p_type == PacketType::Command {
            self.dummy_command_ids.insert(p_id);
        }

        let rp = ResendPacket {
            packet: p,
            first_send: Instant::now(),
            last_send: Instant::now(),
            retry_count: 0,
            next_interval: RESEND_BASE_INTERVAL_MS,
            dummy,
        };

        if p_type == PacketType::Init1 {
            self.init_packet_check = Some(rp);
        } else if p_type == PacketType::Command || p_type == PacketType::CommandLow {
            let key = ((p_type as i64) << 16) | rp.packet.id as i64;
            if self.ack_manager.insert(key, rp).is_none() {
                self.ack_order.push_back(key);
            }
        }

        Ok(final_bytes)
    }

    pub(super) fn queue_send(&mut self, bytes: Vec<u8>) {
        self.pending_sends.push(bytes);
    }

    pub(super) fn elapsed_ms(&self, at: Instant) -> u64 {
        at.saturating_duration_since(self.started_at).as_millis() as u64
    }

    pub(super) fn record_sent_datagram(&mut self, data: &[u8]) {
        if data.len() > TAG_SIZE + HEADER_SIZE - 1 {
            if let Some(p_type) = PacketType::from_u8(data[TAG_SIZE + HEADER_SIZE - 1] & 0x0f) {
                let now_ms = self.elapsed_ms(Instant::now());
                self.traffic.record_sent(p_type, data.len(), now_ms);
            }
        }
    }

    pub(super) fn traffic_snapshot(&mut self) -> TrafficSnapshot {
        let now_ms = self.elapsed_ms(Instant::now());
        self.traffic.snapshot(now_ms)
    }

    pub(super) fn round_trip(&self) -> Option<RoundTrip> {
        self.round_trip.get()
    }

    pub(super) fn packet_loss(&mut self) -> Option<PacketLoss> {
        let now_ms = self.elapsed_ms(Instant::now());
        self.packet_loss.snapshot(now_ms)
    }

    pub(super) fn hold_packet(&mut self, is_command: bool, p: Packet) {
        self.release_packet(is_command, p.id);
        self.queued_bytes += p.data.len();
        let queue = if is_command {
            &mut self.command_queue
        } else {
            &mut self.command_low_queue
        };
        queue.insert(p.id, p);
    }

    pub(super) fn release_packet(&mut self, is_command: bool, id: u16) -> Option<Packet> {
        let queue = if is_command {
            &mut self.command_queue
        } else {
            &mut self.command_low_queue
        };
        let held = queue.remove(&id)?;
        self.queued_bytes = self.queued_bytes.saturating_sub(held.data.len());
        Some(held)
    }
}

/// Outbound fragmentation plan: `(offset, len, carries the Fragmented flag)`.
///
/// Voice is never fragmented (real-time media; one frame always fits). Every other type is split to
/// `MAX_OUT_PACKET_SIZE`: the server drops oversized datagrams, and a dropped command packet
/// never gets its ack, so the whole connection times out after 60 seconds.
pub(super) fn plan_fragments(
    p_type: PacketType,
    data_len: usize,
    max_chunk: usize,
) -> Vec<(usize, usize, bool)> {
    let fragmentable = p_type != PacketType::Voice && p_type != PacketType::VoiceWhisper;
    if !fragmentable || data_len <= max_chunk {
        return vec![(0, data_len, false)];
    }

    let mut plan = Vec::with_capacity(data_len / max_chunk + 1);
    let mut pos = 0;
    let mut first = true;
    while pos < data_len {
        let end = (pos + max_chunk).min(data_len);
        let last = end == data_len;
        plan.push((pos, end - pos, first != last));
        pos = end;
        first = false;
    }
    plan
}

pub(super) fn send_fragmented(
    core: &Arc<Mutex<HandlerCore>>,
    send_tx: &Arc<Mutex<Option<mpsc::UnboundedSender<Vec<u8>>>>>,
    p_type: PacketType,
    data: Vec<u8>,
    flags: u8,
) {
    let max_chunk = MAX_OUT_PACKET_SIZE - HEADER_SIZE - TAG_SIZE;
    let plan = plan_fragments(p_type, data.len(), max_chunk);

    let packets = {
        let mut core = core.lock().unwrap();
        let dummy = !core.crypt.crypto_init_complete;
        plan.into_iter()
            .filter_map(|(offset, len, fragmented)| {
                let mut p_flags = flags;
                if fragmented {
                    p_flags |= PacketFlags::Fragmented;
                }
                let chunk = data[offset..offset + len].to_vec();
                match core.build_and_track_packet(p_type, chunk, p_flags, dummy) {
                    Ok(bytes) => Some(bytes),
                    Err(err) => {
                        core.logger
                            .warn(&format!("failed to encrypt outbound packet: {err}"), &[]);
                        None
                    }
                }
            })
            .collect::<Vec<Vec<u8>>>()
    };

    if let Some(tx) = send_tx.lock().unwrap().as_ref() {
        for bytes in packets {
            let _ = tx.send(bytes);
        }
    }
}

pub(super) fn send_voice(
    core: &Arc<Mutex<HandlerCore>>,
    send_tx: &Arc<Mutex<Option<mpsc::UnboundedSender<Vec<u8>>>>>,
    data: Vec<u8>,
    codec: i32,
) -> Result<(), Error> {
    if data.len() > MAX_VOICE_FRAME_SIZE {
        return Err(Error::VoiceFrameTooLarge {
            size: data.len(),
            max_size: MAX_VOICE_FRAME_SIZE,
        });
    }
    if !(0..=u8::MAX as i32).contains(&codec) {
        return Err(Error::Teamspeak(format!("invalid voice codec: {codec}")));
    }
    let Some(tx) = send_tx.lock().unwrap().clone() else {
        return Err(Error::NotConnected);
    };

    let final_bytes = {
        let mut core = core.lock().unwrap();
        if core.closed {
            return Err(Error::NotConnected);
        }

        let p_id = core.packet_counter[PacketType::Voice as usize];
        core.packet_counter[PacketType::Voice as usize] = p_id.wrapping_add(1);
        if core.packet_counter[PacketType::Voice as usize] == 0 {
            core.generation_counter[PacketType::Voice as usize] =
                core.generation_counter[PacketType::Voice as usize].wrapping_add(1);
        }

        let payload_len = VOICE_HEADER_SIZE + data.len();
        let mut voice_payload = vec![0u8; payload_len];
        voice_payload[..2].copy_from_slice(&p_id.to_be_bytes());
        voice_payload[2] = codec as u8;
        voice_payload[VOICE_HEADER_SIZE..].copy_from_slice(&data);

        let type_flagged = (PacketType::Voice as u8) | PacketFlags::Unencrypted;
        let header = build_c2s_header_raw(p_id, core.client_id, type_flagged);

        let mut final_bytes = Vec::with_capacity(TAG_SIZE + HEADER_SIZE + payload_len);
        final_bytes.extend_from_slice(&core.crypt.fake_signature);
        final_bytes.extend_from_slice(&header);
        final_bytes.extend_from_slice(&voice_payload);
        final_bytes
    };

    tx.send(final_bytes).map_err(|_| Error::NotConnected)?;
    Ok(())
}

pub(super) fn send_whisper_payload(
    core: &Arc<Mutex<HandlerCore>>,
    send_tx: &Arc<Mutex<Option<mpsc::UnboundedSender<Vec<u8>>>>>,
    mut payload: Vec<u8>,
    extra_flags: u8,
) -> Result<(), Error> {
    let Some(tx) = send_tx.lock().unwrap().clone() else {
        return Err(Error::NotConnected);
    };

    let final_bytes = {
        let mut core = core.lock().unwrap();
        if core.closed {
            return Err(Error::NotConnected);
        }

        let p_id = core.packet_counter[PacketType::VoiceWhisper as usize];
        core.packet_counter[PacketType::VoiceWhisper as usize] = p_id.wrapping_add(1);
        if core.packet_counter[PacketType::VoiceWhisper as usize] == 0 {
            core.generation_counter[PacketType::VoiceWhisper as usize] =
                core.generation_counter[PacketType::VoiceWhisper as usize].wrapping_add(1);
        }
        payload[..2].copy_from_slice(&p_id.to_be_bytes());

        let type_flagged =
            (PacketType::VoiceWhisper as u8) | PacketFlags::Unencrypted | extra_flags;
        let header = build_c2s_header_raw(p_id, core.client_id, type_flagged);

        let mut final_bytes = Vec::with_capacity(TAG_SIZE + HEADER_SIZE + payload.len());
        final_bytes.extend_from_slice(&core.crypt.fake_signature);
        final_bytes.extend_from_slice(&header);
        final_bytes.extend_from_slice(&payload);
        final_bytes
    };

    tx.send(final_bytes).map_err(|_| Error::NotConnected)?;
    Ok(())
}

pub(super) fn send_whisper(
    core: &Arc<Mutex<HandlerCore>>,
    send_tx: &Arc<Mutex<Option<mpsc::UnboundedSender<Vec<u8>>>>>,
    data: &[u8],
    target_client_ids: &[i32],
    codec: i32,
    target_channel_ids: &[u64],
) -> Result<(), Error> {
    if target_client_ids.is_empty() && target_channel_ids.is_empty() {
        return Err(Error::Teamspeak(
            "a whisper needs at least one target".to_string(),
        ));
    }
    if target_client_ids.len() > MAX_WHISPER_CLIENTS {
        return Err(Error::Teamspeak(format!(
            "a whisper has at most {MAX_WHISPER_CLIENTS} client targets"
        )));
    }
    if target_channel_ids.len() > MAX_WHISPER_CHANNELS {
        return Err(Error::Teamspeak(format!(
            "a whisper has at most {MAX_WHISPER_CHANNELS} channel targets"
        )));
    }
    if target_client_ids
        .iter()
        .any(|&id| !(0..=u16::MAX as i32).contains(&id))
    {
        return Err(Error::Teamspeak("invalid whisper target".to_string()));
    }
    if !(0..=u8::MAX as i32).contains(&codec) {
        return Err(Error::Teamspeak(format!("invalid voice codec: {codec}")));
    }

    let ids_len = target_channel_ids.len() * 8 + target_client_ids.len() * 2;
    let overhead = TAG_SIZE + HEADER_SIZE + WHISPER_HEADER_SIZE + ids_len;
    let max_frame = MAX_DATAGRAM_SIZE.saturating_sub(overhead);
    if data.len() > max_frame {
        return Err(Error::VoiceFrameTooLarge {
            size: data.len(),
            max_size: max_frame,
        });
    }

    let mut payload = Vec::with_capacity(WHISPER_HEADER_SIZE + ids_len + data.len());
    payload.extend_from_slice(&[
        0,
        0,
        codec as u8,
        target_channel_ids.len() as u8,
        target_client_ids.len() as u8,
    ]);
    for &cid in target_channel_ids {
        payload.extend_from_slice(&cid.to_be_bytes());
    }
    for &clid in target_client_ids {
        payload.extend_from_slice(&(clid as u16).to_be_bytes());
    }
    payload.extend_from_slice(data);

    send_whisper_payload(core, send_tx, payload, 0)
}

pub(super) fn send_group_whisper(
    core: &Arc<Mutex<HandlerCore>>,
    send_tx: &Arc<Mutex<Option<mpsc::UnboundedSender<Vec<u8>>>>>,
    data: &[u8],
    group_type: u8,
    scope: u8,
    target_id: u64,
    codec: i32,
) -> Result<(), Error> {
    if !(0..=u8::MAX as i32).contains(&codec) {
        return Err(Error::Teamspeak(format!("invalid voice codec: {codec}")));
    }
    let max_frame =
        MAX_DATAGRAM_SIZE.saturating_sub(TAG_SIZE + HEADER_SIZE + GROUP_WHISPER_HEADER_SIZE);
    if data.len() > max_frame {
        return Err(Error::VoiceFrameTooLarge {
            size: data.len(),
            max_size: max_frame,
        });
    }

    let mut payload = Vec::with_capacity(GROUP_WHISPER_HEADER_SIZE + data.len());
    payload.extend_from_slice(&[0, 0, codec as u8, group_type, scope]);
    payload.extend_from_slice(&target_id.to_be_bytes());
    payload.extend_from_slice(data);

    send_whisper_payload(core, send_tx, payload, PacketFlags::NewProtocol)
}

pub(super) fn apply_protocol_flags(p_type: PacketType, flags: u8) -> u8 {
    if p_type == PacketType::Command || p_type == PacketType::CommandLow {
        flags | PacketFlags::NewProtocol
    } else {
        flags
    }
}

pub(super) fn build_c2s_header_raw(id: u16, client_id: u16, type_flagged: u8) -> Vec<u8> {
    let mut header = vec![0u8; 5];
    header[..2].copy_from_slice(&id.to_be_bytes());
    header[2..4].copy_from_slice(&client_id.to_be_bytes());
    header[4] = type_flagged;
    header
}
