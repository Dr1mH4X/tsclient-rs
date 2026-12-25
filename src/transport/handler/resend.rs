//! Reliable command resend timers, idle/stalled-hole timeout detection, and close dispatch.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::Instant;

use crate::Error;
use crate::crypto::Crypt;
use crate::types::Logger;

use super::super::packet::{Packet, PacketFlags, build_c2s_header, packet_flags, packet_type};
use super::{
    COMMAND_HOLE_TIMEOUT_MS, HEADER_SIZE, HandlerCore, MAX_RETRY_INTERVAL_MS, OnClose,
    PACKET_TIMEOUT_MS, ResendPacket, TAG_SIZE,
};

pub(super) fn check_resends_sync(
    c: &mut HandlerCore,
    now: Instant,
    on_close: &Arc<Mutex<Option<OnClose>>>,
) {
    if now
        .saturating_duration_since(c.last_message_received)
        .as_millis() as u64
        > PACKET_TIMEOUT_MS
    {
        c.logger.warn("idle timeout", &[]);
        trigger_close(c, on_close, Some(Error::ConnectionTimeout));
        return;
    }

    if has_stalled_hole(&c.command_queue, c.next_command_id, now)
        || has_stalled_hole(&c.command_low_queue, c.next_command_low_id, now)
    {
        c.logger
            .warn("a command from the server never arrived", &[]);
        trigger_close(c, on_close, Some(Error::ConnectionStalled));
        return;
    }

    if let Some(ref mut rp) = c.init_packet_check {
        do_resend_sync(&mut c.crypt, rp, now, &mut c.pending_sends, &c.logger);
    }

    // Iterate in insertion order (matching JS Map iteration).
    // Remove each entry, check timeout, do resend, then reinsert.
    let keys: Vec<i64> = c.ack_manager.keys().cloned().collect();
    for key in keys {
        let mut rp = match c.ack_manager.remove(&key) {
            Some(rp) => rp,
            None => continue,
        };

        if now.saturating_duration_since(rp.first_send).as_millis() as u64 > PACKET_TIMEOUT_MS {
            trigger_close(c, on_close, Some(Error::ConnectionTimeout));
            return;
        }

        do_resend_sync(&mut c.crypt, &mut rp, now, &mut c.pending_sends, &c.logger);
        c.ack_manager.insert(key, rp);
    }
}

pub(super) fn do_resend_sync(
    crypt: &mut Crypt,
    rp: &mut ResendPacket,
    now: Instant,
    pending_sends: &mut Vec<Vec<u8>>,
    logger: &Arc<dyn Logger>,
) {
    if (now.saturating_duration_since(rp.last_send).as_millis() as u64) < rp.next_interval {
        return;
    }

    rp.last_send = now;
    rp.retry_count += 1;
    rp.next_interval = (rp.next_interval * 2).min(MAX_RETRY_INTERVAL_MS);

    let dummy = rp.dummy;
    let unencrypted = (packet_flags(&rp.packet) & PacketFlags::Unencrypted) != 0;
    let header = build_c2s_header(&rp.packet);
    let Some(p_type) = packet_type(&rp.packet) else {
        return;
    };

    logger.debug(
        "resending packet",
        &[&(p_type as u8), &rp.packet.id, &rp.retry_count],
    );

    let (ciphertext, tag) = crypt
        .encrypt(
            p_type as u8,
            rp.packet.id,
            rp.packet.generation_id,
            &header,
            &rp.packet.data,
            dummy,
            unencrypted,
        )
        .expect("resend encrypt failed");

    let mut final_bytes = Vec::with_capacity(TAG_SIZE + HEADER_SIZE + ciphertext.len());
    final_bytes.extend_from_slice(&tag[..TAG_SIZE.min(tag.len())]);
    final_bytes.extend_from_slice(&header);
    final_bytes.extend_from_slice(&ciphertext);

    pending_sends.push(final_bytes);
}

pub(super) fn trigger_close(
    c: &mut HandlerCore,
    on_close: &Arc<Mutex<Option<OnClose>>>,
    err: Option<Error>,
) {
    if c.closed {
        return;
    }
    c.closed = true;
    let mut cb = on_close.lock().unwrap();
    if let Some(ref mut f) = *cb {
        f(err);
    }
}

pub(super) fn has_stalled_hole(queue: &HashMap<u16, Packet>, next_id: u16, now: Instant) -> bool {
    if queue.contains_key(&next_id) {
        return false;
    }
    for (&id, pkg) in queue {
        let diff = id.wrapping_sub(next_id);
        if diff < 0x8000
            && now.saturating_duration_since(pkg.received_at).as_millis() as u64
                > COMMAND_HOLE_TIMEOUT_MS
        {
            return true;
        }
    }
    false
}
