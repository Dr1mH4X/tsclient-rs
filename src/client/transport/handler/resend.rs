//! Reliable command resend timers, idle/stalled-hole timeout detection, and close dispatch.

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Instant;

use parking_lot::Mutex;

use crate::Error;
use crate::client::crypto::Crypt;
use crate::core::types::Logger;

use super::super::packet::{Packet, PacketFlags, build_c2s_header, packet_flags, packet_type_raw};
use super::{
    COMMAND_HOLE_TIMEOUT_MS, HEADER_SIZE, HandlerCore, MAX_RETRY_INTERVAL_MS, OnClose,
    PACKET_TIMEOUT_MS, ResendPacket, TAG_SIZE,
};

#[cfg(test)]
pub(super) fn check_resends_sync(
    c: &mut HandlerCore,
    now: Instant,
    on_close: &Arc<Mutex<Option<OnClose>>>,
) {
    if let Some(close_err) = check_resends_collect(c, now) {
        deliver_close(on_close, close_err);
    }
}

pub(super) fn check_resends_collect(c: &mut HandlerCore, now: Instant) -> Option<Option<Error>> {
    if now
        .saturating_duration_since(c.last_message_received)
        .as_millis() as u64
        > PACKET_TIMEOUT_MS
    {
        c.logger.warn("idle timeout", &[]);
        return mark_closed(c, Some(Error::ConnectionTimeout));
    }

    if has_stalled_hole(&c.command_queue, c.next_command_id, now)
        || has_stalled_hole(&c.command_low_queue, c.next_command_low_id, now)
    {
        c.logger
            .warn("a command from the server never arrived", &[]);
        return mark_closed(c, Some(Error::ConnectionStalled));
    }

    if let Some(ref mut rp) = c.init_packet_check
        && let Err(err) = do_resend_sync(
            &mut c.crypt,
            &mut c.resends,
            rp,
            now,
            &mut c.pending_sends,
            &c.logger,
        )
    {
        c.logger.error("resend encrypt failed", &[&err.to_string()]);
        return mark_closed(c, Some(err));
    }

    // Iterate in insertion order (matching JS Map iteration).
    let mut next_order = std::collections::VecDeque::with_capacity(c.ack_order.len());
    while let Some(key) = c.ack_order.pop_front() {
        let Some(mut rp) = c.ack_manager.remove(&key) else {
            continue;
        };

        if now.saturating_duration_since(rp.first_send).as_millis() as u64 > PACKET_TIMEOUT_MS {
            c.ack_order = next_order;
            return mark_closed(c, Some(Error::ConnectionTimeout));
        }

        let resend_res = do_resend_sync(
            &mut c.crypt,
            &mut c.resends,
            &mut rp,
            now,
            &mut c.pending_sends,
            &c.logger,
        );
        c.ack_manager.insert(key, rp);
        next_order.push_back(key);
        if let Err(err) = resend_res {
            c.ack_order = next_order;
            c.logger.error("resend encrypt failed", &[&err.to_string()]);
            return mark_closed(c, Some(err));
        }
    }
    c.ack_order = next_order;
    None
}

pub(super) fn do_resend_sync(
    crypt: &mut Crypt,
    resends: &mut u64,
    rp: &mut ResendPacket,
    now: Instant,
    pending_sends: &mut Vec<Vec<u8>>,
    logger: &Arc<dyn Logger>,
) -> Result<(), Error> {
    if (now.saturating_duration_since(rp.last_send).as_millis() as u64) < rp.next_interval {
        return Ok(());
    }

    rp.last_send = now;
    rp.retry_count += 1;
    *resends = resends.saturating_add(1);
    rp.next_interval = (rp.next_interval * 2).min(MAX_RETRY_INTERVAL_MS);

    let dummy = rp.dummy;
    let unencrypted = (packet_flags(&rp.packet) & PacketFlags::Unencrypted) != 0;
    let header = build_c2s_header(&rp.packet);
    let p_type_raw = packet_type_raw(&rp.packet);

    logger.debug(
        "resending packet",
        &[&p_type_raw, &rp.packet.id, &rp.retry_count],
    );

    let (ciphertext, tag) = crypt.encrypt(
        p_type_raw,
        rp.packet.id,
        rp.packet.generation_id,
        &header,
        &rp.packet.data,
        dummy,
        unencrypted,
    )?;

    let mut final_bytes = Vec::with_capacity(TAG_SIZE + HEADER_SIZE + ciphertext.len());
    final_bytes.extend_from_slice(&tag[..TAG_SIZE.min(tag.len())]);
    final_bytes.extend_from_slice(&header);
    final_bytes.extend_from_slice(&ciphertext);

    pending_sends.push(final_bytes);
    Ok(())
}

pub(super) fn mark_closed(c: &mut HandlerCore, err: Option<Error>) -> Option<Option<Error>> {
    if c.closed {
        return None;
    }
    c.closed = true;
    Some(err)
}

pub(super) fn deliver_close(on_close: &Arc<Mutex<Option<OnClose>>>, err: Option<Error>) {
    let mut cb = on_close.lock();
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
