//! Identifier type aliases and range-validating constructors — mirrors `teamspeak-js/src/core/command/ids.ts`.

use crate::core::errors::Error;

/// A channel (`cid`).
pub type ChannelID = u64;
/// A connected client (`clid`), valid for a single connection (`0..=65535`).
pub type ClientID = u16;
/// A client's database record (`cldbid`).
pub type ClientDBID = u64;
/// A server group (`sgid`).
pub type ServerGroupID = u64;
/// A channel group (`cgid`).
pub type ChannelGroupID = u64;
/// A permission's numeric ID (`permid`).
pub type PermissionID = u32;
/// An unsigned CRC-32 icon ID (`icon_<id>`).
pub type IconID = u32;
/// A ban (`banid`).
pub type BanID = u64;
/// An API key ID (`apikeyadd` / `apikeylist`).
pub type APIKeyID = u64;
/// An offline message ID (`msgid`).
pub type MessageID = u64;
/// A virtual server ID (`sid`, `virtualserver_id`).
pub type ServerID = u64;
/// A client unique identifier (`base64(SHA-1)` on TS3, `base64(SHA-256)` on TS6).
pub type UID = String;
/// A channel unique identifier (`channel_unique_identifier`, TS6).
pub type ChannelUID = String;

const SIGN_EXTENDED_MIN: i128 = (1i128 << 64) - (1i128 << 31);
const TWO_POW_64: i128 = 1i128 << 64;
const TWO_POW_32: i128 = 1i128 << 32;
const MIN_I32: i128 = -(1i128 << 31);

fn range_u64(v: i128, what: &str) -> Result<u64, Error> {
    if !(0..=u64::MAX as i128).contains(&v) {
        return Err(Error::Teamspeak(format!(
            "{what} is an integer from 0 to 2^64-1, not {v}"
        )));
    }
    Ok(v as u64)
}

fn range_u16(v: i64, what: &str) -> Result<u16, Error> {
    if !(0..=u16::MAX as i64).contains(&v) {
        return Err(Error::Teamspeak(format!(
            "{what} is an integer from 0 to {}, not {v}",
            u16::MAX
        )));
    }
    Ok(v as u16)
}

fn range_u32(v: i64, what: &str) -> Result<u32, Error> {
    if !(0..=u32::MAX as i64).contains(&v) {
        return Err(Error::Teamspeak(format!(
            "{what} is an integer from 0 to {}, not {v}",
            u32::MAX
        )));
    }
    Ok(v as u32)
}

/// Validate a ban ID (`0..=u64::MAX`).
pub fn as_ban_id(v: i128) -> Result<BanID, Error> {
    range_u64(v, "a ban id")
}

/// Validate an API key ID (`0..=u64::MAX`).
pub fn as_api_key_id(v: i128) -> Result<APIKeyID, Error> {
    range_u64(v, "an API key id")
}

/// Validate an offline message ID (`0..=u64::MAX`).
pub fn as_message_id(v: i128) -> Result<MessageID, Error> {
    range_u64(v, "a message id")
}

/// Validate a virtual server ID (`0..=u64::MAX`).
pub fn as_server_id(v: i128) -> Result<ServerID, Error> {
    range_u64(v, "a server id")
}

/// Validate a channel ID (`0..=u64::MAX`).
pub fn as_channel_id(v: i128) -> Result<ChannelID, Error> {
    range_u64(v, "a channel id")
}

/// Validate a client ID (`0..=65535`).
pub fn as_client_id(v: i64) -> Result<ClientID, Error> {
    range_u16(v, "a client id")
}

/// Validate a client database ID (`0..=u64::MAX`).
pub fn as_client_dbid(v: i128) -> Result<ClientDBID, Error> {
    range_u64(v, "a client database id")
}

/// Validate a server group ID (`0..=u64::MAX`).
pub fn as_server_group_id(v: i128) -> Result<ServerGroupID, Error> {
    range_u64(v, "a server group id")
}

/// Validate a channel group ID (`0..=u64::MAX`).
pub fn as_channel_group_id(v: i128) -> Result<ChannelGroupID, Error> {
    range_u64(v, "a channel group id")
}

/// Validate a permission ID (`0..=u32::MAX`).
pub fn as_permission_id(v: i64) -> Result<PermissionID, Error> {
    range_u32(v, "a permission id")
}

/// Validate an icon ID in `-2^31..=2^32-1`, converting signed 32-bit values to unsigned `u32`.
pub fn as_icon_id(v: i64) -> Result<IconID, Error> {
    if v < i32::MIN as i64 || v > u32::MAX as i64 {
        return Err(Error::Teamspeak(format!(
            "an icon id is an integer from -2^31 to 2^32-1, not {v}"
        )));
    }
    Ok(v as u32)
}

/// Convert a string into a [`UID`].
pub fn as_uid(v: impl Into<String>) -> UID {
    v.into()
}

/// Convert a string into a [`ChannelUID`].
pub fn as_channel_uid(v: impl Into<String>) -> ChannelUID {
    v.into()
}

/// Parse a wire icon ID (unsigned 32-bit, signed 32-bit, or sign-extended 64-bit unsigned).
///
/// Matches `teamspeak-js` `parseIconID`: requires `/^-?\d{1,20}$/` after trimming;
/// returns `None` for `0`, invalid syntax, or out-of-range values.
pub fn parse_icon_id(raw: Option<&str>) -> Option<IconID> {
    let text = raw?.trim();
    let digits = text.strip_prefix('-').unwrap_or(text);
    if digits.is_empty() || digits.len() > 20 || !digits.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    let mut value = text.parse::<i128>().ok()?;
    if (SIGN_EXTENDED_MIN..TWO_POW_64).contains(&value) {
        value -= TWO_POW_64;
    }
    if value < MIN_I32 || value >= TWO_POW_32 || value == 0 {
        return None;
    }
    Some(value as i64 as u32)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn validates_id_ranges() {
        assert_eq!(as_client_id(0).unwrap(), 0);
        assert_eq!(as_client_id(65535).unwrap(), 65535);
        assert!(as_client_id(-1).is_err());
        assert!(as_client_id(65536).is_err());

        assert_eq!(as_permission_id(u32::MAX as i64).unwrap(), u32::MAX);
        assert!(as_permission_id(-1).is_err());
        assert!(as_permission_id(u32::MAX as i64 + 1).is_err());

        assert_eq!(as_channel_id(u64::MAX as i128).unwrap(), u64::MAX);
        assert!(as_channel_id(-1).is_err());
        assert!(as_channel_id(u64::MAX as i128 + 1).is_err());

        assert_eq!(as_icon_id(-1285107717).unwrap(), 3009859579);
        assert_eq!(as_icon_id(3009859579).unwrap(), 3009859579);
        assert!(as_icon_id(i32::MIN as i64 - 1).is_err());
        assert!(as_icon_id(u32::MAX as i64 + 1).is_err());
    }

    #[test]
    fn parse_icon_id_matches_js_strict_regex() {
        assert_eq!(parse_icon_id(Some("3009859579")), Some(3009859579));
        assert_eq!(parse_icon_id(Some("-1285107717")), Some(3009859579));
        assert_eq!(
            parse_icon_id(Some("18446744072424443899")),
            Some(3009859579)
        );
        assert_eq!(parse_icon_id(Some("0")), None);
        assert_eq!(parse_icon_id(Some("+123")), None);
        assert_eq!(parse_icon_id(Some("000000000000000000001")), None);
        assert_eq!(parse_icon_id(None), None);
    }
}
