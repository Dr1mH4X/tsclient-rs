//! Icon ID, file naming, and icon binding APIs — mirrors `teamspeak-js/src/core/api/icons.ts`.
//!
//! Classic TCP icon transfers live in `crate::file::classic`; TeamSpeak 6 S3
//! icon transfers live in `crate::file::s3`.

use crate::core::command::request::{CommandExecutor, CommandOptions, CommandRequest};
use crate::core::command_name::CommandName;
use crate::core::errors::Error;

/// Standard IEEE CRC-32 lookup table (polynomial `0xEDB88320`, reflected).
const CRC32_TABLE: [u32; 256] = {
    let mut table = [0u32; 256];
    let mut n = 0usize;
    while n < 256 {
        let mut c = n as u32;
        let mut k = 0;
        while k < 8 {
            if (c & 1) != 0 {
                c = 0xEDB8_8320 ^ (c >> 1);
            } else {
                c >>= 1;
            }
            k += 1;
        }
        table[n] = c;
        n += 1;
    }
    table
};

/// Compute the TeamSpeak icon ID for `data`: standard IEEE CRC-32
/// (polynomial `0xEDB88320`, initial value and final XOR `0xFFFFFFFF`) as unsigned `u32`.
pub fn icon_id_of(data: &[u8]) -> u32 {
    let mut crc = 0xFFFF_FFFFu32;
    for &byte in data {
        crc = CRC32_TABLE[((crc ^ u32::from(byte)) & 0xFF) as usize] ^ (crc >> 8);
    }
    crc ^ 0xFFFF_FFFF
}

/// Bare icon file name using the unsigned CRC-32 decimal value: `icon_<id>` (no leading `/`).
pub fn icon_file_name(icon_id: u32) -> String {
    format!("icon_{icon_id}")
}

/// Convert an unsigned icon ID into the signed 32-bit `i_icon_id` permission value on the wire.
fn icon_perm_value(icon_id: u32) -> i32 {
    icon_id as i32
}

// ---- Icon binding commands (5 setters, 1:1 with teamspeak-js icons.ts) ------

/// Set or clear (`None` / `Some(0)`) the virtual server icon (`serveredit virtualserver_icon_id`).
pub async fn set_server_icon<C: CommandExecutor + ?Sized>(
    client: &C,
    icon_id: Option<u32>,
    options: Option<&CommandOptions>,
) -> Result<(), Error> {
    let req = CommandRequest::named(CommandName::ServerEdit)
        .param("virtualserver_icon_id", icon_id.unwrap_or(0));
    client.send(req, options.cloned()).await?;
    Ok(())
}

/// Set (`Some(id)`) or clear (`None`) a channel icon (`channeladdperm` / `channeldelperm` on `i_icon_id`).
pub async fn set_channel_icon<C: CommandExecutor + ?Sized>(
    client: &C,
    channel_id: u64,
    icon_id: Option<u32>,
    options: Option<&CommandOptions>,
) -> Result<(), Error> {
    let req = match icon_id {
        None => CommandRequest::named(CommandName::ChannelDelPerm)
            .param("cid", channel_id)
            .param("permsid", "i_icon_id"),
        Some(id) => CommandRequest::named(CommandName::ChannelAddPerm)
            .param("cid", channel_id)
            .param("permsid", "i_icon_id")
            .param("permvalue", icon_perm_value(id)),
    };
    client.send(req, options.cloned()).await?;
    Ok(())
}

/// Set (`Some(id)`) or clear (`None`) a server group icon (`servergroupaddperm` / `servergroupdelperm` on `i_icon_id`).
pub async fn set_server_group_icon<C: CommandExecutor + ?Sized>(
    client: &C,
    group_id: u64,
    icon_id: Option<u32>,
    options: Option<&CommandOptions>,
) -> Result<(), Error> {
    let req = match icon_id {
        None => CommandRequest::named(CommandName::ServerGroupDelPerm)
            .param("sgid", group_id)
            .param("permsid", "i_icon_id"),
        Some(id) => CommandRequest::named(CommandName::ServerGroupAddPerm)
            .param("sgid", group_id)
            .param("permsid", "i_icon_id")
            .param("permvalue", icon_perm_value(id))
            .param("permnegated", false)
            .param("permskip", false),
    };
    client.send(req, options.cloned()).await?;
    Ok(())
}

/// Set (`Some(id)`) or clear (`None`) a channel group icon (`channelgroupaddperm` / `channelgroupdelperm` on `i_icon_id`).
pub async fn set_channel_group_icon<C: CommandExecutor + ?Sized>(
    client: &C,
    group_id: u64,
    icon_id: Option<u32>,
    options: Option<&CommandOptions>,
) -> Result<(), Error> {
    let req = match icon_id {
        None => CommandRequest::named(CommandName::ChannelGroupDelPerm)
            .param("cgid", group_id)
            .param("permsid", "i_icon_id"),
        Some(id) => CommandRequest::named(CommandName::ChannelGroupAddPerm)
            .param("cgid", group_id)
            .param("permsid", "i_icon_id")
            .param("permvalue", icon_perm_value(id)),
    };
    client.send(req, options.cloned()).await?;
    Ok(())
}

/// Set (`Some(id)`) or clear (`None`) a client database record's icon (`clientaddperm` / `clientdelperm` on `i_icon_id`).
pub async fn set_client_icon<C: CommandExecutor + ?Sized>(
    client: &C,
    client_db_id: u64,
    icon_id: Option<u32>,
    options: Option<&CommandOptions>,
) -> Result<(), Error> {
    let req = match icon_id {
        None => CommandRequest::named(CommandName::ClientDelPerm)
            .param("cldbid", client_db_id)
            .param("permsid", "i_icon_id"),
        Some(id) => CommandRequest::named(CommandName::ClientAddPerm)
            .param("cldbid", client_db_id)
            .param("permsid", "i_icon_id")
            .param("permvalue", icon_perm_value(id))
            .param("permskip", false),
    };
    client.send(req, options.cloned()).await?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;
    use std::sync::Mutex;

    use super::*;
    use crate::core::command::encode_request;

    struct RecordingExec {
        lines: Mutex<Vec<String>>,
        seen_options: Mutex<Vec<Option<CommandOptions>>>,
    }

    impl RecordingExec {
        fn new() -> Self {
            Self {
                lines: Mutex::new(Vec::new()),
                seen_options: Mutex::new(Vec::new()),
            }
        }

        fn sent(&self) -> Vec<String> {
            self.lines.lock().unwrap().clone()
        }

        fn last_options(&self) -> Option<CommandOptions> {
            self.seen_options.lock().unwrap().last().cloned().flatten()
        }
    }

    #[async_trait::async_trait]
    impl CommandExecutor for RecordingExec {
        async fn send(
            &self,
            request: CommandRequest,
            options: Option<CommandOptions>,
        ) -> Result<Vec<HashMap<String, String>>, Error> {
            let line = encode_request(&request, |s| s.to_string())?;
            self.lines.lock().unwrap().push(line);
            self.seen_options.lock().unwrap().push(options);
            Ok(Vec::new())
        }
    }

    #[test]
    fn icon_id_of_matches_ieee_crc32_vectors_and_high_bit_unsigned() {
        // Standard IEEE CRC-32 check value ("123456789" -> 0xCBF43926 = 3421780262).
        assert_eq!(icon_id_of(b"123456789"), 0xCBF4_3926);
        assert_eq!(icon_id_of(b""), 0);
        // High-bit set stays unsigned u32 (0xCBF43926 >= 2^31).
        assert!(icon_id_of(b"123456789") > i32::MAX as u32);
        // Same input produces deterministic ID.
        assert_eq!(icon_id_of(b"hello"), 0x3610_A686);
    }

    #[test]
    fn icon_file_names_use_unsigned_decimal_ids() {
        assert_eq!(icon_file_name(3_009_859_579), "icon_3009859579");
        assert_eq!(icon_file_name(u32::MAX), "icon_4294967295");
    }

    #[tokio::test]
    async fn icon_setters_send_addperm_for_some_zero_and_delperm_only_for_none() {
        let high_bit_id: u32 = 3_009_859_579; // 0xB366B3FB -> -1285107717i32
        assert_eq!(icon_perm_value(high_bit_id), -1_285_107_717);

        let exec = RecordingExec::new();
        let opts = CommandOptions {
            timeout_ms: Some(3210),
            ..CommandOptions::default()
        };

        // Server icon uses unsigned decimal string, and 0 to clear.
        set_server_icon(&exec, Some(high_bit_id), Some(&opts))
            .await
            .unwrap();
        assert_eq!(exec.last_options().and_then(|o| o.timeout_ms), Some(3210));
        set_server_icon(&exec, None, None).await.unwrap();
        set_server_icon(&exec, Some(0), None).await.unwrap();

        // Channel icon: signed i32 on Some(id) including Some(0), channeldelperm ONLY on None.
        set_channel_icon(&exec, 4, Some(high_bit_id), None)
            .await
            .unwrap();
        set_channel_icon(&exec, 4, Some(0), None).await.unwrap();
        set_channel_icon(&exec, 4, None, None).await.unwrap();

        // Server group icon: includes permnegated=0 permskip=0; Some(0) sends permvalue=0.
        set_server_group_icon(&exec, 6, Some(high_bit_id), None)
            .await
            .unwrap();
        set_server_group_icon(&exec, 6, Some(0), None)
            .await
            .unwrap();
        set_server_group_icon(&exec, 6, None, None).await.unwrap();

        // Channel group icon: cgid, permsid, permvalue; Some(0) sends permvalue=0.
        set_channel_group_icon(&exec, 8, Some(42), None)
            .await
            .unwrap();
        set_channel_group_icon(&exec, 8, Some(0), None)
            .await
            .unwrap();
        set_channel_group_icon(&exec, 8, None, None).await.unwrap();

        // Client icon: includes permskip=0; Some(0) sends permvalue=0.
        set_client_icon(&exec, 99, Some(high_bit_id), None)
            .await
            .unwrap();
        set_client_icon(&exec, 99, Some(0), None).await.unwrap();
        set_client_icon(&exec, 99, None, None).await.unwrap();

        assert_eq!(
            exec.sent(),
            vec![
                "serveredit virtualserver_icon_id=3009859579",
                "serveredit virtualserver_icon_id=0",
                "serveredit virtualserver_icon_id=0",
                "channeladdperm cid=4 permsid=i_icon_id permvalue=-1285107717",
                "channeladdperm cid=4 permsid=i_icon_id permvalue=0",
                "channeldelperm cid=4 permsid=i_icon_id",
                "servergroupaddperm sgid=6 permsid=i_icon_id permvalue=-1285107717 permnegated=0 permskip=0",
                "servergroupaddperm sgid=6 permsid=i_icon_id permvalue=0 permnegated=0 permskip=0",
                "servergroupdelperm sgid=6 permsid=i_icon_id",
                "channelgroupaddperm cgid=8 permsid=i_icon_id permvalue=42",
                "channelgroupaddperm cgid=8 permsid=i_icon_id permvalue=0",
                "channelgroupdelperm cgid=8 permsid=i_icon_id",
                "clientaddperm cldbid=99 permsid=i_icon_id permvalue=-1285107717 permskip=0",
                "clientaddperm cldbid=99 permsid=i_icon_id permvalue=0 permskip=0",
                "clientdelperm cldbid=99 permsid=i_icon_id",
            ]
        );
    }
}
