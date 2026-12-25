//! Complete icon management API — mirrors `teamspeak-js/src/core/api/icons.ts`
//! and icon transfers in `teamspeak-js/src/client/api/avatars.ts`.

use std::time::Instant;

use crate::Client;
use crate::Error;
use crate::core::command::build_command_ordered;
use crate::file::classic::transfer::{
    DEFAULT_MAX_MEMORY_DOWNLOAD_BYTES, check_aborted, resolve_transfer_host,
    upload_file_data_internal,
};
use crate::core::types::{FileOptions, FileUploadOptions};

use super::CMD_TIMEOUT_MS;
use super::avatars::{AvatarTransferOptions, download_channel_zero_optional};
use crate::file::classic::commands::{
    DIAL_CLEANUP_WINDOW, best_effort_stop_transfer, delete_file, init_file_upload_with_signal,
    verify_stored_file,
};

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

/// Channel-0 classic file transfer path for an icon: `/<icon_file_name(id)>` (`/icon_<id>`).
///
/// The classic server maps this path into channel 0's `icons` directory.
pub fn classic_icon_path(icon_id: u32) -> String {
    format!("/{}", icon_file_name(icon_id))
}

/// Convert an unsigned icon ID into the signed 32-bit `i_icon_id` permission value on the wire.
fn icon_perm_value(icon_id: u32) -> i32 {
    icon_id as i32
}

/// Upload a custom icon to channel 0 (`/icon_<crc32>`, `overwrite=1`), verify the stored byte count, and return the unsigned CRC-32 icon ID.
///
/// - `options.max_size` is checked before negotiating (the server also enforces `i_max_icon_filesize` with 2565).
/// - An empty `options.host` uses the server-reported `ip` or `client.remote_host()`.
/// - A non-aborted dial failure before TCP connects runs a best-effort `ftstop` to free the pending slot.
pub async fn upload_icon(
    client: &Client,
    data: &[u8],
    options: &AvatarTransferOptions,
) -> Result<u32, Error> {
    check_aborted(options.transfer.signal.as_ref())?;
    let limit = options
        .max_size
        .unwrap_or(DEFAULT_MAX_MEMORY_DOWNLOAD_BYTES);
    if data.len() > limit {
        return Err(Error::FileTransfer(format!(
            "icon size {} exceeds max_size {limit}",
            data.len()
        )));
    }
    let pre_host = resolve_transfer_host(client, options.host.as_deref(), None)?;
    let id = icon_id_of(data);
    let file_name = classic_icon_path(id);
    let init_opts = FileUploadOptions {
        password: None,
        overwrite: true,
        resume: false,
        timeout_ms: options.timeout_ms,
    };
    let info = init_file_upload_with_signal(
        client,
        0,
        &file_name,
        data.len() as u64,
        &init_opts,
        options.transfer.signal.as_ref(),
    )
    .await?;
    let negotiated_at = Instant::now();
    let host = resolve_transfer_host(client, options.host.as_deref(), info.ip.as_deref())
        .unwrap_or(pre_host);

    if let Err(failure) = upload_file_data_internal(&host, &info, data, &options.transfer).await {
        if failure.should_stop_on_server(options.transfer.signal.as_ref())
            && negotiated_at.elapsed() < DIAL_CLEANUP_WINDOW
        {
            best_effort_stop_transfer(client, info.server_file_transfer_id, false).await;
        }
        return Err(failure.into_error());
    }

    verify_stored_file(
        client,
        0,
        &file_name,
        data.len() as u64,
        None,
        options.timeout_ms,
        options.transfer.signal.as_ref(),
    )
    .await?;
    Ok(id)
}

/// Download icon bytes; returns `Ok(None)` when the server has no such icon (errors 2051/2054).
///
/// An empty `options.host` uses the server-reported `ip` or `client.remote_host()`.
pub async fn download_icon(
    client: &Client,
    icon_id: u32,
    options: &AvatarTransferOptions,
) -> Result<Option<Vec<u8>>, Error> {
    download_channel_zero_optional(client, &classic_icon_path(icon_id), options).await
}

/// Delete a custom icon file in channel 0 (`ftdeletefile cid=0 cpw= name=/icon_<id>`).
pub async fn remove_icon(client: &Client, icon_id: u32) -> Result<(), Error> {
    remove_icon_with_options(client, icon_id, None).await
}

/// Delete a custom icon file in channel 0 with optional [`crate::CommandOptions`].
pub async fn remove_icon_with_options(
    client: &Client,
    icon_id: u32,
    options: Option<&crate::core::command::CommandOptions>,
) -> Result<(), Error> {
    if let Some(opts) = options {
        let cmd = crate::file::classic::transfer::build_ft_delete_file_with_password(
            0,
            &[classic_icon_path(icon_id)],
            "",
        )
        .expect("single path is non-empty");
        client
            .exec_with_options(&cmd, Some(opts.clone()))
            .await
            .map(|_| ())
    } else {
        delete_file(
            client,
            0,
            &[classic_icon_path(icon_id)],
            &FileOptions::default(),
        )
        .await
    }
}

// ---- Wire builders for the 5 icon binding commands --------------------------

pub(crate) fn build_set_server_icon(icon_id: Option<u32>) -> String {
    let val = icon_id.unwrap_or(0).to_string();
    build_command_ordered("serveredit", &[("virtualserver_icon_id", val.as_str())])
}

pub(crate) fn build_set_channel_icon(channel_id: u64, icon_id: Option<u32>) -> String {
    let cid = channel_id.to_string();
    match icon_id {
        None | Some(0) => build_command_ordered(
            "channeldelperm",
            &[("cid", cid.as_str()), ("permsid", "i_icon_id")],
        ),
        Some(id) => {
            let val = icon_perm_value(id).to_string();
            build_command_ordered(
                "channeladdperm",
                &[
                    ("cid", cid.as_str()),
                    ("permsid", "i_icon_id"),
                    ("permvalue", val.as_str()),
                ],
            )
        }
    }
}

pub(crate) fn build_set_server_group_icon(group_id: u64, icon_id: Option<u32>) -> String {
    let sgid = group_id.to_string();
    match icon_id {
        None | Some(0) => build_command_ordered(
            "servergroupdelperm",
            &[("sgid", sgid.as_str()), ("permsid", "i_icon_id")],
        ),
        Some(id) => {
            let val = icon_perm_value(id).to_string();
            build_command_ordered(
                "servergroupaddperm",
                &[
                    ("sgid", sgid.as_str()),
                    ("permsid", "i_icon_id"),
                    ("permvalue", val.as_str()),
                    ("permnegated", "0"),
                    ("permskip", "0"),
                ],
            )
        }
    }
}

pub(crate) fn build_set_channel_group_icon(group_id: u64, icon_id: Option<u32>) -> String {
    let cgid = group_id.to_string();
    match icon_id {
        None | Some(0) => build_command_ordered(
            "channelgroupdelperm",
            &[("cgid", cgid.as_str()), ("permsid", "i_icon_id")],
        ),
        Some(id) => {
            let val = icon_perm_value(id).to_string();
            build_command_ordered(
                "channelgroupaddperm",
                &[
                    ("cgid", cgid.as_str()),
                    ("permsid", "i_icon_id"),
                    ("permvalue", val.as_str()),
                ],
            )
        }
    }
}

pub(crate) fn build_set_client_icon(client_db_id: u64, icon_id: Option<u32>) -> String {
    let cldbid = client_db_id.to_string();
    match icon_id {
        None | Some(0) => build_command_ordered(
            "clientdelperm",
            &[("cldbid", cldbid.as_str()), ("permsid", "i_icon_id")],
        ),
        Some(id) => {
            let val = icon_perm_value(id).to_string();
            build_command_ordered(
                "clientaddperm",
                &[
                    ("cldbid", cldbid.as_str()),
                    ("permsid", "i_icon_id"),
                    ("permvalue", val.as_str()),
                    ("permskip", "0"),
                ],
            )
        }
    }
}

// ---- Icon binding commands (5 setters, 1:1 with teamspeak-js icons.ts) ------

/// Set or clear (`None` / `Some(0)`) the virtual server icon (`serveredit virtualserver_icon_id`).
pub async fn set_server_icon(client: &Client, icon_id: Option<u32>) -> Result<(), Error> {
    let cmd = build_set_server_icon(icon_id);
    client.exec_command(&cmd, CMD_TIMEOUT_MS).await
}

/// Set or clear (`None` / `Some(0)`) a channel icon (`channeladdperm` / `channeldelperm` on `i_icon_id`).
pub async fn set_channel_icon(
    client: &Client,
    channel_id: u64,
    icon_id: Option<u32>,
) -> Result<(), Error> {
    let cmd = build_set_channel_icon(channel_id, icon_id);
    client.exec_command(&cmd, CMD_TIMEOUT_MS).await
}

/// Set or clear (`None` / `Some(0)`) a server group icon (`servergroupaddperm` / `servergroupdelperm` on `i_icon_id`).
pub async fn set_server_group_icon(
    client: &Client,
    group_id: u64,
    icon_id: Option<u32>,
) -> Result<(), Error> {
    let cmd = build_set_server_group_icon(group_id, icon_id);
    client.exec_command(&cmd, CMD_TIMEOUT_MS).await
}

/// Set or clear (`None` / `Some(0)`) a channel group icon (`channelgroupaddperm` / `channelgroupdelperm` on `i_icon_id`).
pub async fn set_channel_group_icon(
    client: &Client,
    group_id: u64,
    icon_id: Option<u32>,
) -> Result<(), Error> {
    let cmd = build_set_channel_group_icon(group_id, icon_id);
    client.exec_command(&cmd, CMD_TIMEOUT_MS).await
}

/// Set or clear (`None` / `Some(0)`) a client database record's icon (`clientaddperm` / `clientdelperm` on `i_icon_id`).
pub async fn set_client_icon(
    client: &Client,
    client_db_id: u64,
    icon_id: Option<u32>,
) -> Result<(), Error> {
    let cmd = build_set_client_icon(client_db_id, icon_id);
    client.exec_command(&cmd, CMD_TIMEOUT_MS).await
}

#[cfg(test)]
mod tests {
    use super::*;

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
        assert_eq!(classic_icon_path(3_009_859_579), "/icon_3009859579");
        assert_eq!(classic_icon_path(u32::MAX), "/icon_4294967295");
    }

    #[test]
    fn icon_setters_encode_signed_i32_for_permissions_and_unsigned_for_server() {
        let high_bit_id: u32 = 3_009_859_579; // 0xB366B3FB -> -1285107717i32
        assert_eq!(icon_perm_value(high_bit_id), -1_285_107_717);

        // Server icon uses unsigned decimal string, and 0 to clear.
        assert_eq!(
            build_set_server_icon(Some(high_bit_id)),
            "serveredit virtualserver_icon_id=3009859579"
        );
        assert_eq!(
            build_set_server_icon(None),
            "serveredit virtualserver_icon_id=0"
        );
        assert_eq!(
            build_set_server_icon(Some(0)),
            "serveredit virtualserver_icon_id=0"
        );

        // Channel icon: signed i32 on set, channeldelperm on None / Some(0).
        assert_eq!(
            build_set_channel_icon(4, Some(high_bit_id)),
            "channeladdperm cid=4 permsid=i_icon_id permvalue=-1285107717"
        );
        assert_eq!(
            build_set_channel_icon(4, None),
            "channeldelperm cid=4 permsid=i_icon_id"
        );
        assert_eq!(
            build_set_channel_icon(4, Some(0)),
            "channeldelperm cid=4 permsid=i_icon_id"
        );

        // Server group icon: includes permnegated=0 permskip=0.
        assert_eq!(
            build_set_server_group_icon(6, Some(high_bit_id)),
            "servergroupaddperm sgid=6 permsid=i_icon_id permvalue=-1285107717 permnegated=0 permskip=0"
        );
        assert_eq!(
            build_set_server_group_icon(6, None),
            "servergroupdelperm sgid=6 permsid=i_icon_id"
        );
        assert_eq!(
            build_set_server_group_icon(6, Some(0)),
            "servergroupdelperm sgid=6 permsid=i_icon_id"
        );

        // Channel group icon: cgid, permsid, permvalue.
        assert_eq!(
            build_set_channel_group_icon(8, Some(42)),
            "channelgroupaddperm cgid=8 permsid=i_icon_id permvalue=42"
        );
        assert_eq!(
            build_set_channel_group_icon(8, None),
            "channelgroupdelperm cgid=8 permsid=i_icon_id"
        );

        // Client icon: includes permskip=0.
        assert_eq!(
            build_set_client_icon(99, Some(high_bit_id)),
            "clientaddperm cldbid=99 permsid=i_icon_id permvalue=-1285107717 permskip=0"
        );
        assert_eq!(
            build_set_client_icon(99, None),
            "clientdelperm cldbid=99 permsid=i_icon_id"
        );
        assert_eq!(
            build_set_client_icon(99, Some(0)),
            "clientdelperm cldbid=99 permsid=i_icon_id"
        );
    }
}
