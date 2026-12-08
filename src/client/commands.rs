//! Outbound command execution, command middleware, voice transmit, API shorthands, and file transfer helpers.

use std::collections::HashMap;
use std::future::Future;
use std::pin::Pin;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use tokio::sync::oneshot;

use crate::Error;
use crate::commands;
use crate::events::build_command_chain;
use crate::throttle::CommandThrottle;
use crate::transfer::{self, FtNotification};
use crate::transport::PacketSender;
use crate::types::{
    ChannelGroup, ChannelInfo, ChannelListOptions, ClientFindOptions, ClientInfo,
    ClientListOptions, ClientMatch, ClientUidInfo, CommandHandler, CommandMiddleware,
    FileDownloadInfo, FileUploadInfo, GroupWhisperTarget, Logger, ServerGroup, ServerInfo,
    WhisperTargets,
};

use super::{Client, ClientInner};

impl Client {
    pub(super) fn build_cmd_handler_simple(
        middlewares: &[Box<dyn CommandMiddleware>],
        sender: &PacketSender,
    ) -> CommandHandler {
        let sender = sender.create_command_sender();
        let base: CommandHandler = Arc::new(move |cmd: String| {
            let sender = Arc::clone(&sender);
            Box::pin(async move {
                sender(cmd.into_bytes());
                Ok(())
            }) as Pin<Box<dyn Future<Output = Result<(), Error>> + Send>>
        });
        build_command_chain(middlewares, base)
    }

    // ---- Commands -------------------------------------------------------------

    pub async fn send_command_no_wait(&self, cmd: &str) -> Result<(), Error> {
        self.throttle.lock().await.wait(None).await?;
        let handler = self.final_cmd_handler.lock().unwrap().clone();
        handler(cmd.to_string()).await
    }

    pub async fn exec_command(&self, cmd: &str, timeout_ms: u64) -> Result<(), Error> {
        self.exec_command_with_response(cmd, timeout_ms).await?;
        Ok(())
    }

    pub async fn send_raw_command(&self, cmd: &str, params: &[(&str, &str)]) -> Result<(), Error> {
        crate::api::send_raw_command(self, cmd, params).await
    }

    pub async fn exec_command_with_response(
        &self,
        cmd: &str,
        timeout_ms: u64,
    ) -> Result<Vec<HashMap<String, String>>, Error> {
        self.handle.exec_command_with_response(cmd, timeout_ms).await
    }

    pub fn use_command_middleware(&self, mw: Vec<Box<dyn CommandMiddleware>>) -> &Self {
        let sender = self.handler.lock().unwrap().create_packet_sender();
        let new_handler = {
            let mut inner = self.inner.lock().unwrap();
            inner.cmd_middlewares.extend(mw);
            Self::build_cmd_handler_simple(&inner.cmd_middlewares, &sender)
        };
        *self.final_cmd_handler.lock().unwrap() = new_handler;
        self
    }

    // ---- API shorthand --------------------------------------------------------

    pub fn send_voice(&self, data: Vec<u8>, codec: i32) -> Result<(), Error> {
        self.handle.send_voice(data, codec)
    }

    /// Send an unencrypted direct voice whisper to up to 255 channels and/or 32 clients.
    pub fn send_whisper(
        &self,
        data: &[u8],
        targets: &WhisperTargets,
        codec: i32,
    ) -> Result<(), Error> {
        self.handle.send_whisper(data, targets, codec)
    }

    /// Send an unencrypted group voice whisper (`NewProtocol | Unencrypted`).
    pub fn send_group_whisper(
        &self,
        data: &[u8],
        target: GroupWhisperTarget,
        codec: i32,
    ) -> Result<(), Error> {
        self.handle.send_group_whisper(data, target, codec)
    }

    /// Fetch detailed configuration information for a channel via `channelinfo`.
    pub async fn get_channel_info(&self, channel_id: u64) -> Result<ChannelInfo, Error> {
        crate::api::get_channel_info(self, channel_id).await
    }

    /// 列出服务器上全部频道，按 [`ChannelListOptions`] 控制附加字段（默认全开）。
    pub async fn list_channels(
        &self,
        options: ChannelListOptions,
    ) -> Result<Vec<ChannelInfo>, Error> {
        crate::api::list_channels(self, options).await
    }

    /// 列出服务器上全部服务器组（`servergrouplist`）。
    pub async fn list_server_groups(&self) -> Result<Vec<ServerGroup>, Error> {
        crate::api::list_server_groups(self).await
    }

    /// 列出服务器上全部频道组（`channelgrouplist`）。
    pub async fn list_channel_groups(&self) -> Result<Vec<ChannelGroup>, Error> {
        crate::api::list_channel_groups(self).await
    }

    /// Fetch a channel's description via `channelgetdescription`.
    pub async fn get_channel_description(&self, channel_id: u64) -> Result<String, Error> {
        crate::api::get_channel_description(self, channel_id).await
    }

    /// 主动查询 `serverinfo`，同步刷新本地非计数器缓存并返回完整 [`ServerInfo`]。
    pub async fn get_server_info(&self) -> Result<ServerInfo, Error> {
        crate::api::get_server_info(self).await
    }

    /// 主动查询 `servergetvariables`，刷新本地非计数器缓存并返回合并后的 [`ServerInfo`]。
    pub async fn get_server_variables(&self) -> Result<ServerInfo, Error> {
        crate::api::get_server_variables(self).await
    }

    pub async fn subscribe_channel(&self, channel_id: u64) -> Result<(), Error> {
        crate::api::subscribe_channel(self, channel_id).await
    }

    pub async fn unsubscribe_channel(&self, channel_id: u64) -> Result<(), Error> {
        crate::api::unsubscribe_channel(self, channel_id).await
    }

    pub async fn subscribe_all_channels(&self) -> Result<(), Error> {
        crate::api::subscribe_all_channels(self).await
    }

    pub async fn unsubscribe_all_channels(&self) -> Result<(), Error> {
        crate::api::unsubscribe_all_channels(self).await
    }

    pub async fn list_clients(&self, options: ClientListOptions) -> Result<Vec<ClientInfo>, Error> {
        crate::api::list_clients(self, options).await
    }

    pub async fn find_clients(
        &self,
        pattern: &str,
        options: ClientFindOptions,
    ) -> Result<Vec<ClientMatch>, Error> {
        crate::api::find_clients(self, pattern, options).await
    }

    pub async fn get_client_uid_info_by_id(&self, clid: i32) -> Result<ClientUidInfo, Error> {
        crate::api::get_client_uid_info_by_id(self, clid).await
    }

    pub async fn get_client_ids(&self, uid: &str) -> Result<Vec<ClientMatch>, Error> {
        crate::api::get_client_ids(self, uid).await
    }

    pub(crate) fn apply_server_info_response(&self, row: &HashMap<String, String>) {
        self.inner.lock().unwrap().merge_server_info(row, false);
    }

    pub(crate) fn apply_server_variables_response(
        &self,
        row: &HashMap<String, String>,
    ) -> ServerInfo {
        let mut inner = self.inner.lock().unwrap();
        inner.merge_server_info(row, false);
        inner
            .server_info()
            .unwrap_or_else(|| crate::server_info::build_server_info(row))
    }

    // ---- File Transfer --------------------------------------------------------

    pub async fn file_transfer_init_upload(
        &self,
        channel_id: u64,
        path: &str,
        password: &str,
        size: u64,
        overwrite: bool,
    ) -> Result<FileUploadInfo, Error> {
        let (cftid, mut ft_rx) = {
            let mut inner = self.inner.lock().unwrap();
            inner.ft_track.register()
        };
        let cmd =
            transfer::build_ft_init_upload(channel_id, path, password, size, cftid, overwrite);

        let result = tokio::select! {
            biased;
            cmd_res = self.exec_command_with_response(&cmd, 10_000) => {
                self.inner.lock().unwrap().ft_track.unregister(cftid);
                let rows = cmd_res?;
                if let Some(row) = rows.first() {
                    return Ok(FileUploadInfo {
                        file_transfer_key: row.get("ftkey").cloned().unwrap_or_default(),
                        seek_position: crate::helpers::parse_u64(
                            row.get("seekpos").map(String::as_str).unwrap_or(""),
                        ),
                        client_file_transfer_id: crate::helpers::parse_i10(
                            row.get("clientftfid").map(String::as_str).unwrap_or(""),
                        ),
                        server_file_transfer_id: crate::helpers::parse_i10(
                            row.get("serverftfid").map(String::as_str).unwrap_or(""),
                        ),
                        port: crate::helpers::parse_i10(
                            row.get("port").map(String::as_str).unwrap_or(""),
                        ),
                    });
                }
                return Err(Error::FileTransfer("empty file transfer upload response".into()));
            }
            ft_res = self.wait_file_transfer(cftid, &mut ft_rx, Duration::from_secs(10)) => ft_res?,
        };

        match result {
            FtNotification::Upload(info) => Ok(info),
            FtNotification::Download(_) => {
                Err(Error::FileTransfer("unexpected download response".into()))
            }
            FtNotification::Status(st) => Err(Error::ServerError {
                id: st.status.to_string(),
                server_message: st.message,
                extra_message: None,
            }),
        }
    }

    pub async fn file_transfer_init_download(
        &self,
        channel_id: u64,
        path: &str,
        password: &str,
    ) -> Result<FileDownloadInfo, Error> {
        let (cftid, mut ft_rx) = {
            let mut inner = self.inner.lock().unwrap();
            inner.ft_track.register()
        };
        let cmd = transfer::build_ft_init_download(channel_id, path, password, cftid);

        let result = tokio::select! {
            biased;
            cmd_res = self.exec_command_with_response(&cmd, 10_000) => {
                self.inner.lock().unwrap().ft_track.unregister(cftid);
                let rows = cmd_res?;
                if let Some(row) = rows.first() {
                    return Ok(FileDownloadInfo {
                        file_transfer_key: row.get("ftkey").cloned().unwrap_or_default(),
                        size: crate::helpers::parse_u64(
                            row.get("size").map(String::as_str).unwrap_or(""),
                        ),
                        client_file_transfer_id: crate::helpers::parse_i10(
                            row.get("clientftfid").map(String::as_str).unwrap_or(""),
                        ),
                        server_file_transfer_id: crate::helpers::parse_i10(
                            row.get("serverftfid").map(String::as_str).unwrap_or(""),
                        ),
                        port: crate::helpers::parse_i10(
                            row.get("port").map(String::as_str).unwrap_or(""),
                        ),
                    });
                }
                return Err(Error::FileTransfer("empty file transfer download response".into()));
            }
            ft_res = self.wait_file_transfer(cftid, &mut ft_rx, Duration::from_secs(10)) => ft_res?,
        };

        match result {
            FtNotification::Download(info) => Ok(info),
            FtNotification::Upload(_) => {
                Err(Error::FileTransfer("unexpected upload response".into()))
            }
            FtNotification::Status(st) => Err(Error::ServerError {
                id: st.status.to_string(),
                server_message: st.message,
                extra_message: None,
            }),
        }
    }

    pub(super) async fn wait_file_transfer(
        &self,
        cftid: i32,
        receiver: &mut oneshot::Receiver<FtNotification>,
        timeout: Duration,
    ) -> Result<FtNotification, Error> {
        let result = tokio::time::timeout(timeout, receiver).await;
        self.inner.lock().unwrap().ft_track.unregister(cftid);
        result
            .map_err(|_| Error::FileTransferTimeout)?
            .map_err(|_| Error::Teamspeak("file transfer channel closed".into()))
    }

    pub async fn upload_file_data<R: tokio::io::AsyncRead + Unpin>(
        &self,
        host: &str,
        info: &FileUploadInfo,
        data: R,
    ) -> Result<(), Error> {
        transfer::upload_file_data(host, info, data).await
    }

    pub async fn download_file_data<W: tokio::io::AsyncWrite + Unpin>(
        &self,
        host: &str,
        info: &FileDownloadInfo,
        dest: W,
    ) -> Result<(), Error> {
        transfer::download_file_data(host, info, dest).await
    }

    /// 下载服务器文件区中的自定义图标，限制下载前的声明大小。
    pub async fn download_icon(
        &self,
        host: &str,
        icon_id: u32,
        max_bytes: usize,
    ) -> Result<Vec<u8>, Error> {
        crate::api::download_icon(self, host, icon_id, max_bytes).await
    }

    /// 下载服务器文件区中的客户端头像，限制下载前的声明大小。
    pub async fn download_avatar(
        &self,
        host: &str,
        uid: &str,
        max_bytes: usize,
    ) -> Result<Vec<u8>, Error> {
        crate::api::download_avatar(self, host, uid, max_bytes).await
    }

    /// 上传并设置本端头像，返回上传字节的小写十六进制 MD5。
    pub async fn upload_avatar(&self, host: &str, uid: &str, data: &[u8]) -> Result<String, Error> {
        crate::api::upload_avatar(self, host, uid, data).await
    }

    /// 删除本端头像；服务器上本来没有头像时返回 `Ok(false)`。
    pub async fn delete_avatar(&self) -> Result<bool, Error> {
        crate::api::delete_avatar(self).await
    }
}

struct CommandRegistrationGuard<'a> {
    inner: &'a Arc<Mutex<ClientInner>>,
    rc: Option<i32>,
    sent: bool,
}

impl<'a> CommandRegistrationGuard<'a> {
    fn new(inner: &'a Arc<Mutex<ClientInner>>) -> Self {
        Self {
            inner,
            rc: None,
            sent: false,
        }
    }

    fn set_registered(&mut self, rc: i32) {
        self.rc = Some(rc);
    }

    fn mark_sent(&mut self) {
        self.sent = true;
    }

    fn cleanup(&mut self) {
        if let Some(rc) = self.rc.take()
            && let Ok(mut inner) = self.inner.lock()
        {
            if self.sent {
                inner.cmd_track.unregister(rc);
            } else {
                inner.cmd_track.discard_unsent(rc);
            }
        }
    }
}

impl Drop for CommandRegistrationGuard<'_> {
    fn drop(&mut self) {
        self.cleanup();
    }
}

pub(super) async fn exec_command_parts(
    inner_arc: &Arc<Mutex<ClientInner>>,
    throttle_arc: &Arc<tokio::sync::Mutex<CommandThrottle>>,
    final_cmd_handler_arc: &Arc<Mutex<CommandHandler>>,
    logger: &dyn Logger,
    cmd: &str,
    timeout_ms: u64,
    expected_epoch: Option<u64>,
    sent_flag: Option<&std::sync::atomic::AtomicBool>,
) -> Result<Vec<HashMap<String, String>>, Error> {
    if crate::command::parse_command(cmd)
        .is_some_and(|parsed| parsed.params.contains_key("return_code"))
    {
        return Err(Error::Teamspeak(
            "return_code is managed by the client".into(),
        ));
    }
    let deadline = tokio::time::Instant::now() + std::time::Duration::from_millis(timeout_ms);
    for refused in 0..=3 {
        let mut reg_guard = CommandRegistrationGuard::new(inner_arc);
        let result = tokio::time::timeout_at(deadline, async {
            let mut throttle = throttle_arc.lock().await;
            throttle.wait(None).await?;
            let (rc, rx) = {
                let mut inner = inner_arc.lock().unwrap();
                if expected_epoch.is_some_and(|exp| inner.connection_epoch != exp) {
                    return Err(Error::Teamspeak(
                        "connection epoch changed before command send".into(),
                    ));
                }
                inner.cmd_track.register_command(cmd)
            };
            reg_guard.set_registered(rc);
            logger.debug(
                &format!(
                    "command {} awaiting response rc={rc}",
                    cmd.split_whitespace().next().unwrap_or("")
                ),
                &[],
            );
            let handler = final_cmd_handler_arc.lock().unwrap().clone();
            handler(commands::append_return_code(cmd, rc)).await?;
            reg_guard.mark_sent();
            if let Some(flag) = sent_flag {
                flag.store(true, std::sync::atomic::Ordering::Release);
            }
            drop(throttle);
            rx.await
                .map_err(|_| Error::Teamspeak("command channel closed".into()))
        })
        .await;
        reg_guard.cleanup();
        let result = result.map_err(|_| Error::CommandTimeout {
            command: cmd.split_whitespace().next().unwrap_or("").to_string(),
        })??;
        if let Some(error) = result.err {
            if let Some(delay) = error.flood_retry_delay() {
                // Match the reference client's recovery margin; only an explicit refusal is retried.
                let hold = delay.saturating_mul(2);
                logger.debug(
                    &format!("server requested command pause: {}ms", delay.as_millis()),
                    &[],
                );
                if refused < 3
                    && hold < deadline.saturating_duration_since(tokio::time::Instant::now())
                {
                    throttle_arc.lock().await.hold(hold);
                    continue;
                }
            }
            return Err(error);
        }
        return Ok(result.data);
    }
    unreachable!("bounded retries return on the final attempt")
}
