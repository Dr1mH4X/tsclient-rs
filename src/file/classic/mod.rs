//! Classic TeamSpeak TCP file transfers, avatars, and icons.
//!
//! Mirrors `teamspeak-js/src/file/classic/`.

pub mod commands;
pub mod high_level;
pub mod ids;
pub mod transfer;

pub use crate::core::errors::FileTransferError;
pub use crate::core::types::{
    ActiveTransfer, FileDownloadInfo, FileDownloadOptions, FileEntry, FileOptions,
    FileRenameOptions, FileTransferStopOptions, FileTreeEntry, FileTreeOptions, FileUploadInfo,
    FileUploadOptions,
};
pub use commands::{
    AvatarOwnerClient, FileClient, classic_avatar_path, classic_icon_path, create_directory,
    delete_file, get_file_info, init_file_download, init_file_upload, list_active_transfers,
    list_files, list_files_recursive, remove_avatar, remove_icon, rename_file, stop_file_transfer,
};
pub use high_level::{
    AvatarTransferOptions, DownloadFileOptions, FileTransfer, FileTransferDefaults,
    UploadFileOptions, download_avatar, download_file, download_icon, upload_avatar, upload_file,
    upload_icon,
};
pub use ids::{
    ClientFileTransferID, ServerFileTransferID, as_client_file_transfer_id,
    as_server_file_transfer_id,
};
pub use transfer::{
    BoxedTransferStream, FileTransferDialDoneInfo, FileTransferDialStartInfo, FileTransferDoneInfo,
    FileTransferFailedInfo, FileTransferOptions, FileTransferProgressInfo, FileTransferStage,
    FileTransferTrace, TransferConnector, TransferConnectorFuture, TransferStream,
    dial_file_transfer, download_file_data, upload_file_data,
};
