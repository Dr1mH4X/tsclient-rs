//! Classic TeamSpeak TCP file transfers, avatars, and icons.
//!
//! Mirrors `teamspeak-js/src/file/classic/`.

pub mod commands;
pub mod ids;
pub mod transfer;

pub use commands::{
    AvatarOwnerClient, DEFAULT_FILE_TREE_MAX_DEPTH, DownloadFileOptions, FileClient, FileTransfer,
    FileTransferDefaults, UploadFileOptions, create_directory, delete_file, download_file,
    download_file_to_writer, file_transfer_delete_file, get_file_info, get_file_infos,
    init_file_download, init_file_upload, list_active_transfers,
    list_active_transfers_with_options, list_files, list_files_recursive, rename_file,
    stop_file_transfer, upload_file, upload_file_stream,
};
pub use ids::{
    ClientFileTransferID, ServerFileTransferID, as_client_file_transfer_id,
    as_server_file_transfer_id,
};
pub use transfer::{
    BoxedTransferStream, DEFAULT_MAX_MEMORY_DOWNLOAD_BYTES, DEFAULT_TRANSFER_DIAL_TIMEOUT_MS,
    DEFAULT_TRANSFER_IDLE_TIMEOUT_MS, FileTransferDialDoneInfo, FileTransferDialStartInfo,
    FileTransferDoneInfo, FileTransferFailedInfo, FileTransferOptions, FileTransferProgressInfo,
    FileTransferStage, FileTransferTrace, TransferConnector, TransferConnectorFuture,
    TransferProgressCallback, TransferStream, dial_file_transfer,
    dial_file_transfer as dialFileTransfer, dial_file_transfer_with_key,
    dial_file_transfer_with_options, download_file_data, download_file_data as downloadFileData,
    download_file_data_with_options, upload_file_data, upload_file_data as uploadFileData,
    upload_file_data_with_options,
};
