//! TeamSpeak 6 S3 presigned file transfers, avatars, and icons.
//!
//! Mirrors `teamspeak-js/src/file/s3/`.

pub mod avatars;
pub mod protocol;
pub mod transfer;

pub use avatars::{
    S3AvatarOptions, download_s3_avatar, download_s3_icon, remove_s3_avatar, remove_s3_icon,
    s3_avatar_path, s3_icon_path, upload_s3_avatar, upload_s3_icon,
};
pub use protocol::{S3CommandName, S3NotificationName};
pub use transfer::{
    DownloadS3FileOptions, S3Defaults, S3DownloadDataOptions, S3Files, S3TransferOptions,
    UploadS3FileOptions, complete_s3_file_upload, delete_s3_file, download_s3_file,
    download_s3_file_data, download_s3_file_to_writer, init_s3_file_download, init_s3_file_upload,
    list_s3_files, rename_s3_file, rename_s3_files, upload_s3_file, upload_s3_file_data,
    upload_s3_file_data_stream, upload_s3_file_stream,
};
