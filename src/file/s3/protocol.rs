//! TeamSpeak 6 S3 file transfer command and notification names
//! — mirrors `teamspeak-js/src/file/s3/protocol.ts`.

use std::fmt;

/// TeamSpeak 6 S3 file transfer command names (mirrors JS `S3CommandName`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, serde::Serialize, serde::Deserialize)]
pub enum S3CommandName {
    #[serde(rename = "s3ft_deletefile")]
    DeleteFile,
    #[serde(rename = "s3ft_deletefiles")]
    DeleteFiles,
    #[serde(rename = "s3ft_getpresignedurl")]
    GetPresignedURL,
    #[serde(rename = "s3ft_list_files")]
    ListFiles,
    #[serde(rename = "s3ft_renamefile")]
    RenameFile,
    #[serde(rename = "s3ft_renamefiles")]
    RenameFiles,
    #[serde(rename = "s3ft_upload_done_notification")]
    UploadDoneNotification,
}

impl S3CommandName {
    pub const ALL: &'static [Self] = &[
        Self::DeleteFile,
        Self::DeleteFiles,
        Self::GetPresignedURL,
        Self::ListFiles,
        Self::RenameFile,
        Self::RenameFiles,
        Self::UploadDoneNotification,
    ];

    pub const fn as_str(self) -> &'static str {
        match self {
            Self::DeleteFile => "s3ft_deletefile",
            Self::DeleteFiles => "s3ft_deletefiles",
            Self::GetPresignedURL => "s3ft_getpresignedurl",
            Self::ListFiles => "s3ft_list_files",
            Self::RenameFile => "s3ft_renamefile",
            Self::RenameFiles => "s3ft_renamefiles",
            Self::UploadDoneNotification => "s3ft_upload_done_notification",
        }
    }

    pub fn from_str_value(s: &str) -> Option<Self> {
        match s {
            "s3ft_deletefile" => Some(Self::DeleteFile),
            "s3ft_deletefiles" => Some(Self::DeleteFiles),
            "s3ft_getpresignedurl" => Some(Self::GetPresignedURL),
            "s3ft_list_files" => Some(Self::ListFiles),
            "s3ft_renamefile" => Some(Self::RenameFile),
            "s3ft_renamefiles" => Some(Self::RenameFiles),
            "s3ft_upload_done_notification" => Some(Self::UploadDoneNotification),
            _ => None,
        }
    }
}

impl fmt::Display for S3CommandName {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// TeamSpeak 6 S3 file transfer notification names (mirrors JS `S3NotificationName`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, serde::Serialize, serde::Deserialize)]
pub enum S3NotificationName {
    #[serde(rename = "notify_presigned_urls")]
    PresignedURLs,
    #[serde(rename = "notify_s3ft_delete")]
    Delete,
    #[serde(rename = "notify_s3ft_file_list")]
    FileList,
    #[serde(rename = "notify_s3ft_rename")]
    Rename,
    #[serde(rename = "notify_s3ft_upload_done")]
    UploadDone,
}

impl S3NotificationName {
    pub const ALL: &'static [Self] = &[
        Self::PresignedURLs,
        Self::Delete,
        Self::FileList,
        Self::Rename,
        Self::UploadDone,
    ];

    pub const fn as_str(self) -> &'static str {
        match self {
            Self::PresignedURLs => "notify_presigned_urls",
            Self::Delete => "notify_s3ft_delete",
            Self::FileList => "notify_s3ft_file_list",
            Self::Rename => "notify_s3ft_rename",
            Self::UploadDone => "notify_s3ft_upload_done",
        }
    }

    pub fn from_str_value(s: &str) -> Option<Self> {
        match s {
            "notify_presigned_urls" => Some(Self::PresignedURLs),
            "notify_s3ft_delete" => Some(Self::Delete),
            "notify_s3ft_file_list" => Some(Self::FileList),
            "notify_s3ft_rename" => Some(Self::Rename),
            "notify_s3ft_upload_done" => Some(Self::UploadDone),
            _ => None,
        }
    }
}

impl fmt::Display for S3NotificationName {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn round_trips_all_s3_command_and_notification_names() {
        assert_eq!(S3CommandName::ALL.len(), 7);
        for &cmd in S3CommandName::ALL {
            assert_eq!(S3CommandName::from_str_value(cmd.as_str()), Some(cmd));
        }
        assert_eq!(S3NotificationName::ALL.len(), 5);
        for &notif in S3NotificationName::ALL {
            assert_eq!(
                S3NotificationName::from_str_value(notif.as_str()),
                Some(notif)
            );
        }
    }
}
