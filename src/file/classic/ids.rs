//! Classic file transfer ID types and constructors — mirrors `teamspeak-js/src/file/classic/ids.ts`.

use crate::Error;

/// Client-assigned file transfer ID (`0..=65535`).
pub type ClientFileTransferID = u16;
/// Server-assigned file transfer ID (`0..=65535`).
pub type ServerFileTransferID = u16;

/// Validate and construct a [`ClientFileTransferID`].
pub fn as_client_file_transfer_id(value: u64) -> Result<ClientFileTransferID, Error> {
    u16::try_from(value).map_err(|_| {
        Error::Teamspeak(format!(
            "client file transfer ID must be in 0..=65535, got {value}"
        ))
    })
}

/// Validate and construct a [`ServerFileTransferID`].
pub fn as_server_file_transfer_id(value: u64) -> Result<ServerFileTransferID, Error> {
    u16::try_from(value).map_err(|_| {
        Error::Teamspeak(format!(
            "server file transfer ID must be in 0..=65535, got {value}"
        ))
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn validates_transfer_id_ranges() {
        assert_eq!(as_client_file_transfer_id(0).unwrap(), 0);
        assert_eq!(as_client_file_transfer_id(65535).unwrap(), 65535);
        assert!(as_client_file_transfer_id(65536).is_err());

        assert_eq!(as_server_file_transfer_id(1).unwrap(), 1);
        assert_eq!(as_server_file_transfer_id(65535).unwrap(), 65535);
        assert!(as_server_file_transfer_id(65536).is_err());
    }
}
