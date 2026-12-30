//! Classic file transfer ID types and constructors — mirrors `teamspeak-js/src/file/classic/ids.ts`.

use crate::Error;

/// Client-assigned file transfer ID (`0..=65535`).
pub type ClientFileTransferID = u16;
/// Server-assigned file transfer ID (`0..=65535`).
pub type ServerFileTransferID = u16;

fn uint16_in_range(value: i64, what: &str) -> Result<u16, Error> {
    if !(0..=i64::from(u16::MAX)).contains(&value) {
        return Err(Error::Teamspeak(format!(
            "{what} is an integer from 0 to {}, not {value}",
            u16::MAX
        )));
    }
    Ok(value as u16)
}

/// Validate and construct a [`ClientFileTransferID`] (`0..=65535`).
pub fn as_client_file_transfer_id(value: i64) -> Result<ClientFileTransferID, Error> {
    uint16_in_range(value, "a client file transfer id")
}

/// Validate and construct a [`ServerFileTransferID`] (`0..=65535`).
pub fn as_server_file_transfer_id(value: i64) -> Result<ServerFileTransferID, Error> {
    uint16_in_range(value, "a server file transfer id")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn validates_transfer_id_ranges() {
        assert_eq!(as_client_file_transfer_id(0).expect("0"), 0);
        assert_eq!(as_client_file_transfer_id(65535).expect("65535"), 65535);
        assert!(as_client_file_transfer_id(-1).is_err());
        assert!(as_client_file_transfer_id(65536).is_err());

        assert_eq!(as_server_file_transfer_id(0).expect("0"), 0);
        assert_eq!(as_server_file_transfer_id(65535).expect("65535"), 65535);
        assert!(as_server_file_transfer_id(-1).is_err());
        assert!(as_server_file_transfer_id(65536).is_err());
    }
}
