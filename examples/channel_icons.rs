use std::collections::HashSet;
use std::error::Error;
use std::path::PathBuf;
use std::time::Duration;

use tsclient_rs::{AvatarTransferOptions, Client, ClientOptions, downloadIcon, generateIdentity};

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn Error>> {
    let address = std::env::var("TS_ICON_SERVER")?;
    let host_override = std::env::var("TS_ICON_HOST").ok();
    let output = PathBuf::from(std::env::var("TS_ICON_OUTPUT_DIR")?);
    let mut client = Client::new(
        generateIdentity(8),
        address,
        "icon-read-only-probe".into(),
        ClientOptions::default(),
    );
    client.connect().await?;
    let result: Result<(), Box<dyn Error>> = async {
        tokio::time::timeout(Duration::from_secs(30), client.wait_connected(None)).await??;
        tokio::time::timeout(Duration::from_secs(30), client.wait_view_ready(None)).await??;
        let channels = client.channels();
        println!("channels={}", channels.len());
        let mut seen = HashSet::new();
        let mut failures = 0;
        std::fs::create_dir_all(&output)?;
        for channel in channels {
            let Some(id) = channel.icon_id else {
                continue;
            };
            if !seen.insert(id) {
                continue;
            }
            let icon_opts = AvatarTransferOptions {
                host: host_override.clone(),
                max_size: Some(1024 * 1024),
                ..Default::default()
            };
            match downloadIcon(&client, id, &icon_opts).await {
                Ok(Some(bytes)) => {
                    let extension = if bytes.starts_with(b"\x89PNG\r\n\x1a\n") {
                        "png"
                    } else if bytes.starts_with(b"GIF8") {
                        "gif"
                    } else if bytes.starts_with(&[0xff, 0xd8, 0xff]) {
                        "jpg"
                    } else if bytes.starts_with(b"RIFF") && bytes.get(8..12) == Some(b"WEBP") {
                        "webp"
                    } else {
                        "bin"
                    };
                    let path = output.join(format!("icon_{id}.{extension}"));
                    std::fs::write(&path, &bytes)?;
                    println!(
                        "channel_id={} icon_id={id} bytes={} path={}",
                        channel.id,
                        bytes.len(),
                        path.display()
                    );
                }
                Ok(None) => {
                    println!("channel_id={} icon_id={id} missing on server", channel.id);
                }
                Err(error) => {
                    failures += 1;
                    println!("channel_id={} icon_id={id} error={error}", channel.id);
                }
            }
        }
        println!("unique_custom_icons={} failed={failures}", seen.len());
        if failures != 0 {
            return Err(format!("{failures} icon downloads failed").into());
        }
        Ok(())
    }
    .await;
    client.disconnect().await?;
    result
}
