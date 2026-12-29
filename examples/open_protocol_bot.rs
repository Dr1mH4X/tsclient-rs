use std::sync::Arc;

use tsclient_rs::open_protocol::{
    BotCommand, BotCommandList, CAP_UI_WEB_PANEL, ClientKind, OpenProtocolConfig,
    OpenProtocolEvent, OpenProtocolHandle, PeerIdentity, WebPanelInfo,
};
use tsclient_rs::{Client, ClientOptions, generateIdentity};

#[tokio::main]
async fn main() -> Result<(), tsclient_rs::Error> {
    let identity = generateIdentity(8);
    let mut client = Client::new(
        identity,
        "127.0.0.1:9987".to_string(),
        "OpenProtocolBot".to_string(),
        ClientOptions::default(),
    );

    let config = OpenProtocolConfig::new(PeerIdentity::new(
        ClientKind::Bot,
        "ExampleBot",
        env!("CARGO_PKG_VERSION"),
    ))
    .with_commands(
        BotCommandList::new(vec![
            BotCommand::new("replay", "Replay recent voice segments")
                .with_args("[seconds] [@nickname]"),
            BotCommand::new("skip", "Skip current track"),
        ])
        .with_prefix("!"),
    )
    .with_web_panel(
        WebPanelInfo::new("https://panel.example.com/bot").with_title("Bot Dashboard"),
    );

    let open_protocol = OpenProtocolHandle::attach(&client, config);
    let mut events = open_protocol.subscribe();
    let op_for_events = Arc::clone(&open_protocol);
    tokio::spawn(async move {
        while let Ok(event) = events.recv().await {
            match event {
                OpenProtocolEvent::PeerIdentityUpdated {
                    peer_uid,
                    clid,
                    identity,
                } => {
                    println!(
                        "Discovered peer {} (clid={}): {} {}",
                        peer_uid, clid, identity.app_name, identity.app_version
                    );
                    if identity.has_capability(CAP_UI_WEB_PANEL) {
                        op_for_events.fetch_web_panel(clid, &peer_uid);
                    }
                }
                OpenProtocolEvent::PeerWebPanelUpdated {
                    peer_uid,
                    clid,
                    panel,
                } => {
                    println!(
                        "Discovered web panel for {} (clid={}): {} ({:?})",
                        peer_uid, clid, panel.url, panel.title
                    );
                }
                _ => {}
            }
        }
    });

    client.connect().await?;
    client.wait_connected(None).await?;
    println!("Connected, CLID: {}", client.client_id());

    client.disconnect().await?;
    Ok(())
}
