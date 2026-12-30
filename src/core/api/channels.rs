//! Channel query and management APIs — mirrors `teamspeak-js/src/core/api/channels.ts`.

use std::collections::HashMap;

use crate::Error;
use crate::ErrorCode;
use crate::client::view::{parse_channel, parse_channel_info};
use crate::core::command::ids::ChannelID;
use crate::core::command::request::{CommandExecutor, CommandOptions, CommandRequest, ParamValue};
use crate::core::command_name::CommandName;
use crate::core::errors::NoDataError;
use crate::core::helpers;
use crate::core::types::{
    BannerMode, ChannelCreateProperties, ChannelEditProperties, ChannelInfo, ChannelMatch, Codec,
};

struct ChannelSettingsRef<'a> {
    topic: Option<&'a str>,
    description: Option<&'a str>,
    password: Option<&'a str>,
    has_password: Option<bool>,
    codec: Option<Codec>,
    codec_quality: Option<i32>,
    codec_latency_factor: Option<i32>,
    is_unencrypted: Option<bool>,
    max_clients: Option<i32>,
    max_family_clients: Option<i32>,
    is_max_clients_unlimited: Option<bool>,
    is_max_family_clients_unlimited: Option<bool>,
    is_max_family_clients_inherited: Option<bool>,
    order: Option<ChannelID>,
    needed_talk_power: Option<i32>,
    is_permanent: Option<bool>,
    is_semi_permanent: Option<bool>,
    is_default: Option<bool>,
    delete_delay_ms: Option<u64>,
    name_phonetic: Option<&'a str>,
    banner_url: Option<&'a str>,
    banner_mode: Option<BannerMode>,
}

fn push_channel_settings(req: &mut CommandRequest, s: ChannelSettingsRef<'_>) {
    let push_opt = |req: &mut CommandRequest, key: &str, value: Option<ParamValue>| {
        if let Some(v) = value {
            req.params.push((key.to_string(), v));
        }
    };

    push_opt(req, "channel_topic", s.topic.map(ParamValue::from));
    push_opt(
        req,
        "channel_description",
        s.description.map(ParamValue::from),
    );
    push_opt(req, "channel_password", s.password.map(ParamValue::from));
    push_opt(
        req,
        "channel_flag_password",
        s.has_password.map(ParamValue::from),
    );
    push_opt(
        req,
        "channel_codec",
        s.codec.map(|v| ParamValue::from(v as i32)),
    );
    push_opt(
        req,
        "channel_codec_quality",
        s.codec_quality.map(ParamValue::from),
    );
    push_opt(
        req,
        "channel_codec_latency_factor",
        s.codec_latency_factor.map(ParamValue::from),
    );
    push_opt(
        req,
        "channel_codec_is_unencrypted",
        s.is_unencrypted.map(ParamValue::from),
    );
    push_opt(
        req,
        "channel_maxclients",
        s.max_clients.map(ParamValue::from),
    );
    push_opt(
        req,
        "channel_maxfamilyclients",
        s.max_family_clients.map(ParamValue::from),
    );
    push_opt(
        req,
        "channel_flag_maxclients_unlimited",
        s.is_max_clients_unlimited.map(ParamValue::from),
    );
    push_opt(
        req,
        "channel_flag_maxfamilyclients_unlimited",
        s.is_max_family_clients_unlimited.map(ParamValue::from),
    );
    push_opt(
        req,
        "channel_flag_maxfamilyclients_inherited",
        s.is_max_family_clients_inherited.map(ParamValue::from),
    );
    push_opt(req, "channel_order", s.order.map(ParamValue::from));
    push_opt(
        req,
        "channel_needed_talk_power",
        s.needed_talk_power.map(ParamValue::from),
    );
    push_opt(
        req,
        "channel_flag_permanent",
        s.is_permanent.map(ParamValue::from),
    );
    push_opt(
        req,
        "channel_flag_semi_permanent",
        s.is_semi_permanent.map(ParamValue::from),
    );
    push_opt(
        req,
        "channel_flag_default",
        s.is_default.map(ParamValue::from),
    );
    push_opt(
        req,
        "channel_delete_delay",
        s.delete_delay_ms
            .map(|ms| ParamValue::from(helpers::to_wire_seconds(ms))),
    );
    push_opt(
        req,
        "channel_name_phonetic",
        s.name_phonetic.map(ParamValue::from),
    );
    push_opt(
        req,
        "channel_banner_gfx_url",
        s.banner_url.map(ParamValue::from),
    );
    push_opt(
        req,
        "channel_banner_mode",
        s.banner_mode.map(|v| ParamValue::from(v as i32)),
    );
}

fn build_create_channel_request(props: &ChannelCreateProperties) -> CommandRequest {
    let mut req = CommandRequest::named(CommandName::ChannelCreate)
        .param("channel_name", props.name.as_str())
        .with_passwords(["channel_password"]);
    if let Some(parent_id) = props.parent_id
        && parent_id != 0
    {
        req = req.param("cpid", parent_id);
    }
    push_channel_settings(
        &mut req,
        ChannelSettingsRef {
            topic: props.topic.as_deref(),
            description: props.description.as_deref(),
            password: props.password.as_deref(),
            has_password: props.has_password,
            codec: props.codec,
            codec_quality: props.codec_quality,
            codec_latency_factor: props.codec_latency_factor,
            is_unencrypted: props.is_unencrypted,
            max_clients: props.max_clients,
            max_family_clients: props.max_family_clients,
            is_max_clients_unlimited: props.is_max_clients_unlimited,
            is_max_family_clients_unlimited: props.is_max_family_clients_unlimited,
            is_max_family_clients_inherited: props.is_max_family_clients_inherited,
            order: props.order,
            needed_talk_power: props.needed_talk_power,
            is_permanent: props.is_permanent,
            is_semi_permanent: props.is_semi_permanent,
            is_default: props.is_default,
            delete_delay_ms: props.delete_delay_ms,
            name_phonetic: props.name_phonetic.as_deref(),
            banner_url: props.banner_url.as_deref(),
            banner_mode: props.banner_mode,
        },
    );
    req
}

fn extract_created_channel_id(rows: &[HashMap<String, String>]) -> Option<ChannelID> {
    rows.first()
        .and_then(|row| row.get("cid"))
        .map(|raw| helpers::parse_u64(raw))
}

/// Create a channel and return its id (`channelcreate`).
///
/// When the server omits `cid`, falls back to [`list_channels`] by matching exact name and parent id.
pub async fn create_channel<C: CommandExecutor + ?Sized>(
    client: &C,
    properties: &ChannelCreateProperties,
    options: Option<&CommandOptions>,
) -> Result<ChannelID, Error> {
    let req = build_create_channel_request(properties);
    let rows = client.send(req, options.cloned()).await?;
    if let Some(cid) = extract_created_channel_id(&rows) {
        return Ok(cid);
    }

    let parent_id = properties.parent_id.unwrap_or(0);
    let channels = list_channels(client, options).await?;
    channels
        .into_iter()
        .find(|c| c.name == properties.name && c.parent_id == parent_id)
        .map(|c| c.id)
        .ok_or_else(|| {
            Error::NoData(NoDataError::with_message(
                "channelcreate",
                format!(
                    "the server did not report the new channel \"{}\"",
                    properties.name
                ),
            ))
        })
}

fn build_edit_channel_request(
    channel_id: ChannelID,
    props: &ChannelEditProperties,
) -> CommandRequest {
    let mut req = CommandRequest::named(CommandName::ChannelEdit)
        .param("cid", channel_id)
        .with_passwords(["channel_password"]);
    if let Some(name) = props.name.as_deref() {
        req = req.param("channel_name", name);
    }
    push_channel_settings(
        &mut req,
        ChannelSettingsRef {
            topic: props.topic.as_deref(),
            description: props.description.as_deref(),
            password: props.password.as_deref(),
            has_password: props.has_password,
            codec: props.codec,
            codec_quality: props.codec_quality,
            codec_latency_factor: props.codec_latency_factor,
            is_unencrypted: props.is_unencrypted,
            max_clients: props.max_clients,
            max_family_clients: props.max_family_clients,
            is_max_clients_unlimited: props.is_max_clients_unlimited,
            is_max_family_clients_unlimited: props.is_max_family_clients_unlimited,
            is_max_family_clients_inherited: props.is_max_family_clients_inherited,
            order: props.order,
            needed_talk_power: props.needed_talk_power,
            is_permanent: props.is_permanent,
            is_semi_permanent: props.is_semi_permanent,
            is_default: props.is_default,
            delete_delay_ms: props.delete_delay_ms,
            name_phonetic: props.name_phonetic.as_deref(),
            banner_url: props.banner_url.as_deref(),
            banner_mode: props.banner_mode,
        },
    );
    req
}

/// Edit channel properties (`channeledit`); only set fields are sent, `password` is encoded by the executor, and `Some("")` clears it.
pub async fn edit_channel<C: CommandExecutor + ?Sized>(
    client: &C,
    channel_id: ChannelID,
    properties: &ChannelEditProperties,
    options: Option<&CommandOptions>,
) -> Result<(), Error> {
    let req = build_edit_channel_request(channel_id, properties);
    client.send(req, options.cloned()).await?;
    Ok(())
}

/// Delete a channel (`channeldelete`); `force=true` kicks remaining members and deletes anyway.
pub async fn delete_channel<C: CommandExecutor + ?Sized>(
    client: &C,
    channel_id: ChannelID,
    force: bool,
    options: Option<&CommandOptions>,
) -> Result<(), Error> {
    let req = CommandRequest::named(CommandName::ChannelDelete)
        .param("cid", channel_id)
        .param("force", force);
    client.send(req, options.cloned()).await?;
    Ok(())
}

/// Move a channel under a new parent and optionally reorder siblings (`channelmove`).
pub async fn move_channel<C: CommandExecutor + ?Sized>(
    client: &C,
    channel_id: ChannelID,
    parent_id: ChannelID,
    order: Option<ChannelID>,
    options: Option<&CommandOptions>,
) -> Result<(), Error> {
    let mut req = CommandRequest::named(CommandName::ChannelMove)
        .param("cid", channel_id)
        .param("cpid", parent_id);
    if let Some(ord) = order {
        req = req.param("order", ord);
    }
    client.send(req, options.cloned()).await?;
    Ok(())
}

fn parse_channel_matches(rows: &[HashMap<String, String>]) -> Vec<ChannelMatch> {
    rows.iter()
        .map(|row| ChannelMatch {
            id: helpers::parse_u64(row.get("cid").map(String::as_str).unwrap_or("")),
            name: row.get("channel_name").cloned().unwrap_or_default(),
        })
        .collect()
}

/// Search channels by name substring (`channelfind`); no match (errors 768 / 1281) returns an empty list.
pub async fn find_channels<C: CommandExecutor + ?Sized>(
    client: &C,
    pattern: &str,
    options: Option<&CommandOptions>,
) -> Result<Vec<ChannelMatch>, Error> {
    let req = CommandRequest::named(CommandName::ChannelFind).param("pattern", pattern);
    let rows = match client.send(req, options.cloned()).await {
        Ok(rows) => rows,
        Err(err)
            if err.is_server_error_code(ErrorCode::DatabaseEmptyResult)
                || err.is_server_error_code(ErrorCode::ChannelInvalidID) =>
        {
            return Ok(Vec::new());
        }
        Err(err) => return Err(err),
    };
    Ok(parse_channel_matches(&rows))
}

/// Fetch detailed configuration information for a channel via `channelinfo`.
pub async fn get_channel_info<C: CommandExecutor + ?Sized>(
    client: &C,
    channel_id: ChannelID,
    options: Option<&CommandOptions>,
) -> Result<ChannelInfo, Error> {
    let req = CommandRequest::named(CommandName::ChannelInfo).param("cid", channel_id);
    let rows = client.send(req, options.cloned()).await?;
    let row = rows
        .first()
        .ok_or_else(|| Error::NoData(NoDataError::new("channelinfo")))?;
    Ok(parse_channel_info(channel_id, row))
}

/// List every channel on the server (`channellist` with `-topic -flags -voice -limits -icon -secondsempty -banners`); an empty result (1281) returns an empty list.
pub async fn list_channels<C: CommandExecutor + ?Sized>(
    client: &C,
    options: Option<&CommandOptions>,
) -> Result<Vec<ChannelInfo>, Error> {
    let req = CommandRequest::named(CommandName::ChannelList)
        .flag("-topic", true)
        .flag("-flags", true)
        .flag("-voice", true)
        .flag("-limits", true)
        .flag("-icon", true)
        .flag("-secondsempty", true)
        .flag("-banners", true);
    let rows = match client.send(req, options.cloned()).await {
        Ok(rows) => rows,
        Err(err) if err.is_server_error_code(ErrorCode::DatabaseEmptyResult) => {
            return Ok(Vec::new());
        }
        Err(err) => return Err(err),
    };
    Ok(rows.iter().map(parse_channel).collect())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::core::command::encode_request;
    use crate::core::types::AbortSignal;
    use std::collections::VecDeque;
    use std::sync::Mutex;

    type MockReply = Result<Vec<HashMap<String, String>>, Error>;

    struct FakeExec {
        requests: Mutex<Vec<CommandRequest>>,
        voice_lines: Mutex<Vec<String>>,
        raw_lines: Mutex<Vec<String>>,
        options: Mutex<Vec<Option<CommandOptions>>>,
        responses: Mutex<VecDeque<MockReply>>,
    }

    impl FakeExec {
        fn new(responses: Vec<Result<Vec<HashMap<String, String>>, Error>>) -> Self {
            Self {
                requests: Mutex::new(Vec::new()),
                voice_lines: Mutex::new(Vec::new()),
                raw_lines: Mutex::new(Vec::new()),
                options: Mutex::new(Vec::new()),
                responses: Mutex::new(VecDeque::from(responses)),
            }
        }

        fn voice_lines(&self) -> Vec<String> {
            self.voice_lines.lock().expect("lock voice_lines").clone()
        }

        fn raw_lines(&self) -> Vec<String> {
            self.raw_lines.lock().expect("lock raw_lines").clone()
        }

        fn requests(&self) -> Vec<CommandRequest> {
            self.requests.lock().expect("lock requests").clone()
        }

        fn seen_options(&self) -> Vec<Option<CommandOptions>> {
            self.options.lock().expect("lock options").clone()
        }
    }

    #[async_trait::async_trait]
    impl CommandExecutor for FakeExec {
        async fn send(
            &self,
            request: CommandRequest,
            options: Option<CommandOptions>,
        ) -> Result<Vec<HashMap<String, String>>, Error> {
            let voice = encode_request(&request, helpers::hash_password)?;
            let raw = encode_request(&request, str::to_string)?;
            self.requests.lock().expect("lock requests").push(request);
            self.voice_lines
                .lock()
                .expect("lock voice_lines")
                .push(voice);
            self.raw_lines.lock().expect("lock raw_lines").push(raw);
            self.options.lock().expect("lock options").push(options);
            self.responses
                .lock()
                .expect("lock responses")
                .pop_front()
                .unwrap_or_else(|| Ok(Vec::new()))
        }
    }

    fn server_error(code: ErrorCode) -> Error {
        Error::ServerError {
            code: code.code(),
            server_message: "refused".into(),
            extra_message: None,
            failed_permission_id: None,
            failed_permission: None,
        }
    }

    #[tokio::test]
    async fn list_channels_sends_fixed_seven_flags_parses_rows_and_handles_1281() {
        let exec = FakeExec::new(vec![
            Ok(vec![
                HashMap::from([
                    ("cid".into(), "5".into()),
                    ("pid".into(), "2".into()),
                    ("channel_order".into(), "4".into()),
                    ("channel_name".into(), "Room".into()),
                    ("channel_topic".into(), "Hello".into()),
                    ("channel_flag_default".into(), "1".into()),
                    ("channel_flag_password".into(), "1".into()),
                    ("channel_flag_permanent".into(), "1".into()),
                    ("channel_flag_semi_permanent".into(), "1".into()),
                    ("channel_codec".into(), "4".into()),
                    ("channel_codec_quality".into(), "7".into()),
                    ("channel_needed_talk_power".into(), "9".into()),
                    ("channel_icon_id".into(), "-1528016466".into()),
                    ("channel_maxclients".into(), "-1".into()),
                    ("channel_maxfamilyclients".into(), "30".into()),
                    ("total_clients".into(), "0".into()),
                    ("total_clients_family".into(), "0".into()),
                    ("channel_needed_subscribe_power".into(), "0".into()),
                    ("channel_unique_identifier".into(), "abc".into()),
                ]),
                HashMap::from([
                    ("cid".into(), "6".into()),
                    ("channel_icon_id".into(), "0".into()),
                ]),
            ]),
            Err(server_error(ErrorCode::DatabaseEmptyResult)),
            Err(server_error(ErrorCode::PermissionsClientInsufficient)),
        ]);

        let signal = AbortSignal::new();
        let opts = CommandOptions {
            signal: Some(signal),
            timeout_ms: Some(1234),
            on_sent: None,
        };
        let channels = list_channels(&exec, Some(&opts))
            .await
            .expect("list_channels should succeed");
        assert_eq!(
            exec.voice_lines()[0],
            "channellist -topic -flags -voice -limits -icon -secondsempty -banners"
        );
        assert_eq!(channels.len(), 2);
        assert_eq!(channels[0].id, 5);
        assert_eq!(channels[0].parent_id, 2);
        assert_eq!(channels[0].order, 4);
        assert_eq!(channels[0].name, "Room");
        assert_eq!(channels[0].topic, "Hello");
        assert_eq!(channels[0].description, None);
        assert!(channels[0].is_default);
        assert!(channels[0].has_password);
        assert!(channels[0].is_permanent);
        assert!(channels[0].is_semi_permanent);
        assert_eq!(channels[0].codec, 4);
        assert_eq!(channels[0].codec_quality, 7);
        assert_eq!(channels[0].needed_talk_power, 9);
        assert_eq!(channels[0].icon_id, Some(2_766_950_830));
        assert_eq!(channels[0].max_clients, -1);
        assert_eq!(channels[0].max_family_clients, 30);
        assert_eq!(channels[0].total_clients, Some(0));
        assert_eq!(channels[0].total_family_clients, Some(0));
        assert_eq!(channels[0].needed_subscribe_power, Some(0));
        assert_eq!(channels[0].uid, "abc");
        assert_eq!(channels[1].icon_id, None);

        let empty = list_channels(&exec, None)
            .await
            .expect("1281 should map to empty list");
        assert!(empty.is_empty());

        let err = list_channels(&exec, None)
            .await
            .expect_err("non-1281 errors should propagate");
        assert!(err.is_server_error_code(ErrorCode::PermissionsClientInsufficient));

        let seen = exec.seen_options();
        assert_eq!(seen.len(), 3);
        assert_eq!(
            seen[0].as_ref().and_then(|o| o.timeout_ms),
            Some(1234),
            "CommandOptions timeout should be forwarded"
        );
        assert!(seen[0].as_ref().and_then(|o| o.signal.as_ref()).is_some());
        assert!(seen[1].is_none());
    }

    #[tokio::test]
    async fn create_channel_encodes_settings_passwords_and_cid_fallback_semantics() {
        let create = ChannelCreateProperties {
            name: "Main Room".into(),
            parent_id: Some(0), // 0 must be omitted
            topic: Some("Hi".into()),
            password: Some("secret".into()),
            codec: Some(Codec::OpusMusic),
            codec_quality: Some(8),
            is_permanent: Some(true),
            delete_delay_ms: Some(250), // positive <1s rounds up to 1s
            banner_url: Some("https://example.com/b.png".into()),
            banner_mode: Some(BannerMode::AdjustKeepAspect),
            ..ChannelCreateProperties::default()
        };
        let exec = FakeExec::new(vec![Ok(vec![HashMap::from([("cid".into(), "17".into())])])]);
        let cid = create_channel(&exec, &create, None)
            .await
            .expect("create_channel should return cid");
        assert_eq!(cid, 17);
        assert_eq!(
            exec.voice_lines(),
            vec![
                "channelcreate channel_name=Main\\sRoom channel_topic=Hi channel_password=5en6G6MezRroT3XKqkdPOmY\\/BfQ= channel_codec=5 channel_codec_quality=8 channel_flag_permanent=1 channel_delete_delay=1 channel_banner_gfx_url=https:\\/\\/example.com\\/b.png channel_banner_mode=2"
            ]
        );
        assert_eq!(
            exec.raw_lines(),
            vec![
                "channelcreate channel_name=Main\\sRoom channel_topic=Hi channel_password=secret channel_codec=5 channel_codec_quality=8 channel_flag_permanent=1 channel_delete_delay=1 channel_banner_gfx_url=https:\\/\\/example.com\\/b.png channel_banner_mode=2"
            ]
        );
        assert_eq!(
            exec.requests()[0].passwords,
            vec!["channel_password".to_string()]
        );

        // Non-zero parent_id is encoded as `cpid`.
        let sub = ChannelCreateProperties {
            name: "Sub".into(),
            parent_id: Some(12),
            ..ChannelCreateProperties::default()
        };
        let sub_exec = FakeExec::new(vec![Ok(vec![HashMap::from([("cid".into(), "18".into())])])]);
        assert_eq!(
            create_channel(&sub_exec, &sub, None)
                .await
                .expect("subchannel create should succeed"),
            18
        );
        assert_eq!(
            sub_exec.voice_lines(),
            vec!["channelcreate channel_name=Sub cpid=12"]
        );

        // JS parity: when `rows[0]` contains `"cid": ""`, return `0` directly without calling `list_channels`.
        let empty_cid_exec =
            FakeExec::new(vec![Ok(vec![HashMap::from([("cid".into(), "".into())])])]);
        assert_eq!(
            create_channel(
                &empty_cid_exec,
                &ChannelCreateProperties::new("EmptyCid"),
                None
            )
            .await
            .expect("present empty cid should resolve to 0"),
            0
        );
        assert_eq!(
            empty_cid_exec.voice_lines().len(),
            1,
            "cid=\"\" must not fall back to channellist"
        );

        // Missing `cid` key falls back to `list_channels` with the same `CommandOptions`.
        let opts = CommandOptions {
            signal: None,
            timeout_ms: Some(777),
            on_sent: None,
        };
        let fallback_exec = FakeExec::new(vec![
            Ok(vec![HashMap::from([("unrelated".into(), "1".into())])]),
            Ok(vec![
                HashMap::from([
                    ("cid".into(), "20".into()),
                    ("pid".into(), "99".into()),
                    ("channel_name".into(), "Recovered".into()),
                ]),
                HashMap::from([
                    ("cid".into(), "21".into()),
                    ("pid".into(), "12".into()),
                    ("channel_name".into(), "Recovered".into()),
                ]),
            ]),
        ]);
        let recovered_props = ChannelCreateProperties {
            name: "Recovered".into(),
            parent_id: Some(12),
            ..ChannelCreateProperties::default()
        };
        assert_eq!(
            create_channel(&fallback_exec, &recovered_props, Some(&opts))
                .await
                .expect("fallback recovery should match parent and name"),
            21
        );
        assert_eq!(
            fallback_exec.voice_lines(),
            vec![
                "channelcreate channel_name=Recovered cpid=12",
                "channellist -topic -flags -voice -limits -icon -secondsempty -banners",
            ]
        );
        assert_eq!(
            fallback_exec
                .seen_options()
                .iter()
                .map(|o| o.as_ref().and_then(|c| c.timeout_ms))
                .collect::<Vec<_>>(),
            vec![Some(777), Some(777)]
        );

        // Fallback with no match returns NoDataError("channelcreate", ...).
        let nodata_exec = FakeExec::new(vec![Ok(Vec::new()), Ok(Vec::new())]);
        let err = create_channel(&nodata_exec, &ChannelCreateProperties::new("Ghost"), None)
            .await
            .expect_err("unreported channel should fail with NoData");
        match err {
            Error::NoData(no_data) => {
                assert_eq!(no_data.command, "channelcreate");
                assert_eq!(
                    no_data.message,
                    "the server did not report the new channel \"Ghost\""
                );
            }
            other => panic!("expected NoData error, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn edit_channel_encodes_fields_password_clearing_and_options() {
        let exec = FakeExec::new(vec![Ok(Vec::new()), Ok(Vec::new()), Ok(Vec::new())]);
        let opts = CommandOptions {
            signal: None,
            timeout_ms: Some(450),
            on_sent: None,
        };

        let edit_clear = ChannelEditProperties {
            password: Some(String::new()),
            topic: Some(String::new()),
            banner_url: Some(String::new()),
            banner_mode: Some(BannerMode::NoAdjust),
            ..ChannelEditProperties::default()
        };
        edit_channel(&exec, 5, &edit_clear, Some(&opts))
            .await
            .expect("edit clear should succeed");

        let edit_secret = ChannelEditProperties {
            name: Some("Renamed".into()),
            password: Some("secret".into()),
            ..ChannelEditProperties::default()
        };
        edit_channel(&exec, 5, &edit_secret, None)
            .await
            .expect("edit secret should succeed");

        let edit_keep = ChannelEditProperties {
            name: Some("KeepPw".into()),
            ..ChannelEditProperties::default()
        };
        edit_channel(&exec, 5, &edit_keep, None)
            .await
            .expect("edit keep should succeed");

        assert_eq!(
            exec.voice_lines(),
            vec![
                "channeledit cid=5 channel_topic= channel_password= channel_banner_gfx_url= channel_banner_mode=0",
                "channeledit cid=5 channel_name=Renamed channel_password=5en6G6MezRroT3XKqkdPOmY\\/BfQ=",
                "channeledit cid=5 channel_name=KeepPw",
            ]
        );
        assert_eq!(
            exec.raw_lines()[1],
            "channeledit cid=5 channel_name=Renamed channel_password=secret"
        );
        assert!(
            exec.requests()
                .iter()
                .all(|req| req.passwords == vec!["channel_password".to_string()])
        );
        assert_eq!(
            exec.seen_options()[0].as_ref().and_then(|o| o.timeout_ms),
            Some(450)
        );
        assert!(exec.seen_options()[1].is_none());
    }

    #[tokio::test]
    async fn delete_move_find_and_get_channel_info_match_js_wire_and_errors() {
        let exec = FakeExec::new(vec![
            Ok(Vec::new()),
            Ok(Vec::new()),
            Ok(Vec::new()),
            Ok(Vec::new()),
            Ok(Vec::new()),
        ]);
        let opts = CommandOptions {
            signal: None,
            timeout_ms: Some(900),
            on_sent: None,
        };

        delete_channel(&exec, 5, true, Some(&opts))
            .await
            .expect("delete force=true should succeed");
        delete_channel(&exec, 5, false, None)
            .await
            .expect("delete force=false should succeed");
        move_channel(&exec, 5, 2, None, Some(&opts))
            .await
            .expect("move without order should succeed");
        move_channel(&exec, 5, 2, Some(0), None)
            .await
            .expect("move order=0 should succeed");
        move_channel(&exec, 5, 2, Some(9), None)
            .await
            .expect("move order=9 should succeed");

        assert_eq!(
            exec.voice_lines(),
            vec![
                "channeldelete cid=5 force=1",
                "channeldelete cid=5 force=0",
                "channelmove cid=5 cpid=2",
                "channelmove cid=5 cpid=2 order=0",
                "channelmove cid=5 cpid=2 order=9",
            ]
        );
        assert_eq!(
            exec.seen_options()[0].as_ref().and_then(|o| o.timeout_ms),
            Some(900)
        );
        assert_eq!(
            exec.seen_options()[2].as_ref().and_then(|o| o.timeout_ms),
            Some(900)
        );

        let find_exec = FakeExec::new(vec![
            Ok(vec![
                HashMap::from([
                    ("cid".into(), "4".into()),
                    ("channel_name".into(), "Main Hall".into()),
                ]),
                HashMap::from([
                    ("cid".into(), "9".into()),
                    ("channel_name".into(), "Hall 2".into()),
                ]),
            ]),
            Err(server_error(ErrorCode::ChannelInvalidID)),
            Err(server_error(ErrorCode::DatabaseEmptyResult)),
            Err(server_error(ErrorCode::PermissionsClientInsufficient)),
        ]);
        let matches = find_channels(&find_exec, "Main Hall", Some(&opts))
            .await
            .expect("find_channels should parse matches");
        assert_eq!(
            find_exec.voice_lines()[0],
            "channelfind pattern=Main\\sHall"
        );
        assert_eq!(
            matches,
            vec![
                ChannelMatch {
                    id: 4,
                    name: "Main Hall".into(),
                },
                ChannelMatch {
                    id: 9,
                    name: "Hall 2".into(),
                },
            ]
        );
        assert!(
            find_channels(&find_exec, "missing", None)
                .await
                .expect("768 should return empty list")
                .is_empty()
        );
        assert!(
            find_channels(&find_exec, "empty", None)
                .await
                .expect("1281 should return empty list")
                .is_empty()
        );
        let err = find_channels(&find_exec, "denied", None)
            .await
            .expect_err("2568 should propagate");
        assert!(err.is_server_error_code(ErrorCode::PermissionsClientInsufficient));
        assert_eq!(
            find_exec.seen_options()[0]
                .as_ref()
                .and_then(|o| o.timeout_ms),
            Some(900)
        );

        let info_exec = FakeExec::new(vec![
            Ok(vec![HashMap::from([
                ("pid".into(), "2".into()),
                ("channel_name".into(), "Room".into()),
                ("channel_description".into(), "Welcome".into()),
                ("channel_delete_delay".into(), "30".into()),
                (
                    "channel_filepath".into(),
                    "files/virtualserver_1/channel_42".into(),
                ),
            ])]),
            Ok(Vec::new()),
            Err(server_error(ErrorCode::DatabaseEmptyResult)),
        ]);
        let info = get_channel_info(&info_exec, 42, Some(&opts))
            .await
            .expect("get_channel_info should succeed");
        assert_eq!(info_exec.voice_lines()[0], "channelinfo cid=42");
        assert_eq!(info.id, 42);
        assert_eq!(info.parent_id, 2);
        assert_eq!(info.name, "Room");
        assert_eq!(info.description.as_deref(), Some("Welcome"));
        assert_eq!(info.delete_delay_ms, Some(30_000));
        assert_eq!(
            info.file_path.as_deref(),
            Some("files/virtualserver_1/channel_42")
        );
        assert_eq!(info.total_clients, None);
        assert_eq!(info.total_family_clients, None);
        assert_eq!(info.needed_subscribe_power, None);
        assert_eq!(
            info_exec.seen_options()[0]
                .as_ref()
                .and_then(|o| o.timeout_ms),
            Some(900)
        );

        let no_data = get_channel_info(&info_exec, 42, None)
            .await
            .expect_err("empty channelinfo should return NoData");
        assert!(matches!(no_data, Error::NoData(e) if e.command == "channelinfo"));

        let err_1281 = get_channel_info(&info_exec, 42, None)
            .await
            .expect_err("channelinfo must not swallow 1281");
        assert!(err_1281.is_server_error_code(ErrorCode::DatabaseEmptyResult));
    }
}
