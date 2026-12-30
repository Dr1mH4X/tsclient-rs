use std::collections::HashMap;
use std::fmt;
use std::str::FromStr;

use crate::core::command::{CommandRequest, ResponseSpec, encode_request, with_voice_response};

use super::errors::{MAX_COMMAND_LINE_BYTES, StreamError, StreamPayloadTooLargeError};
use super::types::{
    IceCandidate, PublishOptions, RawSignal, StreamAccessibility, StreamInfo, StreamSource,
    StreamTransport,
};

/// TeamSpeak 6 stream control command names (mirrors `teamspeak-js`'s `StreamCommandName`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum StreamCommandName {
    JoinStreamRequest,
    RequestStreamInfo,
    RespondJoinStreamRequest,
    SetupStream,
    StopStream,
    StreamSignaling,
}

impl StreamCommandName {
    pub const ALL: &'static [Self] = &[
        Self::JoinStreamRequest,
        Self::RequestStreamInfo,
        Self::RespondJoinStreamRequest,
        Self::SetupStream,
        Self::StopStream,
        Self::StreamSignaling,
    ];

    pub const fn as_str(self) -> &'static str {
        match self {
            Self::JoinStreamRequest => "joinstreamrequest",
            Self::RequestStreamInfo => "requeststreaminfo",
            Self::RespondJoinStreamRequest => "respondjoinstreamrequest",
            Self::SetupStream => "setupstream",
            Self::StopStream => "stopstream",
            Self::StreamSignaling => "streamsignaling",
        }
    }
}

impl fmt::Display for StreamCommandName {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

impl FromStr for StreamCommandName {
    type Err = ();

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s {
            "joinstreamrequest" => Ok(Self::JoinStreamRequest),
            "requeststreaminfo" => Ok(Self::RequestStreamInfo),
            "respondjoinstreamrequest" => Ok(Self::RespondJoinStreamRequest),
            "setupstream" => Ok(Self::SetupStream),
            "stopstream" => Ok(Self::StopStream),
            "streamsignaling" => Ok(Self::StreamSignaling),
            _ => Err(()),
        }
    }
}

/// TeamSpeak 6 stream notification names (mirrors `teamspeak-js`'s `StreamNotificationName`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum StreamNotificationName {
    JoinStreamRequest,
    RespondJoinStreamRequest,
    StreamClientJoined,
    StreamClientLeft,
    StreamInfo,
    StreamSignaling,
    StreamStarted,
    StreamStopped,
}

impl StreamNotificationName {
    pub const ALL: &'static [Self] = &[
        Self::JoinStreamRequest,
        Self::RespondJoinStreamRequest,
        Self::StreamClientJoined,
        Self::StreamClientLeft,
        Self::StreamInfo,
        Self::StreamSignaling,
        Self::StreamStarted,
        Self::StreamStopped,
    ];

    pub const fn as_str(self) -> &'static str {
        match self {
            Self::JoinStreamRequest => "notifyjoinstreamrequest",
            Self::RespondJoinStreamRequest => "notifyrespondjoinstreamrequest",
            Self::StreamClientJoined => "notifystreamclientjoined",
            Self::StreamClientLeft => "notifystreamclientleft",
            Self::StreamInfo => "notifystreaminfo",
            Self::StreamSignaling => "notifystreamsignaling",
            Self::StreamStarted => "notifystreamstarted",
            Self::StreamStopped => "notifystreamstopped",
        }
    }
}

impl fmt::Display for StreamNotificationName {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

impl FromStr for StreamNotificationName {
    type Err = ();

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s {
            "notifyjoinstreamrequest" => Ok(Self::JoinStreamRequest),
            "notifyrespondjoinstreamrequest" => Ok(Self::RespondJoinStreamRequest),
            "notifystreamclientjoined" => Ok(Self::StreamClientJoined),
            "notifystreamclientleft" => Ok(Self::StreamClientLeft),
            "notifystreaminfo" => Ok(Self::StreamInfo),
            "notifystreamsignaling" => Ok(Self::StreamSignaling),
            "notifystreamstarted" => Ok(Self::StreamStarted),
            "notifystreamstopped" => Ok(Self::StreamStopped),
            _ => Err(()),
        }
    }
}

/// Encode and validate a stream [`CommandRequest`]; rejects before sending when its escaped UTF-8
/// wire line exceeds [`MAX_COMMAND_LINE_BYTES`].
pub(crate) fn encode_checked_request(request: &CommandRequest) -> Result<String, StreamError> {
    let line = encode_request(request, |password| password.to_string())?;
    let size = line.len();
    if size > MAX_COMMAND_LINE_BYTES {
        return Err(StreamPayloadTooLargeError {
            command: request.command.clone(),
            size,
            limit: MAX_COMMAND_LINE_BYTES,
        }
        .into());
    }
    Ok(line)
}

/// Build `setupstream` with all 7 parameters the server requires, fixed P2P `mode=1`,
/// and correlated `notifystreamstarted` voice response spec.
pub(crate) fn setup_request(options: &PublishOptions) -> Result<CommandRequest, StreamError> {
    let Some(source) = options.source.known_wire_code() else {
        return Err(StreamError::InvalidOption(format!(
            "unknown stream source {:?}",
            options.source
        )));
    };
    let Some(accessibility) = options.accessibility.known_wire_code() else {
        return Err(StreamError::InvalidOption(format!(
            "unknown stream accessibility {:?}",
            options.accessibility
        )));
    };
    if options.bitrate > i32::MAX as u32 {
        return Err(StreamError::InvalidOption(
            "the bitrate must be an integer from 0 to 2147483647".to_string(),
        ));
    }

    let request = CommandRequest::new(StreamCommandName::SetupStream.as_str())
        .param("name", options.name.as_str())
        .param("type", source)
        .param("bitrate", options.bitrate)
        .param("accessibility", accessibility)
        .param("mode", 1u32)
        .param("viewer_limit", options.viewer_limit)
        .param("audio", options.audio);

    Ok(with_voice_response(
        request,
        ResponseSpec::correlated(
            &[StreamNotificationName::StreamStarted.as_str()],
            "return_code",
            None,
            false,
        ),
    ))
}

/// Build `joinstreamrequest` (`remove=false` joins, `remove=true` leaves or withdraws).
pub(crate) fn join_request(id: &str, streamer: i32, message: &str, remove: bool) -> CommandRequest {
    CommandRequest::new(StreamCommandName::JoinStreamRequest.as_str())
        .param("id", id)
        .param("clid", streamer)
        .param("msg", message)
        .param("is_remove", remove)
}

/// Build `respondjoinstreamrequest` (an empty `offer` is required when denying).
pub(crate) fn respond_request(
    id: &str,
    viewer: i32,
    message: &str,
    offer: &str,
    accept: bool,
) -> CommandRequest {
    CommandRequest::new(StreamCommandName::RespondJoinStreamRequest.as_str())
        .param("id", id)
        .param("clid", viewer)
        .param("msg", message)
        .param("offer", offer)
        .param("decision", accept)
}

/// Build `streamsignaling` (pass-through JSON signaling string).
pub(crate) fn signal_request(id: &str, peer: i32, json: &str) -> CommandRequest {
    CommandRequest::new(StreamCommandName::StreamSignaling.as_str())
        .param("id", id)
        .param("clid", peer)
        .param("json", json)
}

/// Build `stopstream`.
pub(crate) fn stop_request(id: &str, reason: u32) -> CommandRequest {
    CommandRequest::new(StreamCommandName::StopStream.as_str())
        .param("id", id)
        .param("reason", reason)
}

/// Build `requeststreaminfo`.
pub(crate) fn info_request(clid: i32) -> CommandRequest {
    CommandRequest::new(StreamCommandName::RequestStreamInfo.as_str()).param("clid", clid)
}

// ---- Signalling JSON --------------------------------------------------------

/// Encode custom signaling JSON text.
pub(crate) fn encode_signal(cmd: &str, args: &serde_json::Value) -> String {
    serde_json::json!({ "cmd": cmd, "args": args }).to_string()
}

/// Encode an SDP answer signal.
pub(crate) fn answer_json(sdp: &str) -> String {
    serde_json::json!({ "cmd": "answer", "args": { "answer": sdp } }).to_string()
}

/// Encode a renegotiation SDP offer signal.
pub(crate) fn offer_json(sdp: &str) -> String {
    serde_json::json!({ "cmd": "offer", "args": { "offer": sdp } }).to_string()
}

/// Encode an ICE candidate signal, always emitting `sdp`, `mid` (string or `null`), and `mLine` (number or `null`).
pub(crate) fn candidate_json(candidate: &IceCandidate) -> String {
    serde_json::json!({
        "cmd": "iceCandidate",
        "args": {
            "sdp": candidate.candidate,
            "mid": candidate.sdp_mid,
            "mLine": candidate.sdp_m_line_index,
        },
    })
    .to_string()
}

/// Classification of a `notifystreamsignaling` message.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ParsedSignal {
    Offer(String),
    Answer(String),
    Candidate(IceCandidate),
    Raw(RawSignal),
}

fn json_u16_strict(value: &serde_json::Value) -> Option<u16> {
    let serde_json::Value::Number(num) = value else {
        return None;
    };
    if num.to_string().starts_with('-') {
        return None;
    }
    if let Some(val) = num.as_u64() {
        return u16::try_from(val).ok();
    }
    let f = num.as_f64()?;
    if f.is_finite() && !f.is_sign_negative() && f.fract() == 0.0 && f <= f64::from(u16::MAX) {
        Some(f as u16)
    } else {
        None
    }
}

/// Parse the `json` field of `notifystreamsignaling`; unrecognized or non-JSON input passes through as [`RawSignal`].
pub fn parse_signal(json: &str) -> ParsedSignal {
    let Ok(parsed) = serde_json::from_str::<serde_json::Value>(json) else {
        return ParsedSignal::Raw(RawSignal {
            cmd: String::new(),
            args: None,
            json: json.to_string(),
        });
    };
    let Some(obj) = parsed.as_object() else {
        return ParsedSignal::Raw(RawSignal {
            cmd: String::new(),
            args: Some(parsed),
            json: json.to_string(),
        });
    };
    let Some(cmd) = obj.get("cmd").and_then(serde_json::Value::as_str) else {
        return ParsedSignal::Raw(RawSignal {
            cmd: String::new(),
            args: Some(parsed),
            json: json.to_string(),
        });
    };
    let args = obj.get("args");
    let make_raw = || {
        ParsedSignal::Raw(RawSignal {
            cmd: cmd.to_string(),
            args: args.cloned(),
            json: json.to_string(),
        })
    };

    match cmd {
        "answer" => args
            .and_then(serde_json::Value::as_object)
            .and_then(|map| map.get("answer").and_then(serde_json::Value::as_str))
            .map(|sdp| ParsedSignal::Answer(sdp.to_string()))
            .unwrap_or_else(make_raw),
        "offer" | "reconnectOffer" => match args {
            Some(serde_json::Value::String(sdp)) => ParsedSignal::Offer(sdp.clone()),
            Some(serde_json::Value::Object(map)) => map
                .get("offer")
                .and_then(serde_json::Value::as_str)
                .or_else(|| map.get("sdp").and_then(serde_json::Value::as_str))
                .map(|sdp| ParsedSignal::Offer(sdp.to_string()))
                .unwrap_or_else(make_raw),
            _ => make_raw(),
        },
        "iceCandidate" => {
            let Some(map) = args.and_then(serde_json::Value::as_object) else {
                return make_raw();
            };
            let Some(sdp) = map.get("sdp").and_then(serde_json::Value::as_str) else {
                return make_raw();
            };
            let sdp_mid = map
                .get("mid")
                .and_then(serde_json::Value::as_str)
                .map(ToOwned::to_owned);
            let sdp_m_line_index = map.get("mLine").and_then(json_u16_strict);
            ParsedSignal::Candidate(IceCandidate {
                candidate: sdp.to_string(),
                sdp_mid,
                sdp_m_line_index,
            })
        }
        _ => make_raw(),
    }
}

// ---- Notifications ----------------------------------------------------------

fn parse_wire_i64(raw: Option<&String>) -> Option<i64> {
    let s = raw?;
    let digits = s.strip_prefix('-').unwrap_or(s);
    if digits.is_empty() || digits.len() > 15 || !digits.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    s.parse::<i64>().ok()
}

fn parse_wire_u32(raw: Option<&String>, max_digits: Option<usize>) -> Option<u32> {
    let s = raw?;
    if s.is_empty()
        || max_digits.is_some_and(|max| s.len() > max)
        || !s.bytes().all(|b| b.is_ascii_digit())
    {
        return None;
    }
    s.parse::<u32>().ok()
}

fn parse_uint16_clid(raw: Option<&String>) -> Option<i32> {
    let s = raw?;
    if s.is_empty() || !s.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    s.parse::<u16>().ok().map(i32::from)
}

/// Build [`StreamInfo`] from `notifystreamstarted` or `notifystreaminfo` parameters and merge with known info.
/// Returns `None` for an empty `notifystreaminfo` response without an `id`.
pub(crate) fn stream_info_from(
    params: &HashMap<String, String>,
    known: Option<&StreamInfo>,
) -> Option<StreamInfo> {
    let id = params.get("id")?;
    if id.is_empty() {
        return None;
    }

    let source_code = parse_wire_u32(params.get("type"), Some(15));
    let access_code = parse_wire_u32(
        params.get("accessibility").or_else(|| params.get("access")),
        Some(15),
    );
    let mode_code = parse_wire_u32(params.get("mode"), Some(15));
    let bitrate = parse_wire_i64(params.get("bitrate"));
    let viewer_limit = parse_wire_i64(params.get("viewer_limit"));
    let viewers = parse_wire_i64(params.get("viewer"));
    let clid = parse_uint16_clid(params.get("clid"));

    let client_id = match clid {
        Some(c) if c != 0 => c,
        _ => known.map_or(0, |info| info.client_id),
    };

    Some(StreamInfo {
        id: id.clone(),
        client_id,
        name: params
            .get("name")
            .cloned()
            .or_else(|| known.map(|info| info.name.clone()))
            .unwrap_or_default(),
        source: source_code
            .map(StreamSource::from_wire)
            .or_else(|| known.and_then(|info| info.source)),
        audio: match params.get("audio") {
            Some(v) => v == "1",
            None => known.is_some_and(|info| info.audio),
        },
        bitrate: bitrate.or_else(|| known.and_then(|info| info.bitrate)),
        accessibility: access_code
            .map(StreamAccessibility::from_wire)
            .or_else(|| known.and_then(|info| info.accessibility)),
        transport: match mode_code {
            Some(code) => StreamTransport::from_wire(code),
            None => known.and_then(|info| info.transport),
        },
        viewer_limit: viewer_limit.or_else(|| known.and_then(|info| info.viewer_limit)),
        viewers: viewers.or_else(|| known.and_then(|info| info.viewers)),
    })
}

/// Read a client ID field from notification parameters; `0` when missing or invalid.
pub(crate) fn client_of(params: &HashMap<String, String>, key: &str) -> i32 {
    parse_uint16_clid(params.get(key)).unwrap_or(0)
}

/// Read the stop reason code from `notifystreamstopped`; `0` when missing or out of range.
pub(crate) fn reason_of(params: &HashMap<String, String>) -> u32 {
    parse_wire_u32(params.get("reason"), None).unwrap_or(0)
}

/// Whether the SDP text has an audio media section (matching JS `/^m=audio[ \t]/m`).
pub fn has_audio_section(sdp: &str) -> bool {
    sdp.split(['\n', '\r', '\u{2028}', '\u{2029}'])
        .any(|line| line.starts_with("m=audio ") || line.starts_with("m=audio\t"))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn params(pairs: &[(&str, &str)]) -> HashMap<String, String> {
        pairs
            .iter()
            .map(|(k, v)| ((*k).to_string(), (*v).to_string()))
            .collect()
    }

    #[test]
    fn setup_command_includes_all_seven_parameters_in_p2p_mode_and_voice_response() {
        let req = setup_request(&PublishOptions::new("Screen Demo")).expect("build setup");
        let spec = crate::core::command::get_voice_response(&req).expect("voice response spec");
        assert_eq!(
            spec,
            &ResponseSpec::correlated(
                &[StreamNotificationName::StreamStarted.as_str()],
                "return_code",
                None,
                false,
            )
        );
        let cmd = encode_checked_request(&req).expect("encode setup");
        assert_eq!(
            cmd,
            "setupstream name=Screen\\sDemo type=2 bitrate=1500000 accessibility=1 mode=1 viewer_limit=0 audio=0"
        );
    }

    #[test]
    fn join_respond_signal_stop_and_info_commands_match_wire_format() {
        let join_req = join_request("stream-1", 42, "hello world", false);
        assert!(crate::core::command::get_voice_response(&join_req).is_none());
        assert_eq!(
            encode_checked_request(&join_req).unwrap(),
            "joinstreamrequest id=stream-1 clid=42 msg=hello\\sworld is_remove=0"
        );
        assert_eq!(
            encode_checked_request(&join_request("stream-1", 42, "", true)).unwrap(),
            "joinstreamrequest id=stream-1 clid=42 msg= is_remove=1"
        );
        let deny_req = respond_request("stream-1", 9, "no", "", false);
        assert!(crate::core::command::get_voice_response(&deny_req).is_none());
        assert_eq!(
            encode_checked_request(&deny_req).unwrap(),
            "respondjoinstreamrequest id=stream-1 clid=9 msg=no offer= decision=0"
        );
        let sig_req = signal_request("stream-1", 9, r#"{"cmd":"answer"}"#);
        assert!(crate::core::command::get_voice_response(&sig_req).is_none());
        assert_eq!(
            encode_checked_request(&sig_req).unwrap(),
            r#"streamsignaling id=stream-1 clid=9 json={"cmd":"answer"}"#
        );
        let stop_req = stop_request("stream-1", 7);
        assert!(crate::core::command::get_voice_response(&stop_req).is_none());
        assert_eq!(
            encode_checked_request(&stop_req).unwrap(),
            "stopstream id=stream-1 reason=7"
        );
        let info_req = info_request(12);
        assert!(crate::core::command::get_voice_response(&info_req).is_none());
        assert_eq!(
            encode_checked_request(&info_req).unwrap(),
            "requeststreaminfo clid=12"
        );
    }

    #[test]
    fn command_line_limit_counts_escaped_utf8_bytes() {
        let ok_offer = "a".repeat(4_000);
        assert!(encode_checked_request(&respond_request("id", 2, "", &ok_offer, true)).is_ok());

        let too_many_spaces = " ".repeat(5_000);
        let err = encode_checked_request(&respond_request("id", 2, "", &too_many_spaces, true))
            .unwrap_err();
        match err {
            StreamError::PayloadTooLarge(e) => {
                assert_eq!(e.command, "respondjoinstreamrequest");
                assert_eq!(e.limit, MAX_COMMAND_LINE_BYTES);
                assert!(e.size > MAX_COMMAND_LINE_BYTES);
            }
            other => panic!("expected PayloadTooLarge, got {other:?}"),
        }

        let utf8 = "日".repeat(3_100);
        assert!(matches!(
            encode_checked_request(&respond_request("id", 2, "", &utf8, true)),
            Err(StreamError::PayloadTooLarge(_))
        ));
    }

    #[test]
    fn stream_protocol_name_tables_round_trip() {
        assert_eq!(StreamCommandName::ALL.len(), 6);
        for &cmd in StreamCommandName::ALL {
            assert_eq!(StreamCommandName::from_str(cmd.as_str()), Ok(cmd));
            assert_eq!(cmd.to_string(), cmd.as_str());
        }
        assert_eq!(StreamNotificationName::ALL.len(), 8);
        for &notif in StreamNotificationName::ALL {
            assert_eq!(StreamNotificationName::from_str(notif.as_str()), Ok(notif));
            assert_eq!(notif.to_string(), notif.as_str());
        }
    }

    #[test]
    fn candidate_json_always_emits_mid_and_mline_keys_including_nulls() {
        let bare = candidate_json(&IceCandidate {
            candidate: "candidate:1".to_string(),
            sdp_mid: None,
            sdp_m_line_index: None,
        });
        let bare_val: serde_json::Value = serde_json::from_str(&bare).unwrap();
        let bare_args = bare_val["args"].as_object().unwrap();
        assert_eq!(
            bare_args.get("sdp").and_then(|v| v.as_str()),
            Some("candidate:1")
        );
        assert_eq!(bare_args.get("mid"), Some(&serde_json::Value::Null));
        assert_eq!(bare_args.get("mLine"), Some(&serde_json::Value::Null));

        let mid_only = candidate_json(&IceCandidate {
            candidate: "candidate:2".to_string(),
            sdp_mid: Some("0".to_string()),
            sdp_m_line_index: None,
        });
        let mid_args = serde_json::from_str::<serde_json::Value>(&mid_only).unwrap()["args"]
            .as_object()
            .unwrap()
            .clone();
        assert_eq!(mid_args.get("mid").and_then(|v| v.as_str()), Some("0"));
        assert_eq!(mid_args.get("mLine"), Some(&serde_json::Value::Null));

        let mline_only = candidate_json(&IceCandidate {
            candidate: "candidate:3".to_string(),
            sdp_mid: None,
            sdp_m_line_index: Some(1),
        });
        let mline_args = serde_json::from_str::<serde_json::Value>(&mline_only).unwrap()["args"]
            .as_object()
            .unwrap()
            .clone();
        assert_eq!(mline_args.get("mid"), Some(&serde_json::Value::Null));
        assert_eq!(mline_args.get("mLine").and_then(|v| v.as_u64()), Some(1));

        let full = IceCandidate {
            candidate: "candidate:4".to_string(),
            sdp_mid: Some("video".to_string()),
            sdp_m_line_index: Some(0),
        };
        assert_eq!(
            parse_signal(&candidate_json(&full)),
            ParsedSignal::Candidate(full)
        );
    }

    #[test]
    fn parse_signal_matches_strict_js_wire_rules() {
        assert_eq!(
            parse_signal(r#"{"cmd":"answer","args":{"answer":"v=0\r\n"}}"#),
            ParsedSignal::Answer("v=0\r\n".to_string())
        );
        // JS does not fall back to args.sdp for answer.
        for raw_answer in [
            r#"{"cmd":"answer","args":{"sdp":"v=0\r\n"}}"#,
            r#"{"cmd":"answer","args":{"answer":null,"sdp":"v=0\r\n"}}"#,
            r#"{"cmd":"answer","args":"v=0"}"#,
        ] {
            assert!(
                matches!(
                    parse_signal(raw_answer),
                    ParsedSignal::Raw(RawSignal { cmd, .. }) if cmd == "answer"
                ),
                "expected Raw for {raw_answer}"
            );
        }

        for raw_offer in [
            r#"{"cmd":"offer","args":"sdp-1"}"#,
            r#"{"cmd":"offer","args":{"offer":"sdp-1"}}"#,
            r#"{"cmd":"reconnectOffer","args":{"sdp":"sdp-1"}}"#,
        ] {
            assert_eq!(
                parse_signal(raw_offer),
                ParsedSignal::Offer("sdp-1".to_string())
            );
        }

        assert_eq!(
            parse_signal(
                r#"{"cmd":"iceCandidate","args":{"sdp":"candidate:1","mid":"0","mLine":0}}"#
            ),
            ParsedSignal::Candidate(IceCandidate {
                candidate: "candidate:1".to_string(),
                sdp_mid: Some("0".to_string()),
                sdp_m_line_index: Some(0),
            })
        );
        // Integral float mLine (e.g. 1.0) is accepted, non-string mid and string mLine become None.
        assert_eq!(
            parse_signal(
                r#"{"cmd":"iceCandidate","args":{"sdp":"candidate:2","mid":1,"mLine":1.0}}"#
            ),
            ParsedSignal::Candidate(IceCandidate {
                candidate: "candidate:2".to_string(),
                sdp_mid: None,
                sdp_m_line_index: Some(1),
            })
        );
        assert_eq!(
            parse_signal(
                r#"{"cmd":"iceCandidate","args":{"sdp":"candidate:3","mid":null,"sdpMid":"video","mLine":"65535","sdpMLineIndex":1}}"#
            ),
            ParsedSignal::Candidate(IceCandidate {
                candidate: "candidate:3".to_string(),
                sdp_mid: None,
                sdp_m_line_index: None,
            })
        );
        // Non-sdp candidate alias falls through to Raw.
        assert!(matches!(
            parse_signal(r#"{"cmd":"iceCandidate","args":{"candidate":"candidate:x","sdpMid":"0"}}"#),
            ParsedSignal::Raw(RawSignal { cmd, .. }) if cmd == "iceCandidate"
        ));

        for invalid_mline in [
            "65536",
            "-1",
            "-0",
            "-0.0",
            "1.5",
            r#""0""#,
            r#""65535""#,
            r#""-1""#,
            r#""abc""#,
        ] {
            let line =
                format!(r#"{{"cmd":"iceCandidate","args":{{"sdp":"c","mLine":{invalid_mline}}}}}"#);
            match parse_signal(&line) {
                ParsedSignal::Candidate(c) => {
                    assert_eq!(c.sdp_m_line_index, None, "for {invalid_mline}")
                }
                other => panic!("expected Candidate, got {other:?}"),
            }
        }

        assert!(matches!(
            parse_signal(r#"{"cmd":"iceCandidate","args":{"mid":"0","mLine":0}}"#),
            ParsedSignal::Raw(RawSignal { cmd, .. }) if cmd == "iceCandidate"
        ));

        match parse_signal("not-json") {
            ParsedSignal::Raw(r) => {
                assert_eq!(r.cmd, "");
                assert!(r.args.is_none());
                assert_eq!(r.json, "not-json");
            }
            other => panic!("expected Raw, got {other:?}"),
        }
    }

    #[test]
    fn stream_info_from_merges_and_validates_wire_numbers() {
        let started = stream_info_from(
            &params(&[
                ("id", "u-1"),
                ("clid", "5"),
                ("name", "Demo"),
                ("type", "3"),
                ("audio", "1"),
                ("bitrate", "1500000"),
                ("access", "3"),
                ("mode", "1"),
                ("viewer_limit", "4"),
            ]),
            None,
        )
        .expect("started info");
        assert_eq!(started.source, Some(StreamSource::Window));
        assert_eq!(started.accessibility, Some(StreamAccessibility::Private));
        assert_eq!(started.transport, Some(StreamTransport::P2p));
        assert!(started.audio);

        let updated = stream_info_from(&params(&[("id", "u-1"), ("viewer", "2")]), Some(&started))
            .expect("merged info");
        assert_eq!(updated.viewers, Some(2));
        assert_eq!(updated.name, "Demo");
        assert_eq!(updated.client_id, 5);
        assert_eq!(updated.transport, Some(StreamTransport::P2p));

        let mode_zero = stream_info_from(&params(&[("id", "u-1"), ("mode", "0")]), Some(&started))
            .expect("mode=0 becomes Unknown(0)");
        assert_eq!(mode_zero.transport, Some(StreamTransport::Unknown(0)));
        assert_eq!(mode_zero.name, "Demo");

        let unknown = stream_info_from(
            &params(&[
                ("id", "a"),
                ("type", "4294967295"),
                ("accessibility", "4294967295"),
                ("mode", "2"),
            ]),
            None,
        )
        .expect("unknown wire values");
        assert_eq!(unknown.source, Some(StreamSource::Unknown(4_294_967_295)));
        assert_eq!(
            unknown.accessibility,
            Some(StreamAccessibility::Unknown(4_294_967_295))
        );
        assert_eq!(unknown.transport, Some(StreamTransport::Unknown(2)));

        for bad in [
            "4294967296",
            "-1",
            "+1",
            "1.5",
            "",
            "1234567890123456",
            "0x1",
        ] {
            let info = stream_info_from(
                &params(&[
                    ("id", "a"),
                    ("type", bad),
                    ("accessibility", bad),
                    ("mode", bad),
                ]),
                None,
            )
            .unwrap();
            assert_eq!(info.source, None, "bad={bad}");
            assert_eq!(info.accessibility, None, "bad={bad}");
            assert_eq!(info.transport, None, "bad={bad}");
        }

        assert!(stream_info_from(&params(&[("return_code", "4")]), None).is_none());
        assert!(stream_info_from(&params(&[("id", "")]), None).is_none());
        assert_eq!(reason_of(&params(&[("reason", "0000000000000000007")])), 7);
        assert_eq!(reason_of(&params(&[("reason", "4294967296")])), 0);
    }

    #[test]
    fn has_audio_section_detects_m_audio_line() {
        assert!(has_audio_section(
            "v=0\r\nm=audio 9 UDP/TLS/RTP/SAVPF 111\r\nm=video 9"
        ));
        assert!(has_audio_section("v=0\rm=audio 9"));
        assert!(has_audio_section("m=audio\t9"));
        assert!(!has_audio_section("v=0\r\nm=video 9 UDP/TLS/RTP/SAVPF 96"));
        assert!(!has_audio_section("a=mid:m=audio 9"));
    }
}
