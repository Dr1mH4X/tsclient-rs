use crate::core::types::Patch;

use super::*;

fn row(values: &[(&str, &str)]) -> HashMap<String, String> {
    values
        .iter()
        .map(|(key, value)| ((*key).to_string(), (*value).to_string()))
        .collect()
}

fn tree_row(channel: u64, parent: u64, order: u64) -> HashMap<String, String> {
    row(&[
        ("cid", &channel.to_string()),
        ("cpid", &parent.to_string()),
        ("channel_order", &order.to_string()),
        ("channel_name", &format!("c{channel}")),
    ])
}

fn tree_from(rows: &[(u64, u64, u64)]) -> ViewStore {
    let mut view = ViewStore::default();
    view.reset();
    for &(channel, parent, order) in rows {
        view.collect_channel(parse_channel(&tree_row(channel, parent, order)).unwrap());
    }
    view.finish();
    view
}

fn start_tree() -> ViewStore {
    tree_from(&[
        (2, 0, 1),
        (1, 0, 0),
        (5, 2, 0),
        (6, 2, 5),
        (7, 2, 6),
        (3, 0, 2),
        (4, 0, 3),
    ])
}

fn shape(view: &ViewStore) -> Vec<String> {
    view.channels()
        .iter()
        .map(|c| format!("{}<{}:{}", c.id, c.parent_id, c.order))
        .collect()
}

fn created(channel: u64, parent: u64, order: Option<u64>) -> HashMap<String, String> {
    let mut params = row(&[
        ("cid", &channel.to_string()),
        ("cpid", &parent.to_string()),
        ("channel_name", &format!("c{channel}")),
        ("invokerid", "1"),
    ]);
    if let Some(order) = order {
        params.insert("channel_order".into(), order.to_string());
    }
    params
}

fn moved(channel: u64, parent: u64, order: u64) -> HashMap<String, String> {
    row(&[
        ("cid", &channel.to_string()),
        ("cpid", &parent.to_string()),
        ("order", &order.to_string()),
        ("reasonid", "1"),
        ("invokerid", "1"),
    ])
}

fn apply(view: &mut ViewStore, name: &str, params: HashMap<String, String>) {
    apply_channel_notification(name, &params, view);
}

#[test]
fn channellist_row_keeps_tree_order_topic_and_public_flags() {
    let channel = parse_channel(&row(&[
        ("cid", "42"),
        ("pid", "1"),
        ("channel_order", "17"),
        ("channel_name", "Lobby Room"),
        ("channel_topic", "A|B"),
        ("channel_flag_password", "1"),
        ("channel_maxclients", "25"),
        ("channel_flag_maxclients_unlimited", "0"),
        ("channel_codec", "5"),
    ]))
    .expect("channel");

    assert_eq!(channel.id, 42);
    assert_eq!(channel.parent_id, 1);
    assert_eq!(channel.order, 17);
    assert_eq!(channel.name, "Lobby Room");
    assert_eq!(channel.topic.as_deref(), Some("A|B"));
    assert_eq!(channel.description, None);
    assert_eq!(channel.password_protected, Some(true));
    assert_eq!(channel.max_clients, Some(25));
    assert_eq!(channel.is_max_clients_unlimited, Some(false));
    assert_eq!(channel.codec, Some(5));

    let info = parse_channel_info(
        42,
        &row(&[
            ("pid", "1"),
            ("channel_order", "17"),
            ("channel_name", "Lobby Room"),
            ("channel_topic", "A|B"),
            ("channel_description", "Full Description"),
        ]),
    );
    assert_eq!(info.id, 42);
    assert_eq!(info.parent_id, 1);
    assert_eq!(info.name, "Lobby Room");
    assert_eq!(info.topic.as_deref(), Some("A|B"));
    assert_eq!(info.description.as_deref(), Some("Full Description"));
}

#[test]
fn view_lifecycle_status_revision_and_loading_silence() {
    let mut view = ViewStore::default();
    assert_eq!(view.status(), ViewStatus::Empty);
    assert_eq!(view.revision(), 0);
    assert_eq!(view.announce(), None);

    view.reset();
    assert_eq!(view.status(), ViewStatus::Loading);
    assert!(view.revision() > 0);
    // announce() must be silent during Loading.
    assert_eq!(view.announce(), None);

    view.collect_channel(parse_channel(&tree_row(1, 0, 0)).unwrap());
    // The channel tree is not exposed before the welcome stream finishes.
    assert!(view.channels().is_empty());
    assert_eq!(view.announce(), None);

    view.enter_client(parse_client(&row(&[("clid", "5"), ("ctid", "1")])).unwrap());
    assert_eq!(view.announce(), None);

    let ready_rev = view.finish().expect("finish produces revision");
    assert_eq!(view.status(), ViewStatus::Live);
    assert_eq!(view.revision(), ready_rev);
    assert_eq!(view.channels().len(), 1);
    // finish() has caught up with announced, so announce() now returns None.
    assert_eq!(view.announce(), None);
    // A repeated finish returns None.
    assert_eq!(view.finish(), None);

    // Changing the roster while Live advances the revision and can announce.
    view.enter_client(parse_client(&row(&[("clid", "6"), ("ctid", "1")])).unwrap());
    let changed_rev = view.announce().expect("viewChanged revision");
    assert!(changed_rev > ready_rev);
    assert_eq!(view.announce(), None);

    // A disconnect switches to Stale, keeps the last data, and can still announce.
    view.end(None);
    assert_eq!(view.status(), ViewStatus::Stale);
    assert_eq!(view.channels().len(), 1);
    assert_eq!(view.clients().len(), 2);
    let stale_rev = view.announce().expect("stale viewChanged");
    assert!(stale_rev > changed_rev);

    // The next connect resets, the revision keeps increasing, data clears, and silence returns.
    view.reset();
    assert_eq!(view.status(), ViewStatus::Loading);
    assert!(view.revision() > stale_rev);
    assert!(view.channels().is_empty());
    assert!(view.clients().is_empty());
    assert_eq!(view.announce(), None);
}

#[test]
fn channel_events_wait_for_live_and_default_missing_parent() {
    let r = row(&[("cid", "42"), ("channel_name", "Lobby")]);
    let mut view = ViewStore::default();
    view.reset();
    assert!(!apply_channel_notification(
        "notifychannelcreated",
        &r,
        &mut view
    ));
    assert!(view.channels().is_empty());

    view.finish();
    assert!(apply_channel_notification(
        "notifychannelcreated",
        &r,
        &mut view
    ));
    let channels = view.channels();
    assert_eq!(channels.len(), 1);
    assert_eq!((channels[0].id, channels[0].parent_id), (42, 0));
    assert_eq!(channels[0].password_protected, Some(false));
    assert_eq!(channels[0].is_max_clients_unlimited, Some(true));
    assert_eq!(channels[0].codec, Some(4));
    assert_eq!(channels[0].icon_id, None);
    assert!(view.inconsistent());
}

#[test]
fn tree_from_orders_siblings_by_predecessor_whatever_order_the_rows_come_in() {
    let tree = start_tree();
    assert_eq!(
        shape(&tree),
        [
            "1<0:0", "2<0:1", "5<2:0", "6<2:5", "7<2:6", "3<0:2", "4<0:3"
        ]
    );
    assert!(!tree.inconsistent());
    assert_eq!(
        tree.path(6).iter().map(|c| c.id).collect::<Vec<_>>(),
        vec![2, 6]
    );
    assert!(tree.path(99).is_empty());
    assert_eq!(
        tree.children(2).iter().map(|c| c.id).collect::<Vec<_>>(),
        vec![5, 6, 7]
    );
}

#[test]
fn tree_from_orders_a_long_chain_of_siblings_without_recursing() {
    let rows: Vec<(u64, u64, u64)> = (0..50_000u64).rev().map(|i| (i + 1, 0, i)).collect();
    let tree = tree_from(&rows);
    assert!(!tree.inconsistent());
    let ids: Vec<u64> = tree.channels().iter().map(|c| c.id).collect();
    assert_eq!(ids, (1..=50_000u64).collect::<Vec<_>>());
}

#[test]
fn tree_from_keeps_what_cannot_be_a_tree_and_says_so() {
    let bad = tree_from(&[(1, 0, 9), (2, 8, 0), (3, 4, 0), (4, 3, 0)]);
    assert!(bad.inconsistent());
    let channels = bad.channels();
    assert_eq!(channels.len(), 4);
    assert_eq!(bad.channel(3).unwrap().parent_id, 0);
    assert_eq!(bad.channel(4).unwrap().parent_id, 3);
    assert!(tree_from(&[(1, 0, 0), (1, 0, 0)]).inconsistent());
    assert!(tree_from(&[(1, 0, 0), (2, 0, 0)]).inconsistent());
}

#[test]
fn tree_applies_each_server_operation_like_js() {
    let edited_order = |channel: u64, order: u64| {
        row(&[
            ("cid", &channel.to_string()),
            ("reasonid", "10"),
            ("invokerid", "1"),
            ("channel_order", &order.to_string()),
        ])
    };
    type Case = (
        &'static str,
        &'static str,
        HashMap<String, String>,
        Vec<&'static str>,
    );
    let cases: Vec<Case> = vec![
        (
            "create after last",
            "notifychannelcreated",
            created(8, 0, Some(4)),
            vec![
                "1<0:0", "2<0:1", "5<2:0", "6<2:5", "7<2:6", "3<0:2", "4<0:3", "8<0:4",
            ],
        ),
        (
            "create after 1",
            "notifychannelcreated",
            created(9, 0, Some(1)),
            vec![
                "1<0:0", "9<0:1", "2<0:9", "5<2:0", "6<2:5", "7<2:6", "3<0:2", "4<0:3",
            ],
        ),
        (
            "create first",
            "notifychannelcreated",
            created(10, 0, Some(0)),
            vec![
                "10<0:0", "1<0:10", "2<0:1", "5<2:0", "6<2:5", "7<2:6", "3<0:2", "4<0:3",
            ],
        ),
        (
            "create under parent",
            "notifychannelcreated",
            created(11, 4, Some(0)),
            vec![
                "1<0:0", "2<0:1", "5<2:0", "6<2:5", "7<2:6", "3<0:2", "4<0:3", "11<4:0",
            ],
        ),
        (
            "move to another parent",
            "notifychannelmoved",
            moved(5, 0, 3),
            vec![
                "1<0:0", "2<0:1", "6<2:0", "7<2:6", "3<0:2", "5<0:3", "4<0:5",
            ],
        ),
        (
            "move with children",
            "notifychannelmoved",
            moved(2, 4, 0),
            vec![
                "1<0:0", "3<0:1", "4<0:3", "2<4:0", "5<2:0", "6<2:5", "7<2:6",
            ],
        ),
        (
            "edit order within parent",
            "notifychanneledited",
            edited_order(1, 3),
            vec![
                "2<0:0", "5<2:0", "6<2:5", "7<2:6", "3<0:2", "1<0:3", "4<0:1",
            ],
        ),
        (
            "edit order to first",
            "notifychanneledited",
            edited_order(4, 0),
            vec![
                "4<0:0", "1<0:4", "2<0:1", "5<2:0", "6<2:5", "7<2:6", "3<0:2",
            ],
        ),
        (
            "delete middle",
            "notifychanneldeleted",
            row(&[("cid", "6")]),
            vec!["1<0:0", "2<0:1", "5<2:0", "7<2:5", "3<0:2", "4<0:3"],
        ),
        (
            "delete first",
            "notifychanneldeleted",
            row(&[("cid", "1")]),
            vec!["2<0:0", "5<2:0", "6<2:5", "7<2:6", "3<0:2", "4<0:3"],
        ),
    ];
    for (case, name, params, expected) in cases {
        let mut tree = start_tree();
        apply(&mut tree, name, params);
        assert_eq!(shape(&tree), expected, "{case}");
        assert!(!tree.inconsistent(), "{case}");
    }
}

#[test]
fn tree_keeps_unplaceable_and_removes_orphans() {
    let mut bad_order = start_tree();
    apply(&mut bad_order, "notifychannelmoved", moved(5, 4, 99));
    assert_eq!(
        shape(&bad_order),
        [
            "1<0:0", "2<0:1", "6<2:0", "7<2:6", "3<0:2", "4<0:3", "5<4:0"
        ]
    );
    assert!(bad_order.inconsistent());

    let mut looped = start_tree();
    apply(&mut looped, "notifychannelmoved", moved(2, 6, 0));
    assert!(looped.inconsistent());
    assert_eq!(looped.channel(2).unwrap().parent_id, 0);

    let mut orphans = start_tree();
    apply(&mut orphans, "notifychanneldeleted", row(&[("cid", "2")]));
    assert!(orphans.inconsistent());
    assert!(orphans.channel(5).is_none());
    assert_eq!(orphans.channels().len(), 3);
}

#[test]
fn unsubscribing_drops_channel_clients_but_keeps_self() {
    let mut view = ViewStore::default();
    view.reset();
    view.set_self_id(1);
    for (id, channel) in [(1, 5), (2, 5), (3, 6)] {
        view.enter_client(
            parse_client(&row(&[
                ("clid", &id.to_string()),
                ("cid", &channel.to_string()),
                ("client_nickname", &format!("n{id}")),
                ("client_unique_identifier", &format!("u{id}")),
            ]))
            .unwrap(),
        );
    }
    assert!(view.drop_channel(5));
    let ids: Vec<i32> = view.clients().iter().map(|c| c.id).collect();
    assert_eq!(ids, [1, 3]);
    assert_eq!(
        view.clients_in(5).iter().map(|c| c.id).collect::<Vec<_>>(),
        [1]
    );
    assert!(!view.drop_channel(5));
}

#[test]
fn parse_client_all_fields_and_clear_semantics() {
    let full = parse_client(&row(&[
        ("clid", "40"),
        ("ctid", "3"),
        ("client_nickname", "Alice"),
        ("client_type", "0"),
        ("client_database_id", "12"),
        ("client_unique_identifier", "uid40"),
        ("client_servergroups", "6,8,bad"),
        ("client_away", "1"),
        ("client_away_message", "brb"),
        ("client_is_recording", "1"),
        ("client_is_talker", "0"),
        ("client_channel_group_id", "8"),
        ("client_channel_group_inherited_channel_id", "2"),
        ("client_created", "1700000000"),
        ("client_lastconnected", "1700001000000"),
        ("client_idle_time", "4500"),
        ("client_input_muted", "1"),
        ("client_output_muted", "0"),
        ("client_outputonly_muted", "1"),
        ("client_input_hardware", "1"),
        ("client_output_hardware", "1"),
        ("client_is_channel_commander", "1"),
        ("client_is_priority_speaker", "0"),
        ("client_talk_power", "75"),
        ("client_talk_request", "1700002000"),
        ("client_talk_request_msg", "please"),
        ("client_description", "hello"),
        ("client_meta_data", "meta"),
        ("client_flag_avatar", "md5hash"),
        ("client_icon_id", "-1285107717"),
        ("client_nickname_phonetic", "ah-lees"),
        ("client_unread_messages", "2"),
        ("client_needed_serverquery_view_power", "75"),
        ("client_country", "DE"),
        ("client_version", "6.0.0"),
        ("client_platform", "Linux"),
        ("connection_client_ip", "127.0.0.1"),
        ("client_badges", "badges"),
        ("client_signed_badges", "signed"),
        ("client_myteamspeak_id", "myts"),
        ("client_myteamspeak_avatar", "myavatar"),
        ("client_integrations", "int"),
        ("client_user_tag", "tag"),
        ("client_is_streaming", "1"),
    ]))
    .expect("client");

    assert_eq!(full.id, 40);
    assert_eq!(full.channel_id, 3);
    assert_eq!(full.database_id, 12);
    assert_eq!(full.uid.as_deref(), Some("uid40"));
    assert_eq!(full.server_groups.as_deref(), Some(&[6, 8][..]));
    assert_eq!(full.away, Some(true));
    assert_eq!(full.away_message.as_deref(), Some("brb"));
    assert_eq!(full.is_recording, Some(true));
    assert_eq!(full.is_talker, Some(false));
    assert_eq!(full.channel_group_id, Some(8));
    assert_eq!(full.channel_group_inherited_channel_id, Some(2));
    assert_eq!(full.created_at_ms, Some(1_700_000_000_000));
    assert_eq!(full.last_connected_at_ms, Some(1_700_001_000_000));
    assert_eq!(full.idle_time_ms, Some(4500));
    assert_eq!(full.input_muted, Some(true));
    assert_eq!(full.output_muted, Some(false));
    assert_eq!(full.output_only_muted, Some(true));
    assert_eq!(full.input_hardware, Some(true));
    assert_eq!(full.output_hardware, Some(true));
    assert_eq!(full.channel_commander, Some(true));
    assert_eq!(full.is_priority_speaker, Some(false));
    assert_eq!(full.talk_power, Some(75));
    assert_eq!(full.is_requesting_talk, Some(true));
    assert_eq!(full.talk_requested_at_ms, Some(1_700_002_000_000));
    assert_eq!(full.talk_request_message.as_deref(), Some("please"));
    assert_eq!(full.description.as_deref(), Some("hello"));
    assert_eq!(full.meta_data.as_deref(), Some("meta"));
    assert_eq!(full.avatar_hash.as_deref(), Some("md5hash"));
    assert_eq!(full.icon_id, Some(3_009_859_579));
    assert_eq!(full.nickname_phonetic.as_deref(), Some("ah-lees"));
    assert_eq!(full.unread_messages, Some(2));
    assert_eq!(full.needed_serverquery_view_power, Some(75));
    assert_eq!(full.country.as_deref(), Some("DE"));
    assert_eq!(full.version.as_deref(), Some("6.0.0"));
    assert_eq!(full.platform.as_deref(), Some("Linux"));
    assert_eq!(full.ip.as_deref(), Some("127.0.0.1"));
    assert_eq!(full.badges.as_deref(), Some("badges"));
    assert_eq!(full.signed_badges.as_deref(), Some("signed"));
    assert_eq!(full.myteamspeak_id.as_deref(), Some("myts"));
    assert_eq!(full.myteamspeak_avatar.as_deref(), Some("myavatar"));
    assert_eq!(full.integrations.as_deref(), Some("int"));
    assert_eq!(full.user_tag.as_deref(), Some("tag"));
    assert_eq!(full.is_streaming, Some(true));

    // Explicit clears: icon_id=0, avatar="", talk_request=0.
    let clear = parse_client_changes(&row(&[
        ("clid", "40"),
        ("client_icon_id", "0"),
        ("client_flag_avatar", ""),
        ("client_talk_request", "0"),
        ("client_servergroups", ""),
    ]));
    assert_eq!(clear.icon_id, Patch::Clear);
    assert_eq!(clear.avatar_hash, Patch::Clear);
    assert_eq!(clear.is_requesting_talk, Patch::Set(false));
    assert_eq!(clear.talk_requested_at_ms, Patch::Clear);
    assert_eq!(clear.server_groups, Patch::Set(Vec::new()));
    assert_eq!(clear.description, Patch::Unchanged);

    let cleared = apply_client_changes(&full, &clear);
    assert_eq!(cleared.icon_id, None);
    assert_eq!(cleared.avatar_hash, None);
    assert_eq!(cleared.is_requesting_talk, Some(false));
    assert_eq!(cleared.talk_requested_at_ms, None);
    assert_eq!(cleared.server_groups, Some(Vec::new()));
    // Fields absent from the change keep their previous values.
    assert_eq!(cleared.description.as_deref(), Some("hello"));
    assert_eq!(cleared.talk_power, Some(75));
}

#[test]
fn parse_client_rejects_zero_or_invalid_clid() {
    assert!(parse_client(&row(&[("clid", "0"), ("ctid", "1")])).is_none());
    assert!(parse_client(&row(&[("ctid", "1")])).is_none());
    assert!(parse_client(&row(&[("clid", "70000"), ("ctid", "1")])).is_none());
    assert!(parse_client(&row(&[("clid", "-1"), ("ctid", "1")])).is_none());
}

#[test]
fn unknown_client_update_does_not_insert_or_bump_revision() {
    let mut view = ViewStore::default();
    view.reset();
    view.finish();
    let before = view.revision();
    let changes = parse_client_changes(&row(&[("clid", "77"), ("client_nickname", "ghost")]));
    assert!(view.update_client(77, &changes).is_none());
    assert!(view.client(77).is_none());
    assert_eq!(view.revision(), before);
}

#[test]
fn channel_icons_keep_unsigned_signed_and_missing_ids() {
    for (wire, expected) in [
        ("0", None),
        ("4294967295", Some(u32::MAX)),
        ("-1", Some(u32::MAX)),
        ("-1285107717", Some(3009859579)),
        ("-2147483648", Some(2147483648)),
        ("18446744072424443899", Some(3009859579)),
        ("18446744071562067968", Some(2147483648)),
        ("4294967296", None),
        ("-2147483649", None),
        ("18446744071562067967", None),
        ("18446744073709551616", None),
        ("invalid", None),
    ] {
        let params = HashMap::from([
            ("cid".to_string(), "1".to_string()),
            ("channel_icon_id".to_string(), wire.to_string()),
        ]);
        assert_eq!(parse_channel(&params).expect("channel").icon_id, expected);
    }
}

#[test]
fn parse_channel_all_fields_changes_and_clear_semantics() {
    let full = parse_channel(&row(&[
        ("cid", "9"),
        ("pid", "2"),
        ("channel_order", "3"),
        ("channel_name", "Alpha"),
        ("channel_topic", "Topic text"),
        ("channel_description", "Desc text"),
        ("channel_flag_password", "1"),
        ("channel_flag_default", "1"),
        ("channel_flag_permanent", "1"),
        ("channel_flag_semi_permanent", "0"),
        ("channel_codec", "4"),
        ("channel_codec_quality", "7"),
        ("channel_maxclients", "-1"),
        ("channel_maxfamilyclients", "12"),
        ("channel_flag_maxclients_unlimited", "1"),
        ("channel_flag_maxfamilyclients_unlimited", "0"),
        ("channel_flag_maxfamilyclients_inherited", "1"),
        ("total_clients", "4"),
        ("total_clients_family", "9"),
        ("channel_needed_subscribe_power", "25"),
        ("channel_needed_talk_power", "50"),
        ("channel_icon_id", "-1285107717"),
        (
            "channel_unique_identifier",
            "96fd8883-d846-4c13-88a8-680c2d4cad19",
        ),
        ("channel_codec_latency_factor", "2"),
        ("channel_codec_is_unencrypted", "1"),
        ("channel_delete_delay", "30"),
        ("channel_name_phonetic", "al-fa"),
        ("channel_forced_silence", "1"),
        (
            "channel_banner_gfx_url",
            "https://example.invalid/banner.png",
        ),
        ("channel_banner_mode", "2"),
        ("seconds_empty", "45"),
        ("channel_storage_quota", "4294967295"),
        ("channel_filepath", "files/virtualserver_1/channel_9"),
    ]))
    .expect("channel");

    assert_eq!(full.id, 9);
    assert_eq!(full.parent_id, 2);
    assert_eq!(full.order, 3);
    assert_eq!(full.name, "Alpha");
    assert_eq!(full.topic.as_deref(), Some("Topic text"));
    assert_eq!(full.description.as_deref(), Some("Desc text"));
    assert_eq!(full.password_protected, Some(true));
    assert_eq!(full.is_default, Some(true));
    assert_eq!(full.is_permanent, Some(true));
    assert_eq!(full.is_semi_permanent, Some(false));
    assert_eq!(full.codec, Some(4));
    assert_eq!(full.codec_quality, Some(7));
    assert_eq!(full.max_clients, Some(-1));
    assert_eq!(full.max_family_clients, Some(12));
    assert_eq!(full.is_max_clients_unlimited, Some(true));
    assert_eq!(full.is_max_family_clients_unlimited, Some(false));
    assert_eq!(full.is_max_family_clients_inherited, Some(true));
    assert_eq!(full.total_clients, Some(4));
    assert_eq!(full.total_family_clients, Some(9));
    assert_eq!(full.needed_subscribe_power, Some(25));
    assert_eq!(full.needed_talk_power, Some(50));
    assert_eq!(full.icon_id, Some(3_009_859_579));
    assert_eq!(
        full.uid.as_deref(),
        Some("96fd8883-d846-4c13-88a8-680c2d4cad19")
    );
    assert_eq!(full.codec_latency_factor, Some(2));
    assert_eq!(full.is_unencrypted, Some(true));
    assert_eq!(full.delete_delay_ms, Some(30_000));
    assert_eq!(full.name_phonetic.as_deref(), Some("al-fa"));
    assert_eq!(full.is_forced_silence, Some(true));
    assert_eq!(
        full.banner_url.as_deref(),
        Some("https://example.invalid/banner.png")
    );
    assert_eq!(full.banner_mode, Some(2));
    assert_eq!(full.empty_for_ms, Some(45_000));
    assert_eq!(full.storage_quota, Some(4_294_967_295));
    assert_eq!(
        full.file_path.as_deref(),
        Some("files/virtualserver_1/channel_9")
    );

    // A diff with only changed keys: 0 / negative / empty values produce Patch::Clear.
    let clear = parse_channel_changes(&row(&[
        ("cid", "9"),
        ("channel_icon_id", "0"),
        ("seconds_empty", "-1"),
        ("channel_banner_gfx_url", ""),
        ("channel_unique_identifier", ""),
    ]));
    assert!(!clear.is_empty());
    assert_eq!(clear.icon_id, Patch::Clear);
    assert_eq!(clear.empty_for_ms, Patch::Clear);
    assert_eq!(clear.banner_url, Patch::Clear);
    assert_eq!(clear.uid, Patch::Clear);
    assert_eq!(clear.topic, Patch::Unchanged);
    assert_eq!(clear.is_unencrypted, Patch::Unchanged);

    let cleared = apply_channel_changes(&full, &clear);
    assert_eq!(cleared.icon_id, None);
    assert_eq!(cleared.empty_for_ms, None);
    assert_eq!(cleared.banner_url, None);
    assert_eq!(cleared.uid, None);
    // The original record is not mutated; unchanged fields keep their values.
    assert_eq!(full.icon_id, Some(3_009_859_579));
    assert_eq!(cleared.topic.as_deref(), Some("Topic text"));
    assert_eq!(cleared.is_unencrypted, Some(true));

    // An edit without icon_id does not clear an existing icon_id.
    let topic_only = parse_channel_changes(&row(&[("channel_topic", "New Topic")]));
    let edited = apply_channel_changes(&full, &topic_only);
    assert_eq!(edited.topic.as_deref(), Some("New Topic"));
    assert_eq!(edited.icon_id, Some(3_009_859_579));
    assert_eq!(edited.description.as_deref(), Some("Desc text"));
}

#[test]
fn finish_clears_welcome_total_clients_and_total_family_clients() {
    let mut view = ViewStore::default();
    view.reset();
    view.collect_channel(
        parse_channel(&row(&[
            ("cid", "1"),
            ("cpid", "0"),
            ("channel_order", "0"),
            ("channel_name", "Lobby"),
            ("total_clients", "5"),
            ("total_clients_family", "12"),
            ("channel_needed_subscribe_power", "25"),
        ]))
        .unwrap(),
    );
    view.finish().expect("live");
    let ch = view.channel(1).expect("channel");
    assert_eq!(ch.total_clients, None);
    assert_eq!(ch.total_family_clients, None);
    assert_eq!(ch.needed_subscribe_power, Some(25));
}

#[test]
fn view_store_groups_lifecycle_dedup_stale_and_reset() {
    let sg = |id: u64, name: &str| ServerGroup {
        id,
        name: name.to_string(),
        group_type: 1,
        icon_id: None,
        save_db: true,
        sort_id: 0,
        name_mode: 0,
        modify_power: 75,
        member_add_power: 75,
        member_remove_power: 75,
    };
    let cg = |id: u64, name: &str| ChannelGroup {
        id,
        name: name.to_string(),
        group_type: 1,
        icon_id: None,
        save_db: true,
        sort_id: 0,
        name_mode: 0,
        modify_power: 75,
        member_add_power: 50,
        member_remove_power: 50,
    };

    let mut view = ViewStore::default();
    // Group writes are rejected in Empty.
    view.set_server_groups(vec![sg(6, "Admin")]);
    assert!(view.server_groups().is_empty());
    assert!(!view.groups_loaded());

    view.reset();
    view.finish();
    assert!(!view.groups_loaded());
    let ready_rev = view.revision();

    // Channel groups arrive first: groups_loaded stays false but the revision advances.
    view.set_channel_groups(vec![cg(5, "Channel Admin")]);
    assert!(!view.groups_loaded());
    assert_eq!(view.revision(), ready_rev + 1);
    assert_eq!(view.channel_group(5).unwrap().name, "Channel Admin");

    // Then server groups: skip id=0, keep the first position of a duplicate id and overwrite it with the last row, groups_loaded becomes true.
    view.set_server_groups(vec![sg(4, "A"), sg(0, "NoId"), sg(4, "B"), sg(2, "C")]);
    assert!(view.groups_loaded());
    assert_eq!(view.revision(), ready_rev + 2);
    let ids_names: Vec<(u64, String)> = view
        .server_groups()
        .into_iter()
        .map(|g| (g.id, g.name))
        .collect();
    assert_eq!(ids_names, vec![(4, "B".into()), (2, "C".into())]);
    assert_eq!(view.server_group(4).unwrap().name, "B");
    assert_eq!(view.server_group(99), None);

    // An identical list does not advance the revision.
    let same_rev = view.revision();
    view.set_server_groups(vec![sg(4, "B"), sg(2, "C")]);
    view.set_channel_groups(vec![cg(5, "Channel Admin")]);
    assert_eq!(view.revision(), same_rev);

    // Disconnect switches to Stale: existing groups and groups_loaded=true survive, and later writes are ignored.
    view.end(None);
    assert_eq!(view.status(), ViewStatus::Stale);
    assert!(view.groups_loaded());
    let stale_rev = view.revision();
    view.set_server_groups(vec![sg(9, "Ignored")]);
    assert_eq!(view.revision(), stale_rev);
    assert_eq!(view.server_groups().len(), 2);

    // Reconnect reset clears groups and resets groups_loaded=false.
    view.reset();
    assert!(!view.groups_loaded());
    assert!(view.server_groups().is_empty());
    assert!(view.channel_groups().is_empty());
}
