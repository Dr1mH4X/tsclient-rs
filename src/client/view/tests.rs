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
        view.collect_channel(parse_channel(&tree_row(channel, parent, order)));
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
    ]));

    assert_eq!(channel.id, 42);
    assert_eq!(channel.parent_id, 1);
    assert_eq!(channel.order, 17);
    assert_eq!(channel.name, "Lobby Room");
    assert_eq!(channel.topic, "A|B");
    assert_eq!(channel.description, None);
    assert!(channel.has_password);
    assert_eq!(channel.max_clients, 25);
    assert_eq!(channel.is_max_clients_unlimited, Some(false));
    assert_eq!(channel.codec, 5);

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
    assert_eq!(info.topic, "A|B");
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

    view.collect_channel(parse_channel(&tree_row(1, 0, 0)));
    // The channel tree is not exposed before the welcome stream finishes.
    assert!(view.channels().is_empty());
    assert_eq!(view.announce(), None);

    view.enter_client(parse_client(&row(&[("clid", "5"), ("ctid", "1")])));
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
    view.enter_client(parse_client(&row(&[("clid", "6"), ("ctid", "1")])));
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
    assert!(!channels[0].has_password);
    assert_eq!(channels[0].is_max_clients_unlimited, Some(true));
    assert_eq!(channels[0].codec, 4);
    assert_eq!(channels[0].icon_id, None);
    assert_eq!(channels[0].banner_url.as_deref(), Some(""));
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
        view.enter_client(parse_client(&row(&[
            ("clid", &id.to_string()),
            ("cid", &channel.to_string()),
            ("client_nickname", &format!("n{id}")),
            ("client_unique_identifier", &format!("u{id}")),
        ])));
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
    ]));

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

    // Explicit clears (`icon_id=0`, `talk_request=0`) vs empty string preservation (`client_flag_avatar=""`).
    let clear = parse_client_changes(&row(&[
        ("clid", "40"),
        ("client_icon_id", "0"),
        ("client_flag_avatar", ""),
        ("client_talk_request", "0"),
        ("client_servergroups", ""),
    ]));
    assert_eq!(clear.icon_id, Patch::Clear);
    assert_eq!(clear.avatar_hash, Patch::Set(String::new()));
    assert_eq!(clear.is_requesting_talk, Patch::Set(false));
    assert_eq!(clear.talk_requested_at_ms, Patch::Clear);
    assert_eq!(clear.server_groups, Patch::Set(Vec::new()));
    assert_eq!(clear.description, Patch::Unchanged);

    let cleared = apply_client_changes(&full, &clear);
    assert_eq!(cleared.icon_id, None);
    assert_eq!(cleared.avatar_hash.as_deref(), Some(""));
    assert_eq!(cleared.is_requesting_talk, Some(false));
    assert_eq!(cleared.talk_requested_at_ms, None);
    assert_eq!(cleared.server_groups, Some(Vec::new()));
    // Fields absent from the change keep their previous values.
    assert_eq!(cleared.description.as_deref(), Some("hello"));
    assert_eq!(cleared.talk_power, Some(75));

    // Missing `client_flag_avatar` stays `None`; explicit empty `client_flag_avatar=""` parses as `Some("")`.
    assert_eq!(parse_client(&row(&[("clid", "40")])).avatar_hash, None);
    assert_eq!(
        parse_client(&row(&[("clid", "40"), ("client_flag_avatar", "")]))
            .avatar_hash
            .as_deref(),
        Some("")
    );
}

#[test]
fn parse_list_rows_preserve_zero_or_invalid_ids_like_js() {
    for params in [
        row(&[("clid", "0"), ("ctid", "1"), ("client_nickname", "Zero")]),
        row(&[("ctid", "1"), ("client_nickname", "Missing")]),
        row(&[("clid", "70000"), ("ctid", "1")]),
        row(&[("clid", "-1"), ("ctid", "1")]),
        row(&[("clid", "abc"), ("ctid", "1")]),
    ] {
        let client = parse_client(&params);
        assert_eq!(client.id, 0);
        assert_eq!(client.channel_id, 1);
    }

    for params in [
        row(&[("cid", "0"), ("cpid", "2"), ("channel_name", "Zero")]),
        row(&[("cpid", "2"), ("channel_name", "Missing")]),
        row(&[("cid", "not-a-num"), ("cpid", "2"), ("channel_name", "Bad")]),
    ] {
        let channel = parse_channel(&params);
        assert_eq!(channel.id, 0);
        assert_eq!(channel.parent_id, 2);
        assert!(!channel.name.is_empty());
    }

    for params in [
        row(&[("sgid", "0"), ("name", "ZeroSG")]),
        row(&[("name", "MissingSG")]),
        row(&[("sgid", "bad"), ("name", "BadSG")]),
    ] {
        let sg = parse_server_group(&params);
        assert_eq!(sg.id, 0);
        assert!(!sg.name.is_empty());
    }

    for params in [
        row(&[("cgid", "0"), ("name", "ZeroCG")]),
        row(&[("name", "MissingCG")]),
        row(&[("cgid", "bad"), ("name", "BadCG")]),
    ] {
        let cg = parse_channel_group(&params);
        assert_eq!(cg.id, 0);
        assert!(!cg.name.is_empty());
    }

    // ViewStore skips id == 0 welcome channels and marks the tree inconsistent.
    let mut view = ViewStore::default();
    view.reset();
    view.collect_channel(parse_channel(&row(&[
        ("cid", "0"),
        ("channel_name", "Zero"),
    ])));
    view.collect_channel(parse_channel(&tree_row(1, 0, 0)));
    view.finish();
    assert!(view.inconsistent());
    assert_eq!(view.channels().len(), 1);
    assert_eq!(view.channels()[0].id, 1);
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
        assert_eq!(parse_channel(&params).icon_id, expected);
    }
}

#[test]
fn parse_channel_all_fields_changes_and_clear_semantics() {
    let minimal = parse_channel(&row(&[
        ("cid", "2"),
        ("cpid", "0"),
        ("channel_name", "Bare"),
        ("total_clients", "1"),
    ]));
    assert_eq!(minimal.id, 2);
    assert_eq!(minimal.parent_id, 0);
    assert_eq!(minimal.order, 0);
    assert_eq!(minimal.name, "Bare");
    assert_eq!(minimal.topic, "");
    assert!(!minimal.has_password);
    assert!(!minimal.is_default);
    assert!(!minimal.is_permanent);
    assert!(!minimal.is_semi_permanent);
    assert_eq!(minimal.codec, 0);
    assert_eq!(minimal.codec_quality, 0);
    assert_eq!(minimal.max_clients, 0);
    assert_eq!(minimal.max_family_clients, 0);
    assert_eq!(minimal.needed_talk_power, 0);
    assert_eq!(minimal.uid, "");
    assert_eq!(minimal.total_clients, Some(1));
    assert_eq!(minimal.total_family_clients, None);
    assert_eq!(minimal.needed_subscribe_power, None);
    assert_eq!(minimal.icon_id, None);
    assert_eq!(minimal.description, None);
    assert_eq!(minimal.banner_url, None);
    assert_eq!(minimal.empty_for_ms, None);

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
    ]));

    assert_eq!(full.id, 9);
    assert_eq!(full.parent_id, 2);
    assert_eq!(full.order, 3);
    assert_eq!(full.name, "Alpha");
    assert_eq!(full.topic, "Topic text");
    assert_eq!(full.description.as_deref(), Some("Desc text"));
    assert!(full.has_password);
    assert!(full.is_default);
    assert!(full.is_permanent);
    assert!(!full.is_semi_permanent);
    assert_eq!(full.codec, 4);
    assert_eq!(full.codec_quality, 7);
    assert_eq!(full.max_clients, -1);
    assert_eq!(full.max_family_clients, 12);
    assert_eq!(full.is_max_clients_unlimited, Some(true));
    assert_eq!(full.is_max_family_clients_unlimited, Some(false));
    assert_eq!(full.is_max_family_clients_inherited, Some(true));
    assert_eq!(full.total_clients, Some(4));
    assert_eq!(full.total_family_clients, Some(9));
    assert_eq!(full.needed_subscribe_power, Some(25));
    assert_eq!(full.needed_talk_power, 50);
    assert_eq!(full.icon_id, Some(3_009_859_579));
    assert_eq!(full.uid, "96fd8883-d846-4c13-88a8-680c2d4cad19");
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

    // Clearable fields (`icon_id=0`, `seconds_empty=-1`) produce Patch::Clear; empty strings preserve `""`.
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
    assert_eq!(clear.banner_url, Patch::Set(String::new()));
    assert_eq!(clear.uid.as_deref(), Some(""));
    assert_eq!(clear.topic, None);
    assert_eq!(clear.is_unencrypted, Patch::Unchanged);

    let cleared = apply_channel_changes(&full, &clear);
    assert_eq!(cleared.icon_id, None);
    assert_eq!(cleared.empty_for_ms, None);
    assert_eq!(cleared.banner_url.as_deref(), Some(""));
    assert_eq!(cleared.uid, "");
    // The original record is not mutated; unchanged fields keep their values.
    assert_eq!(full.icon_id, Some(3_009_859_579));
    assert_eq!(cleared.topic, "Topic text");
    assert_eq!(cleared.is_unencrypted, Some(true));

    // Explicit empty `channel_banner_gfx_url=""` on full parse preserves `Some("")`.
    assert_eq!(
        parse_channel(&row(&[("cid", "9"), ("channel_banner_gfx_url", "")]))
            .banner_url
            .as_deref(),
        Some("")
    );

    // An edit without icon_id does not clear an existing icon_id.
    let topic_only = parse_channel_changes(&row(&[("channel_topic", "New Topic")]));
    let edited = apply_channel_changes(&full, &topic_only);
    assert_eq!(edited.topic, "New Topic");
    assert_eq!(edited.icon_id, Some(3_009_859_579));
    assert_eq!(edited.description.as_deref(), Some("Desc text"));
}

#[test]
fn finish_clears_welcome_total_clients_and_total_family_clients() {
    let mut view = ViewStore::default();
    view.reset();
    view.collect_channel(parse_channel(&row(&[
        ("cid", "1"),
        ("cpid", "0"),
        ("channel_order", "0"),
        ("channel_name", "Lobby"),
        ("total_clients", "5"),
        ("total_clients_family", "12"),
        ("channel_needed_subscribe_power", "25"),
    ])));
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
    assert_eq!(
        view.channel_groups()
            .into_iter()
            .find(|g| g.id == 5)
            .expect("cg 5")
            .name,
        "Channel Admin"
    );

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
    assert!(view.server_groups().iter().all(|g| g.id != 99));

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

struct RecordingLogger {
    debug_entries: parking_lot::Mutex<Vec<(String, Vec<String>)>>,
}

impl RecordingLogger {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            debug_entries: parking_lot::Mutex::new(Vec::new()),
        })
    }

    fn debug_entries(&self) -> Vec<(String, Vec<String>)> {
        self.debug_entries.lock().clone()
    }
}

impl Logger for RecordingLogger {
    fn debug(&self, msg: &str, args: &[&dyn std::fmt::Display]) {
        self.debug_entries.lock().push((
            msg.to_string(),
            args.iter().map(|arg| arg.to_string()).collect(),
        ));
    }

    fn info(&self, _msg: &str, _args: &[&dyn std::fmt::Display]) {}

    fn warn(&self, _msg: &str, _args: &[&dyn std::fmt::Display]) {}

    fn error(&self, _msg: &str, _args: &[&dyn std::fmt::Display]) {}
}

#[test]
fn view_server_parses_53_bit_safe_integers_above_i32_max_and_rejects_unsafe_bounds() {
    let safe_high = build_view_server(row(&[
        ("virtualserver_hostbanner_mode", "2147483648"),
        ("virtualserver_hostbanner_gfx_interval", "3000000000"),
        ("virtualserver_maxclients", "9007199254740991"),
        ("virtualserver_reserved_slots", "-9007199254740991"),
        ("virtualserver_codec_encryption_mode", "4294967296"),
        ("virtualserver_hostmessage_mode", "-2147483649"),
        ("virtualserver_default_server_group", "1"),
        (
            "virtualserver_default_channel_group",
            "18446744073709551615",
        ),
        ("virtualserver_default_channel_admin_group", "42"),
    ]));
    assert_eq!(safe_high.banner_mode, Some(2_147_483_648));
    assert_eq!(safe_high.banner_interval_ms, Some(3_000_000_000_000));
    assert_eq!(safe_high.max_clients, Some(9_007_199_254_740_991));
    assert_eq!(safe_high.reserved_slots, Some(-9_007_199_254_740_991));
    assert_eq!(safe_high.codec_encryption_mode, Some(4_294_967_296));
    assert_eq!(safe_high.host_message_mode, Some(-2_147_483_649));
    assert_eq!(safe_high.default_server_group, Some(1));
    assert_eq!(safe_high.default_channel_group, Some(u64::MAX));
    assert_eq!(safe_high.default_channel_admin_group, Some(42));

    let max_interval = build_view_server(row(&[(
        "virtualserver_hostbanner_gfx_interval",
        "9007199254740991",
    )]));
    assert_eq!(
        max_interval.banner_interval_ms,
        Some(9_007_199_254_740_991_000)
    );

    let zero_interval = build_view_server(row(&[
        ("virtualserver_hostbanner_gfx_interval", "-0"),
        ("virtualserver_maxclients", "-0"),
    ]));
    assert_eq!(zero_interval.banner_interval_ms, Some(0));
    assert_eq!(zero_interval.max_clients, Some(0));

    let unsafe_and_malformed = build_view_server(row(&[
        ("virtualserver_maxclients", "9007199254740992"),
        ("virtualserver_reserved_slots", "-9007199254740992"),
        ("virtualserver_hostbanner_mode", "99999999999999999999999"),
        ("virtualserver_hostbanner_gfx_interval", "-5"),
        ("virtualserver_codec_encryption_mode", "+2"),
        ("virtualserver_hostmessage_mode", "1.5"),
        ("virtualserver_default_server_group", "0"),
        ("virtualserver_default_channel_group", "abc"),
        (
            "virtualserver_default_channel_admin_group",
            "18446744073709551616",
        ),
        ("virtualserver_hostbanner_url", "   "),
    ]));
    assert_eq!(unsafe_and_malformed.max_clients, None);
    assert_eq!(unsafe_and_malformed.reserved_slots, None);
    assert_eq!(unsafe_and_malformed.banner_mode, None);
    assert_eq!(unsafe_and_malformed.banner_interval_ms, None);
    assert_eq!(unsafe_and_malformed.codec_encryption_mode, None);
    assert_eq!(unsafe_and_malformed.host_message_mode, None);
    assert_eq!(unsafe_and_malformed.default_server_group, None);
    assert_eq!(unsafe_and_malformed.default_channel_group, None);
    assert_eq!(unsafe_and_malformed.default_channel_admin_group, None);
    assert_eq!(unsafe_and_malformed.banner_url, None);
    assert_eq!(
        unsafe_and_malformed
            .raw
            .get("virtualserver_maxclients")
            .map(String::as_str),
        Some("9007199254740992")
    );
    assert_eq!(
        unsafe_and_malformed
            .raw
            .get("virtualserver_hostbanner_gfx_interval")
            .map(String::as_str),
        Some("-5")
    );

    let overflow_interval = build_view_server(row(&[(
        "virtualserver_hostbanner_gfx_interval",
        "9007199254740992",
    )]));
    assert_eq!(overflow_interval.banner_interval_ms, None);
}

#[test]
fn view_server_seeds_virtualserver_keys_patches_and_merges_without_counters() {
    let mut view = ViewStore::default();
    assert_eq!(view.server(), ViewServer::default());
    assert_eq!(view.server().name, "");
    assert_eq!(view.server().icon_id, None);
    assert_eq!(view.server().banner_image_url, None);
    assert_eq!(view.server().max_clients, None);
    assert!(view.server().raw.is_empty());

    // Writes while Empty are ignored.
    view.seed_server(&row(&[("virtualserver_name", "Ignored")]));
    assert!(view.server().raw.is_empty());
    assert_eq!(view.revision(), 0);

    view.reset();
    view.seed_server(&row(&[
        ("virtualserver_name", "TeamSpeak ]I[ Server"),
        ("virtualserver_welcomemessage", "Welcome"),
        ("virtualserver_maxclients", "32"),
        ("virtualserver_codec_encryption_mode", "0"),
        ("virtualserver_hostmessage_mode", "0"),
        ("virtualserver_hostbanner_mode", "0"),
        ("virtualserver_hostbanner_gfx_interval", "0"),
        ("virtualserver_icon_id", "0"),
        ("virtualserver_hostbanner_gfx_url", ""),
        ("virtualserver_default_server_group", "8"),
        ("virtualserver_default_channel_group", "8"),
        ("virtualserver_platform", "Linux"),
        ("aclid", "18"),
        ("acn", "watcher"),
        ("client_server_password", "secret"),
    ]));
    view.finish().expect("live");

    let seeded = view.server();
    assert!(
        seeded
            .raw
            .keys()
            .all(|key| key.starts_with("virtualserver_"))
    );
    assert!(!seeded.raw.contains_key("client_server_password"));
    assert_eq!(seeded.name, "TeamSpeak ]I[ Server");
    assert_eq!(seeded.phonetic_name, "");
    assert_eq!(seeded.icon_id, None);
    assert_eq!(seeded.welcome_message, "Welcome");
    assert_eq!(seeded.max_clients, Some(32));
    assert_eq!(seeded.reserved_slots, None);
    assert_eq!(seeded.codec_encryption_mode, Some(0));
    assert_eq!(seeded.host_message, "");
    assert_eq!(seeded.host_message_mode, Some(0));
    assert_eq!(seeded.banner_mode, Some(0));
    assert_eq!(seeded.banner_interval_ms, Some(0));
    assert_eq!(seeded.banner_url, None);
    assert_eq!(seeded.banner_image_url, None);
    assert_eq!(seeded.host_button_tooltip, "");
    assert_eq!(seeded.host_button_url, None);
    assert_eq!(seeded.host_button_image_url, None);
    assert_eq!(seeded.default_server_group, Some(8));
    assert_eq!(seeded.default_channel_group, Some(8));
    assert_eq!(seeded.default_channel_admin_group, None);

    // An empty serverEdited (only invoker keys) changes nothing.
    let before_empty = view.revision();
    view.patch_server(&row(&[
        ("invokerid", "5"),
        ("invokername", "admin"),
        ("invokeruid", "x"),
    ]));
    assert_eq!(view.revision(), before_empty);

    // Patch all typed fields plus an unknown virtualserver_* key.
    let snapshot_before = view.server();
    view.patch_server(&row(&[
        ("invokerid", "5"),
        ("virtualserver_name", "Renamed"),
        ("virtualserver_name_phonetic", "Ree named"),
        ("virtualserver_icon_id", "-1528016466"),
        ("virtualserver_hostbanner_url", "https://example.com"),
        (
            "virtualserver_hostbanner_gfx_url",
            " https://example.com/banner.png ",
        ),
        ("virtualserver_hostbanner_mode", "2"),
        ("virtualserver_hostbanner_gfx_interval", "60"),
        ("virtualserver_welcomemessage", "Hi there"),
        ("virtualserver_maxclients", "64"),
        ("virtualserver_reserved_slots", "4"),
        ("virtualserver_codec_encryption_mode", "2"),
        ("virtualserver_hostmessage", "Read rules"),
        ("virtualserver_hostmessage_mode", "1"),
        ("virtualserver_hostbutton_tooltip", "Website"),
        ("virtualserver_hostbutton_url", "https://example.com/btn"),
        (
            "virtualserver_hostbutton_gfx_url",
            "https://example.com/btn.png",
        ),
        ("virtualserver_default_server_group", "11"),
        ("virtualserver_default_channel_group", "12"),
        ("virtualserver_default_channel_admin_group", "13"),
        ("virtualserver_future_unknown", "hello"),
    ]));
    assert_eq!(view.revision(), before_empty + 1);
    assert_eq!(snapshot_before.name, "TeamSpeak ]I[ Server");

    let patched = view.server();
    assert_eq!(patched.name, "Renamed");
    assert_eq!(patched.phonetic_name, "Ree named");
    assert_eq!(patched.icon_id, Some(2_766_950_830));
    assert_eq!(patched.banner_url.as_deref(), Some("https://example.com"));
    assert_eq!(
        patched.banner_image_url.as_deref(),
        Some("https://example.com/banner.png")
    );
    assert_eq!(patched.banner_mode, Some(2));
    assert_eq!(patched.banner_interval_ms, Some(60_000));
    assert_eq!(patched.welcome_message, "Hi there");
    assert_eq!(patched.max_clients, Some(64));
    assert_eq!(patched.reserved_slots, Some(4));
    assert_eq!(patched.codec_encryption_mode, Some(2));
    assert_eq!(patched.host_message, "Read rules");
    assert_eq!(patched.host_message_mode, Some(1));
    assert_eq!(patched.host_button_tooltip, "Website");
    assert_eq!(
        patched.host_button_url.as_deref(),
        Some("https://example.com/btn")
    );
    assert_eq!(
        patched.host_button_image_url.as_deref(),
        Some("https://example.com/btn.png")
    );
    assert_eq!(patched.default_server_group, Some(11));
    assert_eq!(patched.default_channel_group, Some(12));
    assert_eq!(patched.default_channel_admin_group, Some(13));
    assert_eq!(
        patched
            .raw
            .get("virtualserver_future_unknown")
            .map(String::as_str),
        Some("hello")
    );

    // Repeating the same value moves nothing.
    let same_rev = view.revision();
    view.patch_server(&row(&[("virtualserver_name", "Renamed")]));
    assert_eq!(view.revision(), same_rev);

    // Unsigned 32-bit icon id and invalid icon id.
    view.patch_server(&row(&[("virtualserver_icon_id", "2766950830")]));
    assert_eq!(view.server().icon_id, Some(2_766_950_830));
    view.patch_server(&row(&[("virtualserver_icon_id", "x")]));
    assert_eq!(view.server().icon_id, None);

    // merge_server excludes all 15 live counters while merging other keys and keeping init-only keys.
    let mut vars = row(&[
        ("virtualserver_port", "9987"),
        ("virtualserver_future_key", "7"),
        ("virtualserver_reserved_slots", "6"),
    ]);
    for counter in VIEW_SERVER_COUNTERS {
        vars.insert((*counter).to_string(), "123".to_string());
    }
    view.merge_server(&vars);
    let merged = view.server();
    for counter in VIEW_SERVER_COUNTERS {
        assert!(
            !merged.raw.contains_key(*counter),
            "counter {counter} must be excluded from raw"
        );
    }
    assert_eq!(
        merged.raw.get("virtualserver_port").map(String::as_str),
        Some("9987")
    );
    assert_eq!(
        merged
            .raw
            .get("virtualserver_future_key")
            .map(String::as_str),
        Some("7")
    );
    assert_eq!(
        merged.raw.get("virtualserver_platform").map(String::as_str),
        Some("Linux")
    );
    assert_eq!(merged.reserved_slots, Some(6));

    // Merging only counters does not advance revision.
    let before_counters = view.revision();
    let only_counters: HashMap<String, String> = VIEW_SERVER_COUNTERS
        .iter()
        .map(|k| ((*k).to_string(), "999".to_string()))
        .collect();
    view.merge_server(&only_counters);
    assert_eq!(view.revision(), before_counters);

    // Stale retains server properties and ignores later edits; reset clears them.
    view.end(None);
    assert_eq!(view.status(), ViewStatus::Stale);
    assert_eq!(view.server().name, "Renamed");
    let stale_rev = view.revision();
    view.patch_server(&row(&[("virtualserver_name", "IgnoredWhenStale")]));
    assert_eq!(view.revision(), stale_rev);
    assert_eq!(view.server().name, "Renamed");

    view.reset();
    assert_eq!(view.server(), ViewServer::default());
}

#[test]
fn view_store_logs_non_tree_channel_list_on_finish_only_when_inconsistent() {
    let logger = RecordingLogger::new();
    let mut valid = ViewStore::with_logger(Arc::clone(&logger) as Arc<dyn Logger>);
    valid.reset();
    valid.collect_channel(parse_channel(&tree_row(1, 0, 0)));
    valid.collect_channel(parse_channel(&tree_row(2, 1, 0)));
    valid.finish().expect("live");
    assert!(!valid.inconsistent());
    assert!(logger.debug_entries().is_empty());

    for (label, rows) in [
        ("missing parent", vec![(1, 99, 0)]),
        ("duplicate id", vec![(1, 0, 0), (1, 0, 0)]),
        ("parent cycle", vec![(3, 4, 0), (4, 3, 0)]),
        ("bad sibling order", vec![(1, 0, 9)]),
        ("zero channel id", vec![(0, 0, 0), (1, 0, 0)]),
    ] {
        let case_logger = RecordingLogger::new();
        let mut view = ViewStore::with_logger(Arc::clone(&case_logger) as Arc<dyn Logger>);
        view.reset();
        for (channel, parent, order) in rows {
            view.collect_channel(parse_channel(&tree_row(channel, parent, order)));
        }
        view.finish().expect("live");
        assert!(view.inconsistent(), "{label}");
        assert_eq!(
            case_logger.debug_entries(),
            vec![("the channel list is not a tree".to_string(), vec![])],
            "{label}"
        );

        // Once already inconsistent from finish(), a later unplaceable event must not log again.
        apply(&mut view, "notifychanneldeleted", row(&[("cid", "999")]));
        assert_eq!(case_logger.debug_entries().len(), 1, "{label}");
    }
}

#[test]
fn view_store_logs_unplaceable_channel_event_once_per_consistent_tree() {
    let logger = RecordingLogger::new();
    let mut view = ViewStore::with_logger(Arc::clone(&logger) as Arc<dyn Logger>);
    let load_start_tree = |store: &mut ViewStore| {
        store.reset();
        for &(channel, parent, order) in &[
            (2, 0, 1),
            (1, 0, 0),
            (5, 2, 0),
            (6, 2, 5),
            (7, 2, 6),
            (3, 0, 2),
            (4, 0, 3),
        ] {
            store.collect_channel(parse_channel(&tree_row(channel, parent, order)));
        }
        store.finish().expect("live");
    };

    // Unplaceable move keeps the channel under parent 4 and logs once.
    load_start_tree(&mut view);
    apply(&mut view, "notifychannelmoved", moved(5, 4, 99));
    assert_eq!(view.channel(5).expect("channel 5").parent_id, 4);
    assert_eq!(
        view.children(4).iter().map(|c| c.id).collect::<Vec<_>>(),
        vec![5]
    );
    assert_eq!(
        logger.debug_entries(),
        vec![(
            "a channel event could not be placed".to_string(),
            vec!["event=channelMoved".to_string(), "channel=5".to_string()]
        )]
    );

    // A second unplaceable event while already inconsistent does not log again.
    apply(&mut view, "notifychanneldeleted", row(&[("cid", "999")]));
    assert_eq!(logger.debug_entries().len(), 1);

    // After reset() + clean finish(), each event kind logs its own name and channel id on first failure.
    load_start_tree(&mut view);
    apply(&mut view, "notifychannelcreated", created(12, 88, Some(0)));
    assert_eq!(
        logger.debug_entries().last(),
        Some(&(
            "a channel event could not be placed".to_string(),
            vec!["event=channelCreated".to_string(), "channel=12".to_string()]
        ))
    );

    load_start_tree(&mut view);
    apply(
        &mut view,
        "notifychanneledited",
        row(&[("cid", "77"), ("channel_topic", "ghost")]),
    );
    assert_eq!(
        logger.debug_entries().last(),
        Some(&(
            "a channel event could not be placed".to_string(),
            vec!["event=channelEdited".to_string(), "channel=77".to_string()]
        ))
    );

    load_start_tree(&mut view);
    apply(&mut view, "notifychanneldeleted", row(&[("cid", "2")]));
    assert_eq!(
        logger.debug_entries().last(),
        Some(&(
            "a channel event could not be placed".to_string(),
            vec!["event=channelDeleted".to_string(), "channel=2".to_string()]
        ))
    );
}

#[test]
fn ordered_channels_from_index_walks_strict_preorder_and_excludes_unreachable_orphans() {
    let mut channels = HashMap::new();
    for (id, parent_id) in [
        (1, 0),
        (2, 1),
        (3, 1),
        (4, 2),
        (5, 0),
        (99, 88),
        (10, 11),
        (11, 10),
        (21, 20),
    ] {
        channels.insert(
            id,
            ChannelInfo {
                id,
                parent_id,
                name: format!("c{id}"),
                ..ChannelInfo::default()
            },
        );
    }

    let mut children = HashMap::new();
    // Node 20 is listed under top-level 0 but absent from `channels`; its child 21 must not leak.
    children.insert(0, vec![1, 20, 5]);
    children.insert(1, vec![2, 3]);
    children.insert(2, vec![4]);
    children.insert(20, vec![21]);
    // Disconnected cycle 10 <-> 11 is unreachable from 0.
    children.insert(10, vec![11]);
    children.insert(11, vec![10]);

    let ordered_ids: Vec<u64> = ordered_channels_from_index(&channels, &children)
        .into_iter()
        .map(|c| c.id)
        .collect();
    assert_eq!(ordered_ids, vec![1, 2, 4, 3, 5]);
}

#[test]
fn channel_before_deletion_and_apply_channel_deleted_track_previous_and_lifecycle() {
    let mut loading = ViewStore::default();
    loading.reset();
    loading.collect_channel(parse_channel(&tree_row(2, 0, 0)));
    assert_eq!(loading.channel_before_deletion(2), None);
    assert_eq!(loading.apply_channel_deleted(2), None);

    let mut view = start_tree();
    // Force-deleting child before parent returns each channel's own record with derived order.
    let child_prev = view.apply_channel_deleted(5).expect("deleted child 5");
    assert_eq!(child_prev.id, 5);
    assert_eq!(child_prev.parent_id, 2);
    assert_eq!(child_prev.order, 0);
    assert_eq!(child_prev.total_clients, None);

    let sibling_prev = view.apply_channel_deleted(6).expect("deleted child 6");
    assert_eq!(sibling_prev.id, 6);
    assert_eq!(sibling_prev.order, 0);

    let last_child = view.apply_channel_deleted(7).expect("deleted child 7");
    assert_eq!(last_child.id, 7);

    let parent_prev = view.apply_channel_deleted(2).expect("deleted parent 2");
    assert_eq!(parent_prev.id, 2);
    assert!(!view.inconsistent());
    assert_eq!(view.channel(2), None);

    // Deleting an unknown channel returns None, advances revision, and marks inconsistent.
    let before = view.revision();
    assert_eq!(view.apply_channel_deleted(99), None);
    assert_eq!(view.revision(), before + 1);
    assert!(view.inconsistent());

    // Once Stale, channel_before_deletion and apply_channel_deleted return None.
    view.end(None);
    assert_eq!(view.channel_before_deletion(1), None);
    assert_eq!(view.apply_channel_deleted(1), None);
}

#[test]
fn channel_edit_preserves_parent_moves_order_and_applies_clearable_icon_patches() {
    let mut view = start_tree();

    // Editing parent_id is ignored by the tree while order moves within the existing parent.
    let changes = parse_channel_changes(&row(&[
        ("cpid", "4"),
        ("channel_order", "0"),
        ("channel_icon_id", "123"),
    ]));
    let edited = view.apply_channel_edited(7, &changes).expect("edited 7");
    assert_eq!(edited.parent_id, 2);
    assert_eq!(edited.order, 0);
    assert_eq!(edited.icon_id, Some(123));
    assert_eq!(
        view.children(2).iter().map(|c| c.id).collect::<Vec<_>>(),
        vec![7, 5, 6]
    );

    // Clearing icon_id with 0 removes it and advances revision; an edit without icon_id preserves it.
    let before_clear = view.revision();
    let clear = parse_channel_changes(&row(&[("channel_icon_id", "0")]));
    let cleared = view.apply_channel_edited(7, &clear).expect("cleared 7");
    assert!(view.revision() > before_clear);
    assert_eq!(cleared.icon_id, None);
    assert_eq!(view.channel(7).expect("channel 7").icon_id, None);

    let set_five = parse_channel_changes(&row(&[("channel_icon_id", "5")]));
    view.apply_channel_edited(7, &set_five);
    let topic_only = parse_channel_changes(&row(&[("channel_topic", "t")]));
    let updated = view.apply_channel_edited(7, &topic_only).expect("topic 7");
    assert_eq!(updated.topic, "t");
    assert_eq!(updated.icon_id, Some(5));

    // Recreating an existing channel replaces it and bumps revision exactly once.
    let before_dup = view.revision();
    let replacement = ChannelInfo {
        id: 3,
        parent_id: 0,
        name: "Replaced".to_string(),
        ..ChannelInfo::default()
    };
    assert!(view.apply_channel_created(replacement, Some(1)));
    assert_eq!(view.revision(), before_dup + 1);
    assert!(view.inconsistent());
    assert_eq!(view.channel(3).expect("channel 3").name, "Replaced");

    // Creating channel id 0 is rejected, marks inconsistent, and does not insert id 0.
    let logger = RecordingLogger::new();
    let mut fresh = ViewStore::with_logger(Arc::clone(&logger) as Arc<dyn Logger>);
    fresh.reset();
    fresh.collect_channel(parse_channel(&tree_row(1, 0, 0)));
    fresh.finish().expect("live");
    let before_zero = fresh.revision();
    assert!(!fresh.apply_channel_created(
        ChannelInfo {
            id: 0,
            name: "Zero".to_string(),
            ..ChannelInfo::default()
        },
        Some(0),
    ));
    assert_eq!(fresh.revision(), before_zero + 1);
    assert!(fresh.inconsistent());
    assert_eq!(fresh.channel(0), None);
    assert_eq!(
        logger.debug_entries(),
        vec![(
            "a channel event could not be placed".to_string(),
            vec!["event=channelCreated".to_string(), "channel=0".to_string()]
        )]
    );
}

#[test]
fn roster_operations_track_revisions_channel_groups_and_self_client() {
    let mut view = start_tree();
    assert_eq!(view.self_client(), None);

    view.set_self_id(10);
    assert_eq!(view.self_client(), None);

    let rev0 = view.revision();
    view.enter_client(parse_client(&row(&[
        ("clid", "10"),
        ("ctid", "2"),
        ("client_nickname", "watcher"),
        ("client_unique_identifier", "uid10"),
        ("client_servergroups", "8"),
    ])));
    assert_eq!(view.revision(), rev0 + 1);
    assert_eq!(view.self_client().expect("self").nickname, "watcher");

    // Move known client returns previous channel id and advances revision; unknown client is a no-op.
    let rev1 = view.revision();
    assert_eq!(view.move_client(10, 3), Some(2));
    assert_eq!(view.revision(), rev1 + 1);
    assert_eq!(view.client(10).expect("client 10").channel_id, 3);
    assert_eq!(view.move_client(999, 1), None);
    assert_eq!(view.revision(), rev1 + 1);

    // Channel group change applies only when target channel matches the client's current channel.
    let rev2 = view.revision();
    view.set_client_channel_group(10, 2, 5, 2);
    assert_eq!(view.revision(), rev2);
    assert_eq!(view.client(10).expect("client 10").channel_group_id, None);
    view.set_client_channel_group(999, 3, 5, 3);
    assert_eq!(view.revision(), rev2);
    view.set_client_channel_group(10, 3, 5, 1);
    assert_eq!(view.revision(), rev2 + 1);
    assert_eq!(
        view.client(10).expect("client 10").channel_group_id,
        Some(5)
    );
    assert_eq!(
        view.client(10)
            .expect("client 10")
            .channel_group_inherited_channel_id,
        Some(1)
    );

    // Leave removes the client and returns the previous record; unknown client leaves revision intact.
    let rev3 = view.revision();
    let left = view.leave_client(10).expect("left 10");
    assert_eq!(left.id, 10);
    assert_eq!(left.channel_id, 3);
    assert_eq!(view.revision(), rev3 + 1);
    assert_eq!(view.self_client(), None);
    assert_eq!(view.leave_client(10), None);
    assert_eq!(view.revision(), rev3 + 1);

    // Empty group lists still mark groups_loaded once both lists have arrived.
    let rev4 = view.revision();
    view.set_channel_groups(vec![]);
    assert!(!view.groups_loaded());
    assert_eq!(view.revision(), rev4);
    view.set_server_groups(vec![]);
    assert!(view.groups_loaded());
    assert_eq!(view.revision(), rev4 + 1);
}

#[tokio::test]
async fn server_view_when_ready_and_snapshot_isolation() {
    let store = Arc::new(RwLock::new(ViewStore::default()));
    let view = ServerView::new(Arc::clone(&store));

    // Aborted signal rejects immediately with its reason and leaves Empty untouched.
    let aborted = AbortSignal::new();
    aborted.abort_with_reason("stop");
    let err = view
        .when_ready(Some(&aborted))
        .await
        .expect_err("aborted signal must reject");
    assert!(err.to_string().contains("stop"));
    assert_eq!(view.status(), ViewStatus::Empty);

    // Aborting mid-wait rejects and removes the waiter registration.
    let mid_signal = AbortSignal::new();
    let mid_view = view.clone();
    let mid_sig_clone = mid_signal.clone();
    let mid_task = tokio::spawn(async move { mid_view.when_ready(Some(&mid_sig_clone)).await });
    tokio::task::yield_now().await;
    assert_eq!(store.read().waiter_count(), 1);
    mid_signal.abort_with_reason("cancelled");
    let mid_err = mid_task
        .await
        .expect("task")
        .expect_err("cancelled wait must reject");
    assert!(mid_err.to_string().contains("cancelled"));
    assert_eq!(store.read().waiter_count(), 0);

    // Waiting across Loading resolves once finish() transitions to Live.
    store.write().reset();
    store
        .write()
        .collect_channel(parse_channel(&tree_row(1, 0, 0)));
    store
        .write()
        .collect_channel(parse_channel(&tree_row(2, 1, 0)));
    store.write().seed_server(&row(&[
        ("virtualserver_name", "Before"),
        ("virtualserver_maxclients", "32"),
    ]));
    store.write().enter_client(parse_client(&row(&[
        ("clid", "4"),
        ("ctid", "2"),
        ("client_nickname", "Alice"),
    ])));
    let waiter_view = view.clone();
    let ready_task = tokio::spawn(async move { waiter_view.when_ready(None).await });
    tokio::task::yield_now().await;
    assert_eq!(store.read().waiter_count(), 1);
    store.write().finish().expect("live");
    ready_task
        .await
        .expect("task")
        .expect("when_ready resolves on finish");
    assert_eq!(store.read().waiter_count(), 0);
    // Already Live resolves immediately.
    view.when_ready(None).await.expect("already live");

    // Snapshots read from ServerView remain unchanged after later mutations.
    let channels_before = view.channels();
    let children_before = view.children(1);
    let path_before = view.path(2);
    let clients_before = view.clients();
    let server_before = view.server();

    {
        let mut s = store.write();
        s.apply_channel_created(
            ChannelInfo {
                id: 3,
                parent_id: 1,
                name: "Added".to_string(),
                ..ChannelInfo::default()
            },
            Some(2),
        );
        s.patch_server(&row(&[("virtualserver_name", "After")]));
        s.enter_client(parse_client(&row(&[
            ("clid", "5"),
            ("ctid", "2"),
            ("client_nickname", "Bob"),
        ])));
    }

    assert_eq!(channels_before.len(), 2);
    assert_eq!(children_before.len(), 1);
    assert_eq!(path_before.len(), 2);
    assert_eq!(clients_before.len(), 1);
    assert_eq!(server_before.name, "Before");
    assert_eq!(view.channels().len(), 3);
    assert_eq!(view.children(1).len(), 2);
    assert_eq!(view.clients().len(), 2);
    assert_eq!(view.server().name, "After");

    // Ending with a disconnect rejects when_ready with NotConnected; ending with an error preserves it.
    store.write().end(None);
    assert!(matches!(
        view.when_ready(None).await,
        Err(Error::NotConnected(_))
    ));

    store.write().reset();
    let pending_view = view.clone();
    let err_task = tokio::spawn(async move { pending_view.when_ready(None).await });
    tokio::task::yield_now().await;
    store
        .write()
        .end(Some(Error::Teamspeak("kicked by server".to_string())));
    let stale_err = err_task
        .await
        .expect("task")
        .expect_err("end with error rejects waiter");
    assert!(stale_err.to_string().contains("kicked by server"));
    let immediate_stale = view
        .when_ready(None)
        .await
        .expect_err("stale view rejects when_ready");
    assert!(immediate_stale.to_string().contains("kicked by server"));
}
