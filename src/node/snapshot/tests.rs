use std::net::Ipv4Addr;

use super::*;

fn snapshot() -> StateMsg {
    StateMsg {
        order: 1,
        players: vec![
            PlayerInfo {
                name: "master".into(),
                id: 1,
                addr: None,
                role: NodeRole::Master,
                ptype: PlayerType::Human,
                score: 0,
                status: PlayerStatus::Playing,
            },
            PlayerInfo {
                name: "viewer".into(),
                id: 2,
                addr: Some(SocketAddrV4::new(Ipv4Addr::LOCALHOST, 4001)),
                role: NodeRole::Deputy,
                ptype: PlayerType::Human,
                score: 0,
                status: PlayerStatus::Viewing,
            },
        ],
        snakes: vec![WireSnake {
            player_id: 1,
            points: vec![(0, 0), (-1, 0)],
            dir: Dir::Right,
        }],
        foods: vec![(5, 5)],
        next_player_id: 3,
    }
}

#[test]
fn rejects_invalid_snapshot_fields_instead_of_repairing_them() {
    type Change = fn(&mut StateMsg);
    let cases: &[(&str, Change)] = &[
        ("negative order", |s| s.order = -1),
        ("no players", |s| s.players.clear()),
        ("seven players", |s| {
            s.players.extend(
                (3..=7)
                    .map(|id| PlayerInfo {
                        id,
                        addr: Some(SocketAddrV4::new(Ipv4Addr::LOCALHOST, 4000 + id as u16)),
                        role: NodeRole::Normal,
                        ..s.players[1].clone()
                    })
                    .collect::<Vec<_>>(),
            );
            s.next_player_id = 8;
        }),
        ("duplicate ID", |s| s.players[1].id = 1),
        ("no master", |s| s.players[0].role = NodeRole::Normal),
        ("two masters", |s| s.players[1].role = NodeRole::Master),
        ("two deputies", |s| {
            s.players.push(PlayerInfo {
                id: 3,
                addr: Some(SocketAddrV4::new(Ipv4Addr::LOCALHOST, 4002)),
                ..s.players[1].clone()
            });
            s.next_player_id = 4;
        }),
        ("zero port", |s| {
            s.players[1].addr = Some(SocketAddrV4::new(Ipv4Addr::LOCALHOST, 0))
        }),
        ("duplicate owner", |s| s.snakes.push(s.snakes[0].clone())),
        ("unknown owner", |s| s.snakes[0].player_id = 3),
        ("diagonal body", |s| {
            s.snakes[0].points = vec![(0, 0), (1, 1)]
        }),
        ("five snakes", |s| s.snakes = vec![s.snakes[0].clone(); 5]),
        ("zero ID", |s| s.players[1].id = 0),
        ("negative ID", |s| s.players[1].id = -1),
        ("last ID cannot be issued", |s| {
            s.players[1].id = i32::MAX;
            s.next_player_id = i32::MAX;
        }),
        ("negative score", |s| s.players[0].score = -1),
        ("empty name", |s| s.players[0].name.clear()),
        ("long name", |s| s.players[0].name = "я".repeat(13)),
        ("control in name", |s| s.players[0].name = "bad\n".into()),
        ("missing deputy", |s| s.players[1].role = NodeRole::Normal),
        ("missing endpoint", |s| s.players[1].addr = None),
        ("playing without snake", |s| {
            s.players[1].status = PlayerStatus::Playing
        }),
        ("viewing with snake", |s| {
            s.players[0].status = PlayerStatus::Viewing
        }),
        ("duplicate food", |s| s.foods.push(s.foods[0])),
        ("food on body", |s| s.foods.push((19, 0))),
        ("negative food coordinate", |s| s.foods[0] = (-1, 5)),
        ("food outside width", |s| s.foods[0] = (20, 5)),
        ("food outside height", |s| s.foods[0] = (5, 15)),
        ("too much food", |s| {
            s.foods = (0..15).map(|x| (x, 5)).collect()
        }),
        ("repeated body cell", |s| {
            s.snakes[0].points = vec![(0, 0), (1, 0), (-1, 0)]
        }),
        ("stale next ID", |s| s.next_player_id = 2),
        ("negative next ID", |s| s.next_player_id = -1),
    ];
    for (name, change) in cases {
        let mut s = snapshot();
        change(&mut s);
        assert!(
            validate_state(
                Config {
                    width: 20,
                    height: 15,
                    ..Config::default()
                },
                &s
            )
            .is_err(),
            "accepted {name}"
        );
    }
}

#[test]
fn rejects_overlapping_snakes_and_duplicate_endpoints() {
    let mut s = snapshot();
    s.players.push(PlayerInfo {
        id: 3,
        role: NodeRole::Normal,
        ..s.players[1].clone()
    });
    s.next_player_id = 4;
    assert!(
        validate_state(
            Config {
                width: 20,
                height: 15,
                ..Config::default()
            },
            &s
        )
        .is_err(),
        "duplicate endpoints"
    );
    s.players[2].addr = Some(SocketAddrV4::new(Ipv4Addr::LOCALHOST, 4002));
    s.players[2].status = PlayerStatus::Playing;
    s.snakes.push(WireSnake {
        player_id: 3,
        ..s.snakes[0].clone()
    });
    assert!(
        validate_state(
            Config {
                width: 20,
                height: 15,
                ..Config::default()
            },
            &s
        )
        .is_err(),
        "overlapping bodies"
    );
}

#[test]
fn accepts_torus_paths_excess_food_and_exhausted_next_id_without_normalizing_food() {
    let mut s = snapshot();
    s.next_player_id = i32::MAX;
    s.foods = (0..14).map(|x| (x, 5)).collect();
    let super::Snapshot {
        world,
        players,
        next_id: next,
        ..
    } = validate_state(
        Config {
            width: 20,
            height: 15,
            ..Config::default()
        },
        &s,
    )
    .unwrap();
    assert_eq!(world.snakes[0].cells, [(0, 0), (19, 0)]);
    assert_eq!(world.foods, s.foods);
    assert_eq!(players, s.players);
    assert_eq!(next, i32::MAX);
    s.order = 0;
    s.foods = (0..14).map(|x| (x, 0)).collect();
    s.snakes.clear();
    s.players[0].status = PlayerStatus::Viewing;
    s.players[1].addr = Some(SocketAddrV4::new(Ipv4Addr::LOCALHOST, 1));
    assert!(validate_state(Config::default(), &s).is_ok());
    s.players.truncate(1);
    assert!(
        validate_state(Config::default(), &s).is_ok(),
        "одиночный MASTER без DEPUTY"
    );
}

#[test]
fn validates_configuration_and_accepts_all_legal_collection_boundaries() {
    let mut s = snapshot();
    assert!(
        validate_state(
            Config {
                width: 0,
                ..Config::default()
            },
            &s
        )
        .is_err()
    );
    s.players.extend(
        (3..=6)
            .map(|id| PlayerInfo {
                id,
                addr: Some(SocketAddrV4::new(Ipv4Addr::LOCALHOST, 4000 + id as u16)),
                role: NodeRole::Normal,
                status: PlayerStatus::Playing,
                ..s.players[1].clone()
            })
            .collect::<Vec<_>>(),
    );
    s.next_player_id = 7;
    s.snakes.extend((3..=5).map(|id| WireSnake {
        player_id: id,
        points: vec![(id * 3, 2), (-1, 0)],
        dir: Dir::Right,
    }));
    s.players[5].status = PlayerStatus::Viewing;
    assert!(
        validate_state(Config::default(), &s).is_ok(),
        "6 участников и 4 змейки"
    );
}

#[test]
fn sender_endpoint_is_checked_including_explicit_master_address() {
    let from = SocketAddrV4::new(Ipv4Addr::LOCALHOST, 9193);
    let mut s = snapshot();
    assert!(super::matches_sender(&s, from, Some(1)));
    assert!(!super::matches_sender(&s, from, Some(2)));
    s.players[0].addr = Some(from);
    assert!(super::matches_sender(&s, from, Some(1)));
    s.players[1].addr = Some(from);
    assert!(!super::matches_sender(&s, from, Some(1)));
}
