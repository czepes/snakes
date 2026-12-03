use std::net::{Ipv4Addr, SocketAddrV4};

use snakes::wire::{
    Announcement, Body, Config, Dir, MAX_DATAGRAM, Message, NodeRole, PlayerInfo, PlayerStatus,
    PlayerType, StateMsg, WireSnake, decode, encode,
};

#[test]
fn discovery_constructors_omit_session_addressing() {
    let discover = Message::discover(17);
    assert_eq!(discover.seq, 17);
    assert_eq!(discover.sender_id, None);
    assert_eq!(discover.receiver_id, None);
    assert_eq!(discover.game_name, None);
    assert_eq!(discover.body, Body::Discover);
    assert_eq!(decode(&encode(&discover).unwrap()).unwrap(), discover);

    let games = vec![Announcement {
        players: vec![],
        config: Config::default(),
        can_join: true,
        game_name: "game".into(),
    }];
    let announcement = Message::announcement(23, games.clone());
    assert_eq!(announcement.seq, 23);
    assert_eq!(announcement.sender_id, None);
    assert_eq!(announcement.receiver_id, None);
    assert_eq!(announcement.game_name, None);
    assert_eq!(announcement.body, Body::Announcement(games));
    assert_eq!(
        decode(&encode(&announcement).unwrap()).unwrap(),
        announcement
    );
}

#[test]
fn join_constructor_uses_one_game_name_and_preserves_player_choices() {
    for ptype in [PlayerType::Human, PlayerType::Robot] {
        for status in [PlayerStatus::Playing, PlayerStatus::Viewing] {
            let join = Message::join("game", "player", ptype, status);
            assert_eq!(join.seq, 0);
            assert_eq!(join.sender_id, None);
            assert_eq!(join.receiver_id, None);
            assert_eq!(join.game_name.as_deref(), Some("game"));
            assert_eq!(
                join.body,
                Body::Join {
                    ptype,
                    player_name: "player".into(),
                    game_name: "game".into(),
                    status,
                }
            );
            assert_eq!(decode(&encode(&join).unwrap()).unwrap(), join);
        }
    }
}

#[test]
fn request_constructor_preserves_payload_and_session_addressing() {
    let bodies = [
        Body::Ping,
        Body::Steer(Dir::Left),
        Body::State(StateMsg {
            order: 5,
            snakes: vec![],
            foods: vec![(1, 2)],
            players: vec![],
            next_player_id: 3,
        }),
        Body::Error {
            text: "denied".into(),
            request_seq: 41,
        },
        Body::RoleChange {
            sender: Some(NodeRole::Normal),
            receiver: Some(NodeRole::Master),
            order: 7,
        },
        Body::StatusChange(PlayerStatus::Viewing),
        Body::Leave,
    ];
    for body in bodies {
        for (sender, receiver) in [(Some(3), Some(9)), (Some(3), None), (None, Some(9))] {
            let request = Message::request("game", sender, receiver, body.clone());
            assert_eq!(request.seq, 0);
            assert_eq!(request.sender_id, sender);
            assert_eq!(request.receiver_id, receiver);
            assert_eq!(request.game_name.as_deref(), Some("game"));
            assert_eq!(request.body, body);
            assert_eq!(decode(&encode(&request).unwrap()).unwrap(), request);
        }
    }
}

#[test]
fn ack_constructor_preserves_request_sequence_and_explicit_reply_ids() {
    for seq in [0, 37, i64::MAX] {
        for (sender, receiver) in [(Some(9), Some(3)), (None, Some(3)), (Some(9), None)] {
            let ack = Message::ack(seq, "game", sender, receiver);
            assert_eq!(ack.seq, seq);
            assert_eq!(ack.sender_id, sender);
            assert_eq!(ack.receiver_id, receiver);
            assert_eq!(ack.game_name.as_deref(), Some("game"));
            assert_eq!(ack.body, Body::Ack);
            assert_eq!(decode(&encode(&ack).unwrap()).unwrap(), ack);
        }
    }
}

#[test]
fn udp_transport_preserves_source_endpoint_and_discards_oversized_packets() {
    use std::net::UdpSocket;
    use std::time::{Duration, Instant};

    use snakes::net::Net;
    use snakes::reliable::Out;

    let now = Instant::now();
    let mut net = Net::open(None, false, now).unwrap();
    let peer = UdpSocket::bind("127.0.0.1:0").unwrap();
    peer.set_read_timeout(Some(Duration::from_secs(1))).unwrap();
    let std::net::SocketAddr::V4(peer_addr) = peer.local_addr().unwrap() else {
        unreachable!();
    };
    net.send(&Out::Unicast(peer_addr, vec![1, 2, 3]));
    let mut buf = [0; 16];
    let (len, from) = peer.recv_from(&mut buf).unwrap();
    assert_eq!(&buf[..len], &[1, 2, 3]);
    assert_eq!(from.port(), net.local_port());

    peer.send_to(&vec![0; MAX_DATAGRAM + 1], from).unwrap();
    peer.send_to(&[4, 5, 6], from).unwrap();
    let mut received = Vec::new();
    let deadline = Instant::now() + Duration::from_secs(1);
    while received.is_empty() && Instant::now() < deadline {
        net.recv(|packet| received.push(packet));
        std::thread::yield_now();
    }
    assert_eq!(received.len(), 1);
    assert_eq!(received[0].from, peer_addr);
    assert!(!received[0].multicast);
    assert_eq!(received[0].bytes, [4, 5, 6]);
}

#[test]
fn decoder_rejects_state_collections_above_protocol_limits() {
    let mut message = Message {
        seq: 1,
        sender_id: Some(1),
        receiver_id: Some(2),
        game_name: Some("g".into()),
        body: Body::State(StateMsg {
            order: 1,
            snakes: vec![],
            foods: (0..15).map(|x| (x, 0)).collect(),
            players: vec![],
            next_player_id: 1,
        }),
    };
    assert!(decode(&encode(&message).unwrap()).is_err(), "15 foods");
    let Body::State(state) = &mut message.body else {
        unreachable!()
    };
    state.foods.clear();
    state.snakes = (1..=5)
        .map(|id| WireSnake {
            player_id: id,
            points: vec![(0, 0), (1, 0)],
            dir: Dir::Left,
        })
        .collect();
    assert!(decode(&encode(&message).unwrap()).is_err(), "5 snakes");
}

#[test]
fn maximum_legal_state_fits_in_one_datagram_and_roundtrips() {
    let first_id = i32::MAX - 6;
    let players = (0..6)
        .map(|i| PlayerInfo {
            name: "И".repeat(12),
            id: first_id + i,
            addr: (i != 0).then_some(SocketAddrV4::new(
                Ipv4Addr::new(223, 223, 223, (220 + i) as u8),
                65535,
            )),
            role: match i {
                0 => NodeRole::Master,
                1 => NodeRole::Deputy,
                _ => NodeRole::Normal,
            },
            ptype: PlayerType::Human,
            score: i32::MAX,
            status: if i < 4 {
                PlayerStatus::Playing
            } else {
                PlayerStatus::Viewing
            },
        })
        .collect();
    let snakes = (0..4)
        .map(|i| {
            let mut points = vec![(65 + i * 9, 70)];
            points.extend((0..31).map(|step| if step % 2 == 0 { (1, 0) } else { (0, 1) }));
            WireSnake {
                player_id: first_id + i,
                points,
                dir: Dir::Left,
            }
        })
        .collect();
    let message = Message {
        seq: i64::MAX,
        sender_id: Some(first_id),
        receiver_id: Some(first_id + 1),
        game_name: Some("Я".repeat(16)),
        body: Body::State(StateMsg {
            order: i32::MAX,
            snakes,
            foods: (64..78).map(|x| (x, 90)).collect(),
            players,
            next_player_id: i32::MAX,
        }),
    };

    let bytes = encode(&message).unwrap();
    assert!(
        bytes.len() <= 1145,
        "{} bytes exceeds the specified bound",
        bytes.len()
    );
    assert!(bytes.len() <= MAX_DATAGRAM);
    assert_eq!(decode(&bytes).unwrap(), message);
}
