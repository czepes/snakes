use super::*;

fn host_at_order(now: Instant, order: i32) -> Node {
    let mut node = Node::new(now, 1, 1);
    node.command(
        now,
        Command::Host {
            game: "g".into(),
            player: "host".into(),
            cfg: Config::default(),
        },
    );
    let Phase::InGame(game) = &mut node.phase else {
        panic!("игра не создана");
    };
    game.order = order;
    node.drain_events();
    node
}

fn join_viewer(node: &mut Node, now: Instant, addr: SocketAddrV4) {
    let join = Message {
        seq: 1,
        ..Message::join("g", "deputy", PlayerType::Human, PlayerStatus::Viewing)
    };
    node.on_datagram(now, addr, false, &encode(&join).unwrap());
    node.drain_out();
    node.drain_events();
}

#[test]
fn mismatched_join_names_do_not_admit_or_advance_the_window() {
    let now = Instant::now();
    let mut node = host_at_order(now, 0);
    let peer = SocketAddrV4::new(Ipv4Addr::LOCALHOST, 4000);
    let mut join = Message {
        seq: 5000,
        game_name: Some("g".into()),
        ..Message::join("other", "client", PlayerType::Human, PlayerStatus::Viewing)
    };
    node.on_datagram(now, peer, false, &encode(&join).unwrap());
    assert_eq!(node.game_view().unwrap().players.len(), 1);
    assert!(node.drain_out().is_empty());
    join.seq = 1;
    let Body::Join { game_name, .. } = &mut join.body else {
        unreachable!()
    };
    *game_name = "g".into();
    for (sender_id, receiver_id) in [(Some(2), None), (None, Some(9))] {
        let wrong = Message {
            seq: 5001,
            sender_id,
            receiver_id,
            ..join.clone()
        };
        node.on_datagram(now, peer, false, &encode(&wrong).unwrap());
        assert_eq!(node.game_view().unwrap().players.len(), 1);
        assert!(node.drain_out().is_empty());
    }
    node.on_datagram(now, peer, false, &encode(&join).unwrap());
    assert_eq!(node.game_view().unwrap().players.len(), 2);
}

#[test]
fn stale_handover_is_acked_without_changing_role_or_world() {
    let now = Instant::now();
    let mut node = deputy_at_order(now, 10);
    let master = SocketAddrV4::new(Ipv4Addr::LOCALHOST, 4000);
    let handover = Message {
        seq: 50,
        ..Message::request(
            "g",
            Some(2),
            Some(1),
            Body::RoleChange {
                sender: Some(NodeRole::Normal),
                receiver: Some(NodeRole::Master),
                order: 9,
            },
        )
    };
    node.on_datagram(now, master, false, &encode(&handover).unwrap());
    let view = node.game_view().unwrap();
    assert_eq!(view.role, NodeRole::Deputy);
    assert_eq!(view.order, 10);
    assert_eq!(view.players.len(), 2);
    assert!(node.drain_out().iter().any(|out| match out {
        Out::Unicast(to, bytes) if *to == master => {
            let reply = decode(bytes).unwrap();
            reply.seq == handover.seq && matches!(reply.body, Body::Ack)
        }
        _ => false,
    }));
}

#[test]
fn current_or_newer_handover_promotes_the_deputy_and_increases_order() {
    let now = Instant::now();
    let master = SocketAddrV4::new(Ipv4Addr::LOCALHOST, 4000);
    for order in [10, 11, 20] {
        let mut node = deputy_at_order(now, 10);
        let handover = Message {
            seq: 50,
            ..Message::request(
                "g",
                Some(2),
                Some(1),
                Body::RoleChange {
                    sender: Some(NodeRole::Normal),
                    receiver: Some(NodeRole::Master),
                    order,
                },
            )
        };
        node.on_datagram(now, master, false, &encode(&handover).unwrap());
        let view = node.game_view().unwrap();
        assert_eq!(view.role, NodeRole::Master);
        assert_eq!(view.order, order.max(11));
        assert_eq!(view.players.len(), 1);
    }
}

#[test]
fn leaving_removes_command_watermarks_but_keeps_the_replay_window() {
    let now = Instant::now();
    let mut node = host_at_order(now, 0);
    let peer = SocketAddrV4::new(Ipv4Addr::LOCALHOST, 4000);
    for round in 0..80 {
        let base = round * 4 + 1;
        let join = Message {
            seq: base,
            ..Message::join("g", "viewer", PlayerType::Human, PlayerStatus::Viewing)
        };
        node.on_datagram(now, peer, false, &encode(&join).unwrap());
        let id = node.game_view().unwrap().players[1].id;
        for (offset, body) in [
            (1, Body::Steer(Dir::Up)),
            (2, Body::StatusChange(PlayerStatus::Viewing)),
            (3, Body::Leave),
        ] {
            let msg = Message {
                seq: base + offset,
                ..Message::request("g", Some(id), Some(1), body)
            };
            node.on_datagram(now, peer, false, &encode(&msg).unwrap());
        }
        let Phase::InGame(game) = &node.phase else {
            unreachable!()
        };
        assert!(game.m.steer_seq.is_empty());
        assert!(game.m.status_seq.is_empty());
        node.drain_out();
        let leave = Message {
            seq: base + 3,
            ..Message::request("g", Some(id), Some(1), Body::Leave)
        };
        node.on_datagram(now, peer, false, &encode(&leave).unwrap());
        assert_eq!(
            node.drain_out().len(),
            1,
            "повтор Leave всё ещё подтверждается"
        );
    }
}

#[test]
fn announcement_reports_real_playing_availability_without_changing_the_world() {
    let now = Instant::now();
    let mut node = host_at_order(now, 0);
    let Phase::InGame(game) = &mut node.phase else {
        unreachable!()
    };
    assert!(game.announcement().can_join);
    game.world.cfg.width = 10;
    game.world.cfg.height = 10;
    game.world.snakes[0].cells = (0..10)
        .map(|x| (x, 0))
        .chain((1..=5).map(|y| (9, y)))
        .chain((0..9).rev().map(|x| (x, 5)))
        .collect();
    let before = game.build_state();
    assert!(!game.announcement().can_join, "нет свободного квадрата 5×5");
    assert_eq!(game.build_state(), before);
    game.world.snakes.clear();
    assert!(game.announcement().can_join);
    game.world.foods = (0..10).flat_map(|y| (0..10).map(move |x| (x, y))).collect();
    assert!(
        !game.announcement().can_join,
        "еда не допускает размещение головы и хвоста"
    );
    game.world.foods.clear();
    game.world.cfg = Config::default();
    for id in 1..=4 {
        assert!(game.world.place_snake(id, &mut node.rng));
    }
    assert!(!game.announcement().can_join, "достигнут лимит змеек");
    game.world.snakes.clear();
    game.players = (1..=6)
        .map(|id| PlayerInfo {
            id,
            ..game.players[0].clone()
        })
        .collect();
    assert!(!game.announcement().can_join, "достигнут лимит участников");
}

#[test]
fn invalid_lobby_commands_report_failures_without_starting_a_session() {
    let now = Instant::now();
    let mut node = Node::new(now, 1, 1);
    node.command(
        now,
        Command::Host {
            game: "".into(),
            player: "host".into(),
            cfg: Config::default(),
        },
    );
    node.command(
        now,
        Command::HostOnServer {
            game: "g".into(),
            player: "host".into(),
        },
    );
    node.set_server(Some(SocketAddrV4::new(Ipv4Addr::LOCALHOST, 9193)));
    node.command(
        now,
        Command::HostOnServer {
            game: "".into(),
            player: "host".into(),
        },
    );
    node.command(
        now,
        Command::Join {
            key: GameKey {
                name: "g".into(),
                addr: SocketAddrV4::new(Ipv4Addr::LOCALHOST, 4000),
            },
            player: "".into(),
            status: PlayerStatus::Viewing,
        },
    );
    assert_eq!(node.phase(), PhaseKind::Lobby);
    assert!(node.drain_out().is_empty());
    let failures = node
        .drain_events()
        .into_iter()
        .filter(|e| matches!(e, Event::Failure(_)))
        .count();
    assert_eq!(failures, 4);
}

#[test]
fn inviting_the_server_is_allowed_only_for_an_active_master() {
    let now = Instant::now();
    let server = SocketAddrV4::new(Ipv4Addr::LOCALHOST, 9193);
    let mut node = Node::new(now, 1, 1);
    node.set_server(Some(server));
    node.command(now, Command::InviteRobot);
    assert!(node.drain_out().is_empty());
    node.command(
        now,
        Command::Host {
            game: "g".into(),
            player: "host".into(),
            cfg: Config::default(),
        },
    );
    node.command(now, Command::InviteRobot);
    let packets = node.drain_out();
    assert!(packets.iter().any(|out| match out {
        Out::Unicast(to, bytes) if *to == server => matches!(decode(bytes).unwrap().body, Body::Announcement(games) if games.len() == 1 && games[0].game_name == "g"),
        _ => false,
    }));
    assert!(
        node.drain_events()
            .iter()
            .any(|e| matches!(e, Event::Notice(reason) if reason.contains("Приглашение")))
    );
    node.command(now, Command::Leave);
    node.command(now, Command::InviteRobot);
    assert!(node.drain_out().is_empty());
}

#[test]
fn quitting_while_joining_returns_to_lobby_and_emits_exit() {
    let now = Instant::now();
    let mut node = Node::new(now, 1, 1);
    node.command(
        now,
        Command::Join {
            key: GameKey {
                name: "g".into(),
                addr: SocketAddrV4::new(Ipv4Addr::LOCALHOST, 4000),
            },
            player: "player".into(),
            status: PlayerStatus::Viewing,
        },
    );
    assert_eq!(node.phase(), PhaseKind::Joining);
    node.command(now, Command::Quit);
    assert_eq!(node.phase(), PhaseKind::Lobby);
    assert!(node.drain_events().contains(&Event::Exited));
}

#[test]
fn first_status_request_after_zero_join_is_not_treated_as_stale() {
    let now = Instant::now();
    let mut node = host_at_order(now, 0);
    let peer = SocketAddrV4::new(Ipv4Addr::LOCALHOST, 4000);
    let join = Message::join("g", "viewer", PlayerType::Human, PlayerStatus::Viewing);
    node.on_datagram(now, peer, false, &encode(&join).unwrap());
    let change = Message {
        seq: 1,
        ..Message::request(
            "g",
            Some(2),
            Some(1),
            Body::StatusChange(PlayerStatus::Playing),
        )
    };
    node.on_datagram(now, peer, false, &encode(&change).unwrap());
    assert_eq!(
        node.game_view()
            .unwrap()
            .players
            .iter()
            .find(|p| p.id == 2)
            .unwrap()
            .status,
        PlayerStatus::Playing
    );
}

#[test]
fn first_steer_after_zero_join_is_applied() {
    let now = Instant::now();
    let mut node = host_at_order(now, 0);
    let peer = SocketAddrV4::new(Ipv4Addr::LOCALHOST, 4000);
    let join = Message::join("g", "player", PlayerType::Human, PlayerStatus::Playing);
    node.on_datagram(now, peer, false, &encode(&join).unwrap());
    let world = node.debug_world_mut().unwrap();
    for snake in &mut world.snakes {
        let head = if snake.owner == 2 { (10, 7) } else { (1, 1) };
        snake.cells = [head, (head.0 - 1, head.1)].into_iter().collect();
        snake.dir = Dir::Right;
    }
    world.foods.clear();
    let steer = Message {
        seq: 1,
        ..Message::request("g", Some(2), Some(1), Body::Steer(Dir::Up))
    };
    node.on_datagram(now, peer, false, &encode(&steer).unwrap());
    let ping = Message {
        seq: 2,
        ..Message::request("g", Some(2), Some(1), Body::Ping)
    };
    node.on_datagram(
        now + Duration::from_millis(500),
        peer,
        false,
        &encode(&ping).unwrap(),
    );
    node.on_tick(now + Duration::from_secs(1));
    assert_eq!(
        node.game_view().unwrap().world.snake(2).unwrap().dir,
        Dir::Up
    );
}

#[test]
fn master_rejects_each_wrong_participant_id_without_advancing_the_request_window() {
    let now = Instant::now();
    let mut node = host_at_order(now, 0);
    let peer = SocketAddrV4::new(Ipv4Addr::LOCALHOST, 4000);
    join_viewer(&mut node, now, peer);
    for (seq, sender, receiver) in [
        (20, Some(9), Some(1)),
        (21, Some(2), Some(9)),
        (22, None, Some(1)),
        (23, Some(2), None),
    ] {
        let request = Message {
            seq,
            ..Message::request(
                "g",
                sender,
                receiver,
                Body::StatusChange(PlayerStatus::Playing),
            )
        };
        node.on_datagram(now, peer, false, &encode(&request).unwrap());
    }
    assert!(node.drain_out().is_empty());
    assert_eq!(
        node.game_view()
            .unwrap()
            .players
            .iter()
            .find(|p| p.id == 2)
            .unwrap()
            .status,
        PlayerStatus::Viewing
    );
    let valid = Message {
        seq: 20,
        ..Message::request(
            "g",
            Some(2),
            Some(1),
            Body::StatusChange(PlayerStatus::Playing),
        )
    };
    node.on_datagram(now, peer, false, &encode(&valid).unwrap());
    assert_eq!(
        node.game_view()
            .unwrap()
            .players
            .iter()
            .find(|p| p.id == 2)
            .unwrap()
            .status,
        PlayerStatus::Playing
    );
    assert!(node.drain_out().iter().any(|out| match out {
        Out::Unicast(to, bytes) if *to == peer => matches!(decode(bytes).unwrap().body, Body::Ack),
        _ => false,
    }));
}

#[test]
fn master_keeps_separate_ordering_for_status_and_steering() {
    let now = Instant::now();
    let mut node = host_at_order(now, 0);
    let peer = SocketAddrV4::new(Ipv4Addr::LOCALHOST, 4000);
    join_viewer(&mut node, now, peer);
    let send = |node: &mut Node, when, seq, body| {
        let message = Message {
            seq,
            ..Message::request("g", Some(2), Some(1), body)
        };
        node.on_datagram(when, peer, false, &encode(&message).unwrap());
    };
    send(
        &mut node,
        now,
        20,
        Body::StatusChange(PlayerStatus::Playing),
    );
    send(
        &mut node,
        now,
        19,
        Body::StatusChange(PlayerStatus::Viewing),
    );
    assert_eq!(
        node.game_view()
            .unwrap()
            .players
            .iter()
            .find(|p| p.id == 2)
            .unwrap()
            .status,
        PlayerStatus::Playing
    );
    let world = node.debug_world_mut().unwrap();
    for snake in &mut world.snakes {
        let head = if snake.owner == 2 { (10, 7) } else { (1, 1) };
        snake.cells = [head, (head.0 - 1, head.1)].into_iter().collect();
        snake.dir = Dir::Right;
    }
    world.foods.clear();
    send(&mut node, now, 30, Body::Steer(Dir::Up));
    send(&mut node, now, 31, Body::Steer(Dir::Left));
    send(&mut node, now, 29, Body::Steer(Dir::Down));
    let replies = node.drain_out();
    for seq in [20, 19, 30, 31, 29] {
        assert!(
            replies.iter().any(|out| match out {
                Out::Unicast(to, bytes) if *to == peer => {
                    let message = decode(bytes).unwrap();
                    message.seq == seq && matches!(message.body, Body::Ack)
                }
                _ => false,
            }),
            "нет ACK для {seq}"
        );
    }
    send(&mut node, now + Duration::from_millis(500), 32, Body::Ping);
    let next = now + Duration::from_secs(1);
    node.on_tick(next);
    assert_eq!(
        node.game_view().unwrap().world.snake(2).unwrap().dir,
        Dir::Up
    );
    send(
        &mut node,
        next,
        21,
        Body::StatusChange(PlayerStatus::Viewing),
    );
    assert_eq!(
        node.game_view()
            .unwrap()
            .players
            .iter()
            .find(|p| p.id == 2)
            .unwrap()
            .status,
        PlayerStatus::Viewing
    );
}

#[test]
fn requesting_the_current_status_returns_the_current_state_without_a_new_version() {
    let now = Instant::now();
    let mut node = host_at_order(now, 0);
    let viewer = SocketAddrV4::new(Ipv4Addr::LOCALHOST, 4000);
    join_viewer(&mut node, now, viewer);
    let order = node.game_view().unwrap().order;
    let request = Message {
        seq: 2,
        ..Message::request(
            "g",
            Some(2),
            Some(1),
            Body::StatusChange(PlayerStatus::Viewing),
        )
    };
    node.on_datagram(now, viewer, false, &encode(&request).unwrap());
    let packets: Vec<_> = node
        .drain_out()
        .into_iter()
        .filter_map(|out| match out {
            Out::Unicast(to, bytes) if to == viewer => Some(decode(&bytes).unwrap()),
            _ => None,
        })
        .collect();
    assert!(
        packets
            .iter()
            .any(|m| m.seq == request.seq && matches!(m.body, Body::Ack))
    );
    assert!(packets.iter().any(|m| matches!(&m.body, Body::State(state) if state.order == order && state.players.iter().any(|p| p.id == 2 && p.status == PlayerStatus::Viewing))));
    assert_eq!(node.game_view().unwrap().order, order);
}

#[test]
fn state_order_ends_game_instead_of_publishing_the_same_version_twice() {
    let now = Instant::now();
    let mut node = host_at_order(now, 0);
    let deputy = SocketAddrV4::new(Ipv4Addr::LOCALHOST, 4000);
    join_viewer(&mut node, now, deputy);
    let Phase::InGame(game) = &mut node.phase else {
        unreachable!();
    };
    game.order = i32::MAX - 1;
    node.command(now, Command::ToggleWatch);
    assert_eq!(node.game_view().unwrap().order, i32::MAX);
    assert!(node.drain_out().iter().any(|out| match out {
        Out::Unicast(to, bytes) if *to == deputy => {
            matches!(decode(bytes).unwrap().body, Body::State(state) if state.order == i32::MAX)
        }
        _ => false,
    }));

    node.command(now, Command::ToggleWatch);
    assert!(node.drain_out().is_empty());
    assert_eq!(node.phase(), PhaseKind::Lobby);
    assert!(
        node.drain_events().iter().any(
            |event| matches!(event, Event::GameOver(reason) if reason.contains("state_order"))
        )
    );
}

fn deputy_at_order(now: Instant, order: i32) -> Node {
    let mut node = host_at_order(now, order);
    let master = SocketAddrV4::new(Ipv4Addr::LOCALHOST, 4000);
    let Phase::InGame(game) = &mut node.phase else {
        unreachable!();
    };
    game.role = NodeRole::Deputy;
    game.players[0].role = NodeRole::Deputy;
    game.players.push(PlayerInfo {
        name: "master".into(),
        id: 2,
        addr: Some(master),
        role: NodeRole::Master,
        ptype: PlayerType::Human,
        score: 0,
        status: PlayerStatus::Viewing,
    });
    game.master_addr = Some(master);
    let link = game.rel.link(master, now);
    link.peer_id = Some(2);
    link.ping = true;
    node
}

#[test]
fn deputy_can_use_the_last_order_after_failover() {
    let now = Instant::now();
    let mut node = deputy_at_order(now, i32::MAX - 1);
    node.on_tick(now + Duration::from_millis(1001));
    assert_eq!(node.game_view().unwrap().role, NodeRole::Master);
    assert_eq!(node.game_view().unwrap().order, i32::MAX);
    node.on_tick(now + Duration::from_millis(2001));
    assert_eq!(node.phase(), PhaseKind::Lobby);
    assert!(
        node.drain_events().iter().any(
            |event| matches!(event, Event::GameOver(reason) if reason.contains("state_order"))
        )
    );
}

#[test]
fn deputy_does_not_publish_a_reused_order_on_failover() {
    let now = Instant::now();
    let mut node = deputy_at_order(now, i32::MAX);
    node.on_tick(now + Duration::from_millis(1001));
    assert_eq!(node.phase(), PhaseKind::Lobby);
    assert!(
        node.drain_events().iter().any(
            |event| matches!(event, Event::GameOver(reason) if reason.contains("state_order"))
        )
    );
    assert!(!node.drain_out().iter().any(|out| match out {
        Out::Unicast(_, bytes) | Out::Multicast(bytes) => {
            matches!(
                decode(bytes).unwrap().body,
                Body::State(_) | Body::RoleChange { .. }
            )
        }
    }));
}

#[test]
fn master_cannot_handover_with_an_exhausted_state_order() {
    let now = Instant::now();
    let mut node = host_at_order(now, 0);
    let deputy = SocketAddrV4::new(Ipv4Addr::LOCALHOST, 4000);
    join_viewer(&mut node, now, deputy);
    let Phase::InGame(game) = &mut node.phase else {
        unreachable!();
    };
    game.order = i32::MAX;
    node.command(now, Command::Leave);
    let state = node
        .drain_out()
        .into_iter()
        .find_map(|out| match out {
            Out::Unicast(_, bytes) => {
                let message = decode(&bytes).unwrap();
                matches!(message.body, Body::State(_)).then_some(message)
            }
            _ => None,
        })
        .unwrap();
    let ack = Message::ack(state.seq, "g", Some(2), Some(1));
    node.on_datagram(now, deputy, false, &encode(&ack).unwrap());
    assert_eq!(node.phase(), PhaseKind::Lobby);
    assert!(
        node.drain_events().iter().any(
            |event| matches!(event, Event::GameOver(reason) if reason.contains("state_order"))
        )
    );
    assert!(!node.drain_out().iter().any(|out| match out {
        Out::Unicast(_, bytes) | Out::Multicast(bytes) => {
            matches!(decode(bytes).unwrap().body, Body::RoleChange { .. })
        }
    }));
}

#[test]
fn sequence_exhaustion_ends_the_session_without_reusing_a_number() {
    let now = Instant::now();
    let mut node = Node::new(now, 1, i64::MAX - 1);
    node.command(
        now,
        Command::Host {
            game: "g".into(),
            player: "host".into(),
            cfg: Config::default(),
        },
    );
    node.on_tick(now);
    let Out::Multicast(bytes) = node.drain_out().pop().unwrap() else {
        panic!("ожидался анонс");
    };
    assert_eq!(decode(&bytes).unwrap().seq, i64::MAX - 1);

    let from = SocketAddrV4::new(Ipv4Addr::LOCALHOST, 4000);
    let discover = encode(&Message::discover(1)).unwrap();
    node.on_datagram(now, from, false, &discover);
    let Out::Unicast(_, bytes) = node.drain_out().pop().unwrap() else {
        panic!("ожидался ответ на Discover");
    };
    assert_eq!(decode(&bytes).unwrap().seq, i64::MAX);
    assert_eq!(node.phase(), PhaseKind::Lobby);
    assert!(
        node.drain_events()
            .iter()
            .any(|event| matches!(event, Event::Failure(reason) if reason.contains("msg_seq")))
    );

    node.on_datagram(now, from, false, &discover);
    node.set_server(Some(from));
    node.on_tick(now + Duration::from_secs(1));
    assert!(node.drain_out().is_empty());
    assert!(node.drain_events().is_empty());

    node.command(
        now + Duration::from_secs(1),
        Command::Host {
            game: "new".into(),
            player: "host".into(),
            cfg: Config::default(),
        },
    );
    assert_eq!(node.phase(), PhaseKind::Lobby);
    assert!(
        node.drain_events()
            .iter()
            .any(|event| matches!(event, Event::Failure(reason) if reason.contains("endpoint")))
    );
}
