use std::net::{Ipv4Addr, SocketAddrV4};
use std::time::Instant;

use snakes::node::{Command, Node, PhaseKind};
use snakes::reliable::Out;
use snakes::wire::*;

fn master_addr() -> SocketAddrV4 {
    SocketAddrV4::new(Ipv4Addr::LOCALHOST, 4100)
}
fn client_addr() -> SocketAddrV4 {
    SocketAddrV4::new(Ipv4Addr::LOCALHOST, 4101)
}

struct Joining {
    now: Instant,
    client: Node,
    ack: Message,
    state: Message,
    config: Message,
}

impl Joining {
    fn new() -> Self {
        let now = Instant::now();
        let mut master = Node::new(now, 1, 1);
        master.command(
            now,
            Command::Host {
                game: "g".into(),
                player: "master".into(),
                cfg: Config::default(),
            },
        );
        let mut client = Node::new(now, 2, 1);
        client.set_local(vec![Ipv4Addr::LOCALHOST], client_addr().port());
        client.set_server(Some(master_addr()));
        client.command(
            now,
            Command::HostOnServer {
                game: "g".into(),
                player: "client".into(),
            },
        );
        for out in client.drain_out() {
            if let Out::Unicast(_, bytes) = out {
                master.on_datagram(now, client_addr(), false, &bytes);
            }
        }
        master.on_tick(now);
        let packets: Vec<_> = master
            .drain_out()
            .into_iter()
            .map(|out| match out {
                Out::Unicast(_, bytes) | Out::Multicast(bytes) => decode(&bytes).unwrap(),
            })
            .collect();
        Self {
            now,
            client,
            ack: packets
                .iter()
                .find(|m| matches!(m.body, Body::Ack))
                .unwrap()
                .clone(),
            state: packets
                .iter()
                .find(|m| matches!(m.body, Body::State(_)))
                .unwrap()
                .clone(),
            config: packets
                .iter()
                .find(|m| matches!(m.body, Body::Announcement(_)))
                .unwrap()
                .clone(),
        }
    }
    fn deliver(&mut self, msg: &Message) {
        self.client
            .on_datagram(self.now, master_addr(), false, &encode(msg).unwrap());
    }
    fn finish(&mut self) {
        self.deliver(&self.ack.clone());
        self.deliver(&self.config.clone());
    }
}

#[test]
fn early_state_must_bind_sender_and_local_recipient_before_ack_or_config() {
    type Change = fn(&mut Message);
    let cases: &[(&str, Change)] = &[
        ("sender differs from MASTER", |m| m.sender_id = Some(9)),
        ("MASTER endpoint differs from source", |m| {
            let Body::State(s) = &mut m.body else {
                unreachable!()
            };
            s.players[0].addr = Some(SocketAddrV4::new(Ipv4Addr::LOCALHOST, 9999));
        }),
        ("receiver is not local endpoint owner", |m| {
            let Body::State(s) = &mut m.body else {
                unreachable!()
            };
            s.players.push(PlayerInfo {
                id: 3,
                addr: Some(SocketAddrV4::new(Ipv4Addr::LOCALHOST, 4102)),
                role: NodeRole::Normal,
                status: PlayerStatus::Viewing,
                ..s.players[1].clone()
            });
            s.next_player_id = 4;
            m.receiver_id = Some(3);
        }),
        ("receiver is missing", |m| m.receiver_id = Some(9)),
        ("receiver is MASTER", |m| m.receiver_id = Some(1)),
    ];
    for (name, change) in cases {
        let mut f = Joining::new();
        let mut bad = f.state.clone();
        bad.seq += 5000;
        change(&mut bad);
        f.deliver(&bad);
        assert!(f.client.drain_out().is_empty(), "ACK on {name}");
        f.finish();
        assert_eq!(f.client.phase(), PhaseKind::Joining, "accepted {name}");
        f.deliver(&f.state.clone());
        assert_eq!(
            f.client.phase(),
            PhaseKind::InGame,
            "invalid state poisoned Join: {name}"
        );
    }
}

#[test]
fn nat_observed_endpoint_is_accepted_and_cannot_change_during_join() {
    let mut f = Joining::new();
    f.client
        .set_local(vec![Ipv4Addr::new(192, 168, 1, 2)], 5000);
    let observed = SocketAddrV4::new(Ipv4Addr::new(203, 0, 113, 2), 62000);
    let mut state = f.state.clone();
    let Body::State(s) = &mut state.body else {
        unreachable!()
    };
    s.players[1].addr = Some(observed);
    s.players.push(PlayerInfo {
        id: 3,
        role: NodeRole::Normal,
        status: PlayerStatus::Viewing,
        addr: Some(SocketAddrV4::new(Ipv4Addr::new(198, 51, 100, 3), 5000)),
        ..s.players[1].clone()
    });
    s.next_player_id = 4;
    f.deliver(&state);
    assert_eq!(f.client.drain_out().len(), 1);
    let mut changed = state.clone();
    changed.seq += 1;
    let Body::State(s) = &mut changed.body else {
        unreachable!()
    };
    s.order += 1;
    s.players[1].addr = Some(SocketAddrV4::new(*observed.ip(), observed.port() + 1));
    f.deliver(&changed);
    assert!(
        f.client.drain_out().is_empty(),
        "endpoint должен оставаться согласованным"
    );
    f.finish();
    assert_eq!(
        f.client.game_view().unwrap().players[1].addr,
        Some(observed)
    );
}

#[test]
fn early_state_pins_master_identity_before_join_ack() {
    let mut f = Joining::new();
    f.deliver(&f.state.clone());
    f.client.drain_out();
    let mut wrong = f.ack.clone();
    wrong.sender_id = Some(9);
    f.deliver(&wrong);
    assert!(!f.client.joining_view().unwrap().acked);
    f.finish();
    assert_eq!(f.client.game_view().unwrap().my_id, 2);
}

#[test]
fn invalid_buffered_geometry_is_discarded_when_configuration_arrives() {
    let mut f = Joining::new();
    let mut bad = f.state.clone();
    let Body::State(s) = &mut bad.body else {
        unreachable!()
    };
    s.foods.push(s.foods[0]);
    f.deliver(&bad);
    assert_eq!(f.client.drain_out().len(), 1, "геометрия пока неизвестна");
    f.finish();
    assert_eq!(f.client.phase(), PhaseKind::Joining);
    let mut good = f.state.clone();
    good.seq += 1;
    f.deliver(&good);
    assert_eq!(f.client.phase(), PhaseKind::InGame);
}

#[test]
fn invalid_snapshot_does_not_extend_the_master_timeout() {
    let mut f = Joining::new();
    f.deliver(&f.state.clone());
    f.finish();
    assert_eq!(f.client.game_view().unwrap().role, NodeRole::Deputy);
    f.now += std::time::Duration::from_millis(900);
    let mut bad = f.state.clone();
    bad.seq += 5000;
    let Body::State(s) = &mut bad.body else {
        unreachable!()
    };
    s.foods.push(s.foods[0]);
    f.deliver(&bad);
    f.client
        .on_tick(f.now + std::time::Duration::from_millis(100));
    assert_eq!(f.client.game_view().unwrap().role, NodeRole::Master);
}

#[test]
fn invalid_in_game_snapshot_does_not_advance_world_or_replay_window() {
    let mut f = Joining::new();
    f.deliver(&f.state.clone());
    f.finish();
    let initial = f.client.game_view().unwrap().order;
    f.client.drain_out();
    for bad_sender in [false, true] {
        let mut bad = f.state.clone();
        bad.seq += 5000;
        let Body::State(s) = &mut bad.body else {
            unreachable!()
        };
        s.order += 100;
        if bad_sender {
            s.players[0].addr = Some(SocketAddrV4::new(Ipv4Addr::LOCALHOST, 9999));
        } else {
            s.foods.push(s.foods[0]);
        }
        f.deliver(&bad);
        assert_eq!(f.client.game_view().unwrap().order, initial);
        assert!(
            f.client.drain_out().is_empty(),
            "некорректный State не подтверждается"
        );
    }
    let mut good = f.state.clone();
    good.seq += 10;
    let Body::State(s) = &mut good.body else {
        unreachable!()
    };
    s.order += 1;
    f.deliver(&good);
    assert_eq!(f.client.game_view().unwrap().order, initial + 1);
}
