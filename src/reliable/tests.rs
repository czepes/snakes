use super::*;
use std::net::Ipv4Addr;

fn addr(n: u8) -> SocketAddrV4 {
    SocketAddrV4::new(Ipv4Addr::new(10, 0, 0, n), 4000)
}

fn ping_msg() -> Message {
    Message {
        seq: 0,
        sender_id: Some(1),
        receiver_id: Some(2),
        game_name: Some("g".into()),
        body: Body::Steer(crate::wire::Dir::Up),
    }
}

fn ack_for(request: &Message) -> Message {
    Message {
        seq: request.seq,
        sender_id: request.receiver_id,
        receiver_id: request.sender_id,
        game_name: request.game_name.clone(),
        body: Body::Ack,
    }
}

#[test]
fn window_rejects_old_and_replays_duplicates() {
    let mut w = Window::new();
    let request = |seq| Message { seq, ..ping_msg() };
    assert!(matches!(w.classify(&request(5)), Seen::New));
    w.record(&request(5), Some(ack_for(&request(5))));
    assert!(matches!(w.classify(&request(5)), Seen::Duplicate(_)));
    w.record(&request(2000), Some(ack_for(&request(2000))));
    assert!(matches!(w.classify(&request(5)), Seen::Ignore));
    assert!(matches!(w.classify(&request(1500)), Seen::New));
    assert!(matches!(
        w.classify(&request(2000 - SEQ_WINDOW)),
        Seen::Ignore
    ));
    assert!(matches!(
        w.classify(&request(2000 - SEQ_WINDOW + 1)),
        Seen::New
    ));
}

#[test]
fn requests_are_resent_until_acked() {
    let mut ob = Outbox::new(10);
    let mut rel = Reliable::new();
    let t0 = Instant::now();
    let sent = rel
        .send_request(&mut ob, t0, addr(1), Kind::Control, ping_msg())
        .unwrap();
    assert_eq!(sent.seq, 10);
    assert_eq!(ob.out.len(), 1);

    rel.tick(&mut ob, t0 + Duration::from_millis(50), "g", Some(1));
    assert_eq!(ob.out.len(), 1, "рано повторять");
    rel.tick(&mut ob, t0 + Duration::from_millis(120), "g", Some(1));
    assert_eq!(ob.out.len(), 2);

    assert!(
        rel.on_ack(t0 + Duration::from_millis(130), addr(1), &ack_for(&sent))
            .is_some()
    );
    rel.tick(&mut ob, t0 + Duration::from_millis(400), "g", Some(1));
    assert_eq!(ob.out.len(), 2, "после ACK повторов нет");
}

#[test]
fn join_ack_requires_both_assigned_ids() {
    let mut ob = Outbox::new(10);
    let mut rel = Reliable::new();
    let now = Instant::now();
    let join = Message {
        sender_id: None,
        receiver_id: None,
        body: Body::Join {
            ptype: wire::PlayerType::Human,
            player_name: "B".into(),
            game_name: "g".into(),
            status: wire::PlayerStatus::Viewing,
        },
        ..ping_msg()
    };
    let sent = rel
        .send_request(&mut ob, now, addr(1), Kind::Control, join)
        .unwrap();
    for (sender_id, receiver_id) in [(Some(1), None), (None, Some(2))] {
        let incomplete = Message {
            sender_id,
            receiver_id,
            ..ack_for(&sent)
        };
        assert!(rel.on_ack(now, addr(1), &incomplete).is_none());
    }
    let ack = Message {
        sender_id: Some(1),
        receiver_id: Some(2),
        ..ack_for(&sent)
    };
    assert!(rel.on_ack(now, addr(1), &ack).is_some());
}

#[test]
fn status_error_cannot_cancel_other_types_of_request() {
    let mut ob = Outbox::new(10);
    let mut rel = Reliable::new();
    let now = Instant::now();
    let sent = rel
        .send_request(&mut ob, now, addr(1), Kind::Steer, ping_msg())
        .unwrap();
    assert!(!rel.reject_status_change(addr(1), sent.seq));
    assert!(rel.on_ack(now, addr(1), &ack_for(&sent)).is_some());
}

#[test]
fn rejected_join_can_be_acknowledged_without_a_sender_id() {
    let mut ob = Outbox::new(10);
    let mut rel = Reliable::new();
    let now = Instant::now();
    let mut error = ping_msg();
    error.receiver_id = None;
    error.body = Body::Error {
        text: "full".into(),
        request_seq: 42,
    };
    let sent = rel
        .send_request(&mut ob, now, addr(1), Kind::Control, error)
        .unwrap();
    let ack = ack_for(&sent);
    assert!(ack.sender_id.is_none());
    let wrong = Message {
        sender_id: Some(2),
        ..ack.clone()
    };
    assert!(rel.on_ack(now, addr(1), &wrong).is_none());
    assert!(rel.on_ack(now, addr(1), &ack).is_some());
}

#[test]
fn newer_state_replaces_older_but_control_stays() {
    let mut ob = Outbox::new(0);
    let mut rel = Reliable::new();
    let t0 = Instant::now();
    rel.send_request(&mut ob, t0, addr(1), Kind::State, ping_msg());
    rel.send_request(&mut ob, t0, addr(1), Kind::Control, ping_msg());
    rel.send_request(&mut ob, t0, addr(1), Kind::State, ping_msg());
    let kinds: Vec<_> = rel.links[&addr(1)].pending.iter().map(|p| p.kind).collect();
    assert_eq!(kinds, vec![Kind::Control, Kind::State]);
}

#[test]
fn silent_link_times_out_at_exactly_one_second() {
    let mut ob = Outbox::new(0);
    let mut rel = Reliable::new();
    let t0 = Instant::now();
    rel.link(addr(1), t0).ping = true;
    assert!(
        rel.tick(&mut ob, t0 + Duration::from_millis(999), "g", Some(1))
            .is_empty()
    );
    assert_eq!(
        rel.tick(&mut ob, t0 + LINK_TIMEOUT, "g", Some(1)),
        vec![addr(1)]
    );
}

#[test]
fn idle_registered_link_gets_pinged_and_silent_link_times_out() {
    let mut ob = Outbox::new(0);
    let mut rel = Reliable::new();
    let t0 = Instant::now();
    rel.link(addr(1), t0).ping = true;
    assert!(
        rel.tick(&mut ob, t0 + Duration::from_millis(50), "g", Some(1))
            .is_empty()
    );
    assert!(ob.out.is_empty());
    rel.tick(&mut ob, t0 + Duration::from_millis(110), "g", Some(1));
    assert_eq!(ob.out.len(), 1, "должен уйти Ping");
    let dead = rel.tick(&mut ob, t0 + Duration::from_millis(1100), "g", Some(1));
    assert_eq!(dead, vec![addr(1)]);
}

#[test]
fn last_sequence_number_is_never_reused() {
    let mut ob = Outbox::new(i64::MAX);
    assert_eq!(ob.seq(), Some(i64::MAX));
    assert!(matches!(ob.fault, Some(Fault::SequenceExhausted)));
    assert_eq!(ob.seq(), None);
    assert_eq!(ob.seq(), None);
}

#[test]
fn retry_window_expires_at_1024_near_the_sequence_limit() {
    let mut ob = Outbox::new(i64::MAX - SEQ_WINDOW - 1);
    let mut rel = Reliable::new();
    let t0 = Instant::now();
    let first = rel
        .send_request(&mut ob, t0, addr(1), Kind::Control, ping_msg())
        .unwrap();
    ob.next_seq = Some(i64::MAX - 1);
    let last = rel
        .send_request(&mut ob, t0, addr(1), Kind::Control, ping_msg())
        .unwrap();
    assert_eq!(last.seq - first.seq, SEQ_WINDOW);
    ob.out.clear();

    rel.tick(&mut ob, t0 + RESEND_AFTER, "g", Some(1));
    assert_eq!(rel.links[&addr(1)].pending.len(), 1);
    let Out::Unicast(_, bytes) = &ob.out[0] else {
        panic!("ожидался повтор unicast");
    };
    assert_eq!(wire::decode(bytes).unwrap().seq, last.seq);
}

#[test]
fn retries_work_near_the_end_of_the_sequence_range() {
    let mut ob = Outbox::new(i64::MAX - 10);
    let mut rel = Reliable::new();
    let t0 = Instant::now();
    let sent = rel
        .send_request(&mut ob, t0, addr(1), Kind::Control, ping_msg())
        .unwrap();
    assert_eq!(sent.seq, i64::MAX - 10);
    ob.out.clear();

    rel.tick(&mut ob, t0 + RESEND_AFTER, "g", Some(1));
    let Out::Unicast(to, bytes) = &ob.out[0] else {
        panic!("ожидался повтор unicast");
    };
    assert_eq!(*to, addr(1));
    assert_eq!(wire::decode(bytes).unwrap().seq, sent.seq);
    assert!(
        rel.on_ack(t0 + RESEND_AFTER, addr(1), &ack_for(&sent))
            .is_some()
    );
}

fn take_unicasts(ob: &mut Outbox, to: SocketAddrV4) -> Vec<Message> {
    std::mem::take(&mut ob.out)
        .into_iter()
        .map(|out| {
            let Out::Unicast(addr, bytes) = out else {
                panic!("ожидался unicast");
            };
            assert_eq!(addr, to);
            wire::decode(&bytes).unwrap()
        })
        .collect()
}

fn fill_with_controls(rel: &mut Reliable, ob: &mut Outbox, now: Instant) -> Vec<Message> {
    (0..64)
        .map(|_| {
            rel.send_request(
                ob,
                now,
                addr(1),
                Kind::Control,
                Message {
                    body: Body::StatusChange(wire::PlayerStatus::Viewing),
                    ..ping_msg()
                },
            )
            .unwrap()
        })
        .collect()
}

#[test]
fn full_link_defers_control_in_order_and_ignores_ack_before_send() {
    let mut ob = Outbox::new(0);
    let mut rel = Reliable::new();
    let now = Instant::now();
    rel.link(addr(1), now).ping = true;
    let active = fill_with_controls(&mut rel, &mut ob, now);
    assert_eq!(take_unicasts(&mut ob, addr(1)), active);
    let first = rel
        .send_request(
            &mut ob,
            now,
            addr(1),
            Kind::Control,
            Message {
                body: Body::StatusChange(wire::PlayerStatus::Playing),
                ..ping_msg()
            },
        )
        .unwrap();
    let second = rel
        .send_request(
            &mut ob,
            now,
            addr(1),
            Kind::Control,
            Message {
                body: Body::Leave,
                ..ping_msg()
            },
        )
        .unwrap();
    assert!(take_unicasts(&mut ob, addr(1)).is_empty());
    assert!(rel.on_ack(now, addr(1), &ack_for(&first)).is_none());
    assert!(!rel.reject_status_change(addr(1), first.seq));
    assert!(
        rel.send_request(&mut ob, now, addr(1), Kind::Steer, ping_msg())
            .is_none()
    );
    assert!(ob.out.is_empty());
    rel.tick(&mut ob, now + RESEND_AFTER, "g", Some(1));
    assert_eq!(take_unicasts(&mut ob, addr(1)), active);

    for (acked, next) in [(&active[0], first), (&active[1], second)] {
        let later = now + RESEND_AFTER;
        assert!(rel.on_ack(later, addr(1), &ack_for(acked)).is_some());
        rel.tick(&mut ob, later, "g", Some(1));
        assert_eq!(take_unicasts(&mut ob, addr(1)), vec![next]);
    }
}

#[test]
fn full_link_replaces_steer_then_control_takes_its_slot() {
    let mut ob = Outbox::new(0);
    let mut rel = Reliable::new();
    let now = Instant::now();
    let mut active = fill_with_controls(&mut rel, &mut ob, now);
    let acked = active.pop().unwrap();
    assert!(rel.on_ack(now, addr(1), &ack_for(&acked)).is_some());
    let old = rel
        .send_request(&mut ob, now, addr(1), Kind::Steer, ping_msg())
        .unwrap();
    let steering = Message {
        body: Body::Steer(wire::Dir::Down),
        ..ping_msg()
    };
    let newest = rel
        .send_request(&mut ob, now, addr(1), Kind::Steer, steering)
        .unwrap();
    assert!(rel.on_ack(now, addr(1), &ack_for(&old)).is_none());
    let control = rel
        .send_request(
            &mut ob,
            now,
            addr(1),
            Kind::Control,
            Message {
                body: Body::Leave,
                ..ping_msg()
            },
        )
        .unwrap();
    assert!(rel.on_ack(now, addr(1), &ack_for(&newest)).is_none());
    assert!(
        rel.send_request(
            &mut ob,
            now,
            addr(1),
            Kind::Ping,
            Message {
                body: Body::Ping,
                ..ping_msg()
            }
        )
        .is_none()
    );
    assert_eq!(take_unicasts(&mut ob, addr(1)).last(), Some(&control));
    active.push(control);
    rel.tick(&mut ob, now + RESEND_AFTER, "g", Some(1));
    assert_eq!(take_unicasts(&mut ob, addr(1)), active);
}

#[test]
fn deferred_error_cannot_be_replayed_until_first_sent() {
    let mut ob = Outbox::new(0);
    let mut rel = Reliable::new();
    let now = Instant::now();
    let active = fill_with_controls(&mut rel, &mut ob, now);
    ob.out.clear();
    let request = Message {
        seq: 77,
        ..ping_msg()
    };
    let error = rel
        .send_request(
            &mut ob,
            now,
            addr(1),
            Kind::Control,
            Message {
                body: Body::Error {
                    text: "нет места".into(),
                    request_seq: request.seq,
                },
                ..ping_msg()
            },
        )
        .unwrap();
    rel.record(addr(1), &request, error.clone());
    assert!(!rel.new_request(&mut ob, now, addr(1), &request));
    assert!(ob.out.is_empty());

    assert!(rel.on_ack(now, addr(1), &ack_for(&active[0])).is_some());
    rel.tick(&mut ob, now, "g", Some(1));
    assert_eq!(take_unicasts(&mut ob, addr(1)), vec![error.clone()]);
    assert!(!rel.new_request(&mut ob, now, addr(1), &request));
    assert_eq!(take_unicasts(&mut ob, addr(1)), vec![error]);
}

#[test]
fn retarget_at_capacity_retries_sent_controls_and_preserves_deferred_control() {
    let mut ob = Outbox::new(0);
    let mut rel = Reliable::new();
    let now = Instant::now();
    let new_master = |m: Message| Message {
        receiver_id: Some(7),
        ..m
    };
    let active: Vec<_> = fill_with_controls(&mut rel, &mut ob, now)
        .into_iter()
        .map(new_master)
        .collect();
    let deferred = new_master(
        rel.send_request(
            &mut ob,
            now,
            addr(1),
            Kind::Control,
            Message {
                body: Body::Leave,
                ..ping_msg()
            },
        )
        .unwrap(),
    );
    ob.out.clear();
    let later = now + LINK_TIMEOUT;
    rel.retarget(addr(1), addr(2), Some(7), later);
    rel.tick(&mut ob, later, "g", Some(1));
    assert_eq!(take_unicasts(&mut ob, addr(2)), active);
    assert!(rel.on_ack(later, addr(2), &ack_for(&active[0])).is_some());
    rel.tick(&mut ob, later, "g", Some(1));
    assert_eq!(take_unicasts(&mut ob, addr(2)), vec![deferred]);
}

#[test]
fn latest_state_waits_for_room_without_overtaking_controls() {
    let mut ob = Outbox::new(0);
    let mut rel = Reliable::new();
    let now = Instant::now();
    let active = fill_with_controls(&mut rel, &mut ob, now);
    ob.out.clear();
    let control = rel
        .send_request(
            &mut ob,
            now,
            addr(1),
            Kind::Control,
            Message {
                body: Body::Leave,
                ..ping_msg()
            },
        )
        .unwrap();
    let snapshot = |order| Message {
        body: Body::State(wire::StateMsg {
            order,
            snakes: vec![],
            foods: vec![],
            players: vec![],
            next_player_id: 3,
        }),
        ..ping_msg()
    };
    rel.send_request(&mut ob, now, addr(1), Kind::State, snapshot(1));
    rel.send_request(&mut ob, now, addr(1), Kind::State, snapshot(2));
    assert!(ob.out.is_empty());
    assert!(rel.on_ack(now, addr(1), &ack_for(&active[0])).is_some());
    rel.tick(&mut ob, now, "g", Some(1));
    assert_eq!(take_unicasts(&mut ob, addr(1)), vec![control.clone()]);

    assert!(rel.on_ack(now, addr(1), &ack_for(&active[1])).is_some());
    rel.tick(&mut ob, now, "g", Some(1));
    let latest = Message {
        seq: control.seq + 1,
        ..snapshot(2)
    };
    assert_eq!(take_unicasts(&mut ob, addr(1)), vec![latest]);
}

#[test]
fn retarget_keeps_sequence_numbers() {
    let mut ob = Outbox::new(100);
    let mut rel = Reliable::new();
    let t0 = Instant::now();
    rel.send_request(&mut ob, t0, addr(1), Kind::Control, ping_msg());
    rel.retarget(addr(1), addr(2), Some(7), t0 + Duration::from_millis(5));
    assert!(!rel.links.contains_key(&addr(1)));
    let p = &rel.links[&addr(2)].pending[0];
    assert_eq!(p.msg.seq, 100);
    assert_eq!(p.msg.receiver_id, Some(7));
}
