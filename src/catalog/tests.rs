use super::*;
use crate::wire::{NodeRole, PlayerType};
use std::net::Ipv4Addr;

fn ann(name: &str, players: usize) -> Announcement {
    Announcement {
        players: (0..players)
            .map(|i| PlayerInfo {
                name: format!("p{i}"),
                id: i as i32 + 1,
                addr: None,
                role: if i == 0 {
                    NodeRole::Master
                } else {
                    NodeRole::Normal
                },
                ptype: PlayerType::Human,
                score: 0,
                status: PlayerStatus::Playing,
            })
            .collect(),
        config: Config::default(),
        can_join: true,
        game_name: name.into(),
    }
}

fn a(n: u8) -> SocketAddrV4 {
    SocketAddrV4::new(Ipv4Addr::new(10, 0, 0, n), 9000)
}

#[test]
fn same_game_from_lan_and_server_is_one_entry() {
    let mut c = Catalog::new();
    let t = Instant::now();
    c.ingest(t, a(1), &[ann("g", 2)], Source::Lan);
    c.ingest(t, a(1), &[ann("g", 2)], Source::Server);
    let list = c.list();
    assert_eq!(list.len(), 1);
    assert!(list[0].from_lan(t) && list[0].from_server(t));
}

#[test]
fn sources_expire_independently_at_the_ttl_boundary() {
    let mut c = Catalog::new();
    let t = Instant::now();
    c.ingest(t, a(1), &[ann("g", 1)], Source::Lan);
    c.ingest(
        t + Duration::from_secs(1),
        a(1),
        &[ann("g", 1)],
        Source::Server,
    );
    let entry = c.list()[0];
    assert!(entry.from_lan(t + ENTRY_TTL));
    assert!(entry.from_server(t + ENTRY_TTL));
    assert!(!entry.from_lan(t + ENTRY_TTL + Duration::from_millis(1)));
    assert!(entry.from_server(t + ENTRY_TTL + Duration::from_secs(1)));
    assert!(!entry.from_server(t + ENTRY_TTL + Duration::from_millis(1001)));
}

#[test]
fn entries_expire_and_invalid_games_are_skipped() {
    let mut c = Catalog::new();
    let t = Instant::now();
    let mut bad = ann("", 1);
    bad.game_name.clear();
    c.ingest(t, a(1), &[ann("ok", 1), bad, ann("big", 7)], Source::Lan);
    assert_eq!(c.list().len(), 1);
    c.expire(t + Duration::from_millis(3100));
    assert!(c.list().is_empty());
}

#[test]
fn same_name_from_different_hosts_are_distinct() {
    let mut c = Catalog::new();
    let t = Instant::now();
    c.ingest(t, a(1), &[ann("g", 1)], Source::Lan);
    c.ingest(t, a(2), &[ann("g", 1)], Source::Lan);
    assert_eq!(c.list().len(), 2);
}

#[test]
fn playing_availability_does_not_prevent_spectating() {
    let mut c = Catalog::new();
    let t = Instant::now();
    let mut game = ann("crowded", 1);
    game.can_join = false;
    c.ingest(t, a(1), &[game], Source::Lan);

    let entry = c.list()[0];
    assert!(!entry.can_play());
    assert!(entry.can_watch());
}

#[test]
fn catalog_flood_is_bounded_without_evicting_live_games_or_blocking_updates() {
    let now = Instant::now();
    let mut c = Catalog::new();
    for i in 0..2000 {
        c.ingest(now, a(1), &[ann(&format!("g{i}"), 1)], Source::Lan);
    }
    assert!(c.list().len() <= 256);
    let first = GameKey {
        name: "g0".into(),
        addr: a(1),
    };
    c.ingest(
        now + Duration::from_secs(2),
        a(1),
        &[ann("g0", 2)],
        Source::Server,
    );
    assert_eq!(c.get(&first).unwrap().participants(), 2);
    assert!(
        c.get(&first)
            .unwrap()
            .from_server(now + Duration::from_secs(2))
    );
    c.ingest(
        now + Duration::from_secs(4),
        a(2),
        &[ann("new", 1)],
        Source::Lan,
    );
    assert_eq!(
        c.list().len(),
        2,
        "истёкшие записи освобождают бюджет при приёме"
    );
    assert!(c.get(&first).is_some());
    assert!(
        c.get(&GameKey {
            name: "new".into(),
            addr: a(2)
        })
        .is_some()
    );
}

#[test]
fn join_availability_follows_limits() {
    let mut c = Catalog::new();
    let t = Instant::now();
    c.ingest(t, a(1), &[ann("full", 6)], Source::Lan);
    c.ingest(t, a(2), &[ann("four", 4)], Source::Lan);
    let list = c.list();
    let by_name = |n: &str| {
        list.iter()
            .find(|e| e.key.name == n)
            .copied()
            .expect("игра есть в каталоге")
    };
    assert!(!by_name("full").can_watch(), "6 участников: мест нет");
    assert!(
        by_name("four").can_watch() && !by_name("four").can_play(),
        "4 змейки: только наблюдать"
    );
}
