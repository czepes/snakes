use super::*;
use crate::wire::MAX_PLAYERS;
use ratatui::Terminal;
use ratatui::backend::TestBackend;

fn host(node: &mut Node, now: Instant) {
    node.command(
        now,
        Command::Host {
            game: "test".into(),
            player: "Игрок".into(),
            cfg: Config::default(),
        },
    );
    assert_eq!(node.phase(), PhaseKind::InGame);
}

fn tab(ui: &mut Ui, node: &mut Node, now: Instant) {
    ui.on_key(KeyEvent::new(KeyCode::Tab, KeyModifiers::NONE), node, now);
}

#[test]
fn create_form_returns_a_command_without_starting_the_game() {
    let now = Instant::now();
    let mut node = Node::new(now, 42, 1);
    let mut ui = Ui::new("Игрок".into());

    let open = KeyEvent::new(KeyCode::Char('c'), KeyModifiers::NONE);
    assert!(ui.handle_key(open, &node, now).is_none());
    let enter = KeyEvent::new(KeyCode::Enter, KeyModifiers::NONE);
    let command = ui.handle_key(enter, &node, now).unwrap();
    assert!(matches!(
        &command,
        Command::Host { game, player, cfg }
            if game == "Игра" && player == "Игрок"
                && *cfg == (Config { width: 20, height: 15, food_static: 2, state_delay_ms: 300 })
    ));
    assert_eq!(node.phase(), PhaseKind::Lobby);

    node.command(now, command);
    assert_eq!(node.phase(), PhaseKind::InGame);
}

#[test]
fn game_keys_return_commands_without_changing_the_session() {
    let now = Instant::now();
    let mut node = Node::new(now, 42, 1);
    host(&mut node, now);
    let mut ui = Ui::new("Игрок".into());
    let key = |code| KeyEvent::new(code, KeyModifiers::NONE);

    for (code, expected) in [
        (KeyCode::Up, Dir::Up),
        (KeyCode::Char('ы'), Dir::Down),
        (KeyCode::Char('h'), Dir::Left),
        (KeyCode::Char('Д'), Dir::Right),
    ] {
        assert!(
            matches!(ui.handle_key(key(code), &node, now), Some(Command::Steer(d)) if d == expected)
        );
    }
    assert!(matches!(
        ui.handle_key(key(KeyCode::Char('v')), &node, now),
        Some(Command::ToggleWatch)
    ));
    assert!(matches!(
        ui.handle_key(key(KeyCode::Char('r')), &node, now),
        Some(Command::InviteRobot)
    ));
    assert!(matches!(
        ui.handle_key(key(KeyCode::Esc), &node, now),
        Some(Command::Leave)
    ));
    assert!(matches!(
        ui.handle_key(
            KeyEvent::new(KeyCode::Char('c'), KeyModifiers::CONTROL),
            &node,
            now
        ),
        Some(Command::Quit)
    ));
    assert!(ui.handle_key(key(KeyCode::Tab), &node, now).is_none());
    assert_eq!(node.game_view().unwrap().status, PlayerStatus::Playing);
    assert_eq!(node.phase(), PhaseKind::InGame);
}

#[test]
fn joining_screen_shows_the_separate_recovery_timer() {
    use crate::catalog::GameKey;

    let now = Instant::now();
    let mut node = Node::new(now, 42, 1);
    node.command(
        now,
        Command::Join {
            key: GameKey {
                name: "test".into(),
                addr: "127.0.0.1:4000".parse().unwrap(),
            },
            player: "Игрок".into(),
            status: PlayerStatus::Viewing,
        },
    );
    node.on_tick(now + Duration::from_secs(5));
    let mut ui = Ui::with_animations("Игрок".into(), false);
    let mut terminal = minimum_terminal();
    terminal
        .draw(|f| ui.draw(f, &node, now + Duration::from_millis(5500), true))
        .unwrap();
    let text = terminal
        .backend()
        .buffer()
        .content
        .iter()
        .map(|c| c.symbol())
        .collect::<String>();
    assert!(text.contains("Поиск нового ведущего"), "{text}");
    assert!(text.contains("Прошло 0.5 с из 3"), "{text}");
}

#[test]
fn closed_game_can_still_be_joined_as_a_viewer() {
    use crate::wire::{Announcement, Body, Message, decode, encode};
    use std::net::{Ipv4Addr, SocketAddrV4};

    let now = Instant::now();
    let mut node = Node::new(now, 42, 1);
    let mut ui = Ui::new("Игрок".into());
    let address = SocketAddrV4::new(Ipv4Addr::new(10, 0, 0, 1), 4000);
    let announcement = Message {
        seq: 1,
        sender_id: None,
        receiver_id: None,
        game_name: None,
        body: Body::Announcement(vec![Announcement {
            game_name: "Занятая игра".into(),
            config: Config::default(),
            players: vec![],
            can_join: false,
        }]),
    };
    node.on_datagram(now, address, true, &encode(&announcement).unwrap());

    let key = |code| KeyEvent::new(code, KeyModifiers::NONE);
    assert!(ui.handle_key(key(KeyCode::Enter), &node, now).is_none());
    let mut terminal = minimum_terminal();
    terminal.draw(|f| ui.draw(f, &node, now, true)).unwrap();
    let text = terminal
        .backend()
        .buffer()
        .content
        .iter()
        .map(|c| c.symbol())
        .collect::<String>();
    assert!(text.contains("Нет места для змейки"));

    let command = ui.handle_key(key(KeyCode::Char('v')), &node, now).unwrap();
    node.command(now, command);
    assert_eq!(node.phase(), PhaseKind::Joining);
    let packets = node.drain_out();
    let crate::reliable::Out::Unicast(to, bytes) = &packets[0] else {
        panic!("ожидался unicast Join");
    };
    assert_eq!(*to, address);
    assert!(matches!(
        decode(bytes).unwrap().body,
        Body::Join {
            status: PlayerStatus::Viewing,
            ..
        }
    ));

    let cancel = ui.handle_key(key(KeyCode::Esc), &node, now).unwrap();
    node.command(now, cancel);
    assert_eq!(node.phase(), PhaseKind::Lobby);
}

#[test]
fn create_on_server_uses_server_command_and_keeps_parameters_independent() {
    let now = Instant::now();
    let mut node = Node::new(now, 42, 1);
    let mut ui = Ui::new("Игрок".into());
    let key = |code| KeyEvent::new(code, KeyModifiers::NONE);
    node.set_server(Some("127.0.0.1:9193".parse().unwrap()));

    assert!(ui.handle_key(key(KeyCode::Char('c')), &node, now).is_none());
    for _ in 0..5 {
        assert!(ui.handle_key(key(KeyCode::Tab), &node, now).is_none());
    }
    assert!(ui.handle_key(key(KeyCode::Char(' ')), &node, now).is_none());
    let command = ui.handle_key(key(KeyCode::Enter), &node, now).unwrap();
    assert!(
        matches!(&command, Command::HostOnServer { game, player } if game == "Игра" && player == "Игрок")
    );
    node.command(now, command);
    assert_eq!(node.phase(), PhaseKind::Joining);
}

#[test]
fn create_form_edits_parameters_and_limits_game_name_in_utf8_bytes() {
    let now = Instant::now();
    let node = Node::new(now, 42, 1);
    let mut ui = Ui::new("Игрок".into());
    let key = |code| KeyEvent::new(code, KeyModifiers::NONE);
    ui.handle_key(key(KeyCode::Char('c')), &node, now);
    for _ in 0..4 {
        ui.handle_key(key(KeyCode::Backspace), &node, now);
    }
    for _ in 0..17 {
        ui.handle_key(key(KeyCode::Char('Я')), &node, now);
    }
    for (backspaces, value) in [(2, "10"), (2, "100"), (1, "0"), (3, "3000")] {
        ui.handle_key(key(KeyCode::Tab), &node, now);
        for _ in 0..backspaces {
            ui.handle_key(key(KeyCode::Backspace), &node, now);
        }
        for c in value.chars() {
            ui.handle_key(key(KeyCode::Char(c)), &node, now);
        }
    }
    let command = ui.handle_key(key(KeyCode::Enter), &node, now).unwrap();
    assert!(matches!(command, Command::Host { game, cfg, .. }
        if game == "Я".repeat(16)
            && cfg == (Config { width: 10, height: 100, food_static: 0, state_delay_ms: 3000 })));
}

#[test]
fn create_form_rejects_invalid_configuration_without_a_command() {
    let now = Instant::now();
    let node = Node::new(now, 42, 1);
    let mut ui = Ui::new("Игрок".into());
    let key = |code| KeyEvent::new(code, KeyModifiers::NONE);
    ui.handle_key(key(KeyCode::Char('c')), &node, now);
    ui.handle_key(key(KeyCode::Tab), &node, now);
    ui.handle_key(key(KeyCode::Backspace), &node, now);
    ui.handle_key(key(KeyCode::Backspace), &node, now);
    ui.handle_key(key(KeyCode::Char('9')), &node, now);
    assert!(ui.handle_key(key(KeyCode::Enter), &node, now).is_none());
    let mut terminal = minimum_terminal();
    terminal.draw(|f| ui.draw(f, &node, now, true)).unwrap();
    let text = terminal
        .backend()
        .buffer()
        .content
        .iter()
        .map(|c| c.symbol())
        .collect::<String>();
    assert!(text.contains("Ширина и высота: 10–100"));
    assert_eq!(node.phase(), PhaseKind::Lobby);
}

#[test]
fn game_controls_follow_player_status_and_role() {
    let now = Instant::now();
    let mut node = Node::new(now, 42, 1);
    host(&mut node, now);
    let mut view = node.game_view().unwrap();
    for role in [NodeRole::Master, NodeRole::Deputy, NodeRole::Normal] {
        for status in [PlayerStatus::Playing, PlayerStatus::Viewing] {
            view.role = role;
            view.status = status;
            let controls = game_controls(&view);
            let text = controls
                .iter()
                .map(ToString::to_string)
                .collect::<Vec<_>>()
                .join("\n");
            assert_eq!(text.contains("поворот"), status == PlayerStatus::Playing);
            assert_eq!(text.contains("[R]"), role == NodeRole::Master);
            assert!(text.contains(if status == PlayerStatus::Playing {
                "[V] наблюдать"
            } else {
                "[V] играть, если есть место"
            }));
            for key in ["[Tab]", "[Q] / Esc", "Ctrl+C"] {
                assert!(text.contains(key));
            }
            assert!(controls.iter().all(|line| line.width() <= 38));
        }
    }
}

#[test]
fn game_sidebar_fits_all_sections_for_six_players() {
    let now = Instant::now();
    let mut node = Node::new(now, 42, 1);
    host(&mut node, now);
    let mut view = node.game_view().unwrap();
    let players: Vec<_> = (1..=MAX_PLAYERS)
        .map(|id| {
            let mut player = view.players[0].clone();
            player.id = id as i32;
            player.name = format!("Игрок {id}");
            player
        })
        .collect();
    view.players = &players;
    let ui = Ui::with_animations("Игрок".into(), false);
    let height = (players.len() as u16 + 3) + 7 + game_controls(&view).len() as u16 + 2;
    let mut terminal = Terminal::new(TestBackend::new(40, height)).unwrap();
    terminal.draw(|f| ui.draw_side(f, &view, f.area())).unwrap();
    let text = terminal
        .backend()
        .buffer()
        .content
        .chunks(40)
        .map(|row| row.iter().map(|cell| cell.symbol()).collect::<String>())
        .collect::<Vec<_>>()
        .join("\n");
    for label in [
        "Участники",
        "Игрок 6",
        "Параметры игры",
        "Состояние №",
        "Управление",
        "Ctrl+C — закрыть приложение",
    ] {
        assert!(text.contains(label), "Не отображается: {label}");
    }
}

fn minimum_terminal() -> Terminal<TestBackend> {
    let (width, height) = MIN_TERMINAL_SIZE;
    Terminal::new(TestBackend::new(width, height)).unwrap()
}

fn frame_text(terminal: &Terminal<TestBackend>) -> String {
    let buffer = terminal.backend().buffer();
    buffer
        .content
        .chunks(usize::from(buffer.area.width))
        .map(|row| row.iter().map(|cell| cell.symbol()).collect::<String>())
        .collect::<Vec<_>>()
        .join("\n")
}

#[test]
fn small_board_frame_matches_the_cells_without_blank_columns() {
    let now = Instant::now();
    for width in [10, 11, 12, 15] {
        let cfg = Config {
            width,
            height: 10,
            ..Config::default()
        };
        let mut node = Node::new(now, 42, 1);
        node.command(
            now,
            Command::Host {
                game: "test".into(),
                player: "Игрок".into(),
                cfg,
            },
        );
        let mut ui = Ui::with_animations("Игрок".into(), false);
        let mut terminal = minimum_terminal();
        terminal.draw(|f| ui.draw(f, &node, now, false)).unwrap();
        let text = frame_text(&terminal);
        let rows: Vec<_> = text.lines().collect();
        let top = rows.iter().position(|row| row.contains("10 ·")).unwrap();
        let left = rows[top].chars().position(|c| c == '┌').unwrap();
        let right = rows[top].chars().position(|c| c == '┐').unwrap();
        assert_eq!(right - left - 1, width as usize * 2, "{text}");
        for row in &rows[top + 1..top + 11] {
            assert_eq!(row.chars().nth(left), Some('│'), "{text}");
            assert_eq!(row.chars().nth(right), Some('│'), "{text}");
        }
        assert_eq!(rows[top + 11].chars().nth(left), Some('└'), "{text}");
        assert_eq!(rows[top + 11].chars().nth(right), Some('┘'), "{text}");
        let title = if width >= 15 {
            format!("Поле {width}×10 · ход 1000 мс")
        } else {
            format!("{width}×10 · 1000 мс")
        };
        assert!(rows[top].contains(&title), "{text}");
        assert_eq!(rows[top].contains("Поле"), width >= 15, "{text}");
        assert_eq!(rows[top].contains("ход"), width >= 15, "{text}");
    }
}

#[test]
fn board_cells_keep_symbols_and_colors_at_both_cell_widths() {
    use crate::rules::{Snake, World};

    let now = Instant::now();
    let mut node = Node::new(now, 42, 1);
    host(&mut node, now);
    let mut view = node.game_view().unwrap();
    view.cfg = Config {
        width: 10,
        height: 10,
        ..Config::default()
    };
    let mut world = World::new(view.cfg);
    world.snakes.push(Snake {
        owner: view.my_id,
        cells: [(2, 2), (1, 2)].into(),
        dir: Dir::Down,
    });
    world.foods.push((3, 2));
    view.world = &world;
    let mut ui = Ui::with_animations("Игрок".into(), false);
    ui.player_colors.update(view.players);
    for (cw, head, body, direction) in [(1, "●", "█", "."), (2, "•", " ", ".")] {
        let mut terminal = Terminal::new(TestBackend::new(10 * cw + 2, 12)).unwrap();
        for show_direction in [false, true] {
            ui.show_direction = show_direction;
            terminal
                .draw(|f| ui.draw_board(f, &view, f.area(), now))
                .unwrap();
            let buffer = terminal.backend().buffer();
            let head_cell = &buffer[(1 + 2 * cw, 3)];
            assert_eq!(
                head_cell.symbol(),
                if show_direction { direction } else { head }
            );
            assert_eq!(head_cell.bg, PALETTE[0]);
            let body_cell = &buffer[(1 + cw, 3)];
            assert_eq!(body_cell.symbol(), body);
            assert_eq!(
                if cw == 2 { body_cell.bg } else { body_cell.fg },
                PALETTE[0]
            );
            let food = &buffer[(1 + 3 * cw, 3)];
            assert_eq!(food.symbol(), "●");
            assert_eq!(food.fg, Color::Red);
            let empty = &buffer[(1 + 4 * cw, 3)];
            assert_eq!(empty.symbol(), "·");
            assert_eq!(empty.fg, Color::DarkGray);
            if cw == 2 {
                assert_eq!(
                    buffer[(2 + 2 * cw, 3)].symbol(),
                    if show_direction { "." } else { "•" }
                );
                assert_eq!(buffer[(2 + 3 * cw, 3)].symbol(), " ");
                assert_eq!(buffer[(2 + 4 * cw, 3)].symbol(), " ");
            }
        }
    }
}

#[test]
fn board_title_keeps_labels_exactly_when_they_fit() {
    let now = Instant::now();
    let mut node = Node::new(now, 42, 1);
    host(&mut node, now);
    let mut view = node.game_view().unwrap();
    view.cfg = Config {
        width: 10,
        height: 10,
        ..Config::default()
    };
    let mut ui = Ui::with_animations("Игрок".into(), false);
    let title = " Поле 10×10 · ход 1000 мс ";
    let full_width = Line::from(title).width() as u16 + 2;
    for (width, expected) in [
        (full_width - 1, " 10×10 · 1000 мс "),
        (full_width, title),
        (full_width + 1, title),
    ] {
        let mut terminal = Terminal::new(TestBackend::new(width, 12)).unwrap();
        terminal
            .draw(|f| ui.draw_board(f, &view, f.area(), now))
            .unwrap();
        let text = frame_text(&terminal);
        let top = text.lines().next().unwrap();
        assert!(top.contains(expected), "{text}");
        assert!(top.ends_with('┐'), "{text}");
        assert_eq!(top.contains("Поле"), width >= full_width, "{text}");
    }
}

#[test]
fn board_title_preserves_viewport_in_full_and_compact_forms() {
    let now = Instant::now();
    let mut node = Node::new(now, 42, 1);
    host(&mut node, now);
    let mut ui = Ui::with_animations("Игрок".into(), false);
    for (width, expected) in [
        (60, " Поле 40×30 · ход 1000 мс · окно 40×10 "),
        (34, " 40×30 · 1000 мс · окно 32×10 "),
    ] {
        let mut terminal = Terminal::new(TestBackend::new(width, 12)).unwrap();
        terminal
            .draw(|f| ui.draw_board(f, &node.game_view().unwrap(), f.area(), now))
            .unwrap();
        let text = frame_text(&terminal);
        assert!(text.lines().next().unwrap().contains(expected), "{text}");
    }
}

#[test]
fn lobby_sized_window_keeps_game_visible_when_status_and_participants_change() {
    use crate::wire::{Message, PlayerType, encode};

    let now = Instant::now();
    let mut node = Node::new(now, 42, 1);
    let mut ui = Ui::with_animations("Игрок".into(), false);
    let mut terminal = minimum_terminal();
    terminal.draw(|f| ui.draw(f, &node, now, false)).unwrap();
    assert!(frame_text(&terminal).contains("Доступные игры"));

    host(&mut node, now);
    for status in [
        PlayerStatus::Playing,
        PlayerStatus::Viewing,
        PlayerStatus::Playing,
    ] {
        if node.game_view().unwrap().status != status {
            node.command(now, Command::ToggleWatch);
        }
        assert_eq!(node.game_view().unwrap().status, status);
        terminal.draw(|f| ui.draw(f, &node, now, false)).unwrap();
        let text = frame_text(&terminal);
        assert!(!text.contains("Терминал слишком мал"), "{text}");
        assert!(text.contains("Поле"), "{text}");
        assert!(text.contains("Ctrl+C — закрыть приложение"), "{text}");
        assert!(
            text.contains(if status == PlayerStatus::Playing {
                "Вы играете"
            } else {
                "Вы наблюдаете"
            }),
            "{text}"
        );
    }

    for id in 2..=MAX_PLAYERS {
        let join = Message::join(
            "test",
            &format!("Участник{id}"),
            PlayerType::Human,
            PlayerStatus::Viewing,
        );
        let addr = format!("127.0.0.1:{}", 4000 + id).parse().unwrap();
        node.on_datagram(now, addr, false, &encode(&join).unwrap());
        assert_eq!(node.game_view().unwrap().players.len(), id);
        terminal.draw(|f| ui.draw(f, &node, now, false)).unwrap();
        let text = frame_text(&terminal);
        for label in [
            "Поле",
            &format!("Участник{id}"),
            "Состояние №",
            "Ctrl+C — закрыть приложение",
            "Вы играете",
        ] {
            assert!(text.contains(label), "Не отображается {label}: {text}");
        }
    }
}

#[test]
fn minimum_window_fits_every_role_status_and_player_count_without_moving_sections() {
    let now = Instant::now();
    let mut node = Node::new(now, 42, 1);
    host(&mut node, now);
    let mut view = node.game_view().unwrap();
    let players: Vec<_> = (1..=MAX_PLAYERS)
        .map(|id| {
            let mut player = view.players[0].clone();
            player.id = id as i32;
            player.name = format!("Участник{id}");
            player
        })
        .collect();
    let mut ui = Ui::with_animations("Игрок".into(), false);
    let mut terminal = minimum_terminal();
    let mut section_rows = None;
    for count in 1..=MAX_PLAYERS {
        view.players = &players[..count];
        for role in [NodeRole::Normal, NodeRole::Deputy, NodeRole::Master] {
            for status in [PlayerStatus::Viewing, PlayerStatus::Playing] {
                view.role = role;
                view.status = status;
                terminal.draw(|f| ui.draw_game(f, &view, now)).unwrap();
                let text = frame_text(&terminal);
                for label in [
                    format!("Участник{count}"),
                    "Состояние №".into(),
                    "Ctrl+C — закрыть приложение".into(),
                ] {
                    assert!(text.contains(&label), "Не отображается {label}: {text}");
                }
                for line in game_controls(&view) {
                    assert!(text.contains(&line.to_string()), "{text}");
                }
                let rows: Vec<_> = ["Параметры игры", "Управление"]
                    .into_iter()
                    .map(|label| text.lines().position(|line| line.contains(label)).unwrap())
                    .collect();
                assert_eq!(
                    section_rows.get_or_insert(rows.clone()),
                    &rows,
                    "Панели не должны сдвигаться"
                );
            }
        }
    }
}

#[test]
fn minimum_window_displays_every_lobby_screen() {
    let now = Instant::now();
    let node = Node::new(now, 42, 1);
    let mut ui = Ui::with_animations("Игрок".into(), false);
    let mut terminal = minimum_terminal();
    for (screen, label) in [
        (Screen::Lobby, "Доступные игры"),
        (Screen::Create, "Новая игра"),
        (Screen::EditName, "Ваше имя"),
    ] {
        ui.screen = screen;
        terminal.draw(|f| ui.draw(f, &node, now, false)).unwrap();
        let text = frame_text(&terminal);
        assert!(text.contains(label), "{text}");
        assert!(!text.contains("Терминал слишком мал"), "{text}");
    }
}

#[test]
fn undersized_window_reports_the_same_requirement_on_every_screen() {
    use crate::catalog::GameKey;

    let now = Instant::now();
    let mut node = Node::new(now, 42, 1);
    let mut ui = Ui::with_animations("Игрок".into(), false);
    let area = minimum_terminal().backend().buffer().area;
    let requirement = format!("Нужно:   {} × {}", area.width, area.height);
    for (width, height) in [(area.width - 1, area.height), (area.width, area.height - 1)] {
        let mut terminal = Terminal::new(TestBackend::new(width, height)).unwrap();
        for screen in [Screen::Lobby, Screen::Create, Screen::EditName] {
            ui.screen = screen;
            terminal.draw(|f| ui.draw(f, &node, now, false)).unwrap();
            let text = frame_text(&terminal);
            for label in [
                "Терминал слишком мал",
                "Увеличьте окно терминала",
                &requirement,
            ] {
                assert!(text.contains(label), "{text}");
            }
        }
        node.command(
            now,
            Command::Join {
                key: GameKey {
                    name: "test".into(),
                    addr: "127.0.0.1:4000".parse().unwrap(),
                },
                player: "Игрок".into(),
                status: PlayerStatus::Viewing,
            },
        );
        assert_eq!(node.phase(), PhaseKind::Joining);
        for in_game in [false, true] {
            if in_game {
                node.command(now, Command::Leave);
                host(&mut node, now);
            }
            terminal.draw(|f| ui.draw(f, &node, now, false)).unwrap();
            let text = frame_text(&terminal);
            assert!(text.contains("Терминал слишком мал"), "{text}");
            assert!(text.contains(&requirement), "{text}");
        }
        node.command(now, Command::Leave);
    }
}

#[test]
fn tiny_window_is_blank_only_when_even_the_warning_cannot_fit() {
    let now = Instant::now();
    let node = Node::new(now, 42, 1);
    let mut ui = Ui::with_animations("Игрок".into(), false);
    for (width, height, blank) in [
        (1, 1, true),
        (19, 10, true),
        (30, 2, true),
        (20, 10, false),
        (30, 3, false),
    ] {
        let mut terminal = Terminal::new(TestBackend::new(width, height)).unwrap();
        terminal.draw(|f| ui.draw(f, &node, now, false)).unwrap();
        let text = frame_text(&terminal);
        assert_eq!(text.trim().is_empty(), blank, "{width} × {height}: {text}");
    }
}

#[test]
fn game_controls_are_visible_at_minimum_window_size() {
    let now = Instant::now();
    let mut node = Node::new(now, 42, 1);
    host(&mut node, now);
    let mut ui = Ui::with_animations("Игрок".into(), false);
    let mut terminal = minimum_terminal();
    terminal.draw(|f| ui.draw(f, &node, now, false)).unwrap();
    let text = frame_text(&terminal);
    assert!(text.contains("Управление"));
    assert!(text.contains("Ctrl+C — закрыть приложение"));
    assert!(text.contains("Вы играете"));
}

#[test]
fn palette_shift_keeps_all_players_distinct_regardless_of_ids_or_order() {
    let now = Instant::now();
    let mut node = Node::new(now, 42, 1);
    host(&mut node, now);
    let view = node.game_view().unwrap();
    let players: Vec<_> = [100, 3, 42, 7, 200, 12]
        .into_iter()
        .map(|id| {
            let mut player = view.players[0].clone();
            player.id = id;
            player
        })
        .collect();
    assert_eq!(players.len(), MAX_PLAYERS);
    assert!(PALETTE.len() >= MAX_PLAYERS);
    let mut colors_by_player = PlayerColors::default();
    colors_by_player.update(&players);
    for offset in 0..PALETTE.len() {
        let mut colors = Vec::new();
        for player in &players {
            let slot = colors_by_player.slot(player.id);
            let color = palette_color(slot, offset);
            assert!(PALETTE.contains(&color));
            assert!(!colors.contains(&color));
            colors.push(color);
            assert_eq!(color, palette_color(slot, offset + PALETTE.len()));
            assert_ne!(color, palette_color(slot, offset + 1));
        }
    }
}

fn player_swatch(buffer: &ratatui::buffer::Buffer, name: &str) -> Color {
    buffer
        .content
        .chunks(usize::from(buffer.area.width))
        .find_map(|row| {
            let text: String = row.iter().map(|cell| cell.symbol()).collect();
            let swatch = row.iter().find(|cell| cell.symbol() == "■")?;
            text.contains(name).then_some(swatch.fg)
        })
        .expect("игрок должен быть в таблице")
}

#[test]
fn remaining_player_keeps_board_and_sidebar_color_after_leave_and_rejoin() {
    use crate::wire::{Body, Message, PlayerType, encode};
    use std::net::{Ipv4Addr, SocketAddrV4};

    for animated in [false, true] {
        let now = Instant::now();
        let mut node = Node::new(now, 42, 1);
        host(&mut node, now);
        let request = |node: &mut Node, port, seq, sender_id, body| {
            let msg = Message {
                seq,
                sender_id,
                receiver_id: Some(1),
                game_name: Some("test".into()),
                body,
            };
            let addr = SocketAddrV4::new(Ipv4Addr::LOCALHOST, port);
            node.on_datagram(now, addr, false, &encode(&msg).unwrap());
        };
        let join = |name: &str| Body::Join {
            ptype: PlayerType::Human,
            player_name: name.into(),
            game_name: "test".into(),
            status: PlayerStatus::Playing,
        };
        request(&mut node, 4002, 1, None, join("Лев"));
        request(&mut node, 4003, 1, None, join("Нина"));

        let mut ui = Ui::with_animations("Игрок".into(), animated);
        let mut terminal = Terminal::new(TestBackend::new(140, 40)).unwrap();
        let mut frame = |node: &Node, second| {
            for at in [second, second + 1] {
                terminal
                    .draw(|f| ui.draw(f, node, now + Duration::from_secs(at), false))
                    .unwrap();
            }
            terminal.backend().buffer().clone()
        };

        let before = frame(&node, 0);
        let lev = player_swatch(&before, "Лев");
        let nina = player_swatch(&before, "Нина");
        assert_ne!(lev, nina);
        assert!(before.content.iter().any(|cell| cell.bg == nina));

        request(&mut node, 4002, 2, Some(2), Body::Leave);
        let after = frame(&node, 2);
        assert_eq!(player_swatch(&after, "Нина"), nina);
        assert!(after.content.iter().any(|cell| cell.bg == nina));
        assert!(!after.content.iter().any(|cell| cell.bg == lev));

        request(&mut node, 4002, 3, None, join("Лев"));
        let replaced = frame(&node, 4);
        assert_eq!(player_swatch(&replaced, "Нина"), nina);
        assert_eq!(player_swatch(&replaced, "Лев"), lev);

        request(
            &mut node,
            4003,
            2,
            Some(3),
            Body::StatusChange(PlayerStatus::Viewing),
        );
        assert_eq!(player_swatch(&frame(&node, 6), "Нина"), Color::DarkGray);
        request(&mut node, 4005, 1, None, join("Мира"));
        assert_ne!(player_swatch(&frame(&node, 8), "Мира"), nina);
        request(
            &mut node,
            4003,
            3,
            Some(3),
            Body::StatusChange(PlayerStatus::Playing),
        );
        let playing = frame(&node, 10);
        assert_eq!(player_swatch(&playing, "Нина"), nina);
        assert!(playing.content.iter().any(|cell| cell.bg == nina));
    }
}

#[test]
fn tab_cycles_locally_and_preserves_selection_between_games() {
    let now = Instant::now();
    let mut node = Node::new(now, 42, 1);
    let mut ui = Ui::new("Игрок".into());
    tab(&mut ui, &mut node, now);
    assert_eq!(ui.palette_offset, 0);
    host(&mut node, now);
    node.drain_out();
    node.drain_events();
    let before = node.game_view().unwrap();
    let order = before.order;
    let cells = before.world.snakes[0].cells.clone();
    for offset in 1..=PALETTE.len() {
        tab(&mut ui, &mut node, now);
        assert_eq!(ui.palette_offset, offset % PALETTE.len());
    }
    assert!(node.drain_out().is_empty());
    assert!(node.drain_events().is_empty());
    let after = node.game_view().unwrap();
    assert_eq!(after.order, order);
    assert_eq!(after.world.snakes[0].cells, cells);

    node.command(now, Command::ToggleWatch);
    assert_eq!(node.game_view().unwrap().status, PlayerStatus::Viewing);
    tab(&mut ui, &mut node, now);
    assert_eq!(ui.palette_offset, 1);
    node.command(now, Command::Leave);
    assert_eq!(node.phase(), PhaseKind::Lobby);
    host(&mut node, now);
    assert_eq!(ui.palette_offset, 1);
}

#[test]
fn tab_in_create_form_still_selects_the_next_field() {
    let now = Instant::now();
    let mut node = Node::new(now, 42, 1);
    let mut ui = Ui::new("Игрок".into());
    ui.screen = Screen::Create;
    tab(&mut ui, &mut node, now);
    assert_eq!(ui.form.field, 1);
    assert_eq!(ui.palette_offset, 0);
}

#[test]
fn tab_recolors_board_and_player_swatch_with_or_without_animations() {
    let now = Instant::now();
    let mut node = Node::new(now, 42, 1);
    host(&mut node, now);
    for enabled in [false, true] {
        let mut ui = Ui::with_animations("Игрок".into(), enabled);
        let mut terminal = Terminal::new(TestBackend::new(140, 40)).unwrap();
        terminal.draw(|f| ui.draw(f, &node, now, false)).unwrap();
        for &color in &PALETTE {
            let at = now + Duration::from_secs(2);
            terminal.draw(|f| ui.draw(f, &node, at, false)).unwrap();
            let buffer = terminal.backend().buffer();
            assert!(buffer.content.iter().any(|cell| cell.bg == color));
            let swatch = buffer
                .content
                .iter()
                .find(|cell| cell.symbol() == "■")
                .unwrap();
            assert_eq!(swatch.fg, color);
            tab(&mut ui, &mut node, at);
        }
    }
}
