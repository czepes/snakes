use super::*;

fn cfg() -> Config {
    Config {
        width: 10,
        height: 10,
        food_static: 1,
        state_delay_ms: 1000,
    }
}

fn snake(owner: i32, cells: &[Cell], dir: Dir) -> Snake {
    Snake {
        owner,
        cells: cells.iter().copied().collect(),
        dir,
    }
}

fn world(snakes: Vec<Snake>, foods: Vec<Cell>) -> World {
    World {
        cfg: cfg(),
        snakes,
        foods,
    }
}

fn no_steer() -> HashMap<i32, Dir> {
    HashMap::new()
}

#[test]
fn spawn_square_checks_every_cell_in_both_axes_including_torus_edges() {
    let w = World::new(cfg());
    for center in [(0, 0), (4, 6)] {
        assert!(w.spawn_center_free(center, &HashSet::new()));
        for dy in -2..=2 {
            for dx in -2..=2 {
                let occupied = HashSet::from([w.wrap((center.0 + dx, center.1 + dy))]);
                assert!(
                    !w.spawn_center_free(center, &occupied),
                    "пропущена клетка {dx},{dy} вокруг {center:?}"
                );
            }
        }
        for offset in [(3, 0), (-3, 0), (0, 3), (0, -3)] {
            let occupied = HashSet::from([w.wrap((center.0 + offset.0, center.1 + offset.1))]);
            assert!(w.spawn_center_free(center, &occupied));
        }
    }
}

#[test]
fn moves_forward_and_wraps_around_the_torus() {
    let mut w = world(vec![snake(1, &[(9, 5), (8, 5)], Dir::Right)], vec![]);
    w.step(&no_steer());
    assert_eq!(w.snakes[0].cells, VecDeque::from([(0, 5), (9, 5)]));
}

#[test]
fn eating_grows_snake_and_scores() {
    let mut w = world(vec![snake(1, &[(3, 3), (2, 3)], Dir::Right)], vec![(4, 3)]);
    let r = w.step(&no_steer());
    assert_eq!(w.snakes[0].cells.len(), 3);
    assert_eq!(r.points, vec![(1, 1)]);
    assert!(w.foods.is_empty());
}

#[test]
fn full_length_snake_eats_without_growing() {
    // Путь «змейкой» по четырём строкам поля: ровно 32 клетки, голова (0,0).
    let mut cells = VecDeque::new();
    for row in 0..4 {
        for col in 0..10 {
            let x = if row % 2 == 0 { col } else { 9 - col };
            cells.push_back((x, row));
        }
    }
    cells.truncate(MAX_SNAKE_LEN);
    let mut w = world(
        vec![Snake {
            owner: 1,
            cells,
            dir: Dir::Left,
        }],
        vec![(0, 9)],
    );
    let mut steer = HashMap::new();
    steer.insert(1, Dir::Up);
    let r = w.step(&steer);
    assert_eq!(w.snakes[0].cells.len(), MAX_SNAKE_LEN);
    assert_eq!(w.snakes[0].head(), (0, 9));
    assert_eq!(r.points, vec![(1, 1)]);
    assert!(r.dead.is_empty());
}

#[test]
fn chasing_a_freed_tail_is_allowed() {
    // A: голова (5,5) идёт вправо, хвост (3,5) освобождается; B догоняет в клетку (4,5)? нет —
    // проверяем простой случай: голова входит в клетку, которую только что покинул хвост.
    let mut w = world(
        vec![snake(1, &[(5, 5), (5, 6), (4, 6), (4, 5)], Dir::Up)],
        vec![],
    );
    // Поворот направо: новая голова (6,5)... вместо этого идём влево в клетку хвоста (4,5).
    let mut steer = HashMap::new();
    steer.insert(1, Dir::Left);
    let r = w.step(&steer);
    assert!(
        r.dead.is_empty(),
        "змейка не должна погибнуть: {:?}",
        w.snakes
    );
}

#[test]
fn reverse_into_neck_is_ignored() {
    let mut w = world(vec![snake(1, &[(5, 5), (4, 5)], Dir::Right)], vec![]);
    let mut steer = HashMap::new();
    steer.insert(1, Dir::Left);
    w.step(&steer);
    assert_eq!(w.snakes[0].head(), (6, 5));
}

#[test]
fn head_on_collision_kills_both_and_scores_each() {
    let mut w = world(
        vec![
            snake(1, &[(4, 5), (3, 5)], Dir::Right),
            snake(2, &[(6, 5), (7, 5)], Dir::Left),
        ],
        vec![],
    );
    let r = w.step(&no_steer());
    assert_eq!(r.dead.len(), 2);
    assert_eq!(r.points, vec![(1, 1), (2, 1)]);
    assert!(w.snakes.is_empty());
}

#[test]
fn hitting_a_body_gives_the_victim_a_point_and_kills_only_the_attacker() {
    let mut w = world(
        vec![
            snake(1, &[(5, 3), (5, 4), (5, 5), (5, 6)], Dir::Up),
            snake(2, &[(3, 4), (2, 4)], Dir::Right),
        ],
        vec![],
    );
    // B идёт вправо: (4,4) свободна; нужен удар в тело A: ставим B прямо перед (5,4).
    w.snakes[1] = snake(2, &[(4, 4), (3, 4)], Dir::Right);
    let r = w.step(&no_steer());
    assert_eq!(r.dead, vec![2]);
    assert_eq!(r.points, vec![(1, 1)]);
    assert_eq!(w.snakes.len(), 1);
}

#[test]
fn self_collision_scores_nothing() {
    let mut w = world(
        vec![snake(
            1,
            &[(5, 5), (5, 6), (4, 6), (4, 5), (4, 4), (5, 4)],
            Dir::Up,
        )],
        vec![],
    );
    let mut steer = HashMap::new();
    steer.insert(1, Dir::Left);
    // Голова (5,5) идёт влево в (4,5) — своё тело.
    let r = w.step(&steer);
    assert_eq!(r.dead, vec![1]);
    assert!(r.points.is_empty());
}

#[test]
fn head_swap_kills_both() {
    let mut w = world(
        vec![
            snake(1, &[(4, 5), (3, 5)], Dir::Right),
            snake(2, &[(5, 5), (6, 5)], Dir::Left),
        ],
        vec![],
    );
    let r = w.step(&no_steer());
    assert_eq!(r.dead.len(), 2);
}

#[test]
fn three_heads_on_one_cell_score_two_each() {
    let mut w = world(
        vec![
            snake(1, &[(4, 5), (3, 5)], Dir::Right),
            snake(2, &[(6, 5), (7, 5)], Dir::Left),
            snake(3, &[(5, 4), (5, 3)], Dir::Down),
        ],
        vec![],
    );
    let r = w.step(&no_steer());
    assert_eq!(r.dead.len(), 3);
    assert_eq!(r.points, vec![(1, 2), (2, 2), (3, 2)]);
}

#[test]
fn placement_uses_free_square_and_avoids_food() {
    let mut rng = Rng::new(7);
    let mut w = world(vec![], vec![]);
    for owner in 1..=4 {
        assert!(w.place_snake(owner, &mut rng), "змейка {owner}");
    }
    let all: Vec<Cell> = w
        .snakes
        .iter()
        .flat_map(|s| s.cells.iter().copied())
        .collect();
    let unique: HashSet<Cell> = all.iter().copied().collect();
    assert_eq!(all.len(), unique.len());
    // Хвост действительно позади головы.
    for s in &w.snakes {
        assert_eq!(w.advance(s.cells[1], s.dir), s.cells[0]);
    }
}

#[test]
fn placement_fails_when_there_is_no_free_square() {
    let mut rng = Rng::new(1);
    let mut w = world(vec![], vec![]);
    // Занимаем каждую третью клетку по обеим осям, чтобы свободного квадрата 5x5 не осталось.
    let mut owner = 100;
    for x in (0..10).step_by(3) {
        for y in (0..10).step_by(3) {
            w.snakes.push(snake(owner, &[(x, y), (x, y)], Dir::Up));
            owner += 1;
        }
    }
    assert!(!w.place_snake(1, &mut rng));
}

#[test]
fn refill_reaches_target_on_free_cells() {
    let mut rng = Rng::new(3);
    let mut w = world(vec![snake(1, &[(0, 0), (1, 0)], Dir::Left)], vec![]);
    w.cfg.food_static = 3;
    w.refill_food(&mut rng);
    assert_eq!(w.foods.len(), 4);
    assert!(w.foods.iter().all(|f| *f != (0, 0) && *f != (1, 0)));
}

#[test]
fn wire_roundtrip_keeps_cells_including_wraparound() {
    let s = snake(
        2,
        &[(1, 0), (0, 0), (9, 0), (9, 1), (9, 2), (8, 2)],
        Dir::Right,
    );
    let wire = s.to_wire(10, 10);
    assert_eq!(wire.points, vec![(1, 0), (-2, 0), (0, 2), (-1, 0)]);
    assert_eq!(Snake::from_wire(&wire, 10, 10).unwrap(), s);
}

#[test]
fn spec_example_decodes_to_ten_cells() {
    let ws = WireSnake {
        player_id: 1,
        points: vec![(5, 1), (3, 0), (0, 2), (-4, 0)],
        dir: Dir::Left,
    };
    let s = Snake::from_wire(&ws, 40, 30).unwrap();
    assert_eq!(s.cells.len(), 10);
    assert_eq!(s.cells[3], (8, 1));
    assert_eq!(s.cells[9], (4, 3));
}

#[test]
fn rejects_malformed_snakes() {
    let bad_diag = WireSnake {
        player_id: 1,
        points: vec![(5, 5), (1, 1)],
        dir: Dir::Up,
    };
    assert!(Snake::from_wire(&bad_diag, 10, 10).is_none());
    let too_long = WireSnake {
        player_id: 1,
        points: vec![(0, 0), (40, 0)],
        dir: Dir::Up,
    };
    assert!(Snake::from_wire(&too_long, 10, 10).is_none());
    let head_only = WireSnake {
        player_id: 1,
        points: vec![(0, 0)],
        dir: Dir::Up,
    };
    assert!(Snake::from_wire(&head_only, 10, 10).is_none());
}
