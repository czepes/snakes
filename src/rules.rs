//! Правила игры: поле-тор, змейки, еда, расчёт хода и размещение новых змеек.
//!
//! Модуль чистый: никакой сети и времени, только состояние и генератор случайных
//! чисел, поэтому каждое правило проверяется обычными юнит-тестами.
//!
//! В памяти тело змейки — все клетки от головы к хвосту, в протоколе — голова и
//! осевые смещения до поворотов. Конверсии выполняют [`Snake::to_wire`] и
//! [`Snake::from_wire`]. [`World::step`] двигает сразу всех змеек и возвращает
//! начисления и смерти, но не хранит таблицу игроков: статусы, суммарные очки
//! и последующее пополнение еды обновляет сетевое ядро.

use std::collections::{HashMap, HashSet, VecDeque};

use crate::wire::{Config, Dir, WireSnake};

/// Координата `(x, y)`: начало слева сверху, `x` вправо, `y` вниз.
pub type Cell = (i32, i32);

/// Предельная длина змейки.
pub const MAX_SNAKE_LEN: usize = 32;

/// Простой детерминированный генератор (SplitMix64): без внешних зависимостей
/// и с повторяемыми результатами в тестах.
#[derive(Clone, Debug)]
pub struct Rng(u64);

impl Rng {
    pub fn new(seed: u64) -> Self {
        Rng(seed ^ 0x9E37_79B9_7F4A_7C15)
    }

    pub fn next_u64(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    }

    /// Число в `0..n` (n > 0).
    pub fn below(&mut self, n: usize) -> usize {
        (self.next_u64() % n as u64) as usize
    }

    pub fn shuffle<T>(&mut self, v: &mut [T]) {
        for i in (1..v.len()).rev() {
            let j = self.below(i + 1);
            v.swap(i, j);
        }
    }
}

/// Последовательность клеток одной живой змейки во внутреннем представлении.
#[derive(Clone, Debug, PartialEq)]
pub struct Snake {
    pub owner: i32,
    /// Клетки от головы к хвосту.
    pub cells: VecDeque<Cell>,
    pub dir: Dir,
}

impl Snake {
    pub fn head(&self) -> Cell {
        self.cells[0]
    }

    /// Переводит клетки в ключевые точки протокола. Путь описывает тело, а не
    /// кратчайший путь по тору, поэтому шаги считаются между соседними клетками.
    pub fn to_wire(&self, w: i32, h: i32) -> WireSnake {
        let cells: Vec<Cell> = self.cells.iter().copied().collect();
        let unit = |a: Cell, b: Cell| -> Cell {
            let (mut dx, mut dy) = (b.0 - a.0, b.1 - a.1);
            if dx > 1 {
                dx -= w;
            } else if dx < -1 {
                dx += w;
            }
            if dy > 1 {
                dy -= h;
            } else if dy < -1 {
                dy += h;
            }
            (dx, dy)
        };

        let mut points = vec![cells[0]];
        let mut run: Option<(Cell, i32)> = None;
        for pair in cells.windows(2) {
            let d = unit(pair[0], pair[1]);
            match &mut run {
                Some((rd, len)) if *rd == d => *len += 1,
                _ => {
                    if let Some((rd, len)) = run {
                        points.push((rd.0 * len, rd.1 * len));
                    }
                    run = Some((d, 1));
                }
            }
        }
        if let Some((rd, len)) = run {
            points.push((rd.0 * len, rd.1 * len));
        }
        WireSnake {
            player_id: self.owner,
            points,
            dir: self.dir,
        }
    }

    /// Разбирает ключевые точки. `None`, если змейка некорректна.
    /// Восстанавливает каждый единичный шаг с замыканием координат, не дублируя
    /// стык отрезков. Проверяет форму смещений и длину, но не владельца/статус.
    /// `w` и `h` должны быть положительными.
    pub fn from_wire(ws: &WireSnake, w: i32, h: i32) -> Option<Snake> {
        let (&head, offsets) = ws.points.split_first()?;
        if offsets.is_empty() {
            return None;
        }
        let wrap = |c: Cell| (c.0.rem_euclid(w), c.1.rem_euclid(h));
        let mut cur = wrap(head);
        let mut cells = VecDeque::from([cur]);
        for &(dx, dy) in offsets {
            // Смещение ненулевое и осевое.
            if (dx == 0) == (dy == 0) {
                return None;
            }
            let steps = dx.unsigned_abs() as usize + dy.unsigned_abs() as usize;
            if cells.len() + steps > MAX_SNAKE_LEN {
                return None;
            }
            let unit = (dx.signum(), dy.signum());
            for _ in 0..steps {
                cur = wrap((cur.0 + unit.0, cur.1 + unit.1));
                cells.push_back(cur);
            }
        }
        Some(Snake {
            owner: ws.player_id,
            cells,
            dir: ws.dir,
        })
    }
}

/// Поле, живые змейки и еда; не содержит сетевых ролей и таблицы очков.
///
/// Методы геометрии предполагают допустимый конфиг с положительными размерами;
/// его проверка выполняется до создания игровой сессии.
#[derive(Clone, Debug)]
pub struct World {
    pub cfg: Config,
    pub snakes: Vec<Snake>,
    pub foods: Vec<Cell>,
}

#[derive(Debug, Default, PartialEq, Eq)]
pub struct StepResult {
    /// Владельцы погибших змеек.
    pub dead: Vec<i32>,
    /// Начисленные очки: (владелец, прибавка).
    pub points: Vec<(i32, i32)>,
}

impl World {
    pub fn new(cfg: Config) -> World {
        World {
            cfg,
            snakes: Vec::new(),
            foods: Vec::new(),
        }
    }

    pub fn wrap(&self, c: Cell) -> Cell {
        (
            c.0.rem_euclid(self.cfg.width),
            c.1.rem_euclid(self.cfg.height),
        )
    }

    pub fn advance(&self, c: Cell, d: Dir) -> Cell {
        let (dx, dy) = d.delta();
        self.wrap((c.0 + dx, c.1 + dy))
    }

    pub fn snake(&self, owner: i32) -> Option<&Snake> {
        self.snakes.iter().find(|s| s.owner == owner)
    }

    /// Команда допустима, если голова не развернётся в клетку шеи.
    /// Проверка идёт по текущему телу, а не по предыдущей команде.
    pub fn is_steer_valid(&self, owner: i32, d: Dir) -> bool {
        match self.snake(owner) {
            Some(s) if s.cells.len() >= 2 => self.advance(s.head(), d) != s.cells[1],
            Some(_) => true,
            None => false,
        }
    }

    pub fn occupied(&self) -> HashSet<Cell> {
        self.snakes
            .iter()
            .flat_map(|s| s.cells.iter().copied())
            .collect()
    }

    pub fn remove_snake(&mut self, owner: i32) -> bool {
        let before = self.snakes.len();
        self.snakes.retain(|s| s.owner != owner);
        self.snakes.len() != before
    }

    fn cells(&self) -> impl Iterator<Item = Cell> + '_ {
        (0..self.cfg.height).flat_map(|y| (0..self.cfg.width).map(move |x| (x, y)))
    }

    fn spawn_center_free(&self, center: Cell, occupied: &HashSet<Cell>) -> bool {
        !self.foods.contains(&center)
            && (-2..=2).all(|dy| {
                (-2..=2).all(|dx| !occupied.contains(&self.wrap((center.0 + dx, center.1 + dy))))
            })
    }

    pub fn can_place_snake(&self) -> bool {
        if self.snakes.len() >= crate::wire::MAX_SNAKES {
            return false;
        }
        let occupied = self.occupied();
        self.cells().any(|center| {
            self.spawn_center_free(center, &occupied)
                && [Dir::Up, Dir::Down, Dir::Left, Dir::Right]
                    .into_iter()
                    .any(|d| !self.foods.contains(&self.advance(center, d)))
        })
    }

    /// Ищет свободный квадрат 5×5 и случайное размещение головы и хвоста без еды.
    pub fn place_snake(&mut self, owner: i32, rng: &mut Rng) -> bool {
        if self.snakes.len() >= crate::wire::MAX_SNAKES {
            return false;
        }
        let occupied = self.occupied();
        let mut centers: Vec<_> = self.cells().collect();
        rng.shuffle(&mut centers);
        for head in centers {
            if !self.spawn_center_free(head, &occupied) {
                continue;
            }
            let mut dirs = [Dir::Up, Dir::Down, Dir::Left, Dir::Right];
            rng.shuffle(&mut dirs);
            if let Some(d) = dirs
                .into_iter()
                .find(|&d| !self.foods.contains(&self.advance(head, d)))
            {
                self.snakes.push(Snake {
                    owner,
                    cells: VecDeque::from([head, self.advance(head, d)]),
                    dir: d.opposite(),
                });
                return true;
            }
        }
        false
    }

    /// Целевое минимальное число клеток с едой: запас + число змеек.
    pub fn food_target(&self) -> usize {
        self.cfg.food_static.max(0) as usize + self.snakes.len()
    }

    /// Пополняет еду до цели на случайных свободных клетках.
    /// Лишнюю еду после удаления змейки не убирает; при нехватке места заполняет
    /// только доступные клетки. Вызывается отдельно от `step` и `place_snake`.
    pub fn refill_food(&mut self, rng: &mut Rng) {
        if self.foods.len() >= self.food_target() {
            return;
        }
        let occupied = self.occupied();
        let taken: HashSet<Cell> = self.foods.iter().copied().collect();
        let mut free: Vec<Cell> = (0..self.cfg.height)
            .flat_map(|y| (0..self.cfg.width).map(move |x| (x, y)))
            .filter(|c| !occupied.contains(c) && !taken.contains(c))
            .collect();
        while self.foods.len() < self.food_target() && !free.is_empty() {
            let i = rng.below(free.len());
            self.foods.push(free.swap_remove(i));
        }
    }

    /// Один одновременный ход игры. `steers` — последние допустимые команды участников.
    ///
    /// Сначала меняются тела всех змеек, затем по итоговой занятости определяются
    /// смерти и очки. Поэтому освобождённый хвост уже не препятствие, а змейка,
    /// погибшая в этот ход, всё ещё может получить очки за чужое столкновение.
    /// Погибшие удаляются, но еда не пополняется: вызывающий обновляет статусы
    /// игроков, начисляет `StepResult::points` и вызывает `refill_food`.
    pub fn step(&mut self, steers: &HashMap<i32, Dir>) -> StepResult {
        let food_set: HashSet<Cell> = self.foods.iter().copied().collect();
        let mut points: HashMap<i32, i32> = HashMap::new();
        let mut eaten: HashSet<Cell> = HashSet::new();

        // 1. Выбор направления и новой клетки головы.
        let moves: Vec<(usize, Dir, Cell)> = self
            .snakes
            .iter()
            .enumerate()
            .map(|(i, s)| {
                let dir = steers
                    .get(&s.owner)
                    .copied()
                    .filter(|&d| self.is_steer_valid(s.owner, d))
                    .unwrap_or(s.dir);
                (i, dir, self.advance(s.head(), dir))
            })
            .collect();

        // 2. Движение: голова вперёд, хвост освобождается, если еды не было
        //    (или змейка уже достигла предельной длины).
        for (i, dir, new_head) in moves {
            let s = &mut self.snakes[i];
            let len_before = s.cells.len();
            s.cells.push_front(new_head);
            s.dir = dir;
            if food_set.contains(&new_head) {
                *points.entry(s.owner).or_insert(0) += 1;
                eaten.insert(new_head);
                if len_before >= MAX_SNAKE_LEN {
                    s.cells.pop_back();
                }
            } else {
                s.cells.pop_back();
            }
        }
        self.foods.retain(|f| !eaten.contains(f));

        // 3. Столкновения по итоговой занятости клеток. Своя голова сама себе
        //    не мешает, а своё тело — препятствие.
        let mut occupancy: HashMap<Cell, Vec<usize>> = HashMap::new();
        for (i, s) in self.snakes.iter().enumerate() {
            for &c in &s.cells {
                occupancy.entry(c).or_default().push(i);
            }
        }
        let mut dead_idx = Vec::new();
        for (i, s) in self.snakes.iter().enumerate() {
            let here = &occupancy[&s.head()];
            if here.len() > 1 {
                dead_idx.push(i);
                // Каждый другой владелец клетки получает очко за врезавшуюся голову.
                let mut others: Vec<usize> = here.iter().copied().filter(|&t| t != i).collect();
                others.sort_unstable();
                others.dedup();
                for t in others {
                    *points.entry(self.snakes[t].owner).or_insert(0) += 1;
                }
            }
        }

        let dead: Vec<i32> = dead_idx.iter().map(|&i| self.snakes[i].owner).collect();
        self.snakes.retain(|s| !dead.contains(&s.owner));

        let mut points: Vec<(i32, i32)> = points.into_iter().collect();
        points.sort_unstable();
        StepResult { dead, points }
    }
}

#[cfg(test)]
mod tests;
