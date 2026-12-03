//! Проверка авторитетных снимков на границе сетевого ядра.

#[cfg(test)]
pub mod tests;

use std::collections::HashSet;
use std::net::SocketAddrV4;

use crate::rules::{Snake, World};
use crate::wire::*;

pub(super) fn validate_players(s: &StateMsg) -> Result<(), &'static str> {
    if s.players.is_empty() || s.players.len() > MAX_PLAYERS {
        return Err("неверное число участников");
    }
    let mut ids = HashSet::new();
    let mut endpoints = HashSet::new();
    for p in &s.players {
        validate_player(p)?;
        if !ids.insert(p.id) {
            return Err("повторяющиеся ID участников");
        }
        if let Some(addr) = p.addr
            && !endpoints.insert(addr)
        {
            return Err("повторяющиеся endpoints участников");
        }
        if p.id >= s.next_player_id {
            return Err("next_player_id не выше выданных ID");
        }
    }
    validate_roles(&s.players)
}

fn validate_player(p: &PlayerInfo) -> Result<(), &'static str> {
    if p.id <= 0 || p.score < 0 || !valid_player_name(&p.name) {
        return Err("некорректные ID, очки или имя участника");
    }
    if p.role != NodeRole::Master && p.addr.is_none() {
        return Err("нет endpoint участника");
    }
    if p.addr.is_some_and(|a| a.port() == 0) {
        return Err("нулевой порт участника");
    }
    Ok(())
}

fn validate_roles(players: &[PlayerInfo]) -> Result<(), &'static str> {
    if players
        .iter()
        .filter(|p| p.role == NodeRole::Master)
        .count()
        != 1
    {
        return Err("в состоянии должен быть ровно один MASTER");
    }
    let deputies = players
        .iter()
        .filter(|p| p.role == NodeRole::Deputy)
        .count();
    if deputies != usize::from(players.len() > 1) {
        return Err("неверное число DEPUTY");
    }
    Ok(())
}

pub(super) fn matches_sender(s: &StateMsg, from: SocketAddrV4, sender: Option<i32>) -> bool {
    s.players
        .iter()
        .find(|p| Some(p.id) == sender)
        .is_some_and(|master| {
            master.role == NodeRole::Master
                && master.addr.is_none_or(|a| a == from)
                && s.players
                    .iter()
                    .filter(|p| p.id != master.id)
                    .all(|p| p.addr != Some(from))
        })
}

pub(super) struct Snapshot {
    pub world: World,
    pub players: Vec<PlayerInfo>,
    pub next_id: i32,
    pub order: i32,
}

pub(super) fn validate_message(
    cfg: Config,
    from: SocketAddrV4,
    msg: &Message,
) -> Result<Option<Snapshot>, &'static str> {
    let Body::State(state) = &msg.body else {
        return Ok(None);
    };
    if !matches_sender(state, from, msg.sender_id) {
        return Err("отправитель снимка не совпадает с MASTER");
    }
    validate_state(cfg, state).map(Some)
}

pub(super) fn validate_state(cfg: Config, s: &StateMsg) -> Result<Snapshot, &'static str> {
    if !cfg.is_valid() || s.order < 0 {
        return Err("некорректные конфигурация или state_order");
    }
    validate_players(s)?;
    let mut world = validate_snakes(cfg, s)?;
    validate_food(&world, &s.foods)?;
    world.foods = s.foods.clone();
    Ok(Snapshot {
        world,
        players: s.players.clone(),
        next_id: s.next_player_id,
        order: s.order,
    })
}

fn validate_snakes(cfg: Config, s: &StateMsg) -> Result<World, &'static str> {
    if s.snakes.len() > MAX_SNAKES {
        return Err("слишком много змеек");
    }
    let mut world = World::new(cfg);
    let mut owners = HashSet::new();
    let mut occupied = HashSet::new();
    for ws in &s.snakes {
        if !owners.insert(ws.player_id) {
            return Err("две змейки одного игрока");
        }
        let snake = Snake::from_wire(ws, cfg.width, cfg.height).ok_or("некорректная змейка")?;
        if !snake.cells.iter().all(|&cell| occupied.insert(cell)) {
            return Err("пересекающиеся тела змеек");
        }
        world.snakes.push(snake);
    }
    let playing: HashSet<_> = s
        .players
        .iter()
        .filter(|p| p.status == PlayerStatus::Playing)
        .map(|p| p.id)
        .collect();
    if owners != playing {
        return Err("владельцы змеек не совпадают с PLAYING");
    }
    Ok(world)
}

fn validate_food(world: &World, foods: &[(i32, i32)]) -> Result<(), &'static str> {
    if foods.len() > MAX_FOODS {
        return Err("слишком много еды");
    }
    let occupied = world.occupied();
    let mut seen = HashSet::new();
    for &(x, y) in foods {
        if !(0..world.cfg.width).contains(&x) || !(0..world.cfg.height).contains(&y) {
            return Err("еда за пределами поля");
        }
        if occupied.contains(&(x, y)) || !seen.insert((x, y)) {
            return Err("еда на змейке или повторяющаяся еда");
        }
    }
    Ok(())
}
