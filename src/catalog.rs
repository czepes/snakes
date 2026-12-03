//! Каталог найденных игр. Игра определяется парой (имя, endpoint отправителя
//! анонса); одна и та же игра, пришедшая и из локальной сети, и от сервера
//! курса, показывается одной строкой.
//!
//! Анонс обновляет только перечисленные в нём игры: сервер может прислать каталог
//! несколькими пакетами. У каждой записи свой TTL, а отметки источников хранятся
//! отдельно, чтобы интерфейс мог показать, откуда игра была недавно видна.

use std::collections::HashMap;
use std::net::SocketAddrV4;
use std::time::{Duration, Instant};

use crate::wire::{
    Announcement, Config, MAX_PLAYERS, MAX_SNAKES, PlayerInfo, PlayerStatus, valid_game_name,
};

/// Сколько запись живёт без новых анонсов.
pub const ENTRY_TTL: Duration = Duration::from_millis(3000);
/// Новые игры сверх бюджета игнорируются до истечения существующих записей.
pub const MAX_ENTRIES: usize = 256;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Source {
    Lan,
    Server,
}

/// Ключ игры: одноимённые игры разных MASTER не объединяются.
#[derive(Clone, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct GameKey {
    pub name: String,
    pub addr: SocketAddrV4,
}

/// Последние параметры игры и независимые отметки получения из двух источников.
#[derive(Clone, Debug)]
pub struct Entry {
    pub key: GameKey,
    pub config: Config,
    pub players: Vec<PlayerInfo>,
    pub can_join: bool,
    pub lan_seen: Option<Instant>,
    pub server_seen: Option<Instant>,
    pub updated: Instant,
}

impl Entry {
    pub fn participants(&self) -> usize {
        self.players.len()
    }

    pub fn snakes(&self) -> usize {
        self.players
            .iter()
            .filter(|p| p.status == PlayerStatus::Playing)
            .count()
    }

    pub fn from_lan(&self, now: Instant) -> bool {
        seen_recently(self.lan_seen, now)
    }

    pub fn from_server(&self, now: Instant) -> bool {
        seen_recently(self.server_seen, now)
    }

    /// Можно ли присоединиться наблюдателем.
    pub fn can_watch(&self) -> bool {
        self.participants() < MAX_PLAYERS
    }

    /// Можно ли присоединиться игроком: нужны место для участника и для змейки.
    pub fn can_play(&self) -> bool {
        self.can_join && self.can_watch() && self.snakes() < MAX_SNAKES
    }
}

fn seen_recently(seen: Option<Instant>, now: Instant) -> bool {
    seen.is_some_and(|t| now.duration_since(t) <= ENTRY_TTL)
}

#[derive(Default)]
pub struct Catalog {
    entries: HashMap<GameKey, Entry>,
}

impl Catalog {
    pub fn new() -> Self {
        Catalog::default()
    }

    /// Учитывает анонсы от `from`. Некорректные игры пропускаются по одной,
    /// не отвергая сообщение целиком.
    pub fn ingest(
        &mut self,
        now: Instant,
        from: SocketAddrV4,
        games: &[Announcement],
        source: Source,
    ) {
        self.expire(now);
        for g in games {
            if !valid_game_name(&g.game_name)
                || !g.config.is_valid()
                || g.players.len() > MAX_PLAYERS
            {
                continue;
            }
            let key = GameKey {
                name: g.game_name.clone(),
                addr: from,
            };
            if self.entries.len() >= MAX_ENTRIES && !self.entries.contains_key(&key) {
                continue;
            }
            let entry = self.entries.entry(key.clone()).or_insert_with(|| Entry {
                key,
                config: g.config,
                players: Vec::new(),
                can_join: true,
                lan_seen: None,
                server_seen: None,
                updated: now,
            });
            entry.config = g.config;
            entry.players = g.players.clone();
            entry.can_join = g.can_join;
            entry.updated = now;
            match source {
                Source::Lan => entry.lan_seen = Some(now),
                Source::Server => entry.server_seen = Some(now),
            }
        }
    }

    /// Удаляет только записи, не обновлявшиеся ни из одного источника в течение TTL.
    pub fn expire(&mut self, now: Instant) {
        self.entries
            .retain(|_, e| now.duration_since(e.updated) <= ENTRY_TTL);
    }

    pub fn get(&self, key: &GameKey) -> Option<&Entry> {
        self.entries.get(key)
    }

    /// Записи в стабильном порядке: по имени, затем по адресу.
    pub fn list(&self) -> Vec<&Entry> {
        let mut v: Vec<&Entry> = self.entries.values().collect();
        v.sort_by(|a, b| a.key.cmp(&b.key));
        v
    }

    pub fn clear(&mut self) {
        self.entries.clear();
    }
}

#[cfg(test)]
mod tests;
