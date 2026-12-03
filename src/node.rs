//! Сетевое ядро игры: роли MASTER / DEPUTY / NORMAL, присоединение, публикация
//! состояния, смена MASTER и выход из игры.
//!
//! Ядро «чистое»: входящие датаграммы подаются в `on_datagram`, время — в
//! `on_tick`/`command`, исходящее забирается из `drain_out`. Сокетов и чтения часов
//! здесь нет, поэтому весь протокол проверяется в симуляторе сети.
//!
//! # Как читать модуль
//!
//! [`Node`] владеет каталогом, общей очередью отправки и одной из фаз:
//! `Lobby → Joining → InGame → Lobby`. `Joining` отдельно собирает ACK на Join,
//! конфигурацию из анонса и первый снимок: UDP не гарантирует порядок их прихода.
//! Подключение инкапсулировано в `joining`; переходы фаз выполняет `Node`.
//! `Game` хранит уже начатую сессию; методы `m_*` обслуживают MASTER,
//! а `p_*` — участника, следующего за ним (NORMAL или DEPUTY).
//!
//! Два порядка нельзя смешивать: `msg_seq` относится к доставке сообщений и
//! новизне команд, `state_order` — к версии мира. Например, запоздалый State
//! можно подтвердить, не применяя его. Сетевую доставку ведёт [`Reliable`],
//! движение рассчитывает [`World`], а этот модуль связывает их с ролями и статусами.

use std::collections::HashMap;
use std::net::{Ipv4Addr, SocketAddrV4};
use std::time::{Duration, Instant};

use crate::catalog::{Catalog, Entry, GameKey, Source};
use crate::reliable::{Fault, Kind, Out, Outbox, Reliable, confirms, describe};
use crate::rules::{Rng, World};
use crate::wire::*;

mod joining;
mod snapshot;
use snapshot::validate_state;
#[cfg(test)]
mod snapshot_tests;
use joining::{JoinStep, Joining};

/// Общий срок на присоединение: ACK, конфигурация и первое состояние.
pub const JOIN_DEADLINE: Duration = Duration::from_millis(5000);
pub const ANNOUNCE_PERIOD: Duration = Duration::from_millis(1000);
pub const DISCOVER_PERIOD: Duration = Duration::from_millis(1000);
pub const JOIN_DISCOVER_PERIOD: Duration = Duration::from_millis(500);
pub const LEAVE_DEADLINE: Duration = Duration::from_millis(1000);

// ───────────────────────────── Публичный интерфейс ───────────────────────────

/// Действие пользователя; узел сам решает, допустимо ли оно в текущей фазе.
#[derive(Clone, Debug)]
pub enum Command {
    /// Создать игру, ведущим которой станет этот узел.
    Host {
        game: String,
        player: String,
        cfg: Config,
    },
    /// Создать игру на сервере курса: Join с новым именем.
    HostOnServer {
        game: String,
        player: String,
    },
    Join {
        key: GameKey,
        player: String,
        status: PlayerStatus,
    },
    Steer(Dir),
    /// Перейти из игрока в наблюдатели и обратно.
    ToggleWatch,
    /// Выйти из игры в лобби.
    Leave,
    /// Пригласить робота: отправить анонс игры серверу курса.
    InviteRobot,
    /// Выйти из игры и завершить программу.
    Quit,
}

/// Уведомление для интерфейса; оно не заменяет чтение актуального [`GameView`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Event {
    /// Информационное сообщение для строки состояния.
    Notice(String),
    /// Ошибка с причиной: присоединение не удалось, связь потеряна и т. п.
    Failure(String),
    Joined,
    /// Игра для этого узла закончилась.
    GameOver(String),
    /// Можно закрывать программу.
    Exited,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PhaseKind {
    Lobby,
    Joining,
    InGame,
}

/// Заимствованное представление сессии для TUI без доступа к изменению мира.
///
/// `role` задаёт сетевые обязанности, `status` — участие в игре. `status_pending`
/// отражает ожидание ответа на запрос, а фактический статус берётся из состояния.
pub struct GameView<'a> {
    pub name: &'a str,
    pub cfg: Config,
    pub world: &'a World,
    pub players: &'a [PlayerInfo],
    pub my_id: i32,
    pub role: NodeRole,
    pub status: PlayerStatus,
    pub order: i32,
    pub leaving: bool,
    pub master: Option<SocketAddrV4>,
    /// Отправлена, но ещё не подтверждена смена статуса.
    pub status_pending: bool,
}

pub struct JoiningView<'a> {
    pub game: &'a str,
    pub started: Instant,
    pub recovering: bool,
    pub acked: bool,
    pub has_config: bool,
}

// ─────────────────────────────── Внутренние типы ─────────────────────────────

/// Временные зависимости одного вызова: время, исходящие пакеты, события и RNG.
/// Отдельный контекст позволяет менять фазу, не передавая ей весь `Node`.
struct Ctx<'a> {
    now: Instant,
    ob: &'a mut Outbox,
    ev: &'a mut Vec<Event>,
    rng: &'a mut Rng,
}

impl Ctx<'_> {
    fn notice(&mut self, s: impl Into<String>) {
        self.ev.push(Event::Notice(s.into()));
    }
}

/// Результат обработки внутри игры; переход в лобби выполняет `Node::finish_flow`.
enum Flow {
    Continue,
    /// Игра закончилась по внешней причине.
    Ended(String),
    /// Игра закончилась ошибкой.
    Failed(String),
    /// Штатный выход завершён.
    Left,
}

impl Flow {
    fn exhausted_order() -> Self {
        Flow::Ended("Исчерпан диапазон state_order".into())
    }
}

/// Сообщение о выходе, которое ещё повторяется после ухода из игры.
struct Closing {
    to: SocketAddrV4,
    msg: Message,
    last_sent: Instant,
    deadline: Instant,
}

enum Phase {
    Lobby,
    Joining(Box<Joining>),
    InGame(Box<Game>),
}

/// Передача управления при выходе MASTER с общим дедлайном на обе стадии.
struct Leaving {
    stage: HandoverStage,
    deadline: Instant,
    to: SocketAddrV4,
}

#[derive(Clone, Copy)]
enum HandoverStage {
    State(i64),
    RoleChange(i64),
    Complete,
}

/// Данные, используемые только ведущим; при повышении DEPUTY создаются заново.
struct MasterState {
    next_tick: Instant,
    next_announce: Instant,
    /// Последняя допустимая команда курса на текущий ход: (msg_seq, направление).
    steers: HashMap<i32, (i64, Dir)>,
    /// Номера команд сохраняются между ходами, в отличие от очищаемого `steers`.
    steer_seq: HashMap<i32, i64>,
    /// Независимый порядок запросов статуса, не связанный с порядком поворотов.
    status_seq: HashMap<i32, i64>,
    /// Назначенный DEPUTY, которому следующая публикация пошлёт RoleChange.
    deputy_notice: Option<i32>,
}

impl MasterState {
    fn new(now: Instant, delay: Duration) -> Self {
        MasterState {
            next_tick: now + delay,
            next_announce: now,
            steers: HashMap::new(),
            steer_seq: HashMap::new(),
            status_seq: HashMap::new(),
            deputy_notice: None,
        }
    }
}

/// Общая копия сессии; у MASTER она авторитетна, у остальных обновляется из State.
/// DEPUTY хранит те же данные, включая `next_id`, чтобы продолжить игру при отказе.
struct Game {
    name: String,
    my_id: i32,
    role: NodeRole,
    status: PlayerStatus,
    world: World,
    players: Vec<PlayerInfo>,
    order: i32,
    next_id: i32,
    /// Endpoint ведущего; у самого ведущего `None`.
    master_addr: Option<SocketAddrV4>,
    /// Уже переключились на заместителя и ждём ответа от него.
    failover_used: bool,
    rel: Reliable,
    m: MasterState,
    leaving: Option<Leaving>,
}

fn mk(
    seq: i64,
    sender: Option<i32>,
    receiver: Option<i32>,
    game: Option<&str>,
    body: Body,
) -> Message {
    Message {
        seq,
        sender_id: sender,
        receiver_id: receiver,
        game_name: game.map(str::to_owned),
        body,
    }
}

/// Принимает входящий запрос с подтверждением: проверяет окно дедупликации,
/// повторяет сохранённый ответ на дубликат и отправляет ACK на новый запрос.
/// Возвращает `true`, если запрос нужно обработать. Вызывающий уже должен
/// проверить отправителя и контекст; ACK сюда не передаётся. Для операций,
/// которые могут завершиться Error вместо ACK, ответ выбирается отдельно.
fn accept_request(
    rel: &mut Reliable,
    cx: &mut Ctx,
    from: SocketAddrV4,
    msg: &Message,
    my_id: Option<i32>,
    peer_id: Option<i32>,
    game: &str,
) -> bool {
    if !rel.new_request(cx.ob, cx.now, from, msg) {
        return false;
    }
    let ack = rel.send_ack(cx.ob, cx.now, from, msg.seq, (my_id, peer_id), game);
    rel.record(from, msg, ack);
    true
}

// ───────────────────────────────── Игра ──────────────────────────────────────

impl Game {
    fn new_master(cx: &mut Ctx, name: String, player: String, cfg: Config) -> Result<Game, String> {
        if !valid_game_name(&name) {
            return Err(format!("Недопустимое имя игры (1–{MAX_GAME_NAME} байт)"));
        }
        if !valid_player_name(&player) {
            return Err(format!(
                "Недопустимое имя игрока (1–{MAX_PLAYER_NAME} байт)"
            ));
        }
        if !cfg.is_valid() {
            return Err("Параметры игры вне допустимых границ".into());
        }
        let mut world = World::new(cfg);
        if !world.place_snake(1, cx.rng) {
            return Err("Не удалось разместить змейку на поле".into());
        }
        world.refill_food(cx.rng);
        let me = PlayerInfo {
            name: player,
            id: 1,
            addr: None,
            role: NodeRole::Master,
            ptype: PlayerType::Human,
            score: 0,
            status: PlayerStatus::Playing,
        };
        let delay = Duration::from_millis(cfg.state_delay_ms as u64);
        Ok(Game {
            name,
            my_id: 1,
            role: NodeRole::Master,
            status: PlayerStatus::Playing,
            world,
            players: vec![me],
            order: 0,
            next_id: 2,
            master_addr: None,
            failover_used: false,
            rel: Reliable::new(),
            m: MasterState::new(cx.now, delay),
            leaving: None,
        })
    }

    fn cfg(&self) -> Config {
        self.world.cfg
    }

    fn msg(&self, receiver: Option<i32>, body: Body) -> Message {
        mk(0, Some(self.my_id), receiver, Some(&self.name), body)
    }

    fn master_id(&self) -> Option<i32> {
        self.rel.links.get(&self.master_addr?)?.peer_id
    }

    fn addressed_from(&self, msg: &Message, peer: i32) -> bool {
        msg.sender_id == Some(peer) && msg.receiver_id == Some(self.my_id)
    }

    fn deputy(&self) -> Option<&PlayerInfo> {
        self.players
            .iter()
            .find(|p| p.role == NodeRole::Deputy && p.id != self.my_id)
    }

    /// Собирает снимок, опуская собственный endpoint согласно формату протокола.
    /// Счётчик `next_id` передаётся даже после выхода игроков: ID не переиспользуются.
    fn build_state(&self) -> StateMsg {
        StateMsg {
            order: self.order,
            snakes: self
                .world
                .snakes
                .iter()
                .map(|s| s.to_wire(self.cfg().width, self.cfg().height))
                .collect(),
            foods: self.world.foods.clone(),
            players: self
                .players
                .iter()
                .map(|p| {
                    let mut p = p.clone();
                    if p.id == self.my_id {
                        p.addr = None;
                    }
                    p
                })
                .collect(),
            next_player_id: self.next_id,
        }
    }

    fn announcement(&self) -> Announcement {
        Announcement {
            players: self.build_state().players,
            config: self.cfg(),
            can_join: self.players.len() < MAX_PLAYERS && self.world.can_place_snake(),
            game_name: self.name.clone(),
        }
    }

    // ─────────────────────────── Действия ведущего ───────────────────────────

    /// Публикует новое состояние всем участникам, увеличивая `state_order`.
    /// Публикация между ходами не двигает змеек и не меняет `next_tick`.
    fn publish(&mut self, cx: &mut Ctx) -> Flow {
        let Some(next) = self.order.checked_add(1) else {
            return Flow::exhausted_order();
        };
        self.order = next;
        let state = self.build_state();
        let targets: Vec<(SocketAddrV4, i32)> = self
            .players
            .iter()
            .filter(|p| p.id != self.my_id)
            .filter_map(|p| p.addr.map(|a| (a, p.id)))
            .collect();
        for (addr, id) in targets {
            let m = self.msg(Some(id), Body::State(state.clone()));
            self.rel.send_request(cx.ob, cx.now, addr, Kind::State, m);
        }
        if let Some(id) = self.m.deputy_notice.take()
            && let Some(addr) = self
                .players
                .iter()
                .find(|p| p.id == id)
                .and_then(|p| p.addr)
        {
            let m = self.msg(
                Some(id),
                Body::RoleChange {
                    sender: None,
                    receiver: Some(NodeRole::Deputy),
                    order: self.order,
                },
            );
            self.rel.send_request(cx.ob, cx.now, addr, Kind::Control, m);
        }
        Flow::Continue
    }

    /// Назначает DEPUTY, если его нет и есть кандидат (любой NORMAL, включая наблюдателей).
    fn ensure_deputy(&mut self) {
        if self.players.iter().any(|p| p.role == NodeRole::Deputy) {
            return;
        }
        if let Some(p) = self
            .players
            .iter_mut()
            .find(|p| p.role == NodeRole::Normal && p.addr.is_some())
        {
            p.role = NodeRole::Deputy;
            self.m.deputy_notice = Some(p.id);
        }
    }

    /// Удаляет игрока и исходящую связь, но оставляет окно сохранённых ответов.
    /// Благодаря этому повтор Leave в пределах окна получает прежний ACK даже после удаления.
    fn remove_player(&mut self, id: i32) {
        if let Some(i) = self.players.iter().position(|p| p.id == id) {
            let p = self.players.remove(i);
            if let Some(a) = p.addr {
                self.rel.links.remove(&a);
            }
        }
        self.world.remove_snake(id);
        self.m.steers.remove(&id);
        self.m.steer_seq.remove(&id);
        self.m.status_seq.remove(&id);
    }

    /// Меняет статус участника. `Ok(true)` — статус изменился.
    fn set_status(
        &mut self,
        cx: &mut Ctx,
        id: i32,
        target: PlayerStatus,
    ) -> Result<bool, &'static str> {
        let Some(cur) = self.players.iter().find(|p| p.id == id).map(|p| p.status) else {
            return Err("участник не найден");
        };
        if cur == target {
            return Ok(false);
        }
        match target {
            PlayerStatus::Viewing => {
                self.world.remove_snake(id);
                self.m.steers.remove(&id);
            }
            PlayerStatus::Playing => {
                if self.world.snakes.len() >= MAX_SNAKES {
                    return Err("Нет места: в игре уже 4 змейки");
                }
                if !self.world.place_snake(id, cx.rng) {
                    return Err("Нет свободного места для змейки");
                }
            }
        }
        if let Some(p) = self.players.iter_mut().find(|p| p.id == id) {
            p.status = target;
        }
        if id == self.my_id {
            self.status = target;
        }
        self.world.refill_food(cx.rng);
        Ok(true)
    }

    /// Завершает изменение состава/статусов без движения: заместитель, еда, снимок.
    fn after_change(&mut self, cx: &mut Ctx) -> Flow {
        self.ensure_deputy();
        self.world.refill_food(cx.rng);
        self.publish(cx)
    }

    /// Отказывает в операции: Error имеет собственный seq, но ссылается на req_seq.
    /// Именно Error сохраняется как ответ на повтор запроса; ACK запроса не нужен.
    fn m_error(
        &mut self,
        cx: &mut Ctx,
        to: SocketAddrV4,
        receiver: Option<i32>,
        request: &Message,
        text: &str,
    ) -> bool {
        let m = self.msg(
            receiver,
            Body::Error {
                text: truncate_bytes(text, MAX_ERROR_TEXT),
                request_seq: request.seq,
            },
        );
        let Some(reply) = self.rel.send_request(cx.ob, cx.now, to, Kind::Control, m) else {
            // Нет места даже до отправки. Не кешируем отказ: отправитель повторит запрос.
            return false;
        };
        self.rel.record(to, request, reply);
        true
    }

    fn join_request<'a>(&self, msg: &'a Message) -> Option<(PlayerType, &'a str, PlayerStatus)> {
        let Body::Join {
            ptype,
            player_name,
            game_name,
            status,
        } = &msg.body
        else {
            return None;
        };
        if game_name != &self.name
            || msg.sender_id.is_some()
            || msg.receiver_id.is_some_and(|id| id != self.my_id)
        {
            return None;
        }
        Some((*ptype, player_name, *status))
    }

    /// Допуск endpoint: повтор в пределах окна возвращает прежний ответ,
    /// новый Join подключённого адреса — имеющийся ID. Новая змейка размещается
    /// только при допуске нового участника в статусе PLAYING.
    fn m_join(&mut self, cx: &mut Ctx, from: SocketAddrV4, msg: &Message) -> Flow {
        let Some((ptype, player_name, status)) = self.join_request(msg) else {
            return Flow::Continue;
        };

        // Уже подключённый endpoint получает прежний ID без новой змейки.
        if let Some(existing) = self.players.iter().find(|p| p.addr == Some(from)) {
            self.m_ack(cx, from, existing.id, msg);
            return Flow::Continue;
        }

        if !valid_player_name(player_name) {
            self.m_error(cx, from, None, msg, "Недопустимое имя игрока");
            return Flow::Continue;
        }
        if self.players.len() >= MAX_PLAYERS {
            self.m_error(cx, from, None, msg, "В игре нет свободных мест");
            return Flow::Continue;
        }
        if self.next_id == i32::MAX {
            self.m_error(cx, from, None, msg, "Исчерпаны идентификаторы игроков");
            return Flow::Continue;
        }

        let id = self.next_id;
        if status == PlayerStatus::Playing
            && (self.world.snakes.len() >= MAX_SNAKES || !self.world.place_snake(id, cx.rng))
        {
            self.m_error(
                cx,
                from,
                None,
                msg,
                "Нет места для змейки: можно только наблюдать",
            );
            return Flow::Continue;
        }
        self.next_id += 1;
        self.players.push(PlayerInfo {
            name: player_name.to_owned(),
            id,
            addr: Some(from),
            role: NodeRole::Normal,
            ptype,
            score: 0,
            status,
        });
        let link = self.rel.link(from, cx.now);
        link.peer_id = Some(id);
        link.ping = true;
        link.last_rx = cx.now;
        self.m_ack(cx, from, id, msg);
        cx.notice(format!("К игре присоединился «{player_name}»"));
        self.after_change(cx)
    }

    fn m_sender(&mut self, cx: &mut Ctx, from: SocketAddrV4, msg: &Message) -> Option<PlayerInfo> {
        let player = self
            .players
            .iter()
            .find(|p| p.addr == Some(from) && self.addressed_from(msg, p.id))
            .cloned()?;
        self.rel.touch(from, cx.now);
        Some(player)
    }

    fn m_ack(&mut self, cx: &mut Ctx, to: SocketAddrV4, id: i32, request: &Message) {
        let ack = self.rel.send_ack(
            cx.ob,
            cx.now,
            to,
            request.seq,
            (Some(self.my_id), Some(id)),
            &self.name,
        );
        self.rel.record(to, request, ack);
    }

    fn m_steer(&mut self, player: &PlayerInfo, seq: i64, dir: Dir) {
        let last = self.m.steer_seq.get(&player.id).copied().unwrap_or(-1);
        if seq > last {
            self.m.steer_seq.insert(player.id, seq);
            // Неверный разворот учитывается в порядке сообщений, но не
            // стирает последнюю допустимую команду на этот ход.
            if player.status == PlayerStatus::Playing && self.world.is_steer_valid(player.id, dir) {
                self.m.steers.insert(player.id, (seq, dir));
            }
        }
    }

    fn m_status(
        &mut self,
        cx: &mut Ctx,
        from: SocketAddrV4,
        id: i32,
        request: &Message,
        target: PlayerStatus,
    ) -> Flow {
        let last = self.m.status_seq.get(&id).copied().unwrap_or(-1);
        if request.seq <= last {
            self.m_ack(cx, from, id, request);
            return Flow::Continue;
        }
        match self.set_status(cx, id, target) {
            Ok(changed) => {
                self.m.status_seq.insert(id, request.seq);
                self.m_ack(cx, from, id, request);
                if changed {
                    return self.after_change(cx);
                }
                let state = self.msg(Some(id), Body::State(self.build_state()));
                self.rel
                    .send_request(cx.ob, cx.now, from, Kind::State, state);
            }
            Err(why) => {
                if self.m_error(cx, from, Some(id), request, why) {
                    self.m.status_seq.insert(id, request.seq);
                }
            }
        }
        Flow::Continue
    }

    fn m_message(&mut self, cx: &mut Ctx, from: SocketAddrV4, msg: Message) -> Flow {
        if !self.rel.new_request(cx.ob, cx.now, from, &msg) {
            return Flow::Continue;
        }
        if matches!(msg.body, Body::Join { .. }) {
            return self.m_join(cx, from, &msg);
        }
        let Some(player) = self.m_sender(cx, from, &msg) else {
            return Flow::Continue;
        };
        match msg.body {
            Body::Ping => self.m_ack(cx, from, player.id, &msg),
            Body::Steer(dir) => {
                self.m_steer(&player, msg.seq, dir);
                self.m_ack(cx, from, player.id, &msg);
            }
            Body::StatusChange(target) => {
                return self.m_status(cx, from, player.id, &msg, target);
            }
            Body::Leave => {
                self.m_ack(cx, from, player.id, &msg);
                cx.notice(format!("«{}» вышел из игры", player.name));
                self.remove_player(player.id);
                return self.after_change(cx);
            }
            _ => {}
        }
        Flow::Continue
    }

    fn on_ack(&mut self, cx: &mut Ctx, from: SocketAddrV4, msg: &Message) -> Flow {
        if self.role != NodeRole::Master && self.master_addr != Some(from) {
            return Flow::Continue;
        }
        let Some(pending) = self.rel.on_ack(cx.now, from, msg) else {
            return Flow::Continue;
        };
        self.failover_used = false;
        self.on_acked(cx, from, &pending.msg)
    }

    /// Реакция на ACK нашего сообщения (нужна при передаче управления).
    fn on_acked(&mut self, cx: &mut Ctx, from: SocketAddrV4, acked: &Message) -> Flow {
        let Some(l) = &self.leaving else {
            return Flow::Continue;
        };
        if l.to != from {
            return Flow::Continue;
        }
        match l.stage {
            HandoverStage::State(seq) if seq == acked.seq => {
                let Some(order) = self.order.checked_add(1) else {
                    return Flow::exhausted_order();
                };
                let m = self.msg(
                    self.players
                        .iter()
                        .find(|p| p.addr == Some(from))
                        .map(|p| p.id),
                    Body::RoleChange {
                        sender: Some(NodeRole::Normal),
                        receiver: Some(NodeRole::Master),
                        order,
                    },
                );
                if let Some(sent) = self.rel.send_request(cx.ob, cx.now, from, Kind::Control, m)
                    && let Some(l) = &mut self.leaving
                {
                    l.stage = HandoverStage::RoleChange(sent.seq);
                }
            }
            HandoverStage::RoleChange(seq) if seq == acked.seq => {
                if let Some(l) = &mut self.leaving {
                    l.stage = HandoverStage::Complete;
                }
            }
            _ => {}
        }
        Flow::Continue
    }

    /// Сначала обслуживает связь, затем при наступлении срока рассчитывает ход.
    /// Даже при медленной игре повторы, Ping и удаление недоступных узлов идут чаще ходов.
    fn m_tick(&mut self, cx: &mut Ctx) -> Flow {
        let dead = self.rel.tick(cx.ob, cx.now, &self.name, Some(self.my_id));
        let mut changed = false;
        for addr in dead {
            match self.players.iter().find(|p| p.addr == Some(addr)).cloned() {
                Some(p) => {
                    cx.notice(format!("«{}» не отвечает и удалён из игры", p.name));
                    self.remove_player(p.id);
                    changed = true;
                }
                // Адресат сообщения об ошибке, который не подтвердил его.
                None => {
                    self.rel.links.remove(&addr);
                }
            }
        }
        if changed {
            let flow = self.after_change(cx);
            if !matches!(flow, Flow::Continue) {
                return flow;
            }
        }

        let delay = Duration::from_millis(self.cfg().state_delay_ms as u64);
        if cx.now >= self.m.next_tick {
            let steers: HashMap<i32, crate::wire::Dir> =
                self.m.steers.iter().map(|(&id, &(_, d))| (id, d)).collect();
            self.m.steers.clear();
            let result = self.world.step(&steers);
            for (owner, delta) in result.points {
                if let Some(p) = self.players.iter_mut().find(|p| p.id == owner) {
                    p.score = p.score.saturating_add(delta);
                }
            }
            for owner in result.dead {
                if let Some(p) = self.players.iter_mut().find(|p| p.id == owner) {
                    p.status = PlayerStatus::Viewing;
                    if p.id == self.my_id {
                        self.status = PlayerStatus::Viewing;
                        cx.notice("Ваша змейка погибла: вы наблюдаете");
                    }
                }
            }
            self.world.refill_food(cx.rng);
            let flow = self.publish(cx);
            if !matches!(flow, Flow::Continue) {
                return flow;
            }
            self.m.next_tick += delay;
            // Если сильно отстали (пауза процесса), не пытаемся нагнать пачкой ходов.
            if cx.now.saturating_duration_since(self.m.next_tick) > delay * 3 {
                self.m.next_tick = cx.now + delay;
            }
        }

        if cx.now >= self.m.next_announce
            && let Some(seq) = cx.ob.seq()
        {
            let m = mk(
                seq,
                None,
                None,
                None,
                Body::Announcement(vec![self.announcement()]),
            );
            cx.ob.multicast(&m);
            self.m.next_announce = cx.now + ANNOUNCE_PERIOD;
        }
        Flow::Continue
    }

    // ───────────────────────── Действия участника ────────────────────────────

    /// Применяет проверенный снимок. Статус берётся из State, а не из ACK.
    fn apply_state(&mut self, cx: &mut Ctx, state: snapshot::Snapshot) -> Result<(), String> {
        let snapshot::Snapshot {
            world,
            players,
            next_id,
            order,
        } = state;
        let Some(me) = players.iter().find(|p| p.id == self.my_id) else {
            return Err("Вас удалили из игры".into());
        };
        let old_role = self.role;
        self.status = me.status;
        if me.role != NodeRole::Master {
            self.role = me.role;
        }
        if old_role != NodeRole::Deputy && self.role == NodeRole::Deputy {
            cx.notice("Вы назначены заместителем ведущего");
        }
        self.world = world;
        self.players = players;
        self.order = order;
        self.next_id = next_id;
        Ok(())
    }

    /// NORMAL/DEPUTY принимает запросы от выбранного ведущего либо уведомление
    /// о смене ведущего от известного заместителя.
    fn p_message(&mut self, cx: &mut Ctx, from: SocketAddrV4, msg: Message) -> Flow {
        if self.master_addr != Some(from) {
            return self.p_switch_master(cx, from, &msg);
        }
        let Some(peer) = self.master_id().filter(|&id| self.addressed_from(&msg, id)) else {
            return Flow::Continue;
        };
        if !matches!(
            msg.body,
            Body::Ping | Body::State(_) | Body::Error { .. } | Body::RoleChange { .. }
        ) {
            return Flow::Continue;
        }
        let state = match snapshot::validate_message(self.cfg(), from, &msg) {
            Ok(state) => state,
            Err(why) => {
                cx.notice(format!("Получено некорректное состояние: {why}"));
                return Flow::Continue;
            }
        };
        self.failover_used = false;
        self.rel.touch(from, cx.now);
        if !accept_request(
            &mut self.rel,
            cx,
            from,
            &msg,
            Some(self.my_id),
            Some(peer),
            &self.name,
        ) {
            return Flow::Continue;
        }
        if let Some(state) = state
            && state.order > self.order
            && let Err(why) = self.apply_state(cx, state)
        {
            return Flow::Ended(why);
        }
        self.p_apply_request(cx, from, msg.body)
    }

    fn p_apply_request(&mut self, cx: &mut Ctx, from: SocketAddrV4, body: Body) -> Flow {
        match body {
            Body::Error { request_seq, text }
                if self.rel.reject_status_change(from, request_seq) =>
            {
                cx.ev.push(Event::Failure(text));
            }
            Body::RoleChange {
                sender: Some(NodeRole::Normal),
                receiver: Some(NodeRole::Master),
                order,
            } if self.role == NodeRole::Deputy && order >= self.order => {
                return self.become_master(cx, Some(order));
            }
            Body::RoleChange {
                receiver: Some(NodeRole::Deputy),
                order,
                ..
            } if order >= self.order => self.role = NodeRole::Deputy,
            _ => {}
        }
        Flow::Continue
    }

    /// Заместитель взял управление: переключаем все запросы на него.
    fn p_switch_master(&mut self, cx: &mut Ctx, from: SocketAddrV4, msg: &Message) -> Flow {
        let Body::RoleChange {
            sender: Some(NodeRole::Master),
            order,
            ..
        } = msg.body
        else {
            return Flow::Continue;
        };
        let Some(deputy) = self
            .deputy()
            .filter(|d| d.addr == Some(from) && self.addressed_from(msg, d.id))
        else {
            return Flow::Continue;
        };
        let deputy_id = Some(deputy.id);
        if !accept_request(
            &mut self.rel,
            cx,
            from,
            msg,
            Some(self.my_id),
            deputy_id,
            &self.name,
        ) {
            return Flow::Continue;
        }
        if order < self.order {
            return Flow::Continue;
        }
        if let Some(old) = self.master_addr {
            self.rel.retarget(old, from, deputy_id, cx.now);
        }
        self.master_addr = Some(from);
        self.failover_used = false;
        cx.notice("Ведущий сменился");
        Flow::Continue
    }

    fn p_tick(&mut self, cx: &mut Ctx) -> Flow {
        let dead = self.rel.tick(cx.ob, cx.now, &self.name, Some(self.my_id));
        if let Some(m) = self.master_addr
            && dead.contains(&m)
        {
            return self.master_lost(cx);
        }

        Flow::Continue
    }

    /// Реагирует на подозрение об отказе MASTER: DEPUTY повышается, NORMAL лишь
    /// переключается на известного заместителя. Повторный тайм-аут завершает сессию.
    fn master_lost(&mut self, cx: &mut Ctx) -> Flow {
        cx.notice("Ведущий не отвечает");
        if self.role == NodeRole::Deputy {
            return self.become_master(cx, None);
        }
        if self.failover_used {
            return Flow::Failed(
                "Связь с игрой потеряна: заместитель ведущего тоже не отвечает".into(),
            );
        }
        let Some((id, addr)) = self.deputy().and_then(|d| d.addr.map(|a| (d.id, a))) else {
            return Flow::Failed("Связь с игрой потеряна: заместителя ведущего нет".into());
        };
        if let Some(old) = self.master_addr {
            self.rel.retarget(old, addr, Some(id), cx.now);
        }
        self.master_addr = Some(addr);
        self.failover_used = true;
        cx.notice("Переключаемся на заместителя ведущего");
        Flow::Continue
    }

    /// Заместитель становится ведущим: при потере связи или по передаче управления.
    /// Мир, очки и счётчик ID наследуются из последнего снимка; старый MASTER
    /// удаляется. `graceful_order` задаёт версию первой публикации при штатном выходе.
    /// Не дошедшие до DEPUTY изменения здесь восстановить невозможно.
    fn become_master(&mut self, cx: &mut Ctx, graceful_order: Option<i32>) -> Flow {
        let Some(min_next) = self.order.checked_add(1) else {
            return Flow::exhausted_order();
        };
        let next = graceful_order
            .filter(|&n| n >= min_next)
            .unwrap_or(min_next);
        let old_id = self.master_id();
        let old_addr = self.master_addr.take();
        if let Some(old_id) = old_id
            && old_id != self.my_id
        {
            self.remove_player(old_id);
        }
        if let Some(a) = old_addr {
            self.rel.links.remove(&a);
        }
        self.role = NodeRole::Master;
        let my_id = self.my_id;
        if let Some(me) = self.players.iter_mut().find(|p| p.id == my_id) {
            me.role = NodeRole::Master;
            me.addr = None;
        }
        for p in self.players.iter().filter(|p| p.id != my_id) {
            if let Some(a) = p.addr {
                let l = self.rel.link(a, cx.now);
                l.peer_id = Some(p.id);
                l.ping = true;
                l.last_rx = cx.now;
                l.last_tx = cx.now;
            }
        }
        let delay = Duration::from_millis(self.cfg().state_delay_ms as u64);
        self.m = MasterState::new(cx.now, delay);
        self.failover_used = false;

        // publish сам прибавит единицу: первая версия нового MASTER должна
        // продолжить прежнюю нумерацию, а не начать её заново.
        self.order = next - 1;
        self.ensure_deputy();

        // Сначала уведомляем о смене ведущего, потом публикуем состояние.
        let targets: Vec<(SocketAddrV4, i32)> = self
            .players
            .iter()
            .filter(|p| p.id != my_id)
            .filter_map(|p| p.addr.map(|a| (a, p.id)))
            .collect();
        for (addr, id) in targets {
            let m = self.msg(
                Some(id),
                Body::RoleChange {
                    sender: Some(NodeRole::Master),
                    receiver: None,
                    order: next,
                },
            );
            self.rel.send_request(cx.ob, cx.now, addr, Kind::Control, m);
        }
        let flow = self.publish(cx);
        cx.notice("Вы стали ведущим игры");
        flow
    }

    // ─────────────────────────────── Выход ───────────────────────────────────

    /// Начинает выход. `Left` — игра для узла закончилась сразу.
    /// Обычный участник оставляет повторы Leave в `closing` и возвращается в лобби;
    /// MASTER остаётся в сессии до двух ACK передачи управления или дедлайна.
    fn begin_leave(&mut self, cx: &mut Ctx, closing: &mut Vec<Closing>) -> Flow {
        if self.role != NodeRole::Master {
            if let Some(to) = self.master_addr
                && let Some(seq) = cx.ob.seq()
            {
                let msg = self.msg(self.master_id(), Body::Leave);
                let msg = Message { seq, ..msg };
                cx.ob.unicast(to, &msg);
                closing.push(Closing {
                    to,
                    msg,
                    last_sent: cx.now,
                    deadline: cx.now + LEAVE_DEADLINE,
                });
            }
            return Flow::Left;
        }
        let target = self
            .deputy()
            .and_then(|d| d.addr.map(|a| (d.id, a)))
            .or_else(|| {
                self.players
                    .iter()
                    .find(|p| p.id != self.my_id && p.addr.is_some())
                    .map(|p| (p.id, p.addr.unwrap()))
            });
        let Some((id, addr)) = target else {
            return Flow::Left;
        };
        // Передача управления: актуальный State заместителю, затем смена роли.
        // Здесь State — Control: его нельзя вытеснить обычной рассылкой снимков,
        // ведь именно ACK на этот seq разрешает перейти к RoleChange.
        let state = self.build_state();
        let m = self.msg(Some(id), Body::State(state));
        if let Some(sent) = self.rel.send_request(cx.ob, cx.now, addr, Kind::Control, m) {
            self.leaving = Some(Leaving {
                stage: HandoverStage::State(sent.seq),
                deadline: cx.now + LEAVE_DEADLINE,
                to: addr,
            });
        }
        Flow::Continue
    }

    fn leave_tick(&mut self, cx: &mut Ctx) -> Flow {
        let dead = self.rel.tick(cx.ob, cx.now, &self.name, Some(self.my_id));
        let _ = dead;
        match &self.leaving {
            Some(l) if matches!(l.stage, HandoverStage::Complete) || cx.now >= l.deadline => {
                Flow::Left
            }
            _ => Flow::Continue,
        }
    }

    // ───────────────────────────── Диспетчеризация ───────────────────────────

    fn on_message(&mut self, cx: &mut Ctx, from: SocketAddrV4, msg: Message) -> Flow {
        if msg.game_name.as_deref() != Some(self.name.as_str()) {
            return Flow::Continue;
        }
        if matches!(msg.body, Body::Ack) {
            return self.on_ack(cx, from, &msg);
        }
        if self.leaving.is_some() {
            return Flow::Continue;
        }
        if self.role == NodeRole::Master {
            self.m_message(cx, from, msg)
        } else {
            self.p_message(cx, from, msg)
        }
    }

    fn tick(&mut self, cx: &mut Ctx) -> Flow {
        if self.leaving.is_some() {
            return self.leave_tick(cx);
        }
        if self.role == NodeRole::Master {
            self.m_tick(cx)
        } else {
            self.p_tick(cx)
        }
    }

    fn steer(&mut self, cx: &mut Ctx, dir: Dir) {
        if self.status != PlayerStatus::Playing || self.leaving.is_some() {
            return;
        }
        if self.role == NodeRole::Master {
            if self.world.is_steer_valid(self.my_id, dir) {
                self.m.steers.insert(self.my_id, (0, dir));
            }
        } else if let Some(to) = self.master_addr {
            let m = self.msg(self.master_id(), Body::Steer(dir));
            self.rel.send_request(cx.ob, cx.now, to, Kind::Steer, m);
        }
    }

    fn toggle_watch(&mut self, cx: &mut Ctx) -> Flow {
        let target = match self.status {
            PlayerStatus::Playing => PlayerStatus::Viewing,
            PlayerStatus::Viewing => PlayerStatus::Playing,
        };
        if self.role == NodeRole::Master {
            match self.set_status(cx, self.my_id, target) {
                Ok(true) => return self.after_change(cx),
                Ok(false) => {}
                Err(why) => cx.ev.push(Event::Failure(why.to_owned())),
            }
        } else if let Some(to) = self.master_addr {
            let m = self.msg(self.master_id(), Body::StatusChange(target));
            if self
                .rel
                .send_request(cx.ob, cx.now, to, Kind::Control, m)
                .is_none()
            {
                cx.ev.push(Event::Failure(
                    "Слишком много запросов к ведущему: попробуйте ещё раз".into(),
                ));
            }
        }
        Flow::Continue
    }
}

impl Phase {
    fn host(&mut self, cx: &mut Ctx, game: String, player: String, cfg: Config) {
        if !matches!(self, Phase::Lobby) {
            return;
        }
        match Game::new_master(cx, game, player, cfg) {
            Ok(game) => {
                cx.ev.push(Event::Joined);
                *self = Phase::InGame(Box::new(game));
            }
            Err(why) => cx.ev.push(Event::Failure(why)),
        }
    }

    fn host_on_server(
        &mut self,
        cx: &mut Ctx,
        server: Option<SocketAddrV4>,
        game: String,
        player: String,
    ) {
        if !matches!(self, Phase::Lobby) {
            return;
        }
        match server {
            Some(addr) if valid_game_name(&game) && valid_player_name(&player) => {
                let key = GameKey { name: game, addr };
                if let Some(joining) = Joining::start(cx, key, player, PlayerStatus::Playing, None)
                {
                    *self = Phase::Joining(Box::new(joining));
                }
            }
            Some(_) => cx
                .ev
                .push(Event::Failure("Недопустимое имя игры или игрока".into())),
            None => cx
                .ev
                .push(Event::Failure("Адрес сервера курса неизвестен".into())),
        }
    }

    fn join(
        &mut self,
        cx: &mut Ctx,
        catalog: &Catalog,
        key: GameKey,
        player: String,
        status: PlayerStatus,
    ) {
        if !matches!(self, Phase::Lobby) {
            return;
        }
        if !valid_player_name(&player) {
            cx.ev.push(Event::Failure("Недопустимое имя игрока".into()));
            return;
        }
        let cfg = catalog.get(&key).map(|entry| entry.config);
        if let Some(joining) = Joining::start(cx, key, player, status, cfg) {
            *self = Phase::Joining(Box::new(joining));
        }
    }

    fn steer(&mut self, cx: &mut Ctx, dir: Dir) {
        if let Phase::InGame(game) = self {
            game.steer(cx, dir);
        }
    }

    fn toggle_watch(&mut self, cx: &mut Ctx) -> Flow {
        match self {
            Phase::InGame(game) => game.toggle_watch(cx),
            _ => Flow::Continue,
        }
    }

    fn invite_robot(&self, cx: &mut Ctx, server: Option<SocketAddrV4>) {
        if let (Phase::InGame(game), Some(server)) = (self, server)
            && game.role == NodeRole::Master
            && game.leaving.is_none()
            && let Some(seq) = cx.ob.seq()
        {
            let msg = mk(
                seq,
                None,
                None,
                None,
                Body::Announcement(vec![game.announcement()]),
            );
            cx.ob.unicast(server, &msg);
            cx.notice("Приглашение отправлено серверу курса");
        }
    }

    fn begin_leave(&mut self, cx: &mut Ctx, closing: &mut Vec<Closing>) -> Flow {
        match self {
            Phase::InGame(game) if game.leaving.is_none() => game.begin_leave(cx, closing),
            Phase::Joining(_) => Flow::Left,
            _ => Flow::Continue,
        }
    }
}

// ───────────────────────────────── Узел ──────────────────────────────────────

/// Автомат одного локального узла: каталог, подключение и активная сессия.
///
/// Все входы вызываются последовательно с монотонным `now`. После них нужно
/// забирать исходящие пакеты и события через `drain_*`; собственных потоков,
/// сокетов или фоновых таймеров у узла нет.
pub struct Node {
    ob: Outbox,
    events: Vec<Event>,
    catalog: Catalog,
    rng: Rng,
    server: Option<SocketAddrV4>,
    server_seen: Option<Instant>,
    local_ips: Vec<Ipv4Addr>,
    my_port: u16,
    phase: Phase,
    closing: Vec<Closing>,
    last_discover: Option<Instant>,
    quitting: bool,
    now: Instant,
}

impl Node {
    /// `first_seq` — начальное значение `msg_seq`. Для нового сеанса на старом
    /// endpoint оно должно превышать всё, что отправлялось раньше.
    pub fn new(now: Instant, seed: u64, first_seq: i64) -> Node {
        Node {
            ob: Outbox::new(first_seq),
            events: Vec::new(),
            catalog: Catalog::new(),
            rng: Rng::new(seed),
            server: None,
            server_seen: None,
            local_ips: Vec::new(),
            my_port: 0,
            phase: Phase::Lobby,
            closing: Vec::new(),
            last_discover: None,
            quitting: false,
            now,
        }
    }

    pub fn set_trace(&mut self, on: bool) {
        self.ob.trace_on = on;
    }

    pub fn set_server(&mut self, addr: Option<SocketAddrV4>) {
        self.server = addr;
    }

    /// Локальные адреса и порт: по ним отбрасываются собственные multicast-анонсы.
    pub fn set_local(&mut self, ips: Vec<Ipv4Addr>, port: u16) {
        self.local_ips = ips;
        self.my_port = port;
    }

    /// Забирает накопленные датаграммы для транспорта, очищая очередь отправки.
    /// Запросы, ожидающие ACK, остаются в `Reliable` и при необходимости повторятся.
    pub fn drain_out(&mut self) -> Vec<Out> {
        std::mem::take(&mut self.ob.out)
    }

    /// Забирает накопленные уведомления для интерфейса, очищая очередь событий.
    pub fn drain_events(&mut self) -> Vec<Event> {
        std::mem::take(&mut self.events)
    }

    pub fn drain_trace(&mut self) -> Vec<String> {
        std::mem::take(&mut self.ob.trace)
    }

    pub fn phase(&self) -> PhaseKind {
        match self.phase {
            Phase::Lobby => PhaseKind::Lobby,
            Phase::Joining(_) => PhaseKind::Joining,
            Phase::InGame(_) => PhaseKind::InGame,
        }
    }

    pub fn catalog_entries(&self) -> Vec<&Entry> {
        self.catalog.list()
    }

    pub fn is_quitting(&self) -> bool {
        self.quitting
    }

    pub fn server_known(&self) -> bool {
        self.server.is_some()
    }

    /// Отвечал ли сервер курса в последние секунды.
    pub fn server_online(&self, now: Instant) -> bool {
        self.server_seen
            .is_some_and(|t| now.duration_since(t) <= Duration::from_millis(3000))
    }

    /// Читает текущий мир без копирования; вне активной игры возвращает `None`.
    pub fn game_view(&self) -> Option<GameView<'_>> {
        let Phase::InGame(g) = &self.phase else {
            return None;
        };
        Some(GameView {
            name: &g.name,
            cfg: g.cfg(),
            world: &g.world,
            players: &g.players,
            my_id: g.my_id,
            role: g.role,
            status: g.status,
            order: g.order,
            leaving: g.leaving.is_some(),
            master: g.master_addr,
            status_pending: g.rel.status_pending(),
        })
    }

    pub fn joining_view(&self) -> Option<JoiningView<'_>> {
        let Phase::Joining(j) = &self.phase else {
            return None;
        };
        Some(j.view())
    }

    /// Только для тестов: изменяемый мир ведущего.
    #[doc(hidden)]
    pub fn debug_world_mut(&mut self) -> Option<&mut World> {
        match &mut self.phase {
            Phase::InGame(g) => Some(&mut g.world),
            _ => None,
        }
    }

    #[doc(hidden)]
    pub fn debug_role(&self) -> Option<NodeRole> {
        match &self.phase {
            Phase::InGame(g) => Some(g.role),
            _ => None,
        }
    }

    fn is_self(&self, from: SocketAddrV4) -> bool {
        self.my_port != 0 && from.port() == self.my_port && self.local_ips.contains(from.ip())
    }

    fn reject_exhausted_start(&mut self, cmd: &Command) -> bool {
        if self.ob.exhausted()
            && matches!(
                cmd,
                Command::Host { .. } | Command::HostOnServer { .. } | Command::Join { .. }
            )
        {
            self.events.push(Event::Failure(
                "Исчерпан msg_seq: для новой сессии нужен новый UDP endpoint".into(),
            ));
            true
        } else {
            false
        }
    }

    /// Обрабатывает пользовательское действие без ожидания сетевого ответа.
    /// Результат отражается в событиях и последующих представлениях состояния.
    pub fn command(&mut self, now: Instant, cmd: Command) {
        self.now = now;
        if self.reject_exhausted_start(&cmd) {
            return;
        }
        let Node {
            phase,
            ob,
            events,
            rng,
            closing,
            catalog,
            server,
            quitting,
            ..
        } = self;
        let mut cx = Ctx {
            now,
            ob,
            ev: events,
            rng,
        };
        let flow = match cmd {
            Command::Host { game, player, cfg } => {
                phase.host(&mut cx, game, player, cfg);
                Flow::Continue
            }
            Command::HostOnServer { game, player } => {
                phase.host_on_server(&mut cx, *server, game, player);
                Flow::Continue
            }
            Command::Join {
                key,
                player,
                status,
            } => {
                phase.join(&mut cx, catalog, key, player, status);
                Flow::Continue
            }
            Command::Steer(dir) => {
                phase.steer(&mut cx, dir);
                Flow::Continue
            }
            Command::ToggleWatch => phase.toggle_watch(&mut cx),
            Command::InviteRobot => {
                phase.invite_robot(&mut cx, *server);
                Flow::Continue
            }
            Command::Leave => phase.begin_leave(&mut cx, closing),
            Command::Quit => {
                *quitting = true;
                phase.begin_leave(&mut cx, closing)
            }
        };
        self.finish_flow(flow);
        self.after_call();
    }

    /// Точка входа пакета от транспорта: декодирование, обнаружение игр, затем
    /// диспетчеризация по фазе. `via_multicast` указывает сокет приёма, не адрес
    /// отправителя; проверку предельного размера датаграммы выполняет транспорт.
    pub fn on_datagram(
        &mut self,
        now: Instant,
        from: SocketAddrV4,
        via_multicast: bool,
        bytes: &[u8],
    ) {
        self.now = now;
        let msg = match decode(bytes) {
            Ok(m) => m,
            Err(e) => {
                self.ob
                    .note(|| format!("RX {from} отброшено: {} ({} байт)", e.0, bytes.len()));
                return;
            }
        };
        self.ob.note(|| {
            format!(
                "RX {from}{} {}",
                if via_multicast { " [mc]" } else { "" },
                describe(&msg)
            )
        });
        if Some(from) == self.server && !via_multicast {
            self.server_seen = Some(now);
        }

        self.closing
            .retain(|c| !(c.to == from && confirms(&msg, &c.msg)));

        match &msg.body {
            Body::Announcement(games) => {
                if !self.is_self(from) {
                    self.on_announcement(now, from, via_multicast, games);
                }
                self.after_call();
                return;
            }
            Body::Discover => {
                if let Phase::InGame(g) = &self.phase
                    && g.role == NodeRole::Master
                    && g.leaving.is_none()
                    && let Some(seq) = self.ob.seq()
                {
                    let m = mk(
                        seq,
                        None,
                        None,
                        None,
                        Body::Announcement(vec![g.announcement()]),
                    );
                    self.ob.unicast(from, &m);
                }
                self.after_call();
                return;
            }
            _ => {}
        }

        let Node {
            phase,
            ob,
            events,
            rng,
            local_ips,
            my_port,
            ..
        } = self;
        let mut cx = Ctx {
            now,
            ob,
            ev: events,
            rng,
        };
        let mut flow = Flow::Continue;
        let mut join_step = JoinStep::Wait;
        match phase {
            Phase::Lobby => {}
            Phase::Joining(j) => {
                join_step = j.on_message(&mut cx, from, msg, (local_ips, *my_port))
            }
            Phase::InGame(g) => flow = g.on_message(&mut cx, from, msg),
        }
        self.finish_join(join_step);
        self.finish_flow(flow);
        self.after_call();
    }

    fn on_announcement(
        &mut self,
        now: Instant,
        from: SocketAddrV4,
        via_multicast: bool,
        games: &[Announcement],
    ) {
        // Multicast всегда считается локальной сетью; unicast с адреса сервера — сервером курса.
        let source = if !via_multicast && Some(from) == self.server {
            Source::Server
        } else {
            Source::Lan
        };
        self.catalog.ingest(now, from, games, source);

        let Node {
            phase,
            ob,
            events,
            rng,
            ..
        } = self;
        let mut cx = Ctx {
            now,
            ob,
            ev: events,
            rng,
        };
        let step = match phase {
            Phase::Joining(j) => j.on_announcement(&mut cx, from, games),
            _ => JoinStep::Wait,
        };
        self.finish_join(step);
    }

    fn finish_join(&mut self, step: JoinStep) {
        match step {
            JoinStep::Wait => {}
            JoinStep::Done(g) => {
                self.phase = Phase::InGame(g);
                self.events.push(Event::Joined);
            }
            JoinStep::Failed(why) => {
                self.phase = Phase::Lobby;
                self.events.push(Event::Failure(why));
            }
        }
    }

    /// Продвигает таймеры без ожидания: TTL каталога, Discover, повторы, Ping,
    /// тайм-ауты, игровые ходы и завершение выхода. Вызывается чаще игрового хода,
    /// иначе медленная игра задерживала бы обслуживание связи.
    pub fn on_tick(&mut self, now: Instant) {
        self.now = now;
        self.catalog.expire(now);

        let Node {
            phase,
            ob,
            events,
            rng,
            last_discover,
            server,
            ..
        } = self;
        let mut cx = Ctx {
            now,
            ob,
            ev: events,
            rng,
        };
        let mut flow = Flow::Continue;
        let mut join_step = JoinStep::Wait;
        match phase {
            Phase::Lobby
                if let Some(srv) = *server
                    && last_discover.is_none_or(|t| now.duration_since(t) >= DISCOVER_PERIOD)
                    && !cx.ob.exhausted()
                    && let Some(seq) = cx.ob.seq() =>
            {
                let m = mk(seq, None, None, None, Body::Discover);
                cx.ob.unicast(srv, &m);
                *last_discover = Some(now);
            }
            Phase::Lobby => {}
            Phase::Joining(j) => join_step = j.tick(&mut cx, *server),
            Phase::InGame(g) => flow = g.tick(&mut cx),
        }
        self.finish_join(join_step);

        // Повторы сообщений о выходе.
        for c in &mut self.closing {
            if now.duration_since(c.last_sent) >= crate::reliable::RESEND_AFTER {
                self.ob.unicast(c.to, &c.msg);
                c.last_sent = now;
            }
        }
        self.closing.retain(|c| now < c.deadline);

        self.finish_flow(flow);
        self.after_call();
    }

    fn finish_flow(&mut self, flow: Flow) {
        match flow {
            Flow::Continue => {}
            Flow::Ended(why) => {
                self.phase = Phase::Lobby;
                self.catalog.clear();
                self.events.push(Event::GameOver(why));
            }
            Flow::Failed(why) => {
                self.phase = Phase::Lobby;
                self.catalog.clear();
                self.events.push(Event::Failure(why.clone()));
                self.events.push(Event::GameOver(why));
            }
            Flow::Left => {
                self.phase = Phase::Lobby;
                self.catalog.clear();
                self.events.push(Event::GameOver("Вы вышли из игры".into()));
            }
        }
    }

    /// Общие проверки после любого вызова: ошибка реализации, завершение работы.
    fn after_call(&mut self) {
        match self.ob.fault.take() {
            Some(Fault::SequenceExhausted) => {
                let in_game = matches!(self.phase, Phase::InGame(_));
                self.phase = Phase::Lobby;
                self.closing.clear();
                let why = "Исчерпан msg_seq: для новой сессии нужен новый UDP endpoint".to_owned();
                self.events.push(Event::Failure(why.clone()));
                if in_game {
                    self.events.push(Event::GameOver(why));
                }
            }
            Some(Fault::Encoding(why)) => {
                self.phase = Phase::Lobby;
                self.events
                    .push(Event::Failure(format!("Внутренняя ошибка: {why}")));
            }
            None => {}
        }
        if self.quitting && matches!(self.phase, Phase::Lobby) && self.closing.is_empty() {
            self.quitting = false;
            self.events.push(Event::Exited);
        }
    }
}

#[cfg(test)]
mod tests {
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
        let join = mk(
            1,
            None,
            None,
            Some("g"),
            Body::Join {
                ptype: PlayerType::Human,
                player_name: "deputy".into(),
                game_name: "g".into(),
                status: PlayerStatus::Viewing,
            },
        );
        node.on_datagram(now, addr, false, &encode(&join).unwrap());
        node.drain_out();
        node.drain_events();
    }

    #[test]
    fn mismatched_join_names_do_not_admit_or_advance_the_window() {
        let now = Instant::now();
        let mut node = host_at_order(now, 0);
        let peer = SocketAddrV4::new(Ipv4Addr::LOCALHOST, 4000);
        let mut join = mk(
            5000,
            None,
            None,
            Some("g"),
            Body::Join {
                ptype: PlayerType::Human,
                player_name: "client".into(),
                game_name: "other".into(),
                status: PlayerStatus::Viewing,
            },
        );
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
        let handover = mk(
            50,
            Some(2),
            Some(1),
            Some("g"),
            Body::RoleChange {
                sender: Some(NodeRole::Normal),
                receiver: Some(NodeRole::Master),
                order: 9,
            },
        );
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
            let handover = mk(
                50,
                Some(2),
                Some(1),
                Some("g"),
                Body::RoleChange {
                    sender: Some(NodeRole::Normal),
                    receiver: Some(NodeRole::Master),
                    order,
                },
            );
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
            let join = mk(
                base,
                None,
                None,
                Some("g"),
                Body::Join {
                    ptype: PlayerType::Human,
                    player_name: "viewer".into(),
                    game_name: "g".into(),
                    status: PlayerStatus::Viewing,
                },
            );
            node.on_datagram(now, peer, false, &encode(&join).unwrap());
            let id = node.game_view().unwrap().players[1].id;
            for (offset, body) in [
                (1, Body::Steer(Dir::Up)),
                (2, Body::StatusChange(PlayerStatus::Viewing)),
                (3, Body::Leave),
            ] {
                let msg = mk(base + offset, Some(id), Some(1), Some("g"), body);
                node.on_datagram(now, peer, false, &encode(&msg).unwrap());
            }
            let Phase::InGame(game) = &node.phase else {
                unreachable!()
            };
            assert!(game.m.steer_seq.is_empty());
            assert!(game.m.status_seq.is_empty());
            node.drain_out();
            let leave = mk(base + 3, Some(id), Some(1), Some("g"), Body::Leave);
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
        let join = mk(
            0,
            None,
            None,
            Some("g"),
            Body::Join {
                ptype: PlayerType::Human,
                player_name: "viewer".into(),
                game_name: "g".into(),
                status: PlayerStatus::Viewing,
            },
        );
        node.on_datagram(now, peer, false, &encode(&join).unwrap());
        let change = mk(
            1,
            Some(2),
            Some(1),
            Some("g"),
            Body::StatusChange(PlayerStatus::Playing),
        );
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
        let join = mk(
            0,
            None,
            None,
            Some("g"),
            Body::Join {
                ptype: PlayerType::Human,
                player_name: "player".into(),
                game_name: "g".into(),
                status: PlayerStatus::Playing,
            },
        );
        node.on_datagram(now, peer, false, &encode(&join).unwrap());
        let world = node.debug_world_mut().unwrap();
        for snake in &mut world.snakes {
            let head = if snake.owner == 2 { (10, 7) } else { (1, 1) };
            snake.cells = [head, (head.0 - 1, head.1)].into_iter().collect();
            snake.dir = Dir::Right;
        }
        world.foods.clear();
        let steer = mk(1, Some(2), Some(1), Some("g"), Body::Steer(Dir::Up));
        node.on_datagram(now, peer, false, &encode(&steer).unwrap());
        let ping = mk(2, Some(2), Some(1), Some("g"), Body::Ping);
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
            let request = mk(
                seq,
                sender,
                receiver,
                Some("g"),
                Body::StatusChange(PlayerStatus::Playing),
            );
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
        let valid = mk(
            20,
            Some(2),
            Some(1),
            Some("g"),
            Body::StatusChange(PlayerStatus::Playing),
        );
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
            Out::Unicast(to, bytes) if *to == peer =>
                matches!(decode(bytes).unwrap().body, Body::Ack),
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
            let message = mk(seq, Some(2), Some(1), Some("g"), body);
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
        let request = mk(
            2,
            Some(2),
            Some(1),
            Some("g"),
            Body::StatusChange(PlayerStatus::Viewing),
        );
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
        assert!(node.drain_events().iter().any(
            |event| matches!(event, Event::GameOver(reason) if reason.contains("state_order"))
        ));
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
        assert!(node.drain_events().iter().any(
            |event| matches!(event, Event::GameOver(reason) if reason.contains("state_order"))
        ));
    }

    #[test]
    fn deputy_does_not_publish_a_reused_order_on_failover() {
        let now = Instant::now();
        let mut node = deputy_at_order(now, i32::MAX);
        node.on_tick(now + Duration::from_millis(1001));
        assert_eq!(node.phase(), PhaseKind::Lobby);
        assert!(node.drain_events().iter().any(
            |event| matches!(event, Event::GameOver(reason) if reason.contains("state_order"))
        ));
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
        let ack = mk(state.seq, Some(2), Some(1), Some("g"), Body::Ack);
        node.on_datagram(now, deputy, false, &encode(&ack).unwrap());
        assert_eq!(node.phase(), PhaseKind::Lobby);
        assert!(node.drain_events().iter().any(
            |event| matches!(event, Event::GameOver(reason) if reason.contains("state_order"))
        ));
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
        let discover = encode(&mk(1, None, None, None, Body::Discover)).unwrap();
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
            node.drain_events().iter().any(
                |event| matches!(event, Event::Failure(reason) if reason.contains("endpoint"))
            )
        );
    }
}
