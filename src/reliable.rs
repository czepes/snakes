//! Надёжная доставка поверх UDP: нумерация, подтверждения, повторы, окно
//! дедупликации входящих запросов, ping и тайм-ауты связи.
//!
//! Модуль ничего не отправляет сам: исходящие датаграммы копятся в `Outbox`,
//! а время приходит параметром. Поэтому всё ядро тестируется без сокетов.
//!
//! Здесь два независимых механизма: [`Link`] хранит наши запросы, ожидающие
//! ответа, а [`Window`] — ответы на уже принятые чужие запросы. Полученный ACK
//! снимает запрос с повторов, но не попадает в окно входящих номеров. Прежде чем
//! записывать новый запрос в окно, вызывающий код должен проверить его допустимость.
//!
//! Один [`Reliable`] обслуживает одну игровую сессию: имя игры проверяется
//! снаружи, поэтому внутри достаточно ключа endpoint. Удаление связи из `links`
//! не удаляет окно: старый Leave не должен исполниться заново после повторного входа.

use std::collections::{BTreeMap, HashMap, VecDeque};
use std::net::SocketAddrV4;
use std::time::{Duration, Instant};

use crate::wire::{self, Body, Message};

/// Через сколько повторяем неподтверждённое сообщение.
pub const RESEND_AFTER: Duration = Duration::from_millis(100);
/// Если соседу ничего не отправляли столько времени — шлём Ping.
pub const PING_AFTER: Duration = Duration::from_millis(100);
/// Сосед, от которого ничего нет столько времени, считается недоступным.
pub const LINK_TIMEOUT: Duration = Duration::from_millis(1000);
/// Ширина окна дедупликации по `msg_seq`.
pub const SEQ_WINDOW: i64 = 1024;
pub const MAX_PENDING: usize = 64;
/// Бюджет ещё не отправленных операций; для смены роли оставляем два места.
const MAX_DEFERRED: usize = 64;
const HANDOVER_RESERVE: usize = 2;
/// Предел числа endpoint'ов с собственным окном (защита памяти).
pub const MAX_WINDOWS: usize = 64;

/// Подготовленная датаграмма: транспорт отправит её без повторного кодирования.
#[derive(Debug)]
pub enum Out {
    Unicast(SocketAddrV4, Vec<u8>),
    Multicast(Vec<u8>),
}

/// Неустранимая ошибка отправки в текущей сессии.
#[derive(Debug)]
pub enum Fault {
    SequenceExhausted,
    Encoding(String),
}

/// Исходящие датаграммы, счётчик `msg_seq` и журнал трассировки.
pub struct Outbox {
    pub out: Vec<Out>,
    next_seq: Option<i64>,
    pub fault: Option<Fault>,
    pub trace_on: bool,
    pub trace: Vec<String>,
}

impl Outbox {
    pub fn new(first_seq: i64) -> Self {
        Outbox {
            out: Vec::new(),
            next_seq: (first_seq >= 0).then_some(first_seq),
            fault: None,
            trace_on: false,
            trace: Vec::new(),
        }
    }

    /// Следующий `msg_seq`. Счётчик общий для всех адресатов и типов сообщений.
    pub fn seq(&mut self) -> Option<i64> {
        let Some(seq) = self.next_seq else {
            self.fault = Some(Fault::SequenceExhausted);
            return None;
        };
        self.next_seq = seq.checked_add(1);
        if self.next_seq.is_none() {
            self.fault = Some(Fault::SequenceExhausted);
        }
        Some(seq)
    }

    pub fn exhausted(&self) -> bool {
        self.next_seq.is_none()
    }

    pub fn unicast(&mut self, to: SocketAddrV4, m: &Message) {
        match wire::encode(m) {
            Ok(bytes) => {
                if self.trace_on {
                    self.trace.push(format!("TX {to} {}", describe(m)));
                }
                self.out.push(Out::Unicast(to, bytes));
            }
            Err(e) => {
                self.fault.get_or_insert_with(|| {
                    Fault::Encoding(format!(
                        "сообщение {} не удалось закодировать: {e:?}",
                        m.body.name()
                    ))
                });
            }
        }
    }

    pub fn multicast(&mut self, m: &Message) {
        match wire::encode(m) {
            Ok(bytes) => {
                if self.trace_on {
                    self.trace.push(format!("TX multicast {}", describe(m)));
                }
                self.out.push(Out::Multicast(bytes));
            }
            Err(e) => {
                self.fault.get_or_insert_with(|| {
                    Fault::Encoding(format!(
                        "сообщение {} не удалось закодировать: {e:?}",
                        m.body.name()
                    ))
                });
            }
        }
    }

    pub fn note(&mut self, text: impl FnOnce() -> String) {
        if self.trace_on {
            self.trace.push(text());
        }
    }
}

/// Короткое описание сообщения для журнала.
pub fn describe(m: &Message) -> String {
    let extra = match &m.body {
        Body::State(s) => format!(
            " order={} snakes={} players={}",
            s.order,
            s.snakes.len(),
            s.players.len()
        ),
        Body::Steer(d) => format!(" {d:?}"),
        Body::Join {
            player_name,
            game_name,
            status,
            ..
        } => format!(" player={player_name:?} game={game_name:?} {status:?}"),
        Body::Error { text, request_seq } => format!(" {text:?} request_seq={request_seq}"),
        Body::RoleChange {
            sender,
            receiver,
            order,
        } => format!(" {sender:?}->{receiver:?} order={order}"),
        Body::StatusChange(s) => format!(" {s:?}"),
        Body::Announcement(g) => format!(" games={}", g.len()),
        _ => String::new(),
    };
    format!(
        "{} seq={} sender={:?} receiver={:?} game={:?}{extra}",
        m.body.name(),
        m.seq,
        m.sender_id,
        m.receiver_id,
        m.game_name
    )
}

/// Как обращаться с очередью при появлении нового сообщения того же типа.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Kind {
    Ping,
    /// Новая команда курса заменяет устаревшую.
    Steer,
    /// Новое состояние заменяет устаревшее.
    State,
    /// Управляющие операции не теряются.
    Control,
}

/// Незавершённая исходящая операция; повтор использует тот же `msg.seq` и тело.
#[derive(Clone, Debug)]
pub struct Pending {
    pub msg: Message,
    pub kind: Kind,
    pub last_sent: Instant,
}

/// Исходящая очередь и таймеры связи с одним endpoint.
///
/// Наличие записи ещё не означает регистрацию: например, здесь может ожидать
/// подтверждения Error на отклонённый Join. Для таких адресатов `ping` выключен.
#[derive(Debug)]
pub struct Link {
    pending: Vec<Pending>,
    deferred: VecDeque<Message>,
    deferred_state: Option<Message>,
    pub last_rx: Instant,
    pub last_tx: Instant,
    max_req_sent: i64,
    /// ID участника по ту сторону, если он известен.
    pub peer_id: Option<i32>,
    /// Нужно ли слать Ping при простое (только для зарегистрированных участников).
    pub ping: bool,
}

impl Link {
    fn new(now: Instant) -> Self {
        Link {
            pending: Vec::new(),
            deferred: VecDeque::new(),
            deferred_state: None,
            last_rx: now,
            last_tx: now,
            max_req_sent: -1,
            peer_id: None,
            ping: false,
        }
    }

    fn status_pending(&self) -> bool {
        self.pending
            .iter()
            .map(|p| &p.msg)
            .chain(&self.deferred)
            .any(|msg| matches!(msg.body, Body::StatusChange(_)))
    }

    fn replacement(&self, kind: Kind) -> Option<usize> {
        self.pending.iter().position(|p| match kind {
            Kind::Control => self.pending.len() == MAX_PENDING && p.kind != Kind::Control,
            Kind::Steer | Kind::State => p.kind == kind,
            Kind::Ping => false,
        })
    }

    fn can_defer(&self, msg: &Message) -> bool {
        let reserve = match msg.body {
            Body::RoleChange { .. } | Body::State(_) => HANDOVER_RESERVE,
            _ => 0,
        };
        self.deferred.len() < MAX_DEFERRED + reserve
    }

    fn defer(&mut self, ob: &mut Outbox, kind: Kind, mut msg: Message) -> Option<Message> {
        match kind {
            Kind::Control if self.can_defer(&msg) => {
                msg.seq = ob.seq()?;
                self.deferred.push_back(msg.clone());
                Some(msg)
            }
            Kind::State => {
                self.deferred_state = Some(msg);
                None
            }
            _ => None,
        }
    }

    fn schedule(
        &mut self,
        ob: &mut Outbox,
        now: Instant,
        to: SocketAddrV4,
        kind: Kind,
        mut msg: Message,
    ) -> Option<Message> {
        let replace = self.replacement(kind);
        let defer =
            !self.deferred.is_empty() || (self.pending.len() == MAX_PENDING && replace.is_none());
        if defer {
            return self.defer(ob, kind, msg);
        }
        msg.seq = ob.seq()?;
        if let Some(i) = replace {
            self.pending.remove(i);
        }
        if kind == Kind::State {
            self.deferred_state = None;
        }
        self.send_first(ob, now, to, kind, msg.clone());
        Some(msg)
    }

    fn send_first(
        &mut self,
        ob: &mut Outbox,
        now: Instant,
        to: SocketAddrV4,
        kind: Kind,
        msg: Message,
    ) {
        debug_assert!(self.pending.len() < MAX_PENDING);
        ob.unicast(to, &msg);
        self.last_tx = now;
        self.max_req_sent = msg.seq;
        self.pending.push(Pending {
            msg,
            kind,
            last_sent: now,
        });
    }

    fn retry_due(&mut self, ob: &mut Outbox, now: Instant, addr: SocketAddrV4) {
        self.pending
            .retain(|p| p.msg.seq > self.max_req_sent.saturating_sub(SEQ_WINDOW));
        for p in &mut self.pending {
            if now.duration_since(p.last_sent) >= RESEND_AFTER {
                ob.unicast(addr, &p.msg);
                p.last_sent = now;
                self.last_tx = now;
            }
        }
    }

    fn flush_deferred(
        &mut self,
        ob: &mut Outbox,
        now: Instant,
        addr: SocketAddrV4,
        window: Option<&mut Window>,
    ) {
        let mut window = window;
        while self.pending.len() < MAX_PENDING
            && let Some(msg) = self.deferred.pop_front()
        {
            if let Some(w) = window.as_deref_mut() {
                w.complete(&msg);
            }
            self.send_first(ob, now, addr, Kind::Control, msg);
        }
        if self.pending.len() < MAX_PENDING
            && let Some(state) = self.deferred_state.take()
        {
            self.schedule(ob, now, addr, Kind::State, state);
        }
    }

    fn ping_if_idle(
        &mut self,
        ob: &mut Outbox,
        now: Instant,
        addr: SocketAddrV4,
        game: &str,
        my_id: Option<i32>,
    ) {
        if self.ping && self.pending.is_empty() && now.duration_since(self.last_tx) >= PING_AFTER {
            let msg = Message::request(game, my_id, self.peer_id, Body::Ping);
            self.schedule(ob, now, addr, Kind::Ping, msg);
        }
    }
}

/// Ответ на принятый запрос сохраняет исходные ID даже после выхода участника.
#[derive(Debug)]
struct CachedReply {
    sender_id: Option<i32>,
    receiver_id: Option<i32>,
    reply: Option<Message>,
}

enum Seen<'a> {
    New,
    Duplicate(&'a Message),
    Ignore,
}

/// Окно последних 1024 номеров запросов и сохранённых ответов на них.
/// Это диапазон номеров, а не очередь из 1024 пакетов: пропуски разрешены.
#[derive(Debug)]
struct Window {
    high: i64,
    replies: BTreeMap<i64, CachedReply>,
}

impl Window {
    fn new() -> Self {
        Window {
            high: -1,
            replies: BTreeMap::new(),
        }
    }

    /// Проверяет номер без изменения окна: неверный пакет не должен сдвигать `high`.
    fn classify(&self, request: &Message) -> Seen<'_> {
        if self.high >= 0 && request.seq <= self.high - SEQ_WINDOW {
            return Seen::Ignore;
        }
        match self.replies.get(&request.seq) {
            Some(cached)
                if (cached.sender_id, cached.receiver_id)
                    == (request.sender_id, request.receiver_id) =>
            {
                cached.reply.as_ref().map_or(Seen::Ignore, Seen::Duplicate)
            }
            Some(_) => Seen::Ignore,
            None => Seen::New,
        }
    }

    /// Запоминает результат допустимого нового запроса и сдвигает окно при необходимости.
    /// Старые записи удаляются по номеру, а не по времени поступления.
    fn record(&mut self, request: &Message, reply: Option<Message>) {
        let seq = request.seq;
        self.replies.insert(
            seq,
            CachedReply {
                sender_id: request.sender_id,
                receiver_id: request.receiver_id,
                reply,
            },
        );
        if seq > self.high {
            self.high = seq;
        }
        let floor = self.high - SEQ_WINDOW;
        while let Some((&k, _)) = self.replies.iter().next() {
            if k <= floor {
                self.replies.remove(&k);
            } else {
                break;
            }
        }
    }

    /// У отложенного Error ответ появляется в кеше только после первой отправки.
    fn complete(&mut self, reply: &Message) {
        if let Body::Error { request_seq, .. } = reply.body
            && let Some(cached) = self.replies.get_mut(&request_seq)
            && cached.reply.is_none()
        {
            cached.reply = Some(reply.clone());
        }
    }
}

/// Сопоставляет ACK с исходящим запросом; endpoint проверяет вызывающий.
/// На Join выдаются ID, а при подтверждении отказа на Join ещё нет ID отправителя.
pub(crate) fn confirms(ack: &Message, request: &Message) -> bool {
    if !matches!(ack.body, Body::Ack)
        || ack.seq != request.seq
        || ack.game_name != request.game_name
    {
        return false;
    }
    if matches!(request.body, Body::Join { .. }) {
        return ack.sender_id.is_some() && ack.receiver_id.is_some();
    }
    ack.sender_id == request.receiver_id && ack.receiver_id == request.sender_id
}

/// Доставка для одной сессии: связи можно удалять, окна повторов живут до её конца.
#[derive(Default)]
pub struct Reliable {
    pub links: HashMap<SocketAddrV4, Link>,
    windows: HashMap<SocketAddrV4, Window>,
}

impl Reliable {
    pub fn new() -> Self {
        Reliable::default()
    }

    pub fn link(&mut self, addr: SocketAddrV4, now: Instant) -> &mut Link {
        self.links.entry(addr).or_insert_with(|| Link::new(now))
    }

    /// Можно ли принять запрос от этого endpoint (лимит числа окон).
    pub fn can_admit(&self, addr: SocketAddrV4) -> bool {
        self.windows.contains_key(&addr) || self.windows.len() < MAX_WINDOWS
    }

    /// Повторяем прежний ответ до проверки текущего членства. Только новый
    /// допустимый запрос может занять место в окне.
    pub fn new_request(
        &mut self,
        ob: &mut Outbox,
        now: Instant,
        from: SocketAddrV4,
        request: &Message,
    ) -> bool {
        match self
            .windows
            .get(&from)
            .map_or(Seen::New, |w| w.classify(request))
        {
            Seen::New => self.can_admit(from),
            Seen::Duplicate(reply) => {
                ob.unicast(from, reply);
                self.mark_sent(from, now);
                false
            }
            Seen::Ignore => false,
        }
    }

    pub fn record(&mut self, addr: SocketAddrV4, request: &Message, reply: Message) {
        let deferred = matches!(reply.body, Body::Error { .. })
            && self
                .links
                .get(&addr)
                .is_some_and(|l| l.deferred.iter().any(|m| m.seq == reply.seq));
        self.windows
            .entry(addr)
            .or_insert_with(Window::new)
            .record(request, (!deferred).then_some(reply));
    }

    /// Принимает управляющий запрос, даже если тот должен подождать первой
    /// отправки. Возвращает сообщение с присвоенным `msg_seq`; `None` означает,
    /// что номер не назначен (например, отложен обычный снимок).
    pub fn send_request(
        &mut self,
        ob: &mut Outbox,
        now: Instant,
        to: SocketAddrV4,
        kind: Kind,
        msg: Message,
    ) -> Option<Message> {
        self.link(to, now).schedule(ob, now, to, kind, msg)
    }

    pub fn status_pending(&self) -> bool {
        self.links.values().any(Link::status_pending)
    }

    /// Отправляет ACK на запрос и возвращает его (его сохраняют в окне для повторов).
    /// Номер берётся из запроса, поэтому общий счётчик `Outbox` не расходуется.
    pub fn send_ack(
        &mut self,
        ob: &mut Outbox,
        now: Instant,
        to: SocketAddrV4,
        req_seq: i64,
        (sender_id, receiver_id): (Option<i32>, Option<i32>),
        game: &str,
    ) -> Message {
        let ack = Message::ack(req_seq, game, sender_id, receiver_id);
        ob.unicast(to, &ack);
        self.mark_sent(to, now);
        ack
    }

    fn mark_sent(&mut self, to: SocketAddrV4, now: Instant) {
        if let Some(link) = self.links.get_mut(&to) {
            link.last_tx = now;
        }
    }

    /// Любое корректное сообщение от соседа продлевает связь.
    pub fn touch(&mut self, from: SocketAddrV4, now: Instant) {
        if let Some(link) = self.links.get_mut(&from) {
            link.last_rx = now;
        }
    }

    /// Обрабатывает ACK: снимает подтверждённое сообщение с повторов.
    /// Не записывает его в окно запросов: номер ACK принадлежит нашей, а не чужой
    /// последовательности. Несопоставленный ACK не обновляет таймер связи.
    pub fn on_ack(&mut self, now: Instant, from: SocketAddrV4, ack: &Message) -> Option<Pending> {
        let link = self.links.get_mut(&from)?;
        let i = link.pending.iter().position(|p| confirms(ack, &p.msg))?;
        link.last_rx = now;
        Some(link.pending.remove(i))
    }

    /// Error от проверенного MASTER заменяет ACK только для указанной смены статуса.
    pub fn reject_status_change(&mut self, from: SocketAddrV4, request_seq: i64) -> bool {
        let Some(link) = self.links.get_mut(&from) else {
            return false;
        };
        let Some(i) = link
            .pending
            .iter()
            .position(|p| p.msg.seq == request_seq && matches!(p.msg.body, Body::StatusChange(_)))
        else {
            return false;
        };
        link.pending.remove(i);
        true
    }

    /// Повторы, Ping и поиск недоступных соседей. Возвращает адреса, от которых
    /// слишком давно ничего нет; что с ними делать, решает вызывающий.
    pub fn tick(
        &mut self,
        ob: &mut Outbox,
        now: Instant,
        game: &str,
        my_id: Option<i32>,
    ) -> Vec<SocketAddrV4> {
        let mut dead = Vec::new();
        for (&addr, link) in self.links.iter_mut() {
            link.retry_due(ob, now, addr);
            link.flush_deferred(ob, now, addr, self.windows.get_mut(&addr));
            link.ping_if_idle(ob, now, addr, game, my_id);

            if now.duration_since(link.last_rx) >= LINK_TIMEOUT {
                dead.push(addr);
            }
        }
        dead
    }

    /// Переносит связь на новый endpoint (смена MASTER): неподтверждённые запросы
    /// сохраняют номера и содержимое, меняются адрес и `receiver_id`.
    pub fn retarget(
        &mut self,
        from: SocketAddrV4,
        to: SocketAddrV4,
        new_peer_id: Option<i32>,
        now: Instant,
    ) {
        let mut link = self.links.remove(&from).unwrap_or_else(|| Link::new(now));
        for p in &mut link.pending {
            p.msg.receiver_id = new_peer_id;
            // Повторяем сразу, не дожидаясь очередного периода.
            p.last_sent = now.checked_sub(RESEND_AFTER).unwrap_or(now);
        }
        for msg in link.deferred.iter_mut().chain(&mut link.deferred_state) {
            msg.receiver_id = new_peer_id;
        }
        link.peer_id = new_peer_id;
        link.last_rx = now;
        link.last_tx = now;
        link.ping = true;
        self.links.insert(to, link);
    }
}

#[cfg(test)]
mod tests;
