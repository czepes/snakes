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
            let msg = Message {
                seq: 0,
                sender_id: my_id,
                receiver_id: self.peer_id,
                game_name: Some(game.to_owned()),
                body: Body::Ping,
            };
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
        let ack = Message {
            seq: req_seq,
            sender_id,
            receiver_id,
            game_name: Some(game.to_owned()),
            body: Body::Ack,
        };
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
mod tests {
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
}
