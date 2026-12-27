use std::future::{Future as _, poll_fn};
use std::pin::Pin;
use std::task::Poll;
use std::time::Duration;

use anyhow::Context as _;
use tokio::sync::{mpsc, watch};
use tokio::time::sleep;
use tokio_websockets::Connector;
use tracing::{error, info, warn};
use twilight_gateway::error::ReceiveMessageErrorType;
use twilight_gateway::{
    CloseFrame, Config, ConfigBuilder, Event, EventTypeFlags, Intents, Shard, ShardId, ShardState,
    StreamExt as _,
};
use twilight_model::channel::Message;
use twilight_model::channel::message::{Mention, MessageType};
use twilight_model::gateway::CloseCode;

use super::presence::{Announcer, ServerStatus, StatusTexts, presence};

const TEXT_LIMIT: usize = 512;
// A connection attempt takes a handful. One that takes more is taken to be a
// series of connections, each lost before the shard could be seen connected.
const CONNECT_POLL_LIMIT: u32 = 64;

/// A Discord message, ready to show in game.
#[derive(Debug, PartialEq, Eq)]
pub struct GameMessage {
    pub author: String,
    pub text: String,
}

/// What to show in game for `message`, if it was posted by a person in the channel.
pub fn to_game_message(message: &Message, channel_id: u64) -> Option<GameMessage> {
    // Other message types announce things, such as a thread's name or a pin.
    let written = matches!(message.kind, MessageType::Regular | MessageType::Reply);
    if message.channel_id.get() != channel_id
        || message.author.bot
        || message.webhook_id.is_some()
        || !written
    {
        return None;
    }

    let mut text: String = clean(&readable(&message.content, &message.mentions))
        .chars()
        .take(TEXT_LIMIT)
        .collect();
    text.truncate(text.trim_end().len());
    let mut length = text.chars().count();
    for attachment in &message.attachments {
        let separator = usize::from(!text.is_empty());
        let longer = length + separator + attachment.url.chars().count();
        if longer <= TEXT_LIMIT {
            if separator == 1 {
                text.push(' ');
            }
            text.push_str(&attachment.url);
            length = longer;
        }
    }
    if text.is_empty() {
        return None;
    }

    let nickname = message
        .member
        .as_ref()
        .and_then(|member| member.nick.as_ref());
    let displayed = nickname
        .or(message.author.global_name.as_ref())
        .unwrap_or(&message.author.name);
    let mut author = clean(displayed);
    if author.is_empty() {
        author = clean(&message.author.name);
    }
    Some(GameMessage { author, text })
}

/// Replaces user mentions and custom emoji with the names Discord would show.
fn readable(content: &str, mentions: &[Mention]) -> String {
    let mut readable = String::with_capacity(content.len());
    let mut rest = content;
    while let Some(start) = rest.find('<') {
        readable.push_str(&rest[..start]);
        rest = &rest[start + 1..];
        let replaced = rest.split_once('>').and_then(|(markup, after)| {
            let name = mentioned(markup, mentions).or_else(|| emoji(markup))?;
            Some((name, after))
        });
        match replaced {
            Some((name, after)) => {
                readable.push_str(&name);
                rest = after;
            }
            None => readable.push('<'),
        }
    }
    readable.push_str(rest);
    readable
}

/// `markup` is what stands between the angle brackets of `<@id>` or `<@!id>`.
fn mentioned(markup: &str, mentions: &[Mention]) -> Option<String> {
    let id = markup.strip_prefix('@')?;
    let id = id.strip_prefix('!').unwrap_or(id).parse::<u64>().ok()?;
    let mention = mentions.iter().find(|mention| mention.id.get() == id)?;
    let nickname = mention
        .member
        .as_ref()
        .and_then(|member| member.nick.as_ref());
    Some(format!("@{}", nickname.unwrap_or(&mention.name)))
}

/// `markup` is what stands between the angle brackets of `<:name:id>` or `<a:name:id>`.
fn emoji(markup: &str) -> Option<String> {
    let markup = markup.strip_prefix('a').unwrap_or(markup);
    let (name, id) = markup.strip_prefix(':')?.split_once(':')?;
    let is_name = !name.is_empty() && name.chars().all(|c| c.is_alphanumeric() || c == '_');
    let is_id = !id.is_empty() && id.bytes().all(|byte| byte.is_ascii_digit());
    (is_name && is_id).then(|| format!(":{name}:"))
}

/// One line without control characters or Minecraft's formatting sign.
fn clean(text: &str) -> String {
    let kept: String = text
        .chars()
        .filter(|&c| c != '§' && (c.is_whitespace() || !c.is_control()))
        .collect();
    kept.split_whitespace().collect::<Vec<_>>().join(" ")
}

/// Receives the channel's messages until Discord refuses the connection.
/// `connected` tells whether messages are arriving at the moment.
/// The bot shows `status` for as long as it is connected.
pub async fn run(
    token: String,
    channel_id: u64,
    messages: mpsc::Sender<GameMessage>,
    connected: watch::Sender<bool>,
    status: watch::Receiver<Option<ServerStatus>>,
    texts: StatusTexts,
) {
    let config = match new_config(token) {
        Ok(config) => config,
        Err(error) => {
            error!("cannot set up Discord, nothing will be received: {error:#}");
            connected.send_replace(false);
            return;
        }
    };
    let delays = Delays::default();
    let announcer = Announcer::new(status, texts);
    receive(config, delays, channel_id, messages, connected, announcer).await;
}

/// How long to wait before reconnecting.
#[derive(Clone, Copy)]
struct Delays {
    first: Duration,
    max: Duration,
}

impl Default for Delays {
    fn default() -> Delays {
        Delays {
            first: Duration::from_secs(1),
            max: Duration::from_secs(60),
        }
    }
}

impl Delays {
    fn after(&self, delay: Duration) -> Duration {
        (delay * 2).min(self.max)
    }
}

/// Keeps a shard connected until Discord refuses it.
///
/// A shard reconnects at once after losing a connection, over and over if it
/// keeps losing them. So each one is used for a single connection, and the next
/// takes over its session after a delay.
async fn receive(
    config: Config,
    delays: Delays,
    channel_id: u64,
    messages: mpsc::Sender<GameMessage>,
    connected: watch::Sender<bool>,
    mut announcer: Announcer,
) {
    let mut delay = delays.first;
    let mut resumed = config.clone();
    loop {
        let mut shard = Shard::with_config(ShardId::ONE, resumed);
        let end = follow(
            &mut shard,
            channel_id,
            &messages,
            &connected,
            &mut announcer,
        )
        .await;
        connected.send_replace(false);
        let (cause, was_ready) = match end {
            End::Refused(cause) => {
                error!("Discord refused the connection, nothing will be received: {cause}");
                return;
            }
            End::Lost { cause, was_ready } => (cause, was_ready),
        };
        if was_ready {
            delay = delays.first;
        }
        resumed = resuming(&config, &shard);
        drop(shard);
        warn!("lost the connection to Discord, trying again in {delay:?}: {cause}");
        sleep(delay).await;
        delay = delays.after(delay);
    }
}

/// `config`, changed to resume the session `shard` is in, if it is in one.
fn resuming(config: &Config, shard: &Shard) -> Config {
    let mut builder = ConfigBuilder::from(config.clone());
    if let Some(session) = shard.session() {
        builder = builder.session(session.clone());
        if let Some(url) = shard.resume_url() {
            builder = builder.resume_url(url.to_owned());
        }
    }
    builder.build()
}

/// How a shard's connection ended.
enum End {
    Lost { cause: String, was_ready: bool },
    Refused(String),
}

/// Handles the shard's events for as long as its first connection lasts.
async fn follow(
    shard: &mut Shard,
    channel_id: u64,
    messages: &mpsc::Sender<GameMessage>,
    connected: &watch::Sender<bool>,
    announcer: &mut Announcer,
) -> End {
    let wanted = EventTypeFlags::READY | EventTypeFlags::RESUMED | EventTypeFlags::MESSAGE_CREATE;
    // A shard is disconnected both before its connection and after losing it.
    let mut reached = false;
    let mut polls = 0;
    let mut was_ready = false;
    loop {
        // Without a close frame, the shard starts over without yielding anything.
        let next_item = poll_fn(|context| {
            let polled = Pin::new(&mut shard.next_event(wanted)).poll(context);
            let disconnected = matches!(shard.state(), ShardState::Disconnected { .. });
            reached |= !disconnected;
            if polled.is_pending() {
                polls += 1;
                if disconnected && (reached || polls > CONNECT_POLL_LIMIT) {
                    return Poll::Ready(None);
                }
            }
            polled.map(Some)
        });
        let item = tokio::select! {
            item = next_item => item,
            // Before the shard is ready, this would add to its polls.
            status = announcer.next(), if was_ready => {
                shard.command(&presence(&status, &announcer.texts));
                continue;
            }
        };
        let lost = |cause: String| End::Lost { cause, was_ready };
        match item {
            None => return lost("the connection ended".into()),
            Some(None) => return End::Refused("the gateway is closed".into()),
            Some(Some(Ok(Event::GatewayClose(frame)))) => {
                let cause = describe(frame);
                return if shard.state() == ShardState::FatallyClosed {
                    End::Refused(cause)
                } else {
                    lost(cause)
                };
            }
            Some(Some(Ok(event))) => {
                if matches!(event, Event::Ready(_) | Event::Resumed) {
                    was_ready = true;
                    announcer.start_session();
                }
                handle(event, channel_id, messages, connected);
            }
            // The error's text quotes the whole event, messages included.
            Some(Some(Err(error)))
                if matches!(error.kind(), ReceiveMessageErrorType::Deserializing { .. }) =>
            {
                warn!("cannot understand an event from Discord, skipped it");
            }
            Some(Some(Err(error))) => {
                return lost(format!("{:#}", anyhow::Error::new(error)));
            }
        }
    }
}

fn new_config(token: String) -> anyhow::Result<Config> {
    // Building the configuration panics if this fails, as it does without CA certificates.
    Connector::new().context("cannot set up TLS")?;
    let intents = Intents::GUILD_MESSAGES | Intents::MESSAGE_CONTENT;
    Ok(ConfigBuilder::new(token, intents).build())
}

fn handle(
    event: Event,
    channel_id: u64,
    messages: &mpsc::Sender<GameMessage>,
    connected: &watch::Sender<bool>,
) {
    match event {
        Event::Ready(_) | Event::Resumed => {
            info!("connected to Discord");
            connected.send_replace(true);
        }
        Event::MessageCreate(message) => {
            if let Some(message) = to_game_message(&message, channel_id) {
                // Waiting for room would stop the shard's heartbeats.
                if let Err(error) = messages.try_send(message) {
                    warn!("dropped a Discord message: {error}");
                }
            }
        }
        _ => {}
    }
}

fn describe(frame: Option<CloseFrame<'_>>) -> String {
    let Some(code) = frame.map(|frame| frame.code) else {
        return "closed without a code".into();
    };
    match CloseCode::try_from(code) {
        Ok(reason) => format!("closed with code {code}, {reason}"),
        Err(_) => format!("closed with code {code}"),
    }
}

#[cfg(test)]
mod tests {
    use std::process::Command;

    use futures_util::{SinkExt as _, StreamExt as _};
    use serde_json::{Value, json};
    use tokio::net::{TcpListener, TcpStream};
    use tokio::sync::oneshot;
    use tokio::time::{Instant, timeout};
    use tokio_websockets::{
        CloseCode as WebsocketCloseCode, Message as Frame, ServerBuilder, WebSocketStream,
    };
    use twilight_model::gateway::payload::incoming::MessageCreate;

    use super::*;
    use crate::discord::outbound::tests::{capture_log, log};
    use crate::lifecycle::State;
    use crate::protocol::PlayerCount;

    const CHANNEL: u64 = 42;
    const TOKEN: &str = "secret-token";

    fn fixture() -> Value {
        json!({
            "id": "1",
            "channel_id": "42",
            "type": 0,
            "content": "hello",
            "author": {
                "id": "7",
                "username": "steve_h",
                "global_name": null,
                "discriminator": "0",
                "avatar": null,
            },
            "timestamp": "2026-01-01T00:00:00+00:00",
            "tts": false,
            "pinned": false,
            "mention_everyone": false,
            "mentions": [],
            "mention_roles": [],
            "attachments": [],
            "embeds": [],
        })
    }

    fn member(nick: Value) -> Value {
        json!({
            "nick": nick,
            "roles": [],
            "joined_at": null,
            "deaf": false,
            "mute": false,
            "flags": 0,
        })
    }

    fn mention(id: &str, username: &str, nick: Option<&str>) -> Value {
        let mut mention = json!({
            "id": id,
            "username": username,
            "discriminator": "0",
            "avatar": null,
            "public_flags": 0,
        });
        if let Some(nick) = nick {
            mention["member"] = member(nick.into());
        }
        mention
    }

    fn attachment(url: &str) -> Value {
        json!({
            "id": "9",
            "filename": "file.png",
            "size": 1,
            "url": url,
            "proxy_url": url,
        })
    }

    fn parse(fixture: Value) -> Message {
        serde_json::from_value(fixture).unwrap()
    }

    fn convert(fixture: Value) -> Option<GameMessage> {
        to_game_message(&parse(fixture), CHANNEL)
    }

    fn saying(content: &str) -> Value {
        let mut message = fixture();
        message["content"] = content.into();
        message
    }

    fn text(fixture: Value) -> String {
        convert(fixture).unwrap().text
    }

    #[test]
    fn other_channels_bots_and_webhooks_are_ignored() {
        assert_eq!(
            convert(fixture()),
            Some(GameMessage {
                author: "steve_h".into(),
                text: "hello".into(),
            })
        );
        let mut elsewhere = fixture();
        elsewhere["channel_id"] = "43".into();
        let mut bot = fixture();
        bot["author"]["bot"] = true.into();
        let mut webhook = fixture();
        webhook["webhook_id"] = "5".into();
        for message in [elsewhere, bot, webhook] {
            assert_eq!(convert(message.clone()), None, "{message}");
        }
    }

    #[test]
    fn system_messages_are_ignored() {
        // A thread's creation is announced with the thread's name as content.
        let mut thread_created = fixture();
        thread_created["type"] = 18.into();
        assert_eq!(convert(thread_created), None);
        let mut reply = fixture();
        reply["type"] = 19.into();
        assert_eq!(text(reply), "hello");
    }

    #[test]
    fn author_prefers_nickname_then_global_name_then_username() {
        let author = |message: &Value| convert(message.clone()).unwrap().author;
        let mut message = fixture();
        assert_eq!(author(&message), "steve_h");
        message["author"]["global_name"] = "Steve H".into();
        assert_eq!(author(&message), "Steve H");
        message["member"] = member(Value::Null);
        assert_eq!(author(&message), "Steve H");
        message["member"] = member("Stevie".into());
        assert_eq!(author(&message), "Stevie");
        message["member"] = member("§l Big\n\u{7}Steve ".into());
        assert_eq!(author(&message), "l Big Steve");
        message["member"] = member("§\u{7}".into());
        assert_eq!(author(&message), "steve_h");
    }

    #[test]
    fn text_becomes_one_clean_line() {
        assert_eq!(
            text(saying(" one\ntwo\r\n\r\nthree\t \u{2028}four ")),
            "one two three four"
        );
        assert_eq!(
            text(saying("§cred \u{0}\u{1b}[1m\u{7f} § end§")),
            "cred [1m end"
        );
        assert_eq!(convert(saying(" \n§\u{7} ")), None);
    }

    #[test]
    fn mentions_and_custom_emoji_are_readable() {
        let mut message = saying("<@123> <@!124> <:wave:456><a:party_2:789>");
        message["mentions"] = json!([
            mention("123", "alex_w", None),
            mention("124", "sam_w", Some("Sam")),
        ]);
        assert_eq!(text(message), "@alex_w @Sam :wave::party_2:");

        for unchanged in [
            "<@999>",
            "<@&123>",
            "<#123>",
            "<@>",
            "<:wave:>",
            "<::456>",
            "<:a b:456>",
            "<b:wave:456>",
            "<:wave:45x>",
            "1 < 2 > 0 <",
            "<https://example.invalid>",
        ] {
            assert_eq!(text(saying(unchanged)), unchanged);
        }
        assert_eq!(text(saying("<<:wave:456>>")), "<:wave:>");
    }

    #[test]
    fn attachments_are_appended_as_links() {
        let mut message = saying("look");
        message["attachments"] = json!([
            attachment("https://cdn.invalid/a.png"),
            attachment("https://cdn.invalid/b.png"),
        ]);
        assert_eq!(
            text(message.clone()),
            "look https://cdn.invalid/a.png https://cdn.invalid/b.png"
        );
        message["content"] = "".into();
        assert_eq!(
            text(message),
            "https://cdn.invalid/a.png https://cdn.invalid/b.png"
        );
    }

    #[test]
    fn sticker_only_message_is_ignored() {
        let mut message = saying("");
        message["sticker_items"] = json!([{ "id": "3", "name": "wave", "format_type": 1 }]);
        assert_eq!(convert(message), None);
    }

    #[test]
    fn long_text_is_cut_to_512_characters() {
        assert_eq!(text(saying(&"é".repeat(600))), "é".repeat(512));
        let at_space = format!("{} b", "a".repeat(511));
        assert_eq!(text(saying(&at_space)), "a".repeat(511));
    }

    #[test]
    fn links_that_do_not_fit_are_dropped_whole() {
        let link = |length: usize| format!("https://{}", "a".repeat(length - 8));
        let mut message = saying(&"t".repeat(400));
        message["attachments"] = json!([
            attachment(&link(100)),
            attachment(&link(100)),
            attachment(&link(10)),
        ]);
        assert_eq!(
            text(message),
            format!("{} {} {}", "t".repeat(400), link(100), link(10))
        );

        let mut message = saying("");
        message["attachments"] = json!([attachment(&link(512))]);
        assert_eq!(text(message.clone()), link(512));
        message["attachments"] = json!([attachment(&link(513))]);
        assert_eq!(convert(message), None);
    }

    fn created(fixture: Value) -> Event {
        Event::MessageCreate(Box::new(MessageCreate {
            channel_type: None,
            message: parse(fixture),
        }))
    }

    #[test]
    fn resumption_sets_the_connected_flag() {
        let (messages, _received) = mpsc::channel(1);
        let connected = watch::Sender::new(false);
        handle(Event::Resumed, CHANNEL, &messages, &connected);
        assert!(*connected.borrow());
    }

    #[test]
    fn a_full_channel_drops_messages_without_waiting() {
        let (messages, mut received) = mpsc::channel(1);
        let connected = watch::Sender::new(false);
        for content in ["one", "two"] {
            handle(created(saying(content)), CHANNEL, &messages, &connected);
        }
        assert_eq!(received.try_recv().unwrap().text, "one");
        assert!(received.try_recv().is_err());
    }

    // Twilight panics here if rustls cannot choose a crypto provider.
    #[tokio::test]
    async fn a_shard_can_be_built() {
        let config = new_config(TOKEN.into()).unwrap();
        Shard::with_config(ShardId::ONE, config);
    }

    type Socket = WebSocketStream<TcpStream>;

    struct Gateway {
        listener: TcpListener,
        url: String,
    }

    impl Gateway {
        async fn bind() -> Gateway {
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let url = format!("ws://{}", listener.local_addr().unwrap());
            Gateway { listener, url }
        }

        fn config(&self) -> Config {
            let config = new_config(TOKEN.into()).unwrap();
            ConfigBuilder::from(config)
                .proxy_url(self.url.clone())
                .build()
        }

        /// The next connection that asks for something. A shard that is
        /// dropped just after losing a connection has already opened another,
        /// on which it never sends anything.
        async fn connection(&self) -> TcpStream {
            loop {
                let (stream, _) = self.listener.accept().await.unwrap();
                if matches!(stream.peek(&mut [0]).await, Ok(1..)) {
                    break stream;
                }
            }
        }

        async fn accept(&self) -> Socket {
            let stream = self.connection().await;
            ServerBuilder::new().accept(stream).await.unwrap().1
        }

        /// Greets the shard and returns what it answers with.
        async fn greet(&self, socket: &mut Socket) -> Value {
            send(
                socket,
                json!({ "op": 10, "d": { "heartbeat_interval": 45_000 } }),
            )
            .await;
            receive_payload(socket).await
        }

        /// Accepts a connection and starts a session on it.
        async fn start_session(&self) -> (Socket, Value) {
            let mut socket = self.accept().await;
            let identify = self.greet(&mut socket).await;
            assert_eq!(identify["op"], 2);
            let ready = json!({
                "v": 10,
                "application": { "id": "1", "flags": 0 },
                "guilds": [],
                "resume_gateway_url": self.url,
                "session_id": "session",
                "user": {
                    "id": "1",
                    "username": "driver",
                    "discriminator": "0",
                    "avatar": null,
                    "mfa_enabled": false,
                },
            });
            dispatch(&mut socket, 1, "READY", ready).await;
            (socket, identify["d"].clone())
        }
    }

    async fn send(socket: &mut Socket, payload: Value) {
        socket.send(Frame::text(payload.to_string())).await.unwrap();
    }

    async fn dispatch(socket: &mut Socket, sequence: u64, kind: &str, data: Value) {
        send(
            socket,
            json!({ "op": 0, "s": sequence, "t": kind, "d": data }),
        )
        .await;
    }

    async fn close(mut socket: Socket, code: u16) {
        let code = WebsocketCloseCode::try_from(code).unwrap();
        socket.send(Frame::close(Some(code), "")).await.unwrap();
        while let Some(Ok(_)) = socket.next().await {}
    }

    /// An announcer with nothing to say.
    fn silent() -> Announcer {
        Announcer::new(watch::Sender::new(None).subscribe(), StatusTexts::default())
    }

    /// The next payload that is not a heartbeat.
    async fn receive_payload(socket: &mut Socket) -> Value {
        loop {
            let frame = socket.next().await.unwrap().unwrap();
            let payload: Value = serde_json::from_str(frame.as_text().unwrap()).unwrap();
            if payload["op"] != 1 {
                break payload;
            }
        }
    }

    #[tokio::test]
    async fn the_servers_status_is_shown_and_shown_again_after_reconnecting() {
        let gateway = Gateway::bind().await;
        let (messages, _received) = mpsc::channel(1);
        let running = |online| {
            Some(ServerStatus {
                state: State::Running,
                players: Some(PlayerCount { online, max: 10 }),
            })
        };
        let statuses = watch::Sender::new(running(1));
        let texts = StatusTexts {
            players: "{online} online".into(),
            ..StatusTexts::default()
        };
        let delays = Delays {
            first: FIRST_DELAY,
            max: MAX_DELAY,
        };
        let receiving = receive(
            gateway.config(),
            delays,
            CHANNEL,
            messages,
            watch::Sender::new(false),
            Announcer::new(statuses.subscribe(), texts),
        );
        let serving = async {
            let (mut socket, _) = gateway.start_session().await;
            let shown = receive_payload(&mut socket).await;
            assert_eq!(shown["op"], 3);
            assert_eq!(shown["d"]["activities"][0]["state"], "1 online");
            close(socket, 4000).await;

            // Changes made while disconnected are caught up on.
            statuses.send_replace(running(2));
            let mut socket = gateway.accept().await;
            assert_eq!(gateway.greet(&mut socket).await["op"], 6);
            dispatch(&mut socket, 2, "RESUMED", json!({})).await;
            let shown = receive_payload(&mut socket).await;
            assert_eq!(shown["d"]["activities"][0]["state"], "2 online");
        };
        let all = async {
            tokio::select! {
                () = serving => {}
                () = receiving => panic!("receiving ended"),
            }
        };
        timeout(Duration::from_secs(10), all).await.unwrap();
    }

    #[tokio::test]
    async fn a_refusal_ends_receiving_and_is_logged() {
        capture_log();
        for (close_code, reason) in [
            (4004, "Authentication Failed"),
            (4014, "Disallowed Intents"),
        ] {
            let gateway = Gateway::bind().await;
            let (messages, mut received) = mpsc::channel(1);
            let connected = watch::Sender::new(false);
            let mut changes = connected.subscribe();
            let delays = Delays::default();
            let receiving = receive(
                gateway.config(),
                delays,
                CHANNEL,
                messages,
                connected.clone(),
                silent(),
            );
            let (closing, watched) = oneshot::channel::<()>();
            let serving = async {
                let (mut socket, identify) = gateway.start_session().await;
                dispatch(&mut socket, 2, "MESSAGE_CREATE", saying("over the wire")).await;
                watched.await.unwrap();
                close(socket, close_code).await;
                identify
            };
            let watching = async {
                changes.wait_for(|connected| *connected).await.unwrap();
                let message = received.recv().await.unwrap();
                closing.send(()).unwrap();
                message
            };
            let all = async { tokio::join!(serving, watching, receiving) };
            let (identify, message, ()) = timeout(Duration::from_secs(10), all).await.unwrap();

            assert_eq!(identify["intents"], (1 << 9) | (1 << 15));
            assert_eq!(message.text, "over the wire");
            assert!(!*connected.borrow());
            assert!(log().contains(reason), "{}", log());
        }
        assert!(!log().contains(TOKEN), "{}", log());
    }

    /// The ways a connection can be lost without the shard being refused.
    #[derive(Clone, Copy, Debug)]
    enum Loss {
        RecoverableClose,
        NoCloseFrame,
        ReconnectRequest,
    }

    impl Loss {
        async fn inflict(self, mut socket: Socket) {
            match self {
                Loss::RecoverableClose => close(socket, 4000).await,
                Loss::NoCloseFrame => drop(socket),
                Loss::ReconnectRequest => {
                    send(&mut socket, json!({ "op": 7, "d": null })).await;
                    while let Some(Ok(_)) = socket.next().await {}
                }
            }
        }
    }

    const FIRST_DELAY: Duration = Duration::from_millis(100);
    const MAX_DELAY: Duration = Duration::from_millis(400);

    /// Loses a session, fails `attempts` reconnections in the same way, then
    /// lets the shard resume and loses it once more. Returns the waits before
    /// each new connection.
    async fn recover(loss: Loss, refused_upgrade: bool) -> Vec<Duration> {
        let gateway = Gateway::bind().await;
        let (messages, _received) = mpsc::channel(1);
        let connected = watch::Sender::new(false);
        let mut changes = connected.subscribe();
        let delays = Delays {
            first: FIRST_DELAY,
            max: MAX_DELAY,
        };
        let receiving = receive(
            gateway.config(),
            delays,
            CHANNEL,
            messages,
            connected.clone(),
            silent(),
        );
        let (seen_up, mut up) = mpsc::channel(1);
        let serving = async {
            let mut waits = Vec::new();
            let (socket, _) = gateway.start_session().await;
            up.recv().await.unwrap();
            let mut lost_at = Instant::now();
            loss.inflict(socket).await;
            for _ in 0..3 {
                if refused_upgrade {
                    let stream = gateway.connection().await;
                    waits.push(lost_at.elapsed());
                    lost_at = Instant::now();
                    drop(stream);
                } else {
                    let mut socket = gateway.accept().await;
                    waits.push(lost_at.elapsed());
                    // Dropped any sooner, the shard is never seen connected.
                    if matches!(loss, Loss::NoCloseFrame) {
                        gateway.greet(&mut socket).await;
                    }
                    lost_at = Instant::now();
                    loss.inflict(socket).await;
                }
                assert!(!*connected.borrow());
            }
            let mut socket = gateway.accept().await;
            waits.push(lost_at.elapsed());
            let resume = gateway.greet(&mut socket).await;
            assert_eq!(resume["op"], 6);
            assert_eq!(resume["d"]["session_id"], "session");
            dispatch(&mut socket, 2, "RESUMED", json!({})).await;
            up.recv().await.unwrap();
            let lost_at = Instant::now();
            loss.inflict(socket).await;
            let _socket = gateway.accept().await;
            waits.push(lost_at.elapsed());
            waits
        };
        let watching = async {
            loop {
                changes.wait_for(|connected| *connected).await.unwrap();
                seen_up.send(()).await.unwrap();
                changes.wait_for(|connected| !*connected).await.unwrap();
            }
        };
        let all = async {
            tokio::select! {
                waits = serving => waits,
                () = receiving => panic!("receiving ended"),
                () = watching => unreachable!(),
            }
        };
        timeout(Duration::from_secs(10), all).await.unwrap()
    }

    // The waits double up to the maximum, and start over after a resumption.
    fn assert_spaced(waits: &[Duration]) {
        let expected = [1, 2, 4, 4, 1].map(|factor| FIRST_DELAY * factor);
        assert_eq!(waits.len(), expected.len(), "{waits:?}");
        for (wait, expected) in waits.iter().zip(expected) {
            assert!(*wait >= expected, "{waits:?}");
        }
        assert!(waits[4] < MAX_DELAY, "{waits:?}");
    }

    #[tokio::test]
    async fn recoverable_closes_are_retried_ever_more_slowly() {
        assert_spaced(&recover(Loss::RecoverableClose, false).await);
    }

    #[tokio::test]
    async fn connections_dropped_without_a_close_frame_are_noticed_and_spaced() {
        assert_spaced(&recover(Loss::NoCloseFrame, false).await);
    }

    #[tokio::test]
    async fn requested_reconnections_resume_after_a_delay() {
        assert_spaced(&recover(Loss::ReconnectRequest, false).await);
    }

    // Twilight's own delay after a failed connection starts at a whole second.
    #[tokio::test]
    async fn failed_connections_wait_only_the_delay() {
        let waits = recover(Loss::NoCloseFrame, true).await;
        assert_spaced(&waits);
        assert!(
            waits.iter().all(|wait| *wait < Duration::from_secs(1)),
            "{waits:?}"
        );
    }

    // Twilight can connect, lose the connection and start over within one poll.
    #[tokio::test]
    async fn connections_dropped_at_once_stay_few() {
        let gateway = Gateway::bind().await;
        let (messages, _received) = mpsc::channel(1);
        let delays = Delays {
            first: FIRST_DELAY,
            max: MAX_DELAY,
        };
        let connected = watch::Sender::new(false);
        let receiving = receive(
            gateway.config(),
            delays,
            CHANNEL,
            messages,
            connected.clone(),
            silent(),
        );
        let mut connections = 0;
        let serving = async {
            loop {
                drop(gateway.accept().await);
                connections += 1;
            }
        };
        let all = async { tokio::join!(serving, receiving) };
        assert!(timeout(Duration::from_secs(1), all).await.is_err());
        eprintln!("{connections} connections");
        // Unbounded, there are thousands.
        assert!((2..200).contains(&connections), "{connections}");
        assert!(!*connected.borrow());
    }

    #[test]
    fn delays_start_at_a_second_and_stop_at_a_minute() {
        let delays = Delays::default();
        let mut delay = delays.first;
        let mut seconds = Vec::new();
        for _ in 0..8 {
            seconds.push(delay.as_secs());
            delay = delays.after(delay);
        }
        assert_eq!(seconds, [1, 2, 4, 8, 16, 32, 60, 60]);
    }

    #[test]
    fn without_ca_certificates_run_logs_and_returns() {
        const CHILD: &str = "WITHOUT_CA_CERTIFICATES";
        if std::env::var_os(CHILD).is_some() {
            tracing_subscriber::fmt()
                .with_max_level(tracing::Level::TRACE)
                .with_test_writer()
                .init();
            // Keeps a change to the setup from sending the token to Discord.
            assert!(Connector::new().is_err());
            let (messages, _received) = mpsc::channel(1);
            let connected = watch::Sender::new(true);
            let runtime = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap();
            runtime.block_on(run(
                TOKEN.into(),
                CHANNEL,
                messages,
                connected.clone(),
                watch::Sender::new(None).subscribe(),
                StatusTexts::default(),
            ));
            assert!(!*connected.borrow());
            return;
        }
        // The certificate locations are process-wide, so they need their own process.
        let output = Command::new(std::env::current_exe().unwrap())
            .args([
                "discord::inbound::tests::without_ca_certificates_run_logs_and_returns",
                "--exact",
                "--nocapture",
            ])
            .env(CHILD, "1")
            .env("SSL_CERT_FILE", "/nonexistent")
            .env("SSL_CERT_DIR", "/nonexistent")
            .output()
            .unwrap();
        let log = String::from_utf8_lossy(&output.stdout);
        assert!(output.status.success(), "{output:?}");
        assert!(log.contains("cannot set up Discord"), "{log}");
        assert!(!log.contains(TOKEN), "{log}");
    }
}
