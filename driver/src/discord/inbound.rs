use anyhow::Context as _;
use tokio::sync::{mpsc, watch};
use tokio_websockets::Connector;
use tracing::{error, info, warn};
use twilight_gateway::error::ReceiveMessageErrorType;
use twilight_gateway::{
    CloseFrame, Event, EventTypeFlags, Intents, Shard, ShardId, StreamExt as _,
};
use twilight_model::channel::Message;
use twilight_model::channel::message::{Mention, MessageType};
use twilight_model::gateway::CloseCode;

const TEXT_LIMIT: usize = 512;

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

/// Receives the channel's messages until Discord closes the gateway for good.
/// `connected` tells whether messages are arriving at the moment.
pub async fn run(
    token: String,
    channel_id: u64,
    messages: mpsc::Sender<GameMessage>,
    connected: watch::Sender<bool>,
) {
    let shard = match new_shard(token) {
        Ok(shard) => shard,
        Err(error) => {
            error!("cannot set up Discord, nothing will be received: {error:#}");
            connected.send_replace(false);
            return;
        }
    };
    receive(shard, channel_id, messages, connected).await;
}

async fn receive(
    mut shard: Shard,
    channel_id: u64,
    messages: mpsc::Sender<GameMessage>,
    connected: watch::Sender<bool>,
) {
    let wanted = EventTypeFlags::READY | EventTypeFlags::RESUMED | EventTypeFlags::MESSAGE_CREATE;
    while let Some(item) = shard.next_event(wanted).await {
        match item {
            Ok(event) => handle(event, channel_id, &messages, &connected),
            // The error's text quotes the whole event, messages included.
            Err(error) if matches!(error.kind(), ReceiveMessageErrorType::Deserializing { .. }) => {
                warn!("cannot understand an event from Discord, skipped it");
            }
            Err(error) => {
                connected.send_replace(false);
                let error = anyhow::Error::new(error);
                warn!("Discord connection error: {error:#}");
            }
        }
    }
    connected.send_replace(false);
    error!("Discord closed the connection for good, nothing more will be received");
}

fn new_shard(token: String) -> anyhow::Result<Shard> {
    // Shard::new panics if this fails, as it does without CA certificates.
    Connector::new().context("cannot set up TLS")?;
    let intents = Intents::GUILD_MESSAGES | Intents::MESSAGE_CONTENT;
    Ok(Shard::new(ShardId::ONE, token, intents))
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
        Event::GatewayClose(frame) => {
            connected.send_replace(false);
            log_close(frame);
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

fn log_close(frame: Option<CloseFrame<'_>>) {
    let Some(code) = frame.map(|frame| frame.code) else {
        info!("disconnected from Discord");
        return;
    };
    match CloseCode::try_from(code) {
        Ok(reason) if !reason.can_reconnect() => {
            error!("Discord refused the connection with code {code}: {reason}");
        }
        _ => info!("disconnected from Discord with code {code}"),
    }
}

#[cfg(test)]
mod tests {
    use std::process::Command;
    use std::time::Duration;

    use futures_util::{SinkExt as _, StreamExt as _};
    use serde_json::{Value, json};
    use tokio::net::TcpListener;
    use tokio::sync::oneshot;
    use tokio::time::timeout;
    use tokio_websockets::{CloseCode as WebsocketCloseCode, Message as Frame, ServerBuilder};
    use twilight_gateway::ConfigBuilder;
    use twilight_model::gateway::payload::incoming::MessageCreate;

    use super::*;
    use crate::discord::outbound::tests::{capture_log, log};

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
    fn connection_events_set_the_connected_flag() {
        let (messages, _received) = mpsc::channel(1);
        let connected = watch::Sender::new(false);
        handle(Event::Resumed, CHANNEL, &messages, &connected);
        assert!(*connected.borrow());
        handle(Event::GatewayClose(None), CHANNEL, &messages, &connected);
        assert!(!*connected.borrow());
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
        assert!(new_shard(TOKEN.into()).is_ok());
    }

    /// Plays Discord's part for one connection that ends in `close_code`.
    /// Returns what the shard identified itself with.
    async fn gateway(
        listener: TcpListener,
        close_code: u16,
        close: oneshot::Receiver<()>,
    ) -> Value {
        let (stream, _) = listener.accept().await.unwrap();
        let (_, mut socket) = ServerBuilder::new().accept(stream).await.unwrap();
        let hello = json!({ "op": 10, "d": { "heartbeat_interval": 45_000 } });
        socket.send(Frame::text(hello.to_string())).await.unwrap();
        let identify = loop {
            let frame = socket.next().await.unwrap().unwrap();
            let payload: Value = serde_json::from_str(frame.as_text().unwrap()).unwrap();
            if payload["op"] == 2 {
                break payload["d"].clone();
            }
        };
        let ready = json!({
            "v": 10,
            "application": { "id": "1", "flags": 0 },
            "guilds": [],
            "resume_gateway_url": "ws://127.0.0.1:1",
            "session_id": "session",
            "user": {
                "id": "1",
                "username": "driver",
                "discriminator": "0",
                "avatar": null,
                "mfa_enabled": false,
            },
        });
        for (sequence, kind, data) in [
            (1, "READY", ready),
            (2, "MESSAGE_CREATE", saying("over the wire")),
        ] {
            let dispatch = json!({ "op": 0, "s": sequence, "t": kind, "d": data });
            socket
                .send(Frame::text(dispatch.to_string()))
                .await
                .unwrap();
        }
        close.await.unwrap();
        let code = WebsocketCloseCode::try_from(close_code).unwrap();
        socket.send(Frame::close(Some(code), "")).await.unwrap();
        while let Some(Ok(_)) = socket.next().await {}
        identify
    }

    #[tokio::test]
    async fn a_refusal_ends_receiving_and_is_logged() {
        capture_log();
        for (close_code, reason) in [
            (4004, "Authentication Failed"),
            (4014, "Disallowed Intents"),
        ] {
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let url = format!("ws://{}", listener.local_addr().unwrap());
            let intents = new_shard(TOKEN.into()).unwrap().config().intents();
            let config = ConfigBuilder::new(TOKEN.into(), intents)
                .proxy_url(url)
                .build();
            let (messages, mut received) = mpsc::channel(1);
            let connected = watch::Sender::new(false);
            let mut changes = connected.subscribe();
            let shard = Shard::with_config(ShardId::ONE, config);
            let receiving = receive(shard, CHANNEL, messages, connected.clone());
            let (close, closing) = oneshot::channel();
            let watching = async {
                changes.wait_for(|connected| *connected).await.unwrap();
                let message = received.recv().await.unwrap();
                close.send(()).unwrap();
                message
            };
            let all =
                async { tokio::join!(gateway(listener, close_code, closing), watching, receiving) };
            let (identify, message, ()) = timeout(Duration::from_secs(10), all).await.unwrap();

            assert_eq!(identify["intents"], (1 << 9) | (1 << 15));
            assert_eq!(message.text, "over the wire");
            assert!(!*connected.borrow());
            assert!(log().contains(reason), "{}", log());
        }
        assert!(!log().contains(TOKEN), "{}", log());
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
            runtime.block_on(run(TOKEN.into(), CHANNEL, messages, connected.clone()));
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
