use std::collections::VecDeque;
use std::time::Duration;

use reqwest::header::{HeaderMap, RETRY_AFTER};
use reqwest::{Client, ClientBuilder, StatusCode, redirect};
use serde_json::Value;
use tokio::sync::watch;
use tokio::time::{sleep, timeout};
use tracing::{error, warn};

use super::payload;
use crate::notice::Notice;

const CAPACITY: usize = 200;

/// Posts notices to a webhook in order, from a task of its own.
pub struct Outbound {
    /// Absent if no HTTP client could be built, and then nothing is sent.
    queue: Option<watch::Sender<Queue>>,
    avatar_template: String,
}

#[derive(Default)]
struct Queue {
    waiting: VecDeque<Value>,
    sending: bool,
}

impl Queue {
    fn is_idle(&self) -> bool {
        self.waiting.is_empty() && !self.sending
    }
}

#[derive(Clone, Copy)]
struct Timing {
    first_backoff: Duration,
    max_backoff: Duration,
    request_timeout: Duration,
}

impl Default for Timing {
    fn default() -> Timing {
        Timing {
            first_backoff: Duration::from_secs(1),
            max_backoff: Duration::from_secs(30),
            request_timeout: Duration::from_secs(10),
        }
    }
}

impl Timing {
    fn next_backoff(&self, backoff: Duration) -> Duration {
        (backoff * 2).min(self.max_backoff)
    }
}

impl Outbound {
    /// Must be called from within a Tokio runtime.
    pub fn start(webhook_url: String, avatar_template: String) -> Outbound {
        Outbound::with_timing(webhook_url, avatar_template, Timing::default())
    }

    fn with_timing(webhook_url: String, avatar_template: String, timing: Timing) -> Outbound {
        Outbound::with_client(Client::builder(), webhook_url, avatar_template, timing)
    }

    fn with_client(
        client: ClientBuilder,
        webhook_url: String,
        avatar_template: String,
        timing: Timing,
    ) -> Outbound {
        let client = client
            .timeout(timing.request_timeout)
            // A redirect would turn the POST into a GET and pass the URL on.
            .redirect(redirect::Policy::none())
            .build();
        // Building loads the system's CA certificates, so it can fail on a broken host.
        let queue = match client {
            Ok(client) => {
                let queue = watch::Sender::new(Queue::default());
                tokio::spawn(send_queued(queue.clone(), client, webhook_url, timing));
                Some(queue)
            }
            Err(error) => {
                let error = anyhow::Error::new(error.without_url());
                error!("cannot set up Discord, nothing will be sent: {error:#}");
                None
            }
        };
        Outbound {
            queue,
            avatar_template,
        }
    }

    /// Queues `notice`, dropping the oldest waiting message if the queue is full.
    pub fn post(&self, notice: Notice) {
        let Some(queue) = &self.queue else {
            return;
        };
        let message = payload(&notice, &self.avatar_template);
        queue.send_modify(|queue| {
            if queue.waiting.len() == CAPACITY {
                queue.waiting.pop_front();
                warn!("Discord queue is full, dropped the oldest message");
            }
            queue.waiting.push_back(message);
        });
    }

    /// Waits until everything queued is sent or dropped, for at most `deadline`.
    pub async fn flush(&self, deadline: Duration) {
        let Some(queue) = &self.queue else {
            return;
        };
        let mut queue = queue.subscribe();
        // Running out of time is an expected outcome, so there is nothing to report.
        let _ = timeout(deadline, queue.wait_for(Queue::is_idle)).await;
    }
}

async fn send_queued(queue: watch::Sender<Queue>, client: Client, url: String, timing: Timing) {
    let mut changes = queue.subscribe();
    // The sender held here keeps the channel open, so waiting cannot fail.
    while changes
        .wait_for(|queue| !queue.waiting.is_empty())
        .await
        .is_ok()
    {
        let mut message = None;
        queue.send_modify(|queue| {
            message = queue.waiting.pop_front();
            queue.sending = message.is_some();
        });
        if let Some(message) = message {
            deliver(&client, &url, &message, timing).await;
            queue.send_modify(|queue| queue.sending = false);
        }
    }
}

/// Retries until the webhook accepts the message or refuses it for good.
/// Errors and response bodies can quote the URL, which is a credential.
async fn deliver(client: &Client, url: &str, message: &Value, timing: Timing) {
    let mut backoff = timing.first_backoff;
    loop {
        let requested_wait = match client.post(url).json(message).send().await {
            Ok(response) => {
                let status = response.status();
                if status.is_success() {
                    return;
                }
                if status != StatusCode::TOO_MANY_REQUESTS && !status.is_server_error() {
                    warn!("Discord rejected a message with {status}, dropped it");
                    return;
                }
                warn!("Discord answered {status}, retrying");
                (status == StatusCode::TOO_MANY_REQUESTS)
                    .then(|| retry_after(response.headers()))
                    .flatten()
            }
            Err(error) => {
                let permanent = error.is_builder();
                let error = anyhow::Error::new(error.without_url());
                if permanent {
                    warn!("cannot send to Discord, dropped a message: {error:#}");
                    return;
                }
                warn!("cannot reach Discord, retrying: {error:#}");
                None
            }
        };
        match requested_wait {
            Some(wait) => sleep(wait).await,
            None => {
                sleep(backoff).await;
                backoff = timing.next_backoff(backoff);
            }
        }
    }
}

fn retry_after(headers: &HeaderMap) -> Option<Duration> {
    let seconds = headers.get(RETRY_AFTER)?.to_str().ok()?.parse().ok()?;
    Duration::try_from_secs_f64(seconds).ok()
}

#[cfg(test)]
pub(in crate::discord) mod tests {
    use std::cell::RefCell;
    use std::io;
    use std::time::Instant;

    use serde_json::Value;
    use wiremock::matchers::method;
    use wiremock::{Mock, MockServer, ResponseTemplate};

    use super::*;

    const TOKEN: &str = "secret-token";
    const AVATARS: &str = "https://avatars.invalid/{uuid}";
    const PATIENT: Duration = Duration::from_secs(10);

    fn quick() -> Timing {
        Timing {
            first_backoff: Duration::from_millis(1),
            max_backoff: Duration::from_millis(5),
            request_timeout: Duration::from_secs(5),
        }
    }

    fn url(server: &MockServer) -> String {
        format!("{}/api/webhooks/1/{TOKEN}", server.uri())
    }

    fn outbound_with(url: String, timing: Timing) -> Outbound {
        Outbound::with_timing(url, AVATARS.into(), timing)
    }

    fn outbound(server: &MockServer) -> Outbound {
        outbound_with(url(server), quick())
    }

    fn say(text: impl ToString) -> Notice {
        Notice::Say {
            text: text.to_string(),
            silent: true,
        }
    }

    async fn respond(server: &MockServer, response: ResponseTemplate, times: u64) {
        Mock::given(method("POST"))
            .respond_with(response)
            .up_to_n_times(times)
            .mount(server)
            .await;
    }

    async fn accept(server: &MockServer) {
        respond(server, ResponseTemplate::new(204), u64::MAX).await;
    }

    async fn received(server: &MockServer) -> Vec<String> {
        let requests = server.received_requests().await.unwrap();
        requests
            .iter()
            .map(|request| {
                let body: Value = request.body_json().unwrap();
                body["content"].as_str().unwrap().to_string()
            })
            .collect()
    }

    async fn wait_for_requests(server: &MockServer, count: usize) {
        while received(server).await.len() < count {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    }

    thread_local! {
        static LOG: RefCell<Vec<u8>> = const { RefCell::new(Vec::new()) };
    }

    struct ThreadLog;

    impl io::Write for ThreadLog {
        fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
            LOG.with_borrow_mut(|log| log.extend_from_slice(bytes));
            Ok(bytes.len())
        }

        fn flush(&mut self) -> io::Result<()> {
            Ok(())
        }
    }

    // Each test runs on one thread, so its log is separate from the others'.
    // The subscriber is global and records everything, dependencies included.
    pub(in crate::discord) fn capture_log() {
        let _ = tracing_subscriber::fmt()
            .with_max_level(tracing::Level::TRACE)
            .with_writer(|| ThreadLog)
            .try_init();
    }

    pub(in crate::discord) fn log() -> String {
        LOG.with_borrow(|log| String::from_utf8_lossy(log).into_owned())
    }

    #[tokio::test]
    async fn messages_keep_their_order() {
        let server = MockServer::start().await;
        accept(&server).await;
        let outbound = outbound(&server);
        for text in ["one", "two", "three"] {
            outbound.post(say(text));
        }
        outbound.flush(PATIENT).await;
        assert_eq!(received(&server).await, ["one", "two", "three"]);
    }

    #[tokio::test]
    async fn rate_limit_waits_for_retry_after() {
        let server = MockServer::start().await;
        let limited = ResponseTemplate::new(429).insert_header("Retry-After", "0.2");
        respond(&server, limited, 1).await;
        accept(&server).await;
        let outbound = outbound(&server);
        let started = Instant::now();
        outbound.post(say("one"));
        outbound.post(say("two"));
        outbound.flush(PATIENT).await;
        assert!(started.elapsed() >= Duration::from_millis(200));
        assert_eq!(received(&server).await, ["one", "one", "two"]);
    }

    #[test]
    fn unusable_retry_after_is_ignored() {
        let parse = |value: &str| {
            let mut headers = HeaderMap::new();
            headers.insert(RETRY_AFTER, value.parse().unwrap());
            retry_after(&headers)
        };
        assert_eq!(parse("2"), Some(Duration::from_secs(2)));
        assert_eq!(parse("0.5"), Some(Duration::from_millis(500)));
        for value in ["", "soon", "-1", "NaN", "inf", "1e30"] {
            assert_eq!(parse(value), None, "{value:?}");
        }
        assert_eq!(retry_after(&HeaderMap::new()), None);
    }

    #[test]
    fn backoff_doubles_up_to_the_maximum() {
        let timing = Timing::default();
        let mut wait = timing.first_backoff;
        let mut waits = Vec::new();
        for _ in 0..7 {
            waits.push(wait.as_secs());
            wait = timing.next_backoff(wait);
        }
        assert_eq!(waits, [1, 2, 4, 8, 16, 30, 30]);
    }

    #[tokio::test]
    async fn server_errors_are_retried() {
        let server = MockServer::start().await;
        respond(&server, ResponseTemplate::new(500), 1).await;
        respond(&server, ResponseTemplate::new(429), 1).await;
        accept(&server).await;
        let outbound = outbound(&server);
        outbound.post(say("one"));
        outbound.post(say("two"));
        outbound.flush(PATIENT).await;
        assert_eq!(received(&server).await, ["one", "one", "one", "two"]);
    }

    #[tokio::test]
    async fn slow_requests_are_retried() {
        let server = MockServer::start().await;
        let stalled = ResponseTemplate::new(204).set_delay(PATIENT);
        respond(&server, stalled, 1).await;
        accept(&server).await;
        let timing = Timing {
            request_timeout: Duration::from_millis(100),
            ..quick()
        };
        let outbound = outbound_with(url(&server), timing);
        outbound.post(say("one"));
        outbound.flush(PATIENT).await;
        assert_eq!(received(&server).await, ["one", "one"]);
    }

    #[tokio::test]
    async fn rejected_messages_are_dropped() {
        for status in [302, 400, 401, 404] {
            let server = MockServer::start().await;
            respond(&server, ResponseTemplate::new(status), 1).await;
            accept(&server).await;
            let outbound = outbound(&server);
            outbound.post(say("one"));
            outbound.post(say("two"));
            outbound.flush(PATIENT).await;
            assert_eq!(received(&server).await, ["one", "two"], "{status}");
        }
    }

    #[tokio::test]
    async fn full_queue_drops_oldest() {
        let server = MockServer::start().await;
        let delayed = ResponseTemplate::new(204).set_delay(Duration::from_millis(200));
        respond(&server, delayed, 1).await;
        accept(&server).await;
        let outbound = outbound(&server);
        outbound.post(say(0));
        wait_for_requests(&server, 1).await;
        for index in 1..=201 {
            outbound.post(say(index));
        }
        outbound.flush(PATIENT).await;
        let expected: Vec<String> = [0]
            .into_iter()
            .chain(2..=201)
            .map(|index| index.to_string())
            .collect();
        assert_eq!(received(&server).await, expected);
    }

    #[tokio::test]
    async fn flush_gives_up_at_the_deadline() {
        let server = MockServer::start().await;
        respond(&server, ResponseTemplate::new(500), u64::MAX).await;
        let outbound = outbound(&server);
        outbound.post(say("one"));
        let started = Instant::now();
        outbound.flush(Duration::from_millis(100)).await;
        let elapsed = started.elapsed();
        assert!(elapsed >= Duration::from_millis(100), "{elapsed:?}");
        assert!(elapsed < Duration::from_secs(2), "{elapsed:?}");
    }

    #[tokio::test]
    async fn flush_returns_at_once_when_idle() {
        let server = MockServer::start().await;
        let outbound = outbound(&server);
        let started = Instant::now();
        outbound.flush(PATIENT).await;
        assert!(started.elapsed() < Duration::from_secs(1));
    }

    #[tokio::test]
    async fn without_an_http_client_messages_are_dropped() {
        capture_log();
        let server = MockServer::start().await;
        // An unusable header value makes building fail, as missing CA certificates do.
        let outbound = Outbound::with_client(
            Client::builder().user_agent("\n"),
            url(&server),
            AVATARS.into(),
            quick(),
        );
        outbound.post(say("one"));
        outbound.post(say("two"));
        let started = Instant::now();
        outbound.flush(PATIENT).await;
        assert!(started.elapsed() < Duration::from_secs(1));
        assert!(received(&server).await.is_empty());
        let log = log();
        assert_eq!(log.matches("cannot set up Discord").count(), 1, "{log}");
        assert!(!log.contains(TOKEN), "{log}");
    }

    #[tokio::test]
    async fn errors_do_not_contain_the_webhook_url() {
        capture_log();
        let server = MockServer::start().await;
        let echo = |status| ResponseTemplate::new(status).set_body_string(url(&server));
        respond(&server, echo(500), 1).await;
        respond(&server, echo(400), 1).await;
        let rejected = outbound(&server);
        rejected.post(say("one"));
        rejected.flush(PATIENT).await;

        // Nothing listens on port 1, and the last URL cannot be parsed.
        for unreachable in [
            format!("http://127.0.0.1:1/api/webhooks/1/{TOKEN}"),
            format!("https://127.0.0.1:1/api/webhooks/1/{TOKEN}"),
            format!("not a url/{TOKEN}"),
        ] {
            let outbound = outbound_with(unreachable, quick());
            outbound.post(say("one"));
            outbound.flush(Duration::from_millis(50)).await;
        }

        let log = log();
        for expected in ["500", "400", "Connection refused", "builder error"] {
            assert!(log.contains(expected), "no {expected:?} in {log}");
        }
        assert!(!log.contains(TOKEN), "{log}");
    }
}
