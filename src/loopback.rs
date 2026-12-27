use super::*;
use std::io::{BufRead, BufReader, Read, Write};
use std::process::{Child, ChildStdout, Command, Stdio};
use tokio::net::{TcpListener, TcpStream};
use tokio::time::timeout;
use tokio_tungstenite::{accept_async, tungstenite::Message, WebSocketStream};

// Only the test executable can substitute the endpoint. Keep the real SDK's
// framed stdio and EOF handling in the child process.
#[tokio::test]
#[ignore = "child of loopback subscription tests"]
async fn child() {
    let address: std::net::SocketAddr = std::env::var("TEST_IRC_ADDR").unwrap().parse().unwrap();
    assert!(address.ip().is_loopback());
    let url = format!("ws://{address}");
    println!("BEGIN_FRAMES");
    serve(ID, async |session, request| {
        subscribe(session, request, &url).await
    })
    .await
    .unwrap();
}

struct Guest {
    child: Child,
    output: Option<BufReader<ChildStdout>>,
}

impl Drop for Guest {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

fn frame(reader: &mut impl Read) -> Value {
    let mut header = [0; 4];
    reader.read_exact(&mut header).unwrap();
    let size = u32::from_be_bytes(header) as usize;
    assert!(size <= tiktools_provider_sdk::api::frame::MAX_BYTES);
    let mut bytes = vec![0; size];
    reader.read_exact(&mut bytes).unwrap();
    serde_json::from_slice(&bytes).unwrap()
}

impl Guest {
    async fn start(listener: &TcpListener) -> Self {
        let mut child = Command::new(std::env::current_exe().unwrap())
            .args(["--ignored", "--exact", "loopback::child", "--nocapture"])
            .env("TEST_IRC_ADDR", listener.local_addr().unwrap().to_string())
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .spawn()
            .unwrap();
        let output = child.stdout.take().unwrap();
        let mut guest = Self {
            child,
            output: None,
        };
        guest.output = Some(
            tokio::task::spawn_blocking(move || {
                let mut reader = BufReader::new(output);
                let mut line = String::new();
                while !line.ends_with("BEGIN_FRAMES\n") {
                    assert_ne!(reader.read_line(&mut line).unwrap(), 0);
                }
                assert_eq!(frame(&mut reader)["kind"], "hello");
                reader
            })
            .await
            .unwrap(),
        );
        let input = guest.child.stdin.as_mut().unwrap();
        let request = json!({"command":"subscribe","stream":"guest","channel":"#Room"}).to_string();
        input
            .write_all(&(request.len() as u32).to_be_bytes())
            .unwrap();
        input.write_all(request.as_bytes()).unwrap();
        guest
    }

    async fn message(&mut self, kind: &str) -> Value {
        let mut reader = self.output.take().unwrap();
        let (reader, value) = tokio::task::spawn_blocking(move || {
            let value = frame(&mut reader);
            (reader, value)
        })
        .await
        .unwrap();
        self.output = Some(reader);
        let messages = value["batch"]["messages"].as_array().unwrap();
        assert_eq!(messages.len(), 1);
        let message = &messages[0];
        assert_eq!(message["kind"], kind, "{value}");
        assert_eq!(message["stream"], "guest");
        message.clone()
    }

    fn close(&mut self) {
        drop(self.child.stdin.take());
    }

    async fn expect_exit(mut self) {
        while self.child.try_wait().unwrap().is_none() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert!(self.child.wait().unwrap().success());
        // Only the Rust test harness may write after the last expected frame.
        assert!(!self
            .output
            .as_mut()
            .unwrap()
            .fill_buf()
            .unwrap()
            .starts_with(&[0]));
    }
}

async fn accept(listener: &TcpListener) -> WebSocketStream<TcpStream> {
    let (tcp, _) = listener.accept().await.unwrap();
    let mut ws = accept_async(tcp).await.unwrap();
    for prefix in ["CAP REQ :", "NICK justinfan", "JOIN #room\r\n"] {
        let msg = ws.next().await.unwrap().unwrap();
        assert!(msg.to_text().unwrap().starts_with(prefix));
    }
    ws
}

#[tokio::test]
async fn guest_lifecycle() {
    timeout(Duration::from_secs(10), async {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let mut guest = Guest::start(&listener).await;
        let mut ws = accept(&listener).await;
        ws.send(Message::text(concat!(
            "@room-id=123 :tmi.twitch.tv ROOMSTATE #room\r\n",
            "@id=event1;user-id=42;display-name=Alice :alice!alice@host PRIVMSG #room :hello\r\n",
            "PING :fixture\r\n",
            "@malformed\r\n"
        )))
        .await
        .unwrap();
        assert_eq!(
            ws.next().await.unwrap().unwrap(),
            Message::text("PONG :fixture\r\n")
        );
        guest.close();
        let session = guest.message("session_start").await;
        assert_eq!(session["channel"]["roomId"], "123");
        let message = guest.message("event").await;
        assert_eq!(message["event"]["sourceEventId"], "event1");
        assert_eq!(message["event"]["payload"]["comment"], "hello");
        assert_eq!(message["event"]["user"]["id"], "42");
        assert_eq!(guest.message("gap").await["lost"], 1);
        assert!(guest.message("session_end").await["error"].is_null());
        guest.expect_exit().await;
    })
    .await
    .expect("provider must close on host EOF while IRC is idle");
}

#[tokio::test]
async fn eof_before_room_confirmation_does_not_invent_a_session() {
    timeout(Duration::from_secs(10), async {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let mut guest = Guest::start(&listener).await;
        let _ws = accept(&listener).await;
        guest.close();
        guest.expect_exit().await;
    })
    .await
    .unwrap();
}

async fn reconnect(listener: &TcpListener) -> Guest {
    let mut guest = Guest::start(listener).await;
    let mut ws = accept(listener).await;
    ws.send(Message::text(concat!(
        "@room-id=123 :tmi.twitch.tv ROOMSTATE #room\r\n",
        ":tmi.twitch.tv RECONNECT\r\n"
    )))
    .await
    .unwrap();
    guest.message("session_start").await;
    let status = guest.message("session_state").await;
    assert_eq!(status["state"], "reconnecting");
    assert_eq!(status["retryAfterMs"], 2_000);
    guest
}

#[tokio::test]
async fn eof_interrupts_reconnect_backoff() {
    timeout(Duration::from_secs(10), async {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let mut guest = reconnect(&listener).await;
        guest.close();
        let end = timeout(Duration::from_secs(1), guest.message("session_end"))
            .await
            .expect("host shutdown must interrupt the two-second retry delay");
        assert!(end["error"].is_null());
        guest.expect_exit().await;
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn changed_room_ends_the_original_session_with_an_error() {
    timeout(Duration::from_secs(10), async {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let mut guest = reconnect(&listener).await;
        let mut ws = accept(&listener).await;
        ws.send(Message::text(
            "@room-id=456 :tmi.twitch.tv ROOMSTATE #room\r\n",
        ))
        .await
        .unwrap();
        assert_eq!(
            guest.message("session_end").await["error"]["code"],
            "identity"
        );
        guest.close();
        guest.expect_exit().await;
    })
    .await
    .unwrap();
}
