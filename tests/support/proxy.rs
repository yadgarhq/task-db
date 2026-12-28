//! A TCP proxy in front of the test engine (copied from `yadgar-sweep`'s own
//! suite), so a test can make the store unreachable and bring it back.
//! CI's MariaDB is a service container a test
//! cannot stop; closing the proxy is the same fact seen from the pool.

use std::net::SocketAddr;
use std::sync::Arc;

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpSocket, TcpStream};
use tokio::sync::watch;
use tokio::task::JoinSet;

pub struct Proxy {
    addr: SocketAddr,
    upstream: String,
    tasks: Option<JoinSet<()>>,
    /// `true` = replies flow to the client. `false` = the proxy keeps the
    /// engine's replies back; requests still reach the engine.
    replies: Arc<watch::Sender<bool>>,
}

impl Proxy {
    /// Start on a free loopback port, forwarding to the test engine.
    pub async fn start() -> Self {
        let (host, port) = super::engine_addr();
        let mut p = Self {
            addr: "127.0.0.1:0".parse().expect("addr"),
            upstream: format!("{host}:{port}"),
            tasks: None,
            replies: Arc::new(watch::channel(true).0),
        };
        p.up().await;
        p
    }

    pub fn port(&self) -> u16 {
        self.addr.port()
    }

    /// Keep every engine reply back from the client until [`Proxy::release`].
    /// The engine still receives and runs what the client sends, so a client
    /// waiting on an answer waits for as long as the test wants, with no timing
    /// involved.
    pub fn hold_replies(&self) {
        self.replies.send_replace(false);
    }

    /// Let held and later replies through.
    pub fn release(&self) {
        self.replies.send_replace(true);
    }

    /// Listen again on the same port.
    pub async fn up(&mut self) {
        let socket = TcpSocket::new_v4().expect("socket");
        socket.set_reuseaddr(true).expect("reuseaddr");
        socket.bind(self.addr).expect("bind");
        let listener = socket.listen(64).expect("listen");
        self.addr = listener.local_addr().expect("local addr");
        let upstream = self.upstream.clone();
        let replies = self.replies.clone();
        let mut tasks = JoinSet::new();
        tasks.spawn(async move {
            let mut conns = JoinSet::new();
            loop {
                let Ok((mut inbound, _)) = listener.accept().await else {
                    return;
                };
                let upstream = upstream.clone();
                let mut open = replies.subscribe();
                conns.spawn(async move {
                    let Ok(outbound) = TcpStream::connect(upstream).await else {
                        return;
                    };
                    let (mut from_client, mut to_client) = inbound.split();
                    let (mut from_engine, mut to_engine) = outbound.into_split();
                    let requests = tokio::io::copy(&mut from_client, &mut to_engine);
                    let answers = async {
                        let mut buf = [0u8; 16 * 1024];
                        loop {
                            let n = from_engine.read(&mut buf).await?;
                            if n == 0 {
                                return std::io::Result::Ok(());
                            }
                            if open.wait_for(|open| *open).await.is_err() {
                                return Ok(());
                            }
                            to_client.write_all(&buf[..n]).await?;
                        }
                    };
                    let _ = tokio::join!(requests, answers);
                });
            }
        });
        self.tasks = Some(tasks);
    }

    /// Close the listener and every forwarded connection.
    pub async fn down(&mut self) {
        if let Some(mut tasks) = self.tasks.take() {
            tasks.shutdown().await;
        }
    }
}
