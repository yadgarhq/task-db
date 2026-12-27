//! A TCP proxy in front of the test engine (copied from `yadgar-sweep`'s own
//! suite), so a test can make the store unreachable and bring it back.
//! CI's MariaDB is a service container a test
//! cannot stop; closing the proxy is the same fact seen from the pool.

use std::net::SocketAddr;

use tokio::net::{TcpSocket, TcpStream};
use tokio::task::JoinSet;

pub struct Proxy {
    addr: SocketAddr,
    upstream: String,
    tasks: Option<JoinSet<()>>,
}

impl Proxy {
    /// Start on a free loopback port, forwarding to the test engine.
    pub async fn start() -> Self {
        let (host, port) = super::engine_addr();
        let mut p = Self {
            addr: "127.0.0.1:0".parse().expect("addr"),
            upstream: format!("{host}:{port}"),
            tasks: None,
        };
        p.up().await;
        p
    }

    pub fn port(&self) -> u16 {
        self.addr.port()
    }

    /// Listen again on the same port.
    pub async fn up(&mut self) {
        let socket = TcpSocket::new_v4().expect("socket");
        socket.set_reuseaddr(true).expect("reuseaddr");
        socket.bind(self.addr).expect("bind");
        let listener = socket.listen(64).expect("listen");
        self.addr = listener.local_addr().expect("local addr");
        let upstream = self.upstream.clone();
        let mut tasks = JoinSet::new();
        tasks.spawn(async move {
            let mut conns = JoinSet::new();
            loop {
                let Ok((mut inbound, _)) = listener.accept().await else {
                    return;
                };
                let upstream = upstream.clone();
                conns.spawn(async move {
                    let Ok(mut outbound) = TcpStream::connect(upstream).await else {
                        return;
                    };
                    let _ = tokio::io::copy_bidirectional(&mut inbound, &mut outbound).await;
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
