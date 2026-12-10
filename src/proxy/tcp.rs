use std::{
    io,
    net::{Ipv4Addr, SocketAddr},
    time::Duration,
};

use tokio::{
    io::copy_bidirectional,
    net::{TcpListener, TcpStream},
    sync::{mpsc, oneshot},
    task::{JoinHandle, JoinSet},
    time::timeout,
};

const MAX_CONNECTIONS: usize = 128;
const CONNECT_TIMEOUT: Duration = Duration::from_secs(5);

/// A TCP relay listening on a fresh IPv4 loopback port.
///
/// Connections start in passthrough mode. An outage closes all active tunnels
/// and closes new client sockets on accept, without dialing the upstream.
pub struct TcpProxy {
    address: SocketAddr,
    commands: mpsc::Sender<Availability>,
    relay: JoinHandle<io::Result<()>>,
}

struct Availability {
    available: bool,
    applied: oneshot::Sender<()>,
}

impl TcpProxy {
    /// Starts a relay scoped to clients that explicitly use its address.
    ///
    /// Call this from a Tokio runtime with I/O and time enabled.
    pub async fn start(upstream: SocketAddr) -> io::Result<Self> {
        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await?;
        let address = listener.local_addr()?;
        let (commands, requests) = mpsc::channel(1);
        let relay = tokio::spawn(relay(listener, upstream, requests));
        Ok(Self {
            address,
            commands,
            relay,
        })
    }

    /// The endpoint to give the client under test.
    pub fn local_addr(&self) -> SocketAddr {
        self.address
    }

    /// Applies a state change and waits for the relay to acknowledge it.
    ///
    /// When disabling forwarding, this also waits until the relay has dropped
    /// both sockets of every active tunnel, including in-progress upstream dials.
    /// When restoring forwarding, the client must create a new connection.
    pub async fn set_available(&self, available: bool) -> io::Result<()> {
        let (applied, ack) = oneshot::channel();
        self.commands
            .send(Availability { available, applied })
            .await
            .map_err(|_| io::Error::new(io::ErrorKind::BrokenPipe, "TCP proxy stopped"))?;
        ack.await
            .map_err(|_| io::Error::new(io::ErrorKind::BrokenPipe, "TCP proxy stopped"))
    }

    /// Closes the listener and waits for all active tunnels to stop.
    pub async fn shutdown(self) -> io::Result<()> {
        drop(self.commands);
        self.relay.await.map_err(io::Error::other)?
    }
}

async fn relay(
    listener: TcpListener,
    upstream: SocketAddr,
    mut requests: mpsc::Receiver<Availability>,
) -> io::Result<()> {
    let mut available = true;
    let mut connections = JoinSet::new();
    loop {
        tokio::select! {
            // Process control messages before accepting any queued clients.
            biased;
            request = requests.recv() => {
                let Some(request) = request else { break };
                available = request.available;
                if !available {
                    connections.shutdown().await;
                }
                let _ = request.applied.send(());
            }
            _ = connections.join_next(), if !connections.is_empty() => {}
            result = listener.accept() => {
                let (client, _) = result?;
                if available && connections.len() < MAX_CONNECTIONS {
                    connections.spawn(forward(client, upstream));
                }
            }
        }
    }
    drop(listener);
    connections.shutdown().await;
    Ok(())
}

async fn forward(mut client: TcpStream, upstream: SocketAddr) {
    if let Ok(Ok(mut server)) = timeout(CONNECT_TIMEOUT, TcpStream::connect(upstream)).await {
        // EOF and I/O errors only end this connection. Other tunnels keep running.
        let _ = copy_bidirectional(&mut client, &mut server).await;
    }
}
