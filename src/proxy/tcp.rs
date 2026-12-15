use std::{
    io,
    net::{Ipv4Addr, SocketAddr},
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
    time::Duration,
};

use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
    sync::{mpsc, oneshot},
    task::{JoinHandle, JoinSet},
    time::{sleep, timeout},
};

const MAX_CONNECTIONS: usize = 128;
const CONNECT_TIMEOUT: Duration = Duration::from_secs(5);
const RELAY_BUFFER_BYTES: usize = 16 * 1024;

/// A TCP relay listening on a fresh IPv4 loopback port.
///
/// Connections start in passthrough mode. An outage closes all active tunnels
/// and closes new client sockets on accept, without dialing the upstream.
pub struct TcpProxy {
    address: SocketAddr,
    commands: mpsc::Sender<Command>,
    relay: JoinHandle<io::Result<()>>,
}

enum Command {
    SetAvailable {
        available: bool,
        applied: oneshot::Sender<()>,
    },
    SetDelay {
        delay: Duration,
        applied: oneshot::Sender<()>,
    },
}

impl TcpProxy {
    /// Starts a relay scoped to clients that explicitly use its address.
    ///
    /// Call this from a Tokio runtime with I/O and time enabled.
    pub async fn start(upstream: SocketAddr) -> io::Result<Self> {
        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await?;
        let address = listener.local_addr()?;
        let (commands, requests) = mpsc::channel(4);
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
            .send(Command::SetAvailable { available, applied })
            .await
            .map_err(|_| io::Error::new(io::ErrorKind::BrokenPipe, "TCP proxy stopped"))?;
        ack.await
            .map_err(|_| io::Error::new(io::ErrorKind::BrokenPipe, "TCP proxy stopped"))
    }

    /// Sets per-chunk forwarding latency applied to active and future tunnels.
    pub async fn set_delay(&self, delay: Duration) -> io::Result<()> {
        let (applied, ack) = oneshot::channel();
        self.commands
            .send(Command::SetDelay { delay, applied })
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
    mut requests: mpsc::Receiver<Command>,
) -> io::Result<()> {
    let mut available = true;
    let delay_us = Arc::new(AtomicU64::new(0));
    let mut connections = JoinSet::new();
    loop {
        tokio::select! {
            // Process control messages before accepting any queued clients.
            biased;
            request = requests.recv() => {
                let Some(request) = request else { break };
                match request {
                    Command::SetAvailable { available: next, applied } => {
                        available = next;
                        if !available {
                            connections.shutdown().await;
                        }
                        let _ = applied.send(());
                    }
                    Command::SetDelay { delay, applied } => {
                        let micros = u64::try_from(delay.as_micros()).unwrap_or(u64::MAX);
                        delay_us.store(micros, Ordering::Relaxed);
                        let _ = applied.send(());
                    }
                }
            }
            _ = connections.join_next(), if !connections.is_empty() => {}
            result = listener.accept() => {
                let (client, _) = result?;
                while connections.try_join_next().is_some() {}
                if available && connections.len() < MAX_CONNECTIONS {
                    connections.spawn(forward(client, upstream, Arc::clone(&delay_us)));
                }
            }
        }
    }
    drop(listener);
    connections.shutdown().await;
    Ok(())
}

async fn forward(client: TcpStream, upstream: SocketAddr, delay_us: Arc<AtomicU64>) {
    let connect_delay = Duration::from_micros(delay_us.load(Ordering::Relaxed));
    if !connect_delay.is_zero() {
        sleep(connect_delay).await;
    }
    if let Ok(Ok(server)) = timeout(CONNECT_TIMEOUT, TcpStream::connect(upstream)).await {
        let (mut client_read, mut client_write) = client.into_split();
        let (mut server_read, mut server_write) = server.into_split();
        let _ = tokio::join!(
            copy_with_delay(&mut client_read, &mut server_write, &delay_us),
            copy_with_delay(&mut server_read, &mut client_write, &delay_us),
        );
    }
}

async fn copy_with_delay<R, W>(
    reader: &mut R,
    writer: &mut W,
    delay_us: &AtomicU64,
) -> io::Result<()>
where
    R: tokio::io::AsyncRead + Unpin,
    W: tokio::io::AsyncWrite + Unpin,
{
    let mut buf = vec![0u8; RELAY_BUFFER_BYTES];
    loop {
        let n = reader.read(&mut buf).await?;
        if n == 0 {
            let _ = writer.shutdown().await;
            return Ok(());
        }
        let delay = Duration::from_micros(delay_us.load(Ordering::Relaxed));
        if !delay.is_zero() {
            sleep(delay).await;
        }
        writer.write_all(&buf[..n]).await?;
    }
}
