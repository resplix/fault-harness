//! TCP fault injection for a client routed through a loopback listener.

mod tcp;

pub use tcp::TcpProxy;

use std::{
    io::{self, Write},
    net::SocketAddr,
};

/// Serve a loopback proxy under a line-oriented process supervisor.
/// Prints the listener address, then accepts `down`, `up`, or `quit` on stdin.
/// Availability changes return an `applied` acknowledgement on stdout.
pub async fn run_stdio(upstream: SocketAddr) -> io::Result<()> {
    let proxy = TcpProxy::start(upstream).await?;
    emit(&proxy.local_addr().to_string())?;
    loop {
        let line = tokio::task::spawn_blocking(|| {
            let mut line = String::new();
            io::stdin().read_line(&mut line).map(|_| line)
        })
        .await??;
        match line.trim() {
            "down" => proxy.set_available(false).await?,
            "up" => proxy.set_available(true).await?,
            "" | "quit" => break,
            _ => return Err(io::Error::other("expected down, up, or quit")),
        }
        emit("applied")?;
    }
    proxy.shutdown().await?;
    Ok(())
}

fn emit(value: &str) -> io::Result<()> {
    let mut output = io::stdout().lock();
    writeln!(output, "{value}")?;
    output.flush()
}
