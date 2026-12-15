//! TCP fault injection for a client routed through a loopback listener.

mod tcp;

pub use tcp::TcpProxy;

use std::{
    io::{self, Write},
    net::SocketAddr,
    time::Duration,
};

/// Serve a loopback proxy under a line-oriented process supervisor.
/// Prints the listener address, then accepts `down`, `up`, `delay <ms>`, or `quit` on stdin.
/// Availability and delay changes return an `applied` acknowledgement on stdout.
pub async fn run_stdio(upstream: SocketAddr) -> io::Result<()> {
    let proxy = TcpProxy::start(upstream).await?;
    emit(&proxy.local_addr().to_string())?;
    loop {
        let line = tokio::task::spawn_blocking(|| {
            let mut line = String::new();
            io::stdin().read_line(&mut line).map(|_| line)
        })
        .await??;
        let trimmed = line.trim();
        if trimmed == "down" {
            proxy.set_available(false).await?;
        } else if trimmed == "up" {
            proxy.set_available(true).await?;
        } else if let Some(millis) = trimmed.strip_prefix("delay ") {
            let ms = millis
                .trim()
                .parse::<u64>()
                .map_err(|_| io::Error::other("expected delay <ms>"))?;
            proxy.set_delay(Duration::from_millis(ms)).await?;
        } else if trimmed.is_empty() || trimmed == "quit" {
            break;
        } else {
            return Err(io::Error::other("expected down, up, delay <ms>, or quit"));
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
