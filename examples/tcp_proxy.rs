//! Stdin-controlled loopback proxy for cross-repository experiments.

use std::io::{self, Write};

use fault_harness::proxy::TcpProxy;

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let upstream = std::env::args()
        .nth(1)
        .ok_or_else(|| io::Error::other("usage: tcp_proxy UPSTREAM_IP:PORT"))?;
    let proxy = TcpProxy::start(upstream.parse()?).await?;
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
            _ => return Err(io::Error::other("expected down, up, or quit").into()),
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
