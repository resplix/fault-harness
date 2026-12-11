//! Stdin-controlled loopback proxy for cross-repository experiments.

use std::io;

use fault_harness::proxy::run_stdio;

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let upstream = std::env::args()
        .nth(1)
        .ok_or_else(|| io::Error::other("usage: tcp_proxy UPSTREAM_IP:PORT"))?;
    run_stdio(upstream.parse()?).await?;
    Ok(())
}
