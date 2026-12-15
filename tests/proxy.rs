use std::{io, net::Ipv4Addr, time::Duration};

use fault_harness::proxy::TcpProxy;
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
    time::timeout,
};

const DEADLINE: Duration = Duration::from_secs(5);

#[tokio::test]
async fn disconnect_closes_active_tunnels_and_reconnects_after_restoration() -> io::Result<()> {
    timeout(DEADLINE, async {
        let source = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await?;
        let proxy = TcpProxy::start(source.local_addr()?).await?;
        let mut first = TcpStream::connect(proxy.local_addr()).await?;
        let (mut first_source, _) = source.accept().await?;
        let mut second = TcpStream::connect(proxy.local_addr()).await?;
        let (mut second_source, _) = source.accept().await?;

        exchange(&mut first, &mut first_source).await?;
        exchange(&mut second, &mut second_source).await?;

        proxy.set_available(false).await?;
        assert_closed(&mut first).await?;
        assert_closed(&mut first_source).await?;
        assert_closed(&mut second).await?;
        assert_closed(&mut second_source).await?;

        let mut blocked = TcpStream::connect(proxy.local_addr()).await?;
        assert_closed(&mut blocked).await?;

        proxy.set_available(true).await?;
        let mut recovered = TcpStream::connect(proxy.local_addr()).await?;
        let (mut recovered_source, _) = source.accept().await?;
        exchange(&mut recovered, &mut recovered_source).await?;

        proxy.set_delay(Duration::from_millis(25)).await?;
        let started = tokio::time::Instant::now();
        exchange(&mut recovered, &mut recovered_source).await?;
        assert!(started.elapsed() >= Duration::from_millis(40));
        proxy.set_delay(Duration::ZERO).await?;

        let address = proxy.local_addr();
        proxy.shutdown().await?;
        assert_closed(&mut recovered).await?;
        assert_closed(&mut recovered_source).await?;
        assert!(TcpStream::connect(address).await.is_err());
        Ok(())
    })
    .await?
}

async fn exchange(client: &mut TcpStream, source: &mut TcpStream) -> io::Result<()> {
    let mut received = [0; 4];
    client.write_all(b"ping").await?;
    source.read_exact(&mut received).await?;
    assert_eq!(&received, b"ping");
    source.write_all(b"pong").await?;
    client.read_exact(&mut received).await?;
    assert_eq!(&received, b"pong");
    Ok(())
}

async fn assert_closed(stream: &mut TcpStream) -> io::Result<()> {
    match stream.read(&mut [0]).await {
        Ok(bytes) => assert_eq!(bytes, 0),
        Err(error) if error.kind() == io::ErrorKind::ConnectionReset => {}
        Err(error) => return Err(error),
    }
    Ok(())
}
