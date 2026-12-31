//! A test helper: pass HTTP requests on to a local S3 server, wait a fixed time before
//! each one, and count requests and bytes. Both programs go through the same counter.
//!
//! `GET /_count` returns the counts and sets them to zero. `GET /_delay/20` sets the wait.
//! This imitates distance only. It does not limit bandwidth or make requests fail.
use anyhow::{Context, Result, bail};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};
use std::time::Duration;
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::net::{TcpListener, TcpStream, tcp::OwnedReadHalf, tcp::OwnedWriteHalf};

#[derive(Default)]
struct Counts {
    delay_ms: AtomicU64,
    gets: AtomicU64,
    heads: AtomicU64,
    lists: AtomicU64,
    writes: AtomicU64,
    /// Bytes of the answers, without headers.
    bytes: AtomicU64,
}

struct Head {
    text: Vec<u8>,
    first: String,
    length: Option<u64>,
    chunked: bool,
    waits: bool,
}

async fn head(from: &mut BufReader<OwnedReadHalf>) -> Result<Option<Head>> {
    let mut head = Head {
        text: Vec::new(),
        first: String::new(),
        length: None,
        chunked: false,
        waits: false,
    };
    loop {
        let start = head.text.len();
        if from.read_until(b'\n', &mut head.text).await? == 0 {
            return Ok(None);
        }
        let line = String::from_utf8_lossy(&head.text[start..])
            .trim()
            .to_owned();
        if line.is_empty() {
            return Ok(Some(head));
        }
        if start == 0 {
            head.first = line;
            continue;
        }
        let lower = line.to_ascii_lowercase();
        match lower.split_once(':').map(|(k, v)| (k, v.trim())) {
            Some(("content-length", n)) => head.length = Some(n.parse()?),
            Some(("transfer-encoding", kind)) => head.chunked = kind.contains("chunked"),
            Some(("expect", _)) => head.waits = true,
            _ => {}
        }
    }
}

async fn copy(from: &mut BufReader<OwnedReadHalf>, to: &mut OwnedWriteHalf, n: u64) -> Result<()> {
    let sent = tokio::io::copy_buf(&mut from.take(n), to).await?;
    anyhow::ensure!(sent == n, "The body ended early");
    Ok(())
}

async fn body(
    head: &Head,
    from: &mut BufReader<OwnedReadHalf>,
    to: &mut OwnedWriteHalf,
) -> Result<u64> {
    if !head.chunked {
        let length = head.length.unwrap_or(0);
        copy(from, to, length).await?;
        return Ok(length);
    }
    let mut total = 0;
    loop {
        let mut line = Vec::new();
        from.read_until(b'\n', &mut line).await?;
        to.write_all(&line).await?;
        let size = String::from_utf8_lossy(&line);
        let size = u64::from_str_radix(size.trim().split(';').next().unwrap_or(""), 16)?;
        total += size;
        copy(from, to, size + 2).await?;
        if size == 0 {
            return Ok(total);
        }
    }
}

async fn connection(client: TcpStream, server: Arc<str>, counts: Arc<Counts>) -> Result<()> {
    client.set_nodelay(true)?;
    let upstream = TcpStream::connect(&*server).await?;
    upstream.set_nodelay(true)?;
    let (from_client, mut to_client) = client.into_split();
    let (from_server, mut to_server) = upstream.into_split();
    let mut from_client = BufReader::with_capacity(1 << 18, from_client);
    let mut from_server = BufReader::with_capacity(1 << 18, from_server);
    while let Some(request) = head(&mut from_client).await? {
        let mut words = request.first.split(' ');
        let method = words.next().unwrap_or_default().to_owned();
        let path = words.next().unwrap_or_default().to_owned();
        if let Some(command) = path.strip_prefix("/_") {
            let text = control(command, &counts)?;
            let reply = format!(
                "HTTP/1.1 200 OK\r\nContent-Length: {}\r\n\r\n{text}",
                text.len()
            );
            to_client.write_all(reply.as_bytes()).await?;
            continue;
        }
        let list = method == "GET" && path.contains("list-type=");
        let count = match method.as_str() {
            "GET" if list => &counts.lists,
            "GET" => &counts.gets,
            "HEAD" => &counts.heads,
            _ => &counts.writes,
        };
        count.fetch_add(1, Relaxed);
        tokio::time::sleep(Duration::from_millis(counts.delay_ms.load(Relaxed))).await;
        to_server.write_all(&request.text).await?;
        if request.waits {
            to_client
                .write_all(b"HTTP/1.1 100 Continue\r\n\r\n")
                .await?;
        }
        body(&request, &mut from_client, &mut to_server).await?;
        let mut reply = head(&mut from_server).await?.context("no answer")?;
        while reply.first.contains(" 100 ") {
            reply = head(&mut from_server).await?.context("no answer")?;
        }
        to_client.write_all(&reply.text).await?;
        let empty =
            method == "HEAD" || reply.first.contains(" 204") || reply.first.contains(" 304");
        if !empty {
            if !reply.chunked && reply.length.is_none() {
                bail!("An answer without a length is not supported");
            }
            let sent = body(&reply, &mut from_server, &mut to_client).await?;
            if method == "GET" {
                counts.bytes.fetch_add(sent, Relaxed);
            }
        }
    }
    Ok(())
}

fn control(command: &str, counts: &Counts) -> Result<String> {
    if let Some(ms) = command.strip_prefix("delay/") {
        counts.delay_ms.store(ms.parse()?, Relaxed);
        return Ok("ok".into());
    }
    let take = |n: &AtomicU64| n.swap(0, Relaxed);
    Ok(serde_json::json!({
        "gets": take(&counts.gets),
        "heads": take(&counts.heads),
        "lists": take(&counts.lists),
        "writes": take(&counts.writes),
        "bytes": take(&counts.bytes),
    })
    .to_string())
}

#[tokio::main]
async fn main() -> Result<()> {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let [listen, server] = args.as_slice() else {
        bail!("Usage: delay LISTEN_ADDRESS SERVER_ADDRESS")
    };
    let listener = TcpListener::bind(listen).await?;
    let (server, counts): (Arc<str>, _) = (server.as_str().into(), Arc::new(Counts::default()));
    loop {
        let (client, _) = listener.accept().await?;
        let (server, counts) = (server.clone(), counts.clone());
        tokio::spawn(async move {
            // A client that closes its connection early is normal.
            if let Err(error) = connection(client, server, counts).await {
                eprintln!("{error:#}");
            }
        });
    }
}
