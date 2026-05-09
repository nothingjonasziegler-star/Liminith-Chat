use anyhow::{Context, Result};
use clap::Parser;
use serde::{Deserialize, Serialize};
use std::{
    collections::HashMap,
    net::{IpAddr, Ipv4Addr, SocketAddr},
    sync::Arc,
    time::Instant,
};
use tokio::{
    io::{AsyncBufReadExt, AsyncWrite, AsyncWriteExt, BufReader},
    net::{TcpListener, TcpStream, UdpSocket},
    sync::{mpsc, Mutex},
    time::{self, Duration},
};
use tracing::{debug, info, warn};
use uuid::Uuid;

#[derive(Parser, Debug, Clone)]
#[command(author, version, about = "Serverless P2P chat for the CLI")]
struct Args {
    #[arg(long, default_value = "anon")]
    name: String,

    #[arg(long, default_value_t = 9001)]
    port: u16,

    #[arg(long)]
    peer: Vec<SocketAddr>,

    #[arg(long, default_value = "239.255.42.99:34254")]
    discovery: SocketAddr,

    #[arg(long, default_value = "0.0.0.0")]
    bind: IpAddr,

    #[arg(long)]
    advertise: Option<IpAddr>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct HelloFrame {
    id: Uuid,
    name: String,
    tcp_addr: SocketAddr,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
enum WireFrame {
    Hello { hello: HelloFrame },
    Chat { from_id: Uuid, from_name: String, text: String },
}

#[derive(Debug, Clone)]
struct PeerHandle {
    id: Uuid,
    name: String,
    addr: SocketAddr,
    outbound: mpsc::UnboundedSender<WireFrame>,
}

#[derive(Clone)]
struct AppState {
    me: HelloFrame,
    peers: Arc<Mutex<HashMap<Uuid, PeerHandle>>>,
    started_at: Instant,
    sent_messages: Arc<Mutex<u64>>,
    received_messages: Arc<Mutex<u64>>,
}

const ANSI_RESET: &str = "\x1b[0m";
const ANSI_BOLD: &str = "\x1b[1m";
const ANSI_DIM: &str = "\x1b[2m";
const ANSI_CYAN: &str = "\x1b[36m";
const ANSI_GREEN: &str = "\x1b[32m";
const ANSI_MAGENTA: &str = "\x1b[35m";
const ANSI_YELLOW: &str = "\x1b[33m";
const ANSI_RED: &str = "\x1b[31m";

#[tokio::main]
async fn main() -> Result<()> {
    let args = Args::parse();
    init_tracing();

    let local_addr = SocketAddr::new(args.bind, args.port);
    let advertised_ip = match args.advertise {
        Some(ip) => ip,
        None => determine_advertised_ip(args.bind, args.discovery).await?,
    };
    let me = HelloFrame {
        id: Uuid::new_v4(),
        name: args.name.clone(),
        tcp_addr: SocketAddr::new(advertised_ip, args.port),
    };

    info!(id = %me.id, name = %me.name, addr = %me.tcp_addr, "starting node");

    let state = AppState {
        me: me.clone(),
        peers: Arc::new(Mutex::new(HashMap::new())),
        started_at: Instant::now(),
        sent_messages: Arc::new(Mutex::new(0)),
        received_messages: Arc::new(Mutex::new(0)),
    };

    let tcp_listener = TcpListener::bind(local_addr)
        .await
        .with_context(|| format!("failed to bind TCP listener on {local_addr}"))?;

    let discovery_socket = bind_discovery_socket(args.discovery).await?;

    render_startup(&state, args.discovery);

    let mut tasks: Vec<tokio::task::JoinHandle<()>> = Vec::new();

    let accept_state = state.clone();

    tasks.push(tokio::spawn(async move {
        if let Err(err) = accept_loop(tcp_listener, accept_state).await {
            warn!(error = %err, "accept loop ended");
        }
    }));

    let discovery_state = state.clone();
    tasks.push(tokio::spawn(async move {
        if let Err(err) = discovery_loop(discovery_socket, args.discovery, discovery_state).await {
            warn!(error = %err, "discovery loop ended");
        }
    }));

    let announce_state = state.clone();
    tasks.push(tokio::spawn(async move {
        if let Err(err) = announce_loop(announce_state, args.discovery).await {
            warn!(error = %err, "announce loop ended");
        }
    }));

    for peer in args.peer {
        let state_clone = state.clone();
        tasks.push(tokio::spawn(async move {
            if let Err(err) = connect_to_peer(state_clone, peer).await {
                warn!(%peer, error = %err, "initial peer connect failed");
            }
        }));
    }

    let stdin_state = state.clone();
    tasks.push(tokio::spawn(async move {
        if let Err(err) = stdin_loop(stdin_state).await {
            warn!(error = %err, "stdin loop ended");
        }
    }));

    for task in tasks {
        if let Err(err) = task.await {
            warn!(error = %err, "task ended unexpectedly");
        }
    }

    Ok(())
}

fn init_tracing() {
    let filter = tracing_subscriber::EnvFilter::try_from_default_env()
        .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("info"));

    tracing_subscriber::fmt()
        .with_env_filter(filter)
        .with_target(false)
        .compact()
        .init();
}

async fn bind_discovery_socket(multicast_addr: SocketAddr) -> Result<UdpSocket> {
    let bind_addr = SocketAddr::new(IpAddr::V4(Ipv4Addr::UNSPECIFIED), multicast_addr.port());
    let socket = UdpSocket::bind(bind_addr)
        .await
        .with_context(|| format!("failed to bind discovery socket on {bind_addr}"))?;

    if let IpAddr::V4(group) = multicast_addr.ip() {
        socket
            .join_multicast_v4(group, Ipv4Addr::UNSPECIFIED)
            .with_context(|| format!("failed to join multicast group {group}"))?;
    }

    socket
        .set_multicast_loop_v4(true)
        .context("failed to enable multicast loopback")?;

    Ok(socket)
}

async fn determine_advertised_ip(bind: IpAddr, discovery_addr: SocketAddr) -> Result<IpAddr> {
    if bind != IpAddr::V4(Ipv4Addr::UNSPECIFIED) {
        return Ok(bind);
    }

    let socket = UdpSocket::bind(SocketAddr::new(IpAddr::V4(Ipv4Addr::UNSPECIFIED), 0))
        .await
        .context("failed to bind probe socket")?;
    socket
        .connect(discovery_addr)
        .await
        .context("failed to probe advertised IP")?;

    Ok(socket.local_addr().context("failed to read probe local addr")?.ip())
}

async fn accept_loop(listener: TcpListener, state: AppState) -> Result<()> {
    loop {
        let (stream, remote_addr) = listener.accept().await.context("accept failed")?;
        let state_clone = state.clone();
        tokio::spawn(async move {
            if let Err(err) = handle_incoming_stream(state_clone, stream, remote_addr).await {
                warn!(%remote_addr, error = %err, "incoming connection failed");
            }
        });
    }
}

async fn discovery_loop(socket: UdpSocket, discovery_addr: SocketAddr, state: AppState) -> Result<()> {
    let mut buf = vec![0u8; 4096];

    loop {
        let (len, remote_addr) = socket.recv_from(&mut buf).await.context("discovery recv failed")?;
        let payload = &buf[..len];
        let frame: WireFrame = match serde_json::from_slice(payload) {
            Ok(frame) => frame,
            Err(err) => {
                debug!(%remote_addr, error = %err, "ignored invalid discovery packet");
                continue;
            }
        };

        if let WireFrame::Hello { hello } = frame {
            if hello.id == state.me.id {
                continue;
            }

            let should_connect = {
                let peers = state.peers.lock().await;
                !peers.contains_key(&hello.id)
            };

            if should_connect {
                let state_clone = state.clone();
                tokio::spawn(async move {
                    if let Err(err) = connect_to_peer(state_clone, hello.tcp_addr).await {
                        warn!(peer = %hello.tcp_addr, error = %err, "discovery connect failed");
                    }
                });
            }
        }

        let _ = discovery_addr;
    }
}

async fn announce_loop(state: AppState, discovery_addr: SocketAddr) -> Result<()> {
    let socket = UdpSocket::bind(SocketAddr::new(IpAddr::V4(Ipv4Addr::UNSPECIFIED), 0))
        .await
        .context("failed to bind announcement socket")?;

    let frame = WireFrame::Hello {
        hello: state.me.clone(),
    };
    let payload = serde_json::to_vec(&frame).context("failed to encode hello frame")?;
    let mut ticker = time::interval(Duration::from_secs(3));

    loop {
        if let Err(err) = socket.send_to(&payload, discovery_addr).await {
            warn!(error = %err, "failed to broadcast discovery packet");
        }
        ticker.tick().await;
    }
}

async fn stdin_loop(state: AppState) -> Result<()> {
    print_help();

    let stdin = BufReader::new(tokio::io::stdin());
    let mut lines = stdin.lines();

    while let Some(line) = lines.next_line().await.context("stdin read failed")? {
        let line = line.trim().to_string();
        if line.is_empty() {
            continue;
        }

        if line.starts_with('/') {
            if handle_command(&state, &line).await? {
                return Ok(());
            }
            continue;
        }

        let frame = WireFrame::Chat {
            from_id: state.me.id,
            from_name: state.me.name.clone(),
            text: line.clone(),
        };

        print_chat_line("you", ANSI_GREEN, &line);
        broadcast(&state, frame).await;
    }

    Ok(())
}

async fn handle_command(state: &AppState, input: &str) -> Result<bool> {
    let mut parts = input.split_whitespace();
    let command = parts.next().unwrap_or_default();

    match command {
        "/quit" => {
            print_system("shutting down", ANSI_YELLOW);
            return Ok(true);
        }
        "/help" => print_help(),
        "/clear" => clear_screen(),
        "/peers" => print_peers(state).await,
        "/stats" => print_stats(state).await,
        "/connect" => {
            let peer = parts
                .next()
                .context("usage: /connect host:port")?
                .parse::<SocketAddr>()
                .context("invalid peer address")?;
            let state_clone = state.clone();
            tokio::spawn(async move {
                match connect_to_peer(state_clone, peer).await {
                    Ok(()) => print_system(&format!("connect requested: {peer}"), ANSI_CYAN),
                    Err(err) => print_system(&format!("connect failed for {peer}: {err}"), ANSI_RED),
                }
            });
        }
        _ => print_system("unknown command. try /help", ANSI_RED),
    }

    Ok(false)
}

fn render_startup(state: &AppState, discovery: SocketAddr) {
    print_system(
        &format!(
            "{}LiminithChat{}  {}p2p{}  name={}{}{}  addr={}{}{}  discovery={}{}{}",
            ANSI_BOLD,
            ANSI_RESET,
            ANSI_MAGENTA,
            ANSI_RESET,
            ANSI_CYAN,
            state.me.name,
            ANSI_RESET,
            ANSI_GREEN,
            state.me.tcp_addr,
            ANSI_RESET,
            ANSI_YELLOW,
            discovery,
            ANSI_RESET
        ),
        ANSI_CYAN,
    );
}

fn print_help() {
    print_system(
        "commands: /help /peers /stats /connect host:port /clear /quit",
        ANSI_DIM,
    );
}

fn clear_screen() {
    print!("\x1b[2J\x1b[H");
}

fn print_system(message: &str, color: &str) {
    println!("{}[system]{} {}{}{}", color, ANSI_RESET, ANSI_BOLD, message, ANSI_RESET);
}

fn print_chat_line(prefix: &str, color: &str, message: &str) {
    println!("{}[{}]{} {}", color, prefix, ANSI_RESET, message);
}

async fn print_peers(state: &AppState) {
    let peers = state.peers.lock().await;
    if peers.is_empty() {
        print_system("no peers connected", ANSI_YELLOW);
        return;
    }

    print_system(&format!("{} connected peer(s)", peers.len()), ANSI_GREEN);
    for peer in peers.values() {
        println!(
            "{}-{} {}{}{} @ {}",
            ANSI_DIM,
            ANSI_RESET,
            ANSI_BOLD,
            peer.name,
            ANSI_RESET,
            peer.addr
        );
    }
}

async fn print_stats(state: &AppState) {
    let peers = state.peers.lock().await;
    let sent = *state.sent_messages.lock().await;
    let received = *state.received_messages.lock().await;
    let uptime = state.started_at.elapsed().as_secs();

    print_system(
        &format!(
            "uptime={}s peers={} sent={} received={}",
            uptime,
            peers.len(),
            sent,
            received
        ),
        ANSI_MAGENTA,
    );
}

async fn connect_to_peer(state: AppState, peer_addr: SocketAddr) -> Result<()> {
    if peer_addr == state.me.tcp_addr {
        return Ok(());
    }

    let stream = match TcpStream::connect(peer_addr).await {
        Ok(stream) => stream,
        Err(err) => {
            return Err(err).with_context(|| format!("failed to connect to {peer_addr}"));
        }
    };

    handle_outgoing_stream(state, stream, peer_addr).await
}

async fn handle_outgoing_stream(state: AppState, mut stream: TcpStream, remote_addr: SocketAddr) -> Result<()> {
    let hello = WireFrame::Hello {
        hello: state.me.clone(),
    };
    send_frame(&mut stream, &hello).await?;
    let mut reader = BufReader::new(stream);
    let mut hello_line = String::new();
    let bytes = reader.read_line(&mut hello_line).await.context("failed to read peer hello")?;
    if bytes == 0 {
        return Ok(());
    }

    let frame: WireFrame = serde_json::from_str(hello_line.trim()).context("invalid peer hello")?;
    let peer_hello = match frame {
        WireFrame::Hello { hello } => hello,
        WireFrame::Chat { .. } => return Ok(()),
    };

    finalize_peer_connection(state, reader.into_inner(), peer_hello, remote_addr).await
}

async fn handle_incoming_stream(state: AppState, stream: TcpStream, remote_addr: SocketAddr) -> Result<()> {
    let mut reader = BufReader::new(stream);
    let mut hello_line = String::new();
    let bytes = reader.read_line(&mut hello_line).await.context("failed to read peer hello")?;
    if bytes == 0 {
        return Ok(());
    }

    let frame: WireFrame = serde_json::from_str(hello_line.trim()).context("invalid peer hello")?;
    let peer_hello = match frame {
        WireFrame::Hello { hello } => hello,
        WireFrame::Chat { .. } => return Ok(()),
    };

    let mut stream = reader.into_inner();
    send_frame(&mut stream, &WireFrame::Hello { hello: state.me.clone() }).await?;
    finalize_peer_connection(state, stream, peer_hello, remote_addr).await
}

async fn finalize_peer_connection(
    state: AppState,
    stream: TcpStream,
    hello: HelloFrame,
    _remote_addr: SocketAddr,
) -> Result<()> {
    if hello.id == state.me.id {
        return Ok(());
    }

    let (reader, writer) = stream.into_split();
    let (tx, mut rx) = mpsc::unbounded_channel::<WireFrame>();

    {
        let mut peers = state.peers.lock().await;
        if peers.contains_key(&hello.id) {
            return Ok(());
        }

        peers.insert(
            hello.id,
            PeerHandle {
                id: hello.id,
                name: hello.name.clone(),
                addr: hello.tcp_addr,
                outbound: tx.clone(),
            },
        );
    }

    print_system(
        &format!("peer connected: {} @ {}", hello.name, hello.tcp_addr),
        ANSI_GREEN,
    );

    let writer_task = tokio::spawn(async move {
        let mut writer = writer;
        while let Some(frame) = rx.recv().await {
            if let Err(err) = send_frame(&mut writer, &frame).await {
                warn!(error = %err, "failed to send frame to peer");
                break;
            }
        }
    });

    let state_for_reader = state.clone();
    let reader_task = tokio::spawn(async move {
        let mut reader = BufReader::new(reader);
        let mut line = String::new();

        loop {
            line.clear();
            let bytes = match reader.read_line(&mut line).await {
                Ok(bytes) => bytes,
                Err(err) => {
                    warn!(error = %err, "peer read failed");
                    break;
                }
            };

            if bytes == 0 {
                break;
            }

            match serde_json::from_str::<WireFrame>(line.trim()) {
                Ok(WireFrame::Chat { from_name, text, .. }) => {
                    {
                        let mut received = state_for_reader.received_messages.lock().await;
                        *received += 1;
                    }
                    print_chat_line(&from_name, ANSI_CYAN, &text);
                }
                Ok(WireFrame::Hello { .. }) => {}
                Err(err) => warn!(error = %err, "received invalid frame"),
            }
        }

        disconnect_peer(state_for_reader, hello.id).await;
        print_system(&format!("peer disconnected: {}", hello.name), ANSI_YELLOW);
    });

    tokio::select! {
        _ = writer_task => {},
        _ = reader_task => {},
    }

    Ok(())
}

async fn disconnect_peer(state: AppState, peer_id: Uuid) {
    let mut peers = state.peers.lock().await;
    peers.remove(&peer_id);
}

async fn broadcast(state: &AppState, frame: WireFrame) {
    let senders = {
        let peers = state.peers.lock().await;
        peers.values().map(|peer| peer.outbound.clone()).collect::<Vec<_>>()
    };

    {
        let mut sent = state.sent_messages.lock().await;
        *sent += senders.len() as u64;
    }

    for sender in senders {
        if sender.send(frame.clone()).is_err() {
            debug!("dropping disconnected peer sender");
        }
    }
}

async fn send_frame<W>(stream: &mut W, frame: &WireFrame) -> Result<()>
where
    W: AsyncWrite + Unpin,
{
    let mut data = serde_json::to_vec(frame).context("failed to serialize frame")?;
    data.push(b'\n');
    stream
        .write_all(&data)
        .await
        .context("failed to write frame")?;
    stream.flush().await.context("failed to flush frame")?;
    Ok(())
}
