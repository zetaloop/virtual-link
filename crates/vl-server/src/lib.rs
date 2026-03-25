use std::{
    collections::HashMap,
    net::SocketAddr,
    sync::Arc,
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

use anyhow::{Context, Result, anyhow, bail};
use dashmap::DashMap;
use dashmap::mapref::entry::Entry;
use futures_util::{SinkExt, StreamExt};
use tokio::{
    net::{TcpListener, TcpStream},
    sync::{Mutex, mpsc},
    time::sleep,
};
use tokio_tungstenite::{accept_async, tungstenite::Message};
use tracing::{debug, info, warn};
use vl_protocol::{
    ClientFrame, DisconnectReason, FILE_CHUNK_SIZE, FileOffer, MAX_FILE_SIZE_BYTES, PeerRole,
    RoomCode, ServerFrame, TransferChunk, TransferId, decode_client_frame, encode_server_frame,
};

const ROOM_TTL: Duration = Duration::from_secs(10 * 60);
const CLEANUP_INTERVAL: Duration = Duration::from_secs(30);

type ServerTx = mpsc::UnboundedSender<ServerFrame>;

#[derive(Debug, Clone)]
pub struct ServerConfig {
    pub listen: SocketAddr,
}

impl Default for ServerConfig {
    fn default() -> Self {
        Self {
            listen: SocketAddr::from(([0, 0, 0, 0], 9000)),
        }
    }
}

#[derive(Debug, Clone)]
pub struct ServerHandle {
    registry: Arc<RoomRegistry>,
}

impl ServerHandle {
    pub fn new() -> Self {
        Self {
            registry: Arc::new(RoomRegistry::default()),
        }
    }

    pub async fn run(&self, config: ServerConfig) -> Result<()> {
        let listener = TcpListener::bind(config.listen)
            .await
            .with_context(|| format!("failed to bind {}", config.listen))?;
        info!(listen = %config.listen, "Virtual Link server started");

        let cleanup_registry = self.registry.clone();
        tokio::spawn(async move {
            loop {
                sleep(CLEANUP_INTERVAL).await;
                cleanup_registry.expire_stale_rooms().await;
            }
        });

        loop {
            let (stream, peer_addr) = listener.accept().await?;
            let registry = self.registry.clone();
            tokio::spawn(async move {
                if let Err(error) = handle_connection(registry, stream, peer_addr).await {
                    warn!(%peer_addr, "{error:#}");
                }
            });
        }
    }
}

impl Default for ServerHandle {
    fn default() -> Self {
        Self::new()
    }
}

#[derive(Debug, Clone)]
struct Session {
    code: RoomCode,
    role: PeerRole,
}

async fn handle_connection(
    registry: Arc<RoomRegistry>,
    stream: TcpStream,
    peer_addr: SocketAddr,
) -> Result<()> {
    let websocket = accept_async(stream)
        .await
        .with_context(|| format!("failed to upgrade websocket from {peer_addr}"))?;
    let (mut sink, mut source) = websocket.split();
    let (outgoing_tx, mut outgoing_rx) = mpsc::unbounded_channel::<ServerFrame>();

    let writer = tokio::spawn(async move {
        while let Some(frame) = outgoing_rx.recv().await {
            let payload = encode_server_frame(&frame)
                .map_err(|error| anyhow!(error))
                .context("failed to encode outbound frame")?;
            sink.send(Message::Binary(payload.into()))
                .await
                .context("failed to send websocket frame")?;
        }
        Result::<(), anyhow::Error>::Ok(())
    });

    let handshake = next_client_frame(&mut source)
        .await?
        .ok_or_else(|| anyhow!("client disconnected before handshake"))?;
    let session = match handshake {
        ClientFrame::HostHello => {
            let code = registry.create_room(outgoing_tx.clone()).await?;
            send_direct(&outgoing_tx, ServerFrame::Hosted { code: code.clone() })?;
            info!(%peer_addr, code = %code, "host connected");
            Session {
                code,
                role: PeerRole::Host,
            }
        }
        ClientFrame::Join { code } => {
            registry.join_room(&code, outgoing_tx.clone()).await?;
            send_direct(
                &outgoing_tx,
                ServerFrame::Joined {
                    code: code.clone(),
                    role: PeerRole::Guest,
                },
            )?;
            registry.notify_ready(&code).await?;
            info!(%peer_addr, code = %code, "guest connected");
            Session {
                code,
                role: PeerRole::Guest,
            }
        }
        _ => {
            send_direct(
                &outgoing_tx,
                ServerFrame::Error {
                    message: "first frame must be HostHello or Join".to_string(),
                },
            )?;
            drop(outgoing_tx);
            writer.await??;
            bail!("invalid handshake");
        }
    };

    let session_result = async {
        while let Some(frame) = next_client_frame(&mut source).await? {
            let should_close = matches!(frame, ClientFrame::Disconnect);
            if let Err(error) = registry
                .handle_client_frame(&session.code, session.role, frame, &outgoing_tx)
                .await
            {
                send_direct(
                    &outgoing_tx,
                    ServerFrame::Error {
                        message: error.to_string(),
                    },
                )?;
                debug!(%peer_addr, code = %session.code, role = ?session.role, "{error:#}");
            }
            if should_close {
                break;
            }
        }
        Result::<(), anyhow::Error>::Ok(())
    }
    .await;

    let disconnect_reason = if session_result.is_ok() {
        DisconnectReason::ClosedByPeer
    } else {
        DisconnectReason::TransportError
    };
    registry
        .disconnect(&session.code, session.role, disconnect_reason)
        .await;
    drop(outgoing_tx);
    writer.await??;
    session_result
}

async fn next_client_frame(
    source: &mut futures_util::stream::SplitStream<tokio_tungstenite::WebSocketStream<TcpStream>>,
) -> Result<Option<ClientFrame>> {
    while let Some(message) = source.next().await {
        let message = message.context("websocket receive failed")?;
        match message {
            Message::Binary(payload) => {
                let frame = decode_client_frame(&payload).map_err(|error| anyhow!(error))?;
                return Ok(Some(frame));
            }
            Message::Close(_) => return Ok(None),
            Message::Ping(_) | Message::Pong(_) => {}
            Message::Text(_) => bail!("text frames are not supported"),
            Message::Frame(_) => {}
        }
    }
    Ok(None)
}

fn send_direct(tx: &ServerTx, frame: ServerFrame) -> Result<()> {
    tx.send(frame)
        .map_err(|_| anyhow!("failed to deliver frame"))
}

#[derive(Debug, Default)]
struct RoomRegistry {
    rooms: DashMap<RoomCode, Arc<Mutex<RoomState>>>,
}

impl RoomRegistry {
    async fn create_room(&self, host_tx: ServerTx) -> Result<RoomCode> {
        for _ in 0..1000 {
            let code = RoomCode::random();
            match self.rooms.entry(code.clone()) {
                Entry::Occupied(_) => continue,
                Entry::Vacant(entry) => {
                    let room = RoomState::new(code.clone(), host_tx);
                    entry.insert(Arc::new(Mutex::new(room)));
                    return Ok(code);
                }
            }
        }

        bail!("failed to allocate room code");
    }

    async fn join_room(&self, code: &RoomCode, guest_tx: ServerTx) -> Result<()> {
        let room = self
            .rooms
            .get(code)
            .map(|entry| entry.clone())
            .ok_or_else(|| anyhow!("room code does not exist"))?;
        let mut room = room.lock().await;
        room.attach_guest(guest_tx)
    }

    async fn notify_ready(&self, code: &RoomCode) -> Result<()> {
        let room = self
            .rooms
            .get(code)
            .map(|entry| entry.clone())
            .ok_or_else(|| anyhow!("room code does not exist"))?;
        let room = room.lock().await;
        let host = room
            .host
            .as_ref()
            .map(|peer| peer.tx.clone())
            .ok_or_else(|| anyhow!("host missing"))?;
        let guest = room
            .guest
            .as_ref()
            .map(|peer| peer.tx.clone())
            .ok_or_else(|| anyhow!("guest missing"))?;
        drop(room);

        send_direct(host.as_ref(), ServerFrame::PeerReady { code: code.clone() })?;
        send_direct(
            guest.as_ref(),
            ServerFrame::PeerReady { code: code.clone() },
        )?;
        Ok(())
    }

    async fn handle_client_frame(
        &self,
        code: &RoomCode,
        role: PeerRole,
        frame: ClientFrame,
        self_tx: &ServerTx,
    ) -> Result<()> {
        let room = self
            .rooms
            .get(code)
            .map(|entry| entry.clone())
            .ok_or_else(|| anyhow!("room already closed"))?;
        let mut room = room.lock().await;
        match frame {
            ClientFrame::HostHello | ClientFrame::Join { .. } => {
                bail!("handshake already completed")
            }
            ClientFrame::Chat { text } => {
                let peer_tx = room.peer_tx(role)?;
                let sent_at_unix_ms = unix_ms_now();
                drop(room);
                send_direct(
                    peer_tx.as_ref(),
                    ServerFrame::Chat {
                        from: role,
                        text,
                        sent_at_unix_ms,
                    },
                )
            }
            ClientFrame::FileOffer(offer) => {
                room.register_offer(role, &offer)?;
                let peer_tx = room.peer_tx(role)?;
                drop(room);
                send_direct(
                    peer_tx.as_ref(),
                    ServerFrame::FileOffer { from: role, offer },
                )
            }
            ClientFrame::FileAccept { transfer_id } => {
                room.accept_transfer(role, transfer_id)?;
                let peer_tx = room.peer_tx(role)?;
                drop(room);
                send_direct(peer_tx.as_ref(), ServerFrame::FileAccepted { transfer_id })
            }
            ClientFrame::FileReject {
                transfer_id,
                reason,
            } => {
                room.reject_transfer(role, transfer_id)?;
                let peer_tx = room.peer_tx(role)?;
                drop(room);
                send_direct(
                    peer_tx.as_ref(),
                    ServerFrame::FileRejected {
                        transfer_id,
                        reason,
                    },
                )
            }
            ClientFrame::FileChunk(chunk) => {
                room.forward_chunk(role, &chunk)?;
                let peer_tx = room.peer_tx(role)?;
                drop(room);
                send_direct(
                    peer_tx.as_ref(),
                    ServerFrame::FileChunk { from: role, chunk },
                )
            }
            ClientFrame::Disconnect => Ok(()),
            ClientFrame::Ping => send_direct(self_tx, ServerFrame::Pong),
        }
    }

    async fn disconnect(&self, code: &RoomCode, role: PeerRole, reason: DisconnectReason) {
        let Some((_, room)) = self.rooms.remove(code) else {
            return;
        };
        let room = room.lock().await;
        let target = match role {
            PeerRole::Host => room.guest.as_ref(),
            PeerRole::Guest => room.host.as_ref(),
        };
        if let Some(peer) = target {
            let _ = peer.tx.send(ServerFrame::PeerLeft { reason });
        }
    }

    async fn expire_stale_rooms(&self) {
        let mut expired_codes = Vec::new();
        for entry in &self.rooms {
            let code = entry.key().clone();
            let room = entry.value().clone();
            let should_expire = {
                let room = room.lock().await;
                room.should_expire()
            };
            if should_expire {
                expired_codes.push(code);
            }
        }

        for code in expired_codes {
            self.disconnect(&code, PeerRole::Guest, DisconnectReason::RoomExpired)
                .await;
        }
    }
}

#[derive(Debug)]
struct RoomState {
    created_at: Instant,
    host: Option<PeerState>,
    guest: Option<PeerState>,
    transfers: HashMap<TransferId, TransferState>,
}

impl RoomState {
    fn new(_code: RoomCode, host_tx: ServerTx) -> Self {
        Self {
            created_at: Instant::now(),
            host: Some(PeerState {
                tx: Arc::new(host_tx),
            }),
            guest: None,
            transfers: HashMap::new(),
        }
    }

    fn attach_guest(&mut self, guest_tx: ServerTx) -> Result<()> {
        if self.should_expire() {
            bail!("room expired");
        }
        if self.host.is_none() {
            bail!("room host missing");
        }
        if self.guest.is_some() {
            bail!("room already has a guest");
        }
        self.guest = Some(PeerState {
            tx: Arc::new(guest_tx),
        });
        Ok(())
    }

    fn peer_tx(&self, role: PeerRole) -> Result<Arc<ServerTx>> {
        let peer = match role {
            PeerRole::Host => self.guest.as_ref(),
            PeerRole::Guest => self.host.as_ref(),
        };
        peer.map(|peer| peer.tx.clone())
            .ok_or_else(|| anyhow!("peer is not connected"))
    }

    fn register_offer(&mut self, role: PeerRole, offer: &FileOffer) -> Result<()> {
        if offer.size > MAX_FILE_SIZE_BYTES {
            bail!("file size exceeds {} bytes", MAX_FILE_SIZE_BYTES);
        }
        if offer.name.trim().is_empty() {
            bail!("file name is empty");
        }
        if self.transfers.contains_key(&offer.transfer_id) {
            bail!("transfer id already exists");
        }
        self.peer_tx(role)?;
        self.transfers.insert(
            offer.transfer_id,
            TransferState {
                owner: role,
                size: offer.size,
                accepted: false,
                next_offset: 0,
            },
        );
        Ok(())
    }

    fn accept_transfer(&mut self, role: PeerRole, transfer_id: TransferId) -> Result<()> {
        let transfer = self
            .transfers
            .get_mut(&transfer_id)
            .ok_or_else(|| anyhow!("transfer not found"))?;
        if transfer.owner == role {
            bail!("sender cannot accept its own transfer");
        }
        transfer.accepted = true;
        Ok(())
    }

    fn reject_transfer(&mut self, role: PeerRole, transfer_id: TransferId) -> Result<()> {
        let transfer = self
            .transfers
            .get(&transfer_id)
            .ok_or_else(|| anyhow!("transfer not found"))?;
        if transfer.owner == role {
            bail!("sender cannot reject its own transfer");
        }
        self.transfers.remove(&transfer_id);
        Ok(())
    }

    fn forward_chunk(&mut self, role: PeerRole, chunk: &TransferChunk) -> Result<()> {
        let transfer = self
            .transfers
            .get_mut(&chunk.transfer_id)
            .ok_or_else(|| anyhow!("transfer not found"))?;
        if transfer.owner != role {
            bail!("only the sender can stream file chunks");
        }
        if !transfer.accepted {
            bail!("transfer has not been accepted");
        }
        if chunk.data.len() > FILE_CHUNK_SIZE {
            bail!("chunk exceeds {} bytes", FILE_CHUNK_SIZE);
        }
        if chunk.offset != transfer.next_offset {
            bail!("chunk offset is out of order");
        }

        let new_offset = chunk.offset + chunk.data.len() as u64;
        if new_offset > transfer.size {
            bail!("chunk exceeds declared file size");
        }
        if chunk.finished && new_offset != transfer.size {
            bail!("final chunk size does not match declared file size");
        }
        if !chunk.finished && new_offset == transfer.size && transfer.size != 0 {
            bail!("last chunk must mark finished");
        }

        transfer.next_offset = new_offset;
        if chunk.finished {
            self.transfers.remove(&chunk.transfer_id);
        }
        Ok(())
    }

    fn should_expire(&self) -> bool {
        self.guest.is_none() && self.created_at.elapsed() >= ROOM_TTL
    }
}

#[derive(Debug)]
struct PeerState {
    tx: Arc<ServerTx>,
}

#[derive(Debug)]
struct TransferState {
    owner: PeerRole,
    size: u64,
    accepted: bool,
    next_offset: u64,
}

fn unix_ms_now() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|duration| duration.as_millis() as u64)
        .unwrap_or_default()
}

#[cfg(test)]
mod tests {
    use super::*;
    use uuid::Uuid;

    #[tokio::test]
    async fn create_and_join_room() {
        let registry = RoomRegistry::default();
        let (host_tx, _host_rx) = mpsc::unbounded_channel();
        let (guest_tx, _guest_rx) = mpsc::unbounded_channel();

        let code = registry.create_room(host_tx).await.expect("room");
        registry.join_room(&code, guest_tx).await.expect("join");

        let room = registry.rooms.get(&code).expect("room exists").clone();
        let room = room.lock().await;
        assert!(room.host.is_some());
        assert!(room.guest.is_some());
    }

    #[test]
    fn transfer_requires_acceptance() {
        let code = RoomCode::new("123456").expect("room code");
        let (host_tx, _host_rx) = mpsc::unbounded_channel();
        let (guest_tx, _guest_rx) = mpsc::unbounded_channel();
        let mut room = RoomState::new(code, host_tx);
        room.attach_guest(guest_tx).expect("guest attached");

        let transfer_id = Uuid::new_v4();
        room.register_offer(
            PeerRole::Host,
            &FileOffer {
                transfer_id,
                name: "demo.txt".to_string(),
                size: 5,
            },
        )
        .expect("offer");

        let error = room
            .forward_chunk(
                PeerRole::Host,
                &TransferChunk {
                    transfer_id,
                    offset: 0,
                    data: b"hello".to_vec(),
                    finished: true,
                },
            )
            .expect_err("must reject before acceptance");
        assert!(error.to_string().contains("accepted"));
    }

    #[test]
    fn transfer_enforces_chunk_order() {
        let code = RoomCode::new("123456").expect("room code");
        let (host_tx, _host_rx) = mpsc::unbounded_channel();
        let (guest_tx, _guest_rx) = mpsc::unbounded_channel();
        let mut room = RoomState::new(code, host_tx);
        room.attach_guest(guest_tx).expect("guest attached");

        let transfer_id = Uuid::new_v4();
        room.register_offer(
            PeerRole::Host,
            &FileOffer {
                transfer_id,
                name: "demo.txt".to_string(),
                size: 10,
            },
        )
        .expect("offer");
        room.accept_transfer(PeerRole::Guest, transfer_id)
            .expect("accepted");

        let error = room
            .forward_chunk(
                PeerRole::Host,
                &TransferChunk {
                    transfer_id,
                    offset: 4,
                    data: b"world".to_vec(),
                    finished: false,
                },
            )
            .expect_err("must reject out of order chunk");
        assert!(error.to_string().contains("offset"));
    }
}
