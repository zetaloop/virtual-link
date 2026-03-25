use std::{
    collections::HashMap,
    path::{Path, PathBuf},
    thread,
    time::{SystemTime, UNIX_EPOCH},
};

use anyhow::{Context, Result, anyhow, bail};
use crossbeam_channel::{Receiver, Sender, unbounded};
use futures_util::{SinkExt, StreamExt};
use tokio::{
    fs::File,
    io::{AsyncReadExt, AsyncWriteExt},
    runtime::Runtime,
    sync::mpsc,
};
use tokio_tungstenite::{connect_async, tungstenite::Message};
use tracing::debug;
use uuid::Uuid;
use vl_protocol::{
    ClientFrame, DisconnectReason, FILE_CHUNK_SIZE, FileOffer, MAX_FILE_SIZE_BYTES, PeerRole,
    RoomCode, ServerFrame, TransferChunk, TransferId, decode_server_frame, encode_client_frame,
};

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SessionPhase {
    Idle,
    Connecting,
    WaitingForPeer,
    Ready,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SessionSnapshot {
    pub phase: SessionPhase,
    pub server_url: Option<String>,
    pub code: Option<String>,
    pub role: Option<PeerRole>,
}

impl Default for SessionSnapshot {
    fn default() -> Self {
        Self {
            phase: SessionPhase::Idle,
            server_url: None,
            code: None,
            role: None,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum MessageAuthor {
    Local,
    Remote(PeerRole),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ChatMessage {
    pub author: MessageAuthor,
    pub text: String,
    pub sent_at_unix_ms: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TransferDirection {
    Upload,
    Download,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TransferProgress {
    pub transfer_id: TransferId,
    pub name: String,
    pub path: PathBuf,
    pub direction: TransferDirection,
    pub transferred: u64,
    pub total: u64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CoreEvent {
    SessionChanged(SessionSnapshot),
    ChatReceived(ChatMessage),
    IncomingFileOffer {
        from: PeerRole,
        offer: FileOffer,
    },
    TransferProgress(TransferProgress),
    TransferFinished {
        transfer_id: TransferId,
        name: String,
        path: PathBuf,
        direction: TransferDirection,
    },
    Info(String),
    Error(String),
    Disconnected(DisconnectReason),
}

#[derive(Debug, Clone)]
pub enum ConnectMode {
    Host,
    Guest { code: RoomCode },
}

#[derive(Debug, Clone)]
pub struct ConnectRequest {
    pub server_url: String,
    pub mode: ConnectMode,
}

#[derive(Debug)]
enum CoreCommand {
    Connect(ConnectRequest),
    SendChat(String),
    SendFile(PathBuf),
    AcceptIncomingFile {
        transfer_id: TransferId,
        save_path: PathBuf,
    },
    RejectIncomingFile {
        transfer_id: TransferId,
    },
    Disconnect,
    Shutdown,
}

#[derive(Debug)]
enum TransportEvent {
    Frame(ServerFrame),
    Closed,
    Failed(String),
}

#[derive(Debug)]
pub struct ClientController {
    command_tx: mpsc::Sender<CoreCommand>,
    event_rx: Receiver<CoreEvent>,
    worker: Option<thread::JoinHandle<()>>,
}

impl ClientController {
    pub fn spawn() -> Self {
        let (command_tx, command_rx) = mpsc::channel::<CoreCommand>(128);
        let (event_tx, event_rx) = unbounded::<CoreEvent>();
        let worker = thread::spawn(move || {
            let runtime = Runtime::new().expect("tokio runtime");
            runtime.block_on(async move {
                if let Err(error) = worker_loop(command_rx, event_tx).await {
                    debug!("{error:#}");
                }
            });
        });

        Self {
            command_tx,
            event_rx,
            worker: Some(worker),
        }
    }

    pub fn connect_host(&self, server_url: impl Into<String>) -> Result<()> {
        self.send_command(CoreCommand::Connect(ConnectRequest {
            server_url: server_url.into(),
            mode: ConnectMode::Host,
        }))
    }

    pub fn join_room(&self, server_url: impl Into<String>, code: impl AsRef<str>) -> Result<()> {
        let code =
            RoomCode::new(code.as_ref().trim().to_string()).map_err(|error| anyhow!(error))?;
        self.send_command(CoreCommand::Connect(ConnectRequest {
            server_url: server_url.into(),
            mode: ConnectMode::Guest { code },
        }))
    }

    pub fn send_chat(&self, text: impl Into<String>) -> Result<()> {
        self.send_command(CoreCommand::SendChat(text.into()))
    }

    pub fn send_file(&self, path: PathBuf) -> Result<()> {
        self.send_command(CoreCommand::SendFile(path))
    }

    pub fn accept_incoming_file(&self, transfer_id: TransferId, save_path: PathBuf) -> Result<()> {
        self.send_command(CoreCommand::AcceptIncomingFile {
            transfer_id,
            save_path,
        })
    }

    pub fn reject_incoming_file(&self, transfer_id: TransferId) -> Result<()> {
        self.send_command(CoreCommand::RejectIncomingFile { transfer_id })
    }

    pub fn disconnect(&self) -> Result<()> {
        self.send_command(CoreCommand::Disconnect)
    }

    pub fn try_recv(&self) -> Option<CoreEvent> {
        self.event_rx.try_recv().ok()
    }

    fn send_command(&self, command: CoreCommand) -> Result<()> {
        self.command_tx
            .blocking_send(command)
            .context("failed to send command to client worker")
    }
}

impl Default for ClientController {
    fn default() -> Self {
        Self::spawn()
    }
}

impl Drop for ClientController {
    fn drop(&mut self) {
        let _ = self.command_tx.blocking_send(CoreCommand::Shutdown);
        if let Some(worker) = self.worker.take() {
            let _ = worker.join();
        }
    }
}

async fn worker_loop(
    mut command_rx: mpsc::Receiver<CoreCommand>,
    event_tx: Sender<CoreEvent>,
) -> Result<()> {
    let mut session: Option<ActiveSession> = None;
    send_event(
        &event_tx,
        CoreEvent::SessionChanged(SessionSnapshot::default()),
    );

    loop {
        if let Some(active) = session.as_mut() {
            tokio::select! {
                maybe_command = command_rx.recv() => {
                    let Some(command) = maybe_command else {
                        break;
                    };
                    if handle_command(command, &mut session, &event_tx).await? {
                        break;
                    }
                }
                maybe_transport = active.transport_rx.recv() => {
                    match maybe_transport {
                        Some(TransportEvent::Frame(frame)) => {
                            match handle_server_frame(active, frame, &event_tx).await {
                                Ok(Some(reason)) => teardown_session(&mut session, &event_tx, reason),
                                Ok(None) => {}
                                Err(error) => {
                                    send_event(&event_tx, CoreEvent::Error(error.to_string()));
                                }
                            }
                        }
                        Some(TransportEvent::Closed) => {
                            teardown_session(&mut session, &event_tx, DisconnectReason::TransportError);
                        }
                        Some(TransportEvent::Failed(message)) => {
                            send_event(&event_tx, CoreEvent::Error(message));
                            teardown_session(&mut session, &event_tx, DisconnectReason::TransportError);
                        }
                        None => {
                            teardown_session(&mut session, &event_tx, DisconnectReason::TransportError);
                        }
                    }
                }
            }
        } else {
            let Some(command) = command_rx.recv().await else {
                break;
            };
            if handle_command(command, &mut session, &event_tx).await? {
                break;
            }
        }
    }

    if session.is_some() {
        teardown_session(&mut session, &event_tx, DisconnectReason::ServerShutdown);
    }
    Ok(())
}

async fn handle_command(
    command: CoreCommand,
    session: &mut Option<ActiveSession>,
    event_tx: &Sender<CoreEvent>,
) -> Result<bool> {
    match command {
        CoreCommand::Connect(request) => {
            if session.is_some() {
                send_event(event_tx, CoreEvent::Error("already connected".to_string()));
                return Ok(false);
            }
            send_event(
                event_tx,
                CoreEvent::SessionChanged(SessionSnapshot {
                    phase: SessionPhase::Connecting,
                    server_url: Some(normalize_server_url(&request.server_url)),
                    code: None,
                    role: None,
                }),
            );
            match ActiveSession::connect(request, event_tx.clone()).await {
                Ok(active) => {
                    *session = Some(active);
                }
                Err(error) => {
                    send_event(event_tx, CoreEvent::Error(error.to_string()));
                    send_event(
                        event_tx,
                        CoreEvent::SessionChanged(SessionSnapshot::default()),
                    );
                }
            }
            Ok(false)
        }
        CoreCommand::SendChat(text) => {
            let Some(active) = session.as_ref() else {
                send_event(event_tx, CoreEvent::Error("not connected".to_string()));
                return Ok(false);
            };
            let text = text.trim().to_string();
            if text.is_empty() {
                return Ok(false);
            }
            active.send(ClientFrame::Chat { text: text.clone() })?;
            send_event(
                event_tx,
                CoreEvent::ChatReceived(ChatMessage {
                    author: MessageAuthor::Local,
                    text,
                    sent_at_unix_ms: unix_ms_now(),
                }),
            );
            Ok(false)
        }
        CoreCommand::SendFile(path) => {
            let Some(active) = session.as_mut() else {
                send_event(event_tx, CoreEvent::Error("not connected".to_string()));
                return Ok(false);
            };
            active.offer_file(path, event_tx).await?;
            Ok(false)
        }
        CoreCommand::AcceptIncomingFile {
            transfer_id,
            save_path,
        } => {
            let Some(active) = session.as_mut() else {
                send_event(event_tx, CoreEvent::Error("not connected".to_string()));
                return Ok(false);
            };
            active.accept_file(transfer_id, save_path).await?;
            Ok(false)
        }
        CoreCommand::RejectIncomingFile { transfer_id } => {
            let Some(active) = session.as_mut() else {
                send_event(event_tx, CoreEvent::Error("not connected".to_string()));
                return Ok(false);
            };
            active.reject_file(transfer_id)?;
            Ok(false)
        }
        CoreCommand::Disconnect => {
            if let Some(active) = session.as_ref() {
                let _ = active.send(ClientFrame::Disconnect);
            }
            teardown_session(session, event_tx, DisconnectReason::ClosedByPeer);
            Ok(false)
        }
        CoreCommand::Shutdown => {
            if let Some(active) = session.as_ref() {
                let _ = active.send(ClientFrame::Disconnect);
            }
            Ok(true)
        }
    }
}

fn teardown_session(
    session: &mut Option<ActiveSession>,
    event_tx: &Sender<CoreEvent>,
    reason: DisconnectReason,
) {
    *session = None;
    send_event(event_tx, CoreEvent::Disconnected(reason));
    send_event(
        event_tx,
        CoreEvent::SessionChanged(SessionSnapshot::default()),
    );
}

fn send_event(event_tx: &Sender<CoreEvent>, event: CoreEvent) {
    let _ = event_tx.send(event);
}

#[derive(Debug)]
struct ActiveSession {
    snapshot: SessionSnapshot,
    frame_tx: mpsc::UnboundedSender<ClientFrame>,
    transport_rx: mpsc::UnboundedReceiver<TransportEvent>,
    pending_uploads: HashMap<TransferId, UploadPlan>,
    pending_offers: HashMap<TransferId, FileOffer>,
    downloads: HashMap<TransferId, DownloadState>,
}

impl ActiveSession {
    async fn connect(request: ConnectRequest, event_tx: Sender<CoreEvent>) -> Result<Self> {
        let server_url = normalize_server_url(&request.server_url);
        let (stream, _) = connect_async(server_url.as_str())
            .await
            .with_context(|| format!("failed to connect to {server_url}"))?;
        let (mut sink, mut source) = stream.split();
        let (frame_tx, mut frame_rx) = mpsc::unbounded_channel::<ClientFrame>();
        let (transport_tx, transport_rx) = mpsc::unbounded_channel::<TransportEvent>();

        let writer_events = transport_tx.clone();
        tokio::spawn(async move {
            while let Some(frame) = frame_rx.recv().await {
                let payload = match encode_client_frame(&frame) {
                    Ok(payload) => payload,
                    Err(error) => {
                        let _ = writer_events.send(TransportEvent::Failed(error.to_string()));
                        return;
                    }
                };
                if let Err(error) = sink.send(Message::Binary(payload.into())).await {
                    let _ = writer_events.send(TransportEvent::Failed(error.to_string()));
                    return;
                }
            }
            let _ = writer_events.send(TransportEvent::Closed);
        });

        tokio::spawn(async move {
            while let Some(message) = source.next().await {
                match message {
                    Ok(Message::Binary(payload)) => match decode_server_frame(&payload) {
                        Ok(frame) => {
                            if transport_tx.send(TransportEvent::Frame(frame)).is_err() {
                                return;
                            }
                        }
                        Err(error) => {
                            let _ = transport_tx.send(TransportEvent::Failed(error.to_string()));
                            return;
                        }
                    },
                    Ok(Message::Close(_)) => {
                        let _ = transport_tx.send(TransportEvent::Closed);
                        return;
                    }
                    Ok(Message::Ping(_) | Message::Pong(_) | Message::Frame(_)) => {}
                    Ok(Message::Text(_)) => {
                        let _ = transport_tx.send(TransportEvent::Failed(
                            "text frames are not supported".to_string(),
                        ));
                        return;
                    }
                    Err(error) => {
                        let _ = transport_tx.send(TransportEvent::Failed(error.to_string()));
                        return;
                    }
                }
            }
            let _ = transport_tx.send(TransportEvent::Closed);
        });

        let mut snapshot = SessionSnapshot {
            phase: SessionPhase::Connecting,
            server_url: Some(server_url),
            code: None,
            role: None,
        };

        match &request.mode {
            ConnectMode::Host => {
                snapshot.role = Some(PeerRole::Host);
                frame_tx
                    .send(ClientFrame::HostHello)
                    .map_err(|_| anyhow!("failed to queue HostHello"))?;
            }
            ConnectMode::Guest { code } => {
                snapshot.role = Some(PeerRole::Guest);
                snapshot.code = Some(code.as_str().to_string());
                frame_tx
                    .send(ClientFrame::Join { code: code.clone() })
                    .map_err(|_| anyhow!("failed to queue Join"))?;
            }
        }

        send_event(&event_tx, CoreEvent::SessionChanged(snapshot.clone()));

        Ok(Self {
            snapshot,
            frame_tx,
            transport_rx,
            pending_uploads: HashMap::new(),
            pending_offers: HashMap::new(),
            downloads: HashMap::new(),
        })
    }

    fn send(&self, frame: ClientFrame) -> Result<()> {
        self.frame_tx
            .send(frame)
            .map_err(|_| anyhow!("client transport is unavailable"))
    }

    async fn offer_file(&mut self, path: PathBuf, event_tx: &Sender<CoreEvent>) -> Result<()> {
        if self.snapshot.phase != SessionPhase::Ready {
            bail!("peer is not ready");
        }
        let metadata = tokio::fs::metadata(&path)
            .await
            .with_context(|| format!("failed to read metadata: {}", path.display()))?;
        if !metadata.is_file() {
            bail!("selected path is not a file");
        }
        if metadata.len() > MAX_FILE_SIZE_BYTES {
            bail!("file size exceeds {} bytes", MAX_FILE_SIZE_BYTES);
        }
        let name = file_name_from_path(&path)?.to_string();
        let offer = FileOffer {
            transfer_id: Uuid::new_v4(),
            name: name.clone(),
            size: metadata.len(),
        };
        self.pending_uploads.insert(
            offer.transfer_id,
            UploadPlan {
                path: path.clone(),
                name: name.clone(),
                size: metadata.len(),
            },
        );
        self.send(ClientFrame::FileOffer(offer.clone()))?;
        send_event(
            event_tx,
            CoreEvent::Info(format!("已发送文件请求：{} ({})", name, metadata.len())),
        );
        Ok(())
    }

    async fn accept_file(&mut self, transfer_id: TransferId, save_path: PathBuf) -> Result<()> {
        let offer = self
            .pending_offers
            .remove(&transfer_id)
            .ok_or_else(|| anyhow!("incoming file offer not found"))?;
        let file = File::create(&save_path)
            .await
            .with_context(|| format!("failed to create {}", save_path.display()))?;
        self.downloads.insert(
            transfer_id,
            DownloadState {
                file,
                name: offer.name,
                path: save_path,
                expected_size: offer.size,
                received: 0,
            },
        );
        self.send(ClientFrame::FileAccept { transfer_id })
    }

    fn reject_file(&mut self, transfer_id: TransferId) -> Result<()> {
        let offer = self
            .pending_offers
            .remove(&transfer_id)
            .ok_or_else(|| anyhow!("incoming file offer not found"))?;
        self.send(ClientFrame::FileReject {
            transfer_id,
            reason: format!("receiver declined {}", offer.name),
        })
    }
}

async fn handle_server_frame(
    active: &mut ActiveSession,
    frame: ServerFrame,
    event_tx: &Sender<CoreEvent>,
) -> Result<Option<DisconnectReason>> {
    match frame {
        ServerFrame::Hosted { code } => {
            active.snapshot.phase = SessionPhase::WaitingForPeer;
            active.snapshot.code = Some(code.as_str().to_string());
            active.snapshot.role = Some(PeerRole::Host);
            send_event(event_tx, CoreEvent::SessionChanged(active.snapshot.clone()));
        }
        ServerFrame::Joined { code, role } => {
            active.snapshot.phase = SessionPhase::WaitingForPeer;
            active.snapshot.code = Some(code.as_str().to_string());
            active.snapshot.role = Some(role);
            send_event(event_tx, CoreEvent::SessionChanged(active.snapshot.clone()));
        }
        ServerFrame::PeerReady { code } => {
            active.snapshot.phase = SessionPhase::Ready;
            active.snapshot.code = Some(code.as_str().to_string());
            send_event(event_tx, CoreEvent::SessionChanged(active.snapshot.clone()));
            send_event(event_tx, CoreEvent::Info("通道已连通".to_string()));
        }
        ServerFrame::Chat {
            from,
            text,
            sent_at_unix_ms,
        } => {
            send_event(
                event_tx,
                CoreEvent::ChatReceived(ChatMessage {
                    author: MessageAuthor::Remote(from),
                    text,
                    sent_at_unix_ms,
                }),
            );
        }
        ServerFrame::FileOffer { from, offer } => {
            active
                .pending_offers
                .insert(offer.transfer_id, offer.clone());
            send_event(event_tx, CoreEvent::IncomingFileOffer { from, offer });
        }
        ServerFrame::FileAccepted { transfer_id } => {
            let Some(plan) = active.pending_uploads.remove(&transfer_id) else {
                bail!("upload plan not found");
            };
            spawn_upload_task(active.frame_tx.clone(), event_tx.clone(), transfer_id, plan);
        }
        ServerFrame::FileRejected {
            transfer_id,
            reason,
        } => {
            if let Some(plan) = active.pending_uploads.remove(&transfer_id) {
                send_event(
                    event_tx,
                    CoreEvent::Info(format!("文件发送被拒绝：{}，{}", plan.name, reason)),
                );
            }
        }
        ServerFrame::FileChunk { chunk, .. } => {
            write_download_chunk(active, chunk, event_tx).await?;
        }
        ServerFrame::PeerLeft { reason } => {
            return Ok(Some(reason));
        }
        ServerFrame::Error { message } => {
            send_event(event_tx, CoreEvent::Error(message));
        }
        ServerFrame::Pong => {
            send_event(event_tx, CoreEvent::Info("服务器在线".to_string()));
        }
    }
    Ok(None)
}

async fn write_download_chunk(
    active: &mut ActiveSession,
    chunk: TransferChunk,
    event_tx: &Sender<CoreEvent>,
) -> Result<()> {
    let mut download = active
        .downloads
        .remove(&chunk.transfer_id)
        .ok_or_else(|| anyhow!("download state not found"))?;
    if chunk.offset != download.received {
        bail!("download chunk offset is out of order");
    }
    download
        .file
        .write_all(&chunk.data)
        .await
        .with_context(|| format!("failed to write {}", download.path.display()))?;
    download.received += chunk.data.len() as u64;

    let progress = TransferProgress {
        transfer_id: chunk.transfer_id,
        name: download.name.clone(),
        path: download.path.clone(),
        direction: TransferDirection::Download,
        transferred: download.received,
        total: download.expected_size,
    };
    send_event(event_tx, CoreEvent::TransferProgress(progress));

    if chunk.finished {
        download.file.flush().await?;
        send_event(
            event_tx,
            CoreEvent::TransferFinished {
                transfer_id: chunk.transfer_id,
                name: download.name,
                path: download.path,
                direction: TransferDirection::Download,
            },
        );
    } else {
        active.downloads.insert(chunk.transfer_id, download);
    }
    Ok(())
}

fn spawn_upload_task(
    frame_tx: mpsc::UnboundedSender<ClientFrame>,
    event_tx: Sender<CoreEvent>,
    transfer_id: TransferId,
    plan: UploadPlan,
) {
    tokio::spawn(async move {
        if let Err(error) = upload_file(frame_tx, event_tx.clone(), transfer_id, plan).await {
            send_event(&event_tx, CoreEvent::Error(error.to_string()));
        }
    });
}

async fn upload_file(
    frame_tx: mpsc::UnboundedSender<ClientFrame>,
    event_tx: Sender<CoreEvent>,
    transfer_id: TransferId,
    plan: UploadPlan,
) -> Result<()> {
    let mut file = File::open(&plan.path)
        .await
        .with_context(|| format!("failed to open {}", plan.path.display()))?;
    let mut offset = 0_u64;
    let mut buffer = vec![0_u8; FILE_CHUNK_SIZE];

    loop {
        let read = file.read(&mut buffer).await?;
        let finished = read == 0 || offset + read as u64 == plan.size;
        let data = buffer[..read].to_vec();
        frame_tx
            .send(ClientFrame::FileChunk(TransferChunk {
                transfer_id,
                offset,
                data,
                finished,
            }))
            .map_err(|_| anyhow!("transport closed while uploading file"))?;
        offset += read as u64;

        send_event(
            &event_tx,
            CoreEvent::TransferProgress(TransferProgress {
                transfer_id,
                name: plan.name.clone(),
                path: plan.path.clone(),
                direction: TransferDirection::Upload,
                transferred: offset,
                total: plan.size,
            }),
        );

        if finished {
            send_event(
                &event_tx,
                CoreEvent::TransferFinished {
                    transfer_id,
                    name: plan.name,
                    path: plan.path,
                    direction: TransferDirection::Upload,
                },
            );
            break;
        }
    }

    Ok(())
}

fn normalize_server_url(raw: &str) -> String {
    let trimmed = raw.trim();
    if trimmed.starts_with("ws://") || trimmed.starts_with("wss://") {
        trimmed.to_string()
    } else {
        format!("ws://{trimmed}")
    }
}

fn unix_ms_now() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|duration| duration.as_millis() as u64)
        .unwrap_or_default()
}

fn file_name_from_path(path: &Path) -> Result<&str> {
    path.file_name()
        .and_then(|name| name.to_str())
        .filter(|name| !name.trim().is_empty())
        .ok_or_else(|| anyhow!("invalid file name"))
}

#[derive(Debug)]
struct UploadPlan {
    path: PathBuf,
    name: String,
    size: u64,
}

#[derive(Debug)]
struct DownloadState {
    file: File,
    name: String,
    path: PathBuf,
    expected_size: u64,
    received: u64,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn normalize_server_url_keeps_scheme() {
        assert_eq!(
            normalize_server_url("ws://127.0.0.1:9000"),
            "ws://127.0.0.1:9000"
        );
        assert_eq!(
            normalize_server_url("127.0.0.1:9000"),
            "ws://127.0.0.1:9000"
        );
    }

    #[test]
    fn file_name_requires_real_name() {
        assert!(file_name_from_path(Path::new("demo.txt")).is_ok());
        assert!(file_name_from_path(Path::new("")).is_err());
    }
}
