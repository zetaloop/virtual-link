use rand::Rng as _;
use serde::{Deserialize, Serialize};
use thiserror::Error;
use uuid::Uuid;

pub const ROOM_CODE_LEN: usize = 6;
pub const FILE_CHUNK_SIZE: usize = 64 * 1024;
pub const MAX_FILE_SIZE_BYTES: u64 = 64 * 1024 * 1024;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum PeerRole {
    Host,
    Guest,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum DisconnectReason {
    ClosedByPeer,
    InvalidCode,
    RoomExpired,
    RoomFull,
    ServerShutdown,
    ProtocolError,
    TransportError,
}

#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct RoomCode(String);

impl RoomCode {
    pub fn new(value: impl Into<String>) -> Result<Self, ProtocolError> {
        let value = value.into();
        let is_valid =
            value.len() == ROOM_CODE_LEN && value.bytes().all(|byte| byte.is_ascii_digit());
        if is_valid {
            Ok(Self(value))
        } else {
            Err(ProtocolError::InvalidRoomCode)
        }
    }

    pub fn random() -> Self {
        let mut rng = rand::rng();
        let mut code = String::with_capacity(ROOM_CODE_LEN);
        for _ in 0..ROOM_CODE_LEN {
            let digit = rng.random_range(0..10);
            code.push(char::from(b'0' + digit as u8));
        }
        Self(code)
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }

    pub fn into_inner(self) -> String {
        self.0
    }
}

impl std::fmt::Display for RoomCode {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.as_str())
    }
}

pub type TransferId = Uuid;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct FileOffer {
    pub transfer_id: TransferId,
    pub name: String,
    pub size: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TransferChunk {
    pub transfer_id: TransferId,
    pub offset: u64,
    pub data: Vec<u8>,
    pub finished: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum ClientFrame {
    HostHello,
    Join {
        code: RoomCode,
    },
    Chat {
        text: String,
    },
    FileOffer(FileOffer),
    FileAccept {
        transfer_id: TransferId,
    },
    FileReject {
        transfer_id: TransferId,
        reason: String,
    },
    FileChunk(TransferChunk),
    Disconnect,
    Ping,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum ServerFrame {
    Hosted {
        code: RoomCode,
    },
    Joined {
        code: RoomCode,
        role: PeerRole,
    },
    PeerReady {
        code: RoomCode,
    },
    Chat {
        from: PeerRole,
        text: String,
        sent_at_unix_ms: u64,
    },
    FileOffer {
        from: PeerRole,
        offer: FileOffer,
    },
    FileAccepted {
        transfer_id: TransferId,
    },
    FileRejected {
        transfer_id: TransferId,
        reason: String,
    },
    FileChunk {
        from: PeerRole,
        chunk: TransferChunk,
    },
    PeerLeft {
        reason: DisconnectReason,
    },
    Error {
        message: String,
    },
    Pong,
}

#[derive(Debug, Error, Clone, PartialEq, Eq)]
pub enum ProtocolError {
    #[error("invalid room code")]
    InvalidRoomCode,
    #[error("encode failed: {0}")]
    Encode(String),
    #[error("decode failed: {0}")]
    Decode(String),
}

pub fn encode_client_frame(frame: &ClientFrame) -> Result<Vec<u8>, ProtocolError> {
    bincode::serde::encode_to_vec(frame, bincode::config::standard())
        .map_err(|error| ProtocolError::Encode(error.to_string()))
}

pub fn encode_server_frame(frame: &ServerFrame) -> Result<Vec<u8>, ProtocolError> {
    bincode::serde::encode_to_vec(frame, bincode::config::standard())
        .map_err(|error| ProtocolError::Encode(error.to_string()))
}

pub fn decode_client_frame(bytes: &[u8]) -> Result<ClientFrame, ProtocolError> {
    let (frame, _) = bincode::serde::decode_from_slice(bytes, bincode::config::standard())
        .map_err(|error| ProtocolError::Decode(error.to_string()))?;
    Ok(frame)
}

pub fn decode_server_frame(bytes: &[u8]) -> Result<ServerFrame, ProtocolError> {
    let (frame, _) = bincode::serde::decode_from_slice(bytes, bincode::config::standard())
        .map_err(|error| ProtocolError::Decode(error.to_string()))?;
    Ok(frame)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn room_code_requires_six_digits() {
        assert!(RoomCode::new("123456").is_ok());
        assert!(RoomCode::new("12345").is_err());
        assert!(RoomCode::new("12345a").is_err());
    }

    #[test]
    fn random_room_code_is_valid() {
        let code = RoomCode::random();
        assert_eq!(code.as_str().len(), ROOM_CODE_LEN);
        assert!(code.as_str().bytes().all(|byte| byte.is_ascii_digit()));
    }

    #[test]
    fn client_frame_round_trip() {
        let frame = ClientFrame::Join {
            code: RoomCode::new("123456").expect("room code"),
        };
        let bytes = encode_client_frame(&frame).expect("encoded");
        let decoded = decode_client_frame(&bytes).expect("decoded");
        assert_eq!(decoded, frame);
    }

    #[test]
    fn server_frame_round_trip() {
        let frame = ServerFrame::FileOffer {
            from: PeerRole::Host,
            offer: FileOffer {
                transfer_id: Uuid::nil(),
                name: "demo.txt".to_string(),
                size: 128,
            },
        };
        let bytes = encode_server_frame(&frame).expect("encoded");
        let decoded = decode_server_frame(&bytes).expect("decoded");
        assert_eq!(decoded, frame);
    }
}
