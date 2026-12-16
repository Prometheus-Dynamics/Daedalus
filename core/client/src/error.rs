//! Client call errors.

use std::fmt;
use std::io;
use std::net::SocketAddr;

use daedalus_wire::WireError;
use daedalus_wire::service::ServiceError;

/// Why a call failed.
#[derive(Debug)]
pub enum ClientError {
    /// There is no connection. Nothing was sent.
    Disconnected,
    /// The connection dropped after the request was written and before its answer arrived. The
    /// server may or may not have acted on it, and the client did not send it again.
    UnknownDelivery,
    /// The server refused the request.
    Service(ServiceError),
    /// The server speaks another protocol version or layout.
    Refused(WireError),
    /// A message could not be encoded or decoded.
    Wire(WireError),
    /// A request larger than the server reads.
    TooLarge {
        len: usize,
        cap: u32,
    },
    Io(io::Error),
    /// A TCP address that is not on the loopback interface.
    NotLoopback(SocketAddr),
    /// A session name that is empty or over the bound.
    BadSession(usize),
    /// The server answered with a reply that does not belong to the op.
    Unexpected {
        op: &'static str,
        reply: String,
    },
}

impl fmt::Display for ClientError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            ClientError::Disconnected => f.write_str("disconnected"),
            ClientError::UnknownDelivery => {
                f.write_str("unknown_delivery: the connection dropped before the answer")
            }
            ClientError::Service(error) => error.fmt(f),
            ClientError::Refused(error) => write!(f, "the server was refused: {error}"),
            ClientError::Wire(error) => error.fmt(f),
            ClientError::TooLarge { len, cap } => {
                write!(
                    f,
                    "a request of {len} bytes is over the server's cap of {cap}"
                )
            }
            ClientError::Io(error) => error.fmt(f),
            ClientError::NotLoopback(addr) => write!(f, "{addr} is not a loopback address"),
            ClientError::BadSession(len) => {
                write!(f, "a session name of {len} bytes is empty or too long")
            }
            ClientError::Unexpected { op, reply } => {
                write!(f, "{op} was answered with {reply}")
            }
        }
    }
}

impl std::error::Error for ClientError {}
