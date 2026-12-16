//! A request read in place: what a server serves on every tick (feed, step, take) keeps its names
//! as slices of the packet it was read from, so serving it copies nothing. Every other op is
//! decoded as it always was, into an owned [`Op`].

use crate::Schema;
use crate::WireError;
use crate::codec::{Reader, Writer};

use super::{ClientMsg, Op, OpKind, Request, RunId, SESSION_CAP, ServiceHello, TypedValue, kind};

/// A request whose names point into the packet it was read from.
#[derive(Clone, Debug, PartialEq)]
pub struct RequestRef<'a> {
    pub id: u64,
    pub session: &'a str,
    pub op: OpRef<'a>,
}

/// The ops a client sends on every tick, read in place, and every other op, owned.
#[derive(Clone, Debug, PartialEq)]
pub enum OpRef<'a> {
    Feed {
        run: RunId,
        port: &'a str,
        value: TypedValue,
    },
    Step {
        run: RunId,
        count: u32,
    },
    Take {
        run: RunId,
        port: &'a str,
    },
    Peek {
        run: RunId,
        port: &'a str,
    },
    TapRead {
        run: RunId,
        node: u32,
        port: &'a str,
    },
    PushChannel {
        topic: &'a str,
        peer: &'a str,
        type_expr: &'a str,
        value: TypedValue,
    },
    ReadChannel {
        topic: &'a str,
        peer: &'a str,
    },
    Owned(Op),
}

impl OpRef<'_> {
    pub fn kind(&self) -> OpKind {
        match self {
            OpRef::Feed { .. } => OpKind::Feed,
            OpRef::Step { .. } => OpKind::Step,
            OpRef::Take { .. } => OpKind::Take,
            OpRef::Peek { .. } => OpKind::Peek,
            OpRef::TapRead { .. } => OpKind::TapRead,
            OpRef::PushChannel { .. } => OpKind::PushChannel,
            OpRef::ReadChannel { .. } => OpKind::ReadChannel,
            OpRef::Owned(op) => op.kind(),
        }
    }

    pub(crate) fn encode(&self, out: &mut Writer, codecs: &Schema) -> Result<(), WireError> {
        match self {
            OpRef::Feed { run, port, value } => {
                out.u8(OpKind::Feed as u8);
                out.u64(*run);
                out.str(port)?;
                value.encode(out, codecs)?;
            }
            OpRef::Step { run, count } => {
                out.u8(OpKind::Step as u8);
                out.u64(*run);
                out.u32(*count);
            }
            OpRef::Take { run, port } => {
                out.u8(OpKind::Take as u8);
                out.u64(*run);
                out.str(port)?;
            }
            OpRef::Peek { run, port } => {
                out.u8(OpKind::Peek as u8);
                out.u64(*run);
                out.str(port)?;
            }
            OpRef::TapRead { run, node, port } => {
                out.u8(OpKind::TapRead as u8);
                out.u64(*run);
                out.u32(*node);
                out.str(port)?;
            }
            OpRef::PushChannel {
                topic,
                peer,
                type_expr,
                value,
            } => {
                out.u8(OpKind::PushChannel as u8);
                out.str(topic)?;
                out.str(peer)?;
                out.str(type_expr)?;
                value.encode(out, codecs)?;
            }
            OpRef::ReadChannel { topic, peer } => {
                out.u8(OpKind::ReadChannel as u8);
                out.str(topic)?;
                out.str(peer)?;
            }
            OpRef::Owned(op) => op.encode(out, codecs)?,
        }
        Ok(())
    }
}

impl RequestRef<'_> {
    /// The same request, owned.
    pub fn to_owned(&self) -> Request {
        let op = match &self.op {
            OpRef::Feed { run, port, value } => Op::Feed {
                run: *run,
                port: (*port).to_owned(),
                value: value.clone(),
            },
            OpRef::Step { run, count } => Op::Step {
                run: *run,
                count: *count,
            },
            OpRef::Take { run, port } => Op::Take {
                run: *run,
                port: (*port).to_owned(),
            },
            OpRef::Peek { run, port } => Op::Peek {
                run: *run,
                port: (*port).to_owned(),
            },
            OpRef::TapRead { run, node, port } => Op::TapRead {
                run: *run,
                node: *node,
                port: (*port).to_owned(),
            },
            OpRef::PushChannel {
                topic,
                peer,
                type_expr,
                value,
            } => Op::PushChannel {
                topic: (*topic).to_owned(),
                peer: (*peer).to_owned(),
                type_expr: (*type_expr).to_owned(),
                value: value.clone(),
            },
            OpRef::ReadChannel { topic, peer } => Op::ReadChannel {
                topic: (*topic).to_owned(),
                peer: (*peer).to_owned(),
            },
            OpRef::Owned(op) => op.clone(),
        };
        Request {
            id: self.id,
            session: self.session.to_owned(),
            op,
        }
    }
}

/// A client's message, with a request read in place.
#[derive(Clone, Debug, PartialEq)]
pub enum ClientMsgRef<'a> {
    Hello(ServiceHello),
    Request(RequestRef<'a>),
}

impl ClientMsg {
    /// Reads a message as [`ClientMsg::decode`] does, keeping a feed's, step's, take's or peek's
    /// names in `body`. Nothing is served until the whole request has been read, so a request that
    /// fails to decode changes nothing.
    pub fn decode_ref<'a>(body: &'a [u8], codecs: &Schema) -> Result<ClientMsgRef<'a>, WireError> {
        let mut input = Reader::new(body);
        match input.u8()? {
            kind::CLIENT_HELLO => Ok(ClientMsgRef::Hello(ServiceHello::decode(&mut input)?)),
            kind::REQUEST => {
                let id = input.u64()?;
                let session = input.str_ref()?;
                if session.len() > SESSION_CAP {
                    return Err(WireError::TooLong(session.len()));
                }
                let op = match OpKind::from_byte(input.peek_u8()?)? {
                    OpKind::Feed => {
                        input.u8()?;
                        OpRef::Feed {
                            run: input.u64()?,
                            port: input.str_ref()?,
                            value: TypedValue::decode(&mut input, codecs)?,
                        }
                    }
                    OpKind::Step => {
                        input.u8()?;
                        OpRef::Step {
                            run: input.u64()?,
                            count: input.u32()?,
                        }
                    }
                    OpKind::Take => {
                        input.u8()?;
                        OpRef::Take {
                            run: input.u64()?,
                            port: input.str_ref()?,
                        }
                    }
                    OpKind::Peek => {
                        input.u8()?;
                        OpRef::Peek {
                            run: input.u64()?,
                            port: input.str_ref()?,
                        }
                    }
                    OpKind::TapRead => {
                        input.u8()?;
                        OpRef::TapRead {
                            run: input.u64()?,
                            node: input.u32()?,
                            port: input.str_ref()?,
                        }
                    }
                    OpKind::PushChannel => {
                        input.u8()?;
                        OpRef::PushChannel {
                            topic: input.str_ref()?,
                            peer: input.str_ref()?,
                            type_expr: input.str_ref()?,
                            value: TypedValue::decode(&mut input, codecs)?,
                        }
                    }
                    OpKind::ReadChannel => {
                        input.u8()?;
                        OpRef::ReadChannel {
                            topic: input.str_ref()?,
                            peer: input.str_ref()?,
                        }
                    }
                    _ => OpRef::Owned(Op::decode(&mut input, codecs)?),
                };
                // What is left is fields from a later version, at the end of the message.
                Ok(ClientMsgRef::Request(RequestRef { id, session, op }))
            }
            other => Err(WireError::UnknownKind(other)),
        }
    }
}
