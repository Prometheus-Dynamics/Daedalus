//! Request waiters and reconnect resend entries. Synchronous `Client::call` paths reuse a
//! per-thread oneshot slot instead of allocating an `mpsc::channel` per request.

use std::cell::RefCell;
use std::sync::mpsc::Sender;
use std::sync::{Arc, Condvar, Mutex};

use daedalus_wire::codec::Writer;
use daedalus_wire::service::{ClientMsg, Op, OpRef, RunId};
use daedalus_wire::{Schema, WireError};

use crate::connect::Answer;

/// Reusable oneshot slot for synchronous request-reply calls.
pub(crate) struct CallSlot {
    done: Mutex<Option<Answer>>,
    cv: Condvar,
}

impl CallSlot {
    fn new() -> CallSlot {
        CallSlot {
            done: Mutex::new(None),
            cv: Condvar::new(),
        }
    }

    pub(crate) fn wait(&self) -> Answer {
        let mut guard = self.done.lock().unwrap_or_else(|p| p.into_inner());
        loop {
            if let Some(answer) = guard.take() {
                return answer;
            }
            guard = self.cv.wait(guard).unwrap_or_else(|p| p.into_inner());
        }
    }

    fn deliver(&self, answer: Answer) {
        let mut guard = self.done.lock().unwrap_or_else(|p| p.into_inner());
        *guard = Some(answer);
        self.cv.notify_one();
    }
}

thread_local! {
    /// Two slots per calling thread so an immediate back-to-back call can reuse slot 1 while the
    /// reader thread finishes dropping its `Arc` on slot 0.
    static CALL_SLOTS: RefCell<[Option<Arc<CallSlot>>; 2]> = const { RefCell::new([None, None]) };
}

pub(crate) fn take_slot() -> Arc<CallSlot> {
    CALL_SLOTS.with(|cache| {
        let mut slots = cache.borrow_mut();
        for entry in slots.iter_mut() {
            if let Some(slot) = entry.as_ref()
                && Arc::strong_count(slot) == 1
                && let Some(slot) = entry.take()
            {
                return slot;
            }
        }
        Arc::new(CallSlot::new())
    })
}

pub(crate) fn return_slot(slot: Arc<CallSlot>) {
    CALL_SLOTS.with(|cache| {
        let mut slots = cache.borrow_mut();
        for entry in slots.iter_mut() {
            if entry.is_none() {
                *entry = Some(slot);
                return;
            }
        }
    });
}

/// How an in-flight request receives its answer.
pub(crate) enum ReplyTarget {
    Channel(Sender<Answer>),
    Slot(Arc<CallSlot>),
}

impl ReplyTarget {
    pub(crate) fn deliver(self, answer: Answer) {
        match self {
            ReplyTarget::Channel(tx) => {
                let _ = tx.send(answer);
            }
            ReplyTarget::Slot(slot) => slot.deliver(answer),
        }
    }
}

const PORT_INLINE: usize = 32;

/// Short port name kept inline so idempotent `Peek` resend metadata allocates nothing.
#[derive(Clone)]
pub(crate) enum InlinePort {
    Inline { bytes: [u8; PORT_INLINE], len: u8 },
    Owned(String),
}

impl InlinePort {
    pub(crate) fn new(text: &str) -> InlinePort {
        if text.len() <= PORT_INLINE {
            let mut bytes = [0u8; PORT_INLINE];
            bytes[..text.len()].copy_from_slice(text.as_bytes());
            InlinePort::Inline {
                bytes,
                len: text.len() as u8,
            }
        } else {
            InlinePort::Owned(text.to_owned())
        }
    }

    pub(crate) fn as_str(&self) -> &str {
        match self {
            InlinePort::Inline { bytes, len } => {
                core::str::from_utf8(&bytes[..usize::from(*len)]).unwrap_or("")
            }
            InlinePort::Owned(text) => text,
        }
    }
}

#[derive(Clone)]
pub(crate) enum ResendOp {
    Peek { run: RunId, port: InlinePort },
    Owned(Op),
}

/// An idempotent request kept so it can be sent again after a reconnect.
#[derive(Clone)]
pub(crate) struct Resend {
    pub(crate) id: u64,
    pub(crate) session: Arc<str>,
    pub(crate) op: ResendOp,
}

impl Resend {
    pub(crate) fn encode_into(&self, out: &mut Writer, codecs: &Schema) -> Result<(), WireError> {
        match &self.op {
            ResendOp::Peek { run, port } => {
                let op = OpRef::Peek {
                    run: *run,
                    port: port.as_str(),
                };
                ClientMsg::encode_request_ref_into(self.id, &self.session, &op, out, codecs)
            }
            ResendOp::Owned(op) => {
                ClientMsg::encode_request_into(self.id, &self.session, op, out, codecs)
            }
        }
    }
}

/// A request waiting for its answer.
pub(crate) struct Waiter {
    pub(crate) answer: Option<ReplyTarget>,
    /// Kept for a request that may be sent again.
    pub(crate) resend: Option<Resend>,
    /// The client watch this request subscribes.
    pub(crate) watch: Option<u64>,
}
