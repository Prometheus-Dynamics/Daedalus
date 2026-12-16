//! Feed, step and take. A host owns one loaded graph and one port table for it.

use core::fmt;

use daedalus_runner::{RunError, Runner, TickReport};
use daedalus_types::{TypeExpr, TypeIndex, TypeKey, Typed};
use daedalus_value::{DropReason, Value};

use crate::label::Label;
use crate::ports::{Dir, Ports};

/// A type as a port names it: a scalar's or an opaque type's key, and for a type made of others
/// its expression in lower case with everything but letters and digits as `_`.
pub(crate) fn write_type_text(expr: &TypeExpr, out: &mut impl fmt::Write) -> fmt::Result {
    struct Plain<'a, W>(&'a mut W);
    impl<W: fmt::Write> fmt::Write for Plain<'_, W> {
        fn write_str(&mut self, text: &str) -> fmt::Result {
            for c in text.chars() {
                let c = c.to_ascii_lowercase();
                self.0
                    .write_char(if c.is_ascii_alphanumeric() { c } else { '_' })?;
            }
            Ok(())
        }
    }
    match expr {
        TypeExpr::Scalar(scalar) => out.write_str(scalar.key().as_str()),
        TypeExpr::Opaque(key) => out.write_str(key.as_str()),
        other => fmt::Write::write_fmt(&mut Plain(out), format_args!("{other:?}")),
    }
}

/// Whether `expr` is the type a port names as `text`. Nothing is allocated.
fn type_is(expr: &TypeExpr, text: &str) -> bool {
    struct Rest<'a>(&'a str);
    impl fmt::Write for Rest<'_> {
        fn write_str(&mut self, text: &str) -> fmt::Result {
            self.0 = self.0.strip_prefix(text).ok_or(fmt::Error)?;
            Ok(())
        }
    }
    let mut rest = Rest(text);
    write_type_text(expr, &mut rest).is_ok() && rest.0.is_empty()
}

/// As much of a type's text as an error's label holds.
struct TextLabel {
    len: usize,
    bytes: [u8; 64],
}

impl Default for TextLabel {
    fn default() -> TextLabel {
        TextLabel {
            len: 0,
            bytes: [0; 64],
        }
    }
}

impl TextLabel {
    fn as_str(&self) -> &str {
        core::str::from_utf8(&self.bytes[..self.len]).unwrap_or("")
    }
}

impl fmt::Write for TextLabel {
    fn write_str(&mut self, text: &str) -> fmt::Result {
        for byte in text.bytes().filter(u8::is_ascii) {
            if let Some(slot) = self.bytes.get_mut(self.len) {
                *slot = byte;
                self.len += 1;
            }
        }
        Ok(())
    }
}

/// What a feed did.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct FeedOutcome {
    /// How many consumer steps were woken. A feed never runs a tick.
    pub woke: u32,
    /// Why a value was given up under the port's policy, if one was.
    pub dropped: Option<DropReason>,
}

/// An input port a feed has found: its place in the port table and what it is.
#[derive(Clone, Copy)]
pub(crate) struct InputAt<'a> {
    pub(crate) index: usize,
    pub(crate) spec: &'a crate::ports::PortSpec<'a>,
}

/// One edge, as an error names it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct EdgeName {
    pub(crate) from: Label,
    pub(crate) to: Label,
    pub(crate) depth: u32,
    pub(crate) policy: Label,
}

/// Why a host call was refused. Every variant that involves a port names it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum HostError {
    UnknownPort {
        port: Label,
    },
    NotAnInput {
        port: Label,
    },
    NotAnOutput {
        port: Label,
    },
    /// The value's type is not the port's. Both keys are named; `found` is empty when the host has
    /// no key for the index it was given.
    TypeMismatch {
        port: Label,
        expected: Label,
        found_index: u32,
        found: Label,
    },
    /// The value is not a typed payload, so it can't come out as a Rust type.
    NotTyped {
        port: Label,
    },
    /// A Rust value was fed to a port of another type. `expected` is the port's type and `fed`
    /// the type of the value, each as a port names its type.
    FedType {
        port: Label,
        expected: Label,
        fed: Label,
    },
    /// The payload is typed, but not as the Rust type the caller asked for.
    WrongRustType {
        port: Label,
    },
    /// The input's queue is full.
    Full {
        port: Label,
    },
    /// A typed payload was fed as a plain value. Feed it with the typed feed.
    Untyped {
        port: Label,
    },
    /// The type's serializer refused the value.
    Refused {
        port: Label,
        key: Label,
    },
    /// An edge's queue was full when its producer sent a value, and its policy gives none up.
    /// `from` and `to` are the two ends, each a node and its port (`host.<port>` for the host),
    /// `depth` is how many values the queue holds, and `policy` is the edge's policy.
    EdgeFull {
        from: Label,
        to: Label,
        depth: u32,
        policy: Label,
    },
    /// The graph refused the tick.
    Run(RunError),
}

impl fmt::Display for HostError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            HostError::UnknownPort { port } => write!(f, "no port named {port}"),
            HostError::NotAnInput { port } => write!(f, "port {port} is an output, not an input"),
            HostError::NotAnOutput { port } => write!(f, "port {port} is an input, not an output"),
            HostError::TypeMismatch {
                port,
                expected,
                found_index,
                found,
            } => write!(
                f,
                "port {port} expects type {expected}, got type {found} (index {found_index})"
            ),
            HostError::NotTyped { port } => write!(f, "port {port} holds no typed payload"),
            HostError::FedType {
                port,
                expected,
                fed,
            } => write!(f, "port {port} takes `{expected}`, and was fed `{fed}`"),
            HostError::WrongRustType { port } => {
                write!(f, "port {port} holds a payload of another Rust type")
            }
            HostError::Full { port } => write!(f, "port {port} is full"),
            HostError::Untyped { port } => write!(f, "port {port} needs the typed feed"),
            HostError::Refused { port, key } => {
                write!(f, "port {port} refused a value of type {key}")
            }
            HostError::EdgeFull {
                from,
                to,
                depth,
                policy,
            } => write!(
                f,
                "the edge from {from} to {to} is full: it holds {depth} and its policy is \
                 {policy}, so the reader is not keeping up; give the edge a policy that drops \
                 (latest_only, per_tick, or bounded with drop_oldest) or one that blocks"
            ),
            HostError::Run(error) => write!(f, "the run was refused: {error:?}"),
        }
    }
}

/// One loaded graph, its ports, and the key of each type index.
pub struct Host<'a> {
    pub(crate) runner: Runner<'a>,
    pub(crate) ports: Ports<'a>,
    pub(crate) types: &'a [TypeKey],
    /// One per port once a host sets a policy, or from the start when an input's edge policy can
    /// give a value up. Empty means every port takes every value.
    pub(crate) inbound: std::vec::Vec<crate::inbound::Inbound>,
    /// What each edge's slot is called, sorted by slot, for a plan a loader laid out: an
    /// overflow names its edge with it. Empty for a host made over a bare runner.
    pub(crate) edge_names: std::vec::Vec<(u32, EdgeName)>,
    pub(crate) now_ns: u64,
    /// The input slots whose values are context, not work: held or shared inputs. A feed there
    /// replaces the value and wakes nothing. Other inputs whose slot keeps its value (one with
    /// several readers) are work.
    pub(crate) context: std::vec::Vec<u32>,
    /// The inputs whose slot keeps a value that is work, each its slot and that slot's version
    /// when the last tick ran: such a value waits until a tick has run since it came. Empty for
    /// most graphs, so a tick does nothing for it.
    pub(crate) ticked: std::vec::Vec<(u32, u32)>,
    /// The buffers of a runner this host owns. Declared last, so it is dropped after `runner`.
    #[cfg(feature = "std")]
    pub(crate) owned: Option<daedalus_runner::owned_run::RunBuffers>,
}

impl<'a> Host<'a> {
    /// A host over `runner`. `types[i]` is the key of type index `i`, for error messages.
    /// An input whose slot keeps its value (`SlotKind::Held`) is context. A host a plan loads
    /// takes each input's own policy instead.
    pub fn new(runner: Runner<'a>, ports: Ports<'a>, types: &'a [TypeKey]) -> Host<'a> {
        let context = (0..ports.len())
            .filter_map(|at| ports.at(at))
            .filter(|spec| spec.dir == Dir::Input && runner.is_held(spec.slot))
            .map(|spec| spec.slot)
            .collect();
        // A slot whose edge policy can give a value up counts it against its port, so the ports
        // get their entries now, and a feed never sizes them.
        let pressured = (0..ports.len()).filter_map(|at| ports.at(at)).any(|spec| {
            spec.dir == Dir::Input
                && !runner.is_held(spec.slot)
                && runner
                    .queue(spec.slot)
                    .is_some_and(|queue| queue.pressure != daedalus_value::Pressure::BufferAll)
        });
        let inbound = if pressured {
            std::vec![crate::inbound::Inbound::default(); ports.len()]
        } else {
            std::vec::Vec::new()
        };
        Host {
            runner,
            ports,
            types,
            inbound,
            now_ns: 0,
            context,
            ticked: std::vec::Vec::new(),
            edge_names: std::vec::Vec::new(),
            #[cfg(feature = "std")]
            owned: None,
        }
    }

    /// The label for a type index, or an empty label when the host has no key for it.
    fn key_label(&self, index: TypeIndex) -> Label {
        self.types
            .get(index.0 as usize)
            .map_or(Label::new(""), |key| Label::new(key.as_str()))
    }

    fn mismatch(&self, port: &str, expected: TypeIndex, found: TypeIndex) -> HostError {
        HostError::TypeMismatch {
            port: Label::new(port),
            expected: self.key_label(expected),
            found_index: found.0,
            found: self.key_label(found),
        }
    }

    pub(crate) fn input(&self, name: &str) -> Result<&'a crate::ports::PortSpec<'a>, HostError> {
        self.input_at(name).map(|at| at.spec)
    }

    /// Finds the input port `name`, once: a feed looks its port up here and passes what it found
    /// down, so the name is searched for one time however many rules the value meets.
    pub(crate) fn input_at(&self, name: &str) -> Result<InputAt<'a>, HostError> {
        let found = self
            .ports
            .index_of(name)
            .and_then(|index| Some((index, self.ports.at(index)?)));
        let Some((index, spec)) = found else {
            return Err(HostError::UnknownPort {
                port: Label::new(name),
            });
        };
        match spec.dir {
            Dir::Input => Ok(InputAt { index, spec }),
            Dir::Output => Err(HostError::NotAnInput {
                port: Label::new(name),
            }),
        }
    }

    pub(crate) fn output(&self, name: &str) -> Result<&'a crate::ports::PortSpec<'a>, HostError> {
        let spec = self.ports.find(name).ok_or(HostError::UnknownPort {
            port: Label::new(name),
        })?;
        match spec.dir {
            Dir::Output => Ok(spec),
            Dir::Input => Err(HostError::NotAnOutput {
                port: Label::new(name),
            }),
        }
    }

    pub(crate) fn wake_consumers(&mut self, wake: &[u32]) -> u32 {
        for &step in wake {
            self.runner.wake(step);
        }
        wake.len() as u32
    }

    /// Stores `value` in the input port `name`, and wakes its consumers. It never runs a tick.
    pub fn feed(&mut self, name: &str, value: Value) -> Result<FeedOutcome, HostError> {
        let at = self.input_at(name)?;
        self.feed_at(name, at, value)
    }

    /// [`Host::feed`] for a port already found.
    pub(crate) fn feed_at(
        &mut self,
        name: &str,
        at: InputAt<'a>,
        value: Value,
    ) -> Result<FeedOutcome, HostError> {
        if value.ty != at.spec.ty {
            return Err(self.mismatch(name, at.spec.ty, value.ty));
        }
        self.feed_by(name, at, |runner, spec| runner.feed_value(spec.slot, value))
    }

    /// Stores up to 16 bytes of plain data in the input port `name`, in place, with the port's own
    /// type and memory space: a number goes in as its little-endian bytes. Nothing is allocated.
    /// More than 16 bytes are refused as [`HostError::Refused`].
    pub fn feed_inline(&mut self, name: &str, bytes: &[u8]) -> Result<FeedOutcome, HostError> {
        let at = self.input_at(name)?;
        let spec = at.spec;
        let inline = daedalus_value::InlineBytes::from_slice(bytes).ok_or(HostError::Refused {
            port: Label::new(name),
            key: Label::new(spec.key.as_str()),
        })?;
        let value = Value {
            ty: spec.ty,
            space: spec.space,
            owner: daedalus_value::Owner::Inline(inline),
        };
        self.feed_at(name, at, value)
    }

    /// The graph's host ports, sorted by name: what each is called, which way it goes, and
    /// the key of its type. A port's position here is its index.
    pub fn ports(&self) -> Ports<'a> {
        self.ports
    }

    /// Stores a run of bytes in the input port `name`, shared and not copied, with the port's
    /// own type and memory space. For a port whose values are bytes.
    #[cfg(feature = "std")]
    pub fn feed_shared(
        &mut self,
        name: &str,
        bytes: std::sync::Arc<[u8]>,
    ) -> Result<FeedOutcome, HostError> {
        let at = self.input_at(name)?;
        let spec = at.spec;
        let value = Value {
            ty: spec.ty,
            space: spec.space,
            owner: daedalus_value::Owner::Shared(bytes),
        };
        self.feed_at(name, at, value)
    }

    /// Stores bytes a plugin handed over in the input port `name`. The handle's count moves into the
    /// port, so the bytes are read where the plugin put them, and nothing is copied.
    #[cfg(feature = "std")]
    pub fn feed_handed(
        &mut self,
        name: &str,
        bytes: daedalus_abi::SharedBytes,
    ) -> Result<FeedOutcome, HostError> {
        let at = self.input_at(name)?;
        let spec = at.spec;
        let value = Value {
            ty: spec.ty,
            space: spec.space,
            owner: daedalus_value::Owner::Handed(bytes),
        };
        self.feed_at(name, at, value)
    }

    /// Stores a value owned through `handle` in the input port `name`, with the port's own type
    /// and memory space (`Value::foreign`). The handle's reference moves into the port; the value
    /// can be handed to a plugin's node as it is, where the plugin backend lists its type
    /// (`PluginBackend::with_foreign`).
    #[cfg(feature = "std")]
    pub fn feed_foreign(
        &mut self,
        name: &str,
        handle: daedalus_abi::ForeignHandle,
    ) -> Result<FeedOutcome, HostError> {
        let at = self.input_at(name)?;
        let spec = at.spec;
        let value = Value::foreign(spec.ty, spec.space, handle);
        self.feed_at(name, at, value)
    }

    /// Stores a typed payload in the input port `name`, and wakes its consumers. The value's
    /// type has to be the port's: a value of another type is refused, naming the port, the type
    /// it takes and the type that was fed, and nothing is stored.
    pub fn feed_typed<T: Typed + Send + Sync + 'static>(
        &mut self,
        name: &str,
        value: std::sync::Arc<T>,
    ) -> Result<FeedOutcome, HostError> {
        let at = self.input_at(name)?;
        // A type with a key of its own is that key, whatever it is made of; one without is
        // compared by what it is made of, as a port of such a type is named.
        let key = at.spec.key.as_str();
        let named = !T::STRUCTURAL && T::KEY.as_str() == key;
        if !named && !type_is(&T::EXPR, key) {
            let mut fed = TextLabel::default();
            let _ = if T::STRUCTURAL {
                write_type_text(&T::EXPR, &mut fed)
            } else {
                fmt::Write::write_str(&mut fed, T::KEY.as_str())
            };
            return Err(HostError::FedType {
                port: Label::new(name),
                expected: Label::new(at.spec.key.as_str()),
                fed: Label::new(fed.as_str()),
            });
        }
        self.feed_by(name, at, |runner, spec| {
            runner.feed_typed(spec.slot, spec.ty, spec.space, value)
        })
    }

    /// Stores a payload of a type with no [`Typed`] impl in the input port `name`, under the key
    /// `key`, and wakes its consumers: for a type a crate can't give a key of its own (one from a
    /// crate that doesn't depend on Daedalus, which the orphan rule keeps from a `Typed` impl
    /// anywhere else). The key is always named: it has to be the port's, or the value is refused
    /// with [`HostError::FedType`], naming the port, the key it takes and the key named, and
    /// nothing is stored.
    ///
    /// Nothing records which Rust type a key stands for, so the caller vouches that `T` is the
    /// type the port's readers take. A reader checks the type it takes out (by `TypeId`), so a
    /// value of another type under the right key fails that reader's step, in words; it is
    /// never read as the wrong type. A type that has a key of its own is fed with
    /// [`feed_typed`](Self::feed_typed), which checks it.
    pub fn feed_typed_as<T: Send + Sync + 'static>(
        &mut self,
        name: &str,
        key: &str,
        value: std::sync::Arc<T>,
    ) -> Result<FeedOutcome, HostError> {
        let at = self.input_at(name)?;
        if at.spec.key.as_str() != key {
            return Err(HostError::FedType {
                port: Label::new(name),
                expected: Label::new(at.spec.key.as_str()),
                fed: Label::new(key),
            });
        }
        self.feed_by(name, at, |runner, spec| {
            runner.feed_typed(spec.slot, spec.ty, spec.space, value)
        })
    }

    /// Stores a Rust value whose type the caller doesn't name in the input port `name`, by `ops`,
    /// the runner's table for that type ([`daedalus_runner::ops_of`]), and wakes its consumers:
    /// how a codec made from a linked type's held form feeds the value it read. Refused, and
    /// nothing stored, when `ops` is another type's table.
    pub fn feed_erased(
        &mut self,
        name: &str,
        value: std::sync::Arc<dyn core::any::Any + Send + Sync>,
        ops: &'static daedalus_runner::TypedOps,
    ) -> Result<FeedOutcome, HostError> {
        let at = self.input_at(name)?;
        self.feed_by(name, at, |runner, spec| {
            runner.feed_erased(spec.slot, spec.ty, spec.space, value, ops)
        })
    }

    /// Declares the version of what the input port `name` delivers, or clears it so the port
    /// compares by identity. A reusable node's stamp uses this instead of the value's identity.
    pub fn set_input_version(&mut self, name: &str, version: Option<u64>) -> Result<(), HostError> {
        let spec = self.input(name)?;
        self.runner.set_input_version(spec.slot, version);
        Ok(())
    }

    /// Forgets every stored output, so reusable nodes run again.
    pub fn clear_reuse(&mut self) {
        self.runner.clear_reuse();
    }

    /// Several feeds in order. Stops at the first refused one; the ones before it stay fed.
    pub fn feed_all<'n>(
        &mut self,
        items: impl IntoIterator<Item = (&'n str, Value)>,
    ) -> Result<(), HostError> {
        for (name, value) in items {
            self.feed(name, value)?;
        }
        Ok(())
    }

    pub(crate) fn feed_error(&self, name: &str, error: RunError) -> HostError {
        match error {
            RunError::Overflow { .. } => HostError::Full {
                port: Label::new(name),
            },
            RunError::Untyped { .. } => HostError::Untyped {
                port: Label::new(name),
            },
            other => HostError::Run(other),
        }
    }

    /// A tick's error, with an overflow named by its edge where the edges' names are known.
    fn run_error(&self, error: RunError) -> HostError {
        let RunError::Overflow { slot } = error else {
            return HostError::Run(error);
        };
        let Ok(at) = self
            .edge_names
            .binary_search_by_key(&slot, |(slot, _)| *slot)
        else {
            return HostError::Run(error);
        };
        let name = &self.edge_names[at].1;
        HostError::EdgeFull {
            from: name.from,
            to: name.to,
            depth: name.depth,
            policy: name.policy,
        }
    }

    /// Runs one tick.
    pub fn step(&mut self) -> Result<TickReport, HostError> {
        self.expire_stale();
        let report = self.runner.tick().map_err(|error| self.run_error(error));
        if !self.ticked.is_empty() {
            self.note_ticked();
        }
        report
    }

    /// Wakes consumers of any non-context input port that still holds queued values, so an
    /// auto-stepping run drains backlogged FIFO inputs continuously.
    #[cfg(feature = "listen")]
    pub(crate) fn wake_queued_inputs(&mut self) -> bool {
        let mut woke = false;
        for at in 0..self.ports.len() {
            let Some(spec) = self.ports.at(at) else {
                continue;
            };
            if spec.dir != Dir::Input || self.is_context(spec.slot) || self.waiting(spec.slot) == 0
            {
                continue;
            }
            for &step in spec.wake {
                self.runner.wake(step);
                woke = true;
            }
        }
        woke
    }

    /// The type key of port `name` when it exists in direction `dir`, without scanning ports.
    #[cfg(feature = "listen")]
    pub(crate) fn port_type_key(&self, name: &str, dir: Dir) -> Option<&'a str> {
        let spec = self.ports.find(name)?;
        (spec.dir == dir).then_some(spec.key.as_str())
    }

    /// Every output port's table index, name and type key, in sorted port order.
    #[cfg(feature = "listen")]
    pub(crate) fn output_port_indices(&self) -> std::vec::Vec<(usize, &'a str, &'a str)> {
        (0..self.ports.len())
            .filter_map(|at| {
                let spec = self.ports.at(at)?;
                (spec.dir == Dir::Output).then_some((at, spec.name, spec.key.as_str()))
            })
            .collect()
    }

    /// How many values wait in the output port at `port_index`, in O(1).
    #[cfg(feature = "listen")]
    pub(crate) fn output_queued_at(&self, port_index: usize) -> u32 {
        let Some(spec) = self.ports.at(port_index) else {
            return 0;
        };
        if spec.dir != Dir::Output {
            return 0;
        }
        self.waiting(spec.slot)
    }

    /// Takes the oldest value out of the output port at `port_index`, without searching by name.
    #[cfg(feature = "listen")]
    pub(crate) fn take_output_at(&mut self, port_index: usize) -> Result<Option<Value>, HostError> {
        let Some(spec) = self.ports.at(port_index) else {
            return Ok(None);
        };
        if spec.dir != Dir::Output {
            return Err(HostError::NotAnOutput {
                port: Label::new(spec.name),
            });
        }
        self.take_value_at(spec.name, spec)
    }

    /// Sets the failure policy: the backoff, and whether a fault stops the run (`fail_fast`).
    /// Every step's own recovery still applies first.
    pub fn set_failure_policy(&mut self, policy: daedalus_runner::FailurePolicy) {
        self.runner.set_failure_policy(policy);
    }

    /// Sets the host's clock, in nanoseconds: what freshness rules and backoff measure against.
    pub fn set_clock(&mut self, now_ns: u64) {
        self.now_ns = now_ns;
        self.runner.set_clock(now_ns);
    }

    /// Takes the oldest value out of the output port `name`, if there is one.
    pub fn take_value(&mut self, name: &str) -> Result<Option<Value>, HostError> {
        let spec = self.output(name)?;
        self.take_value_at(name, spec)
    }

    /// [`Host::take_value`] for an output port already found.
    pub(crate) fn take_value_at(
        &mut self,
        name: &str,
        spec: &crate::ports::PortSpec<'a>,
    ) -> Result<Option<Value>, HostError> {
        match self.runner.peek_type(spec.slot) {
            None => Ok(None),
            Some(found) if found != spec.ty => Err(self.mismatch(name, spec.ty, found)),
            Some(_) => Ok(self.runner.take_value(spec.slot)),
        }
    }

    /// Takes the oldest value out of the output port `name`, ready to hand to other graphs.
    #[cfg(feature = "std")]
    pub fn take_forward(
        &mut self,
        name: &str,
    ) -> Result<Option<daedalus_runner::Forward>, HostError> {
        let spec = self.output(name)?;
        Ok(self.runner.take_forward(spec.slot))
    }

    /// Delivers a forwarded value to the input port `name`. The types were compared when the link
    /// was made, since each plan numbers its types itself.
    #[cfg(feature = "std")]
    pub fn feed_forward(
        &mut self,
        name: &str,
        forward: daedalus_runner::Forward,
    ) -> Result<FeedOutcome, HostError> {
        let at = self.input_at(name)?;
        self.feed_by(name, at, |runner, spec| {
            runner.feed_forward(spec.slot, spec.ty, spec.space, forward)
        })
    }

    /// The graph's runner, for hosts that need more than the port calls.
    pub fn runner(&mut self) -> &mut Runner<'a> {
        &mut self.runner
    }
}
