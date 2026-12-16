//! The nodes a host can run, as `inspect nodes` lists them: each node's declaration, with its
//! ports, configs and the metrics it declares. A listing comes in pages, each one answer.

use super::fields::{bad, flag, get_list, get_opt_str, get_strs, put_list, put_opt_str, put_strs};
use crate::codec::{Reader, Writer};
use crate::{MAX_DEPTH, WireError};

/// A constant a declaration carries, such as a port's default.
///
/// Two floats are equal when their bits are, so a constant equals itself whatever it holds.
#[derive(Clone, Debug)]
#[non_exhaustive]
pub enum Lit {
    Unit,
    Bool(bool),
    Int(i64),
    Float(f64),
    Str(String),
    Bytes(Vec<u8>),
    List(Vec<Lit>),
    /// Fields in declaration order, each with its name.
    Struct(Vec<(String, Lit)>),
    /// A variant by name, with its payload when it has one.
    Enum(String, Option<Box<Lit>>),
}

impl PartialEq for Lit {
    fn eq(&self, other: &Lit) -> bool {
        match (self, other) {
            (Lit::Unit, Lit::Unit) => true,
            (Lit::Bool(a), Lit::Bool(b)) => a == b,
            (Lit::Int(a), Lit::Int(b)) => a == b,
            (Lit::Float(a), Lit::Float(b)) => a.to_bits() == b.to_bits(),
            (Lit::Str(a), Lit::Str(b)) => a == b,
            (Lit::Bytes(a), Lit::Bytes(b)) => a == b,
            (Lit::List(a), Lit::List(b)) => a == b,
            (Lit::Struct(a), Lit::Struct(b)) => a == b,
            (Lit::Enum(a, x), Lit::Enum(b, y)) => a == b && x == y,
            _ => false,
        }
    }
}

impl Eq for Lit {}

impl Lit {
    fn encode(&self, out: &mut Writer) -> Result<(), WireError> {
        match self {
            Lit::Unit => out.u8(0),
            Lit::Bool(value) => {
                out.u8(1);
                out.bool(*value);
            }
            Lit::Int(value) => {
                out.u8(2);
                out.i64(*value);
            }
            Lit::Float(value) => {
                out.u8(3);
                out.f64(*value);
            }
            Lit::Str(text) => {
                out.u8(4);
                out.str(text)?;
            }
            Lit::Bytes(bytes) => {
                out.u8(5);
                out.bytes(bytes)?;
            }
            Lit::List(items) => {
                out.u8(6);
                put_list(out, items, |out, item| item.encode(out))?;
            }
            Lit::Struct(fields) => {
                out.u8(7);
                put_list(out, fields, |out, (name, value)| {
                    out.str(name)?;
                    value.encode(out)
                })?;
            }
            Lit::Enum(name, payload) => {
                out.u8(8);
                out.str(name)?;
                match payload {
                    None => out.u8(0),
                    Some(payload) => {
                        out.u8(1);
                        payload.encode(out)?;
                    }
                }
            }
        }
        Ok(())
    }

    fn decode(input: &mut Reader<'_>, depth: u32) -> Result<Lit, WireError> {
        if depth > MAX_DEPTH {
            return Err(WireError::TooDeep);
        }
        Ok(match input.u8()? {
            0 => Lit::Unit,
            1 => Lit::Bool(flag(input, "constant flag")?),
            2 => Lit::Int(input.i64()?),
            3 => Lit::Float(input.f64()?),
            4 => Lit::Str(input.str()?),
            5 => Lit::Bytes(input.bytes()?),
            6 => Lit::List(get_list(input, |input| Lit::decode(input, depth + 1))?),
            7 => Lit::Struct(get_list(input, |input| {
                Ok((input.str()?, Lit::decode(input, depth + 1)?))
            })?),
            8 => Lit::Enum(
                input.str()?,
                match flag(input, "payload flag")? {
                    false => None,
                    true => Some(Box::new(Lit::decode(input, depth + 1)?)),
                },
            ),
            tag => return Err(bad("constant", u32::from(tag))),
        })
    }
}

/// One port of a node, or one field of a config, as declared. It is `service::nodes::PortInfo`:
/// `service::PortInfo` is a run's host port.
#[derive(Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub struct PortInfo {
    pub name: String,
    /// The type's key, or the type written out when it is made of others (`list<f32>`). Empty
    /// for a port whose type a body supplies, until one has.
    pub type_key: String,
    /// An input that may be left unconnected, or an output that may give nothing.
    pub optional: bool,
    pub label: String,
    pub unit: String,
    pub description: String,
    pub default: Option<Lit>,
    /// The least value the port takes, when it declares one.
    pub min: Option<Lit>,
    /// The greatest value the port takes, when it declares one.
    pub max: Option<Lit>,
    /// How far one step of a control moves the value: a hint, never a limit.
    pub step: Option<Lit>,
    /// The value must be odd.
    pub odd: bool,
    /// Allowed choices for a discrete/enum parameter (for example `["sgbm", "bm"]`), in declared
    /// order. Empty when the port is unconstrained.
    pub options: Vec<String>,
}

impl PortInfo {
    /// A port of `name` and type, with every other field empty.
    pub fn new(name: impl Into<String>, type_key: impl Into<String>) -> PortInfo {
        PortInfo {
            name: name.into(),
            type_key: type_key.into(),
            optional: false,
            label: String::new(),
            unit: String::new(),
            description: String::new(),
            default: None,
            min: None,
            max: None,
            step: None,
            odd: false,
            options: Vec::new(),
        }
    }

    fn encode(&self, out: &mut Writer) -> Result<(), WireError> {
        out.record(|out| {
            out.str(&self.name)?;
            out.str(&self.type_key)?;
            out.bool(self.optional);
            out.str(&self.label)?;
            out.str(&self.unit)?;
            out.str(&self.description)?;
            for value in [&self.default, &self.min, &self.max, &self.step] {
                put_opt_lit(out, value)?;
            }
            out.bool(self.odd);
            put_strs(out, &self.options)?;
            Ok(())
        })
    }

    fn decode(input: &mut Reader<'_>) -> Result<PortInfo, WireError> {
        input.record(|input| {
            let mut port = PortInfo {
                name: input.str()?,
                type_key: input.str()?,
                optional: flag(input, "optional flag")?,
                label: input.str()?,
                unit: input.str()?,
                description: input.str()?,
                default: get_opt_lit(input, "default flag")?,
                ..PortInfo::new("", "")
            };
            // The rule came after the rest: a side built before it sends none, which reads as
            // no limit and no step.
            if input.more() {
                port.min = get_opt_lit(input, "min flag")?;
                port.max = get_opt_lit(input, "max flag")?;
                port.step = get_opt_lit(input, "step flag")?;
                port.odd = flag(input, "odd flag")?;
            }
            // Choices came after the numeric rule: a side built before them sends none.
            if input.more() {
                port.options = get_strs(input)?;
            }
            Ok(port)
        })
    }
}

fn put_opt_lit(out: &mut Writer, value: &Option<Lit>) -> Result<(), WireError> {
    match value {
        None => out.u8(0),
        Some(value) => {
            out.u8(1);
            value.encode(out)?;
        }
    }
    Ok(())
}

fn get_opt_lit(input: &mut Reader<'_>, what: &'static str) -> Result<Option<Lit>, WireError> {
    Ok(match flag(input, what)? {
        false => None,
        true => Some(Lit::decode(input, 0)?),
    })
}

/// A config a node takes, with its fields.
#[derive(Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub struct ConfigInfo {
    pub name: String,
    pub type_key: String,
    pub fields: Vec<PortInfo>,
}

impl ConfigInfo {
    pub fn new(
        name: impl Into<String>,
        type_key: impl Into<String>,
        fields: Vec<PortInfo>,
    ) -> ConfigInfo {
        ConfigInfo {
            name: name.into(),
            type_key: type_key.into(),
            fields,
        }
    }
}

/// A metric a node declares: its name and unit (`ns` or `count`). Declared names only: the values
/// a run reports are not part of a listing, and serving them is a separate, parked request.
#[derive(Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub struct MetricInfo {
    pub name: String,
    pub unit: String,
}

impl MetricInfo {
    pub fn new(name: impl Into<String>, unit: impl Into<String>) -> MetricInfo {
        MetricInfo {
            name: name.into(),
            unit: unit.into(),
        }
    }
}

/// One node a host can run: its declaration, the backends it has a body on, and the plugin that
/// brought it.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
#[non_exhaustive]
pub struct NodeInfo {
    pub id: String,
    /// The node's short title, for a palette or a card. Empty when it declares none.
    pub label: String,
    pub summary: String,
    pub description: String,
    /// The package the node comes from. Empty when it is nobody's.
    pub provider: String,
    /// The provider's version. Empty when it has none: a plugin's nodes carry no version.
    pub version: String,
    /// The loaded plugin whose backends run the node, or `None` for a node the host was built with.
    pub plugin: Option<String>,
    /// The backends the node has a body on, sorted.
    pub backends: Vec<String>,
    pub inputs: Vec<PortInfo>,
    pub outputs: Vec<PortInfo>,
    pub config: Vec<ConfigInfo>,
    pub metrics: Vec<MetricInfo>,
    /// The declaration is its ports alone: the node's plugin sent no declaration bytes, because
    /// it was built before declarations crossed. Its labels, units, descriptions, defaults,
    /// configs and metrics are then empty because they never arrived, not because it has none.
    pub ports_only: bool,
}

impl NodeInfo {
    /// A node of `id` with every other field empty.
    pub fn new(id: impl Into<String>) -> NodeInfo {
        NodeInfo {
            id: id.into(),
            ..NodeInfo::default()
        }
    }

    /// The bytes this node takes in an `inspect nodes` answer. A host sums them to keep a page
    /// under the packet cap: see [`nodes_answer_len`].
    pub fn wire_len(&self) -> Result<usize, WireError> {
        let mut out = Writer::new();
        self.encode(&mut out)?;
        Ok(out.buf.len())
    }

    fn encode(&self, out: &mut Writer) -> Result<(), WireError> {
        out.record(|out| {
            out.str(&self.id)?;
            out.str(&self.summary)?;
            out.str(&self.description)?;
            out.str(&self.provider)?;
            out.str(&self.version)?;
            put_opt_str(out, &self.plugin)?;
            put_strs(out, &self.backends)?;
            put_list(out, &self.inputs, |out, port| port.encode(out))?;
            put_list(out, &self.outputs, |out, port| port.encode(out))?;
            put_list(out, &self.config, |out, config| {
                out.record(|out| {
                    out.str(&config.name)?;
                    out.str(&config.type_key)?;
                    put_list(out, &config.fields, |out, field| field.encode(out))
                })
            })?;
            put_list(out, &self.metrics, |out, metric| {
                out.record(|out| {
                    out.str(&metric.name)?;
                    out.str(&metric.unit)
                })
            })?;
            out.bool(self.ports_only);
            out.str(&self.label)?;
            Ok(())
        })
    }

    fn decode(input: &mut Reader<'_>) -> Result<NodeInfo, WireError> {
        input.record(|input| {
            Ok(NodeInfo {
                id: input.str()?,
                summary: input.str()?,
                description: input.str()?,
                provider: input.str()?,
                version: input.str()?,
                plugin: get_opt_str(input)?,
                backends: get_strs(input)?,
                inputs: get_list(input, PortInfo::decode)?,
                outputs: get_list(input, PortInfo::decode)?,
                config: get_list(input, |input| {
                    input.record(|input| {
                        Ok(ConfigInfo {
                            name: input.str()?,
                            type_key: input.str()?,
                            fields: get_list(input, PortInfo::decode)?,
                        })
                    })
                })?,
                metrics: get_list(input, |input| {
                    input.record(|input| {
                        Ok(MetricInfo {
                            name: input.str()?,
                            unit: input.str()?,
                        })
                    })
                })?,
                ports_only: flag(input, "ports only flag")?,
                // After the rest: a side built before titles sends none.
                label: if input.more() {
                    input.str()?
                } else {
                    String::new()
                },
            })
        })
    }
}

/// One page of nodes: the `inspection` fields after its tag.
pub(crate) fn encode_page(
    out: &mut Writer,
    nodes: &[NodeInfo],
    next: &Option<String>,
) -> Result<(), WireError> {
    put_list(out, nodes, |out, node| node.encode(out))?;
    put_opt_str(out, next)
}

pub(crate) fn decode_page(
    input: &mut Reader<'_>,
) -> Result<(Vec<NodeInfo>, Option<String>), WireError> {
    Ok((get_list(input, NodeInfo::decode)?, get_opt_str(input)?))
}

/// The bytes a whole `inspect nodes` answer takes, as a packet's body: the response around a page
/// whose nodes take `nodes` bytes together (each its [`NodeInfo::wire_len`]), with `next` after
/// them.
pub fn nodes_answer_len(nodes: usize, next: Option<&str>) -> usize {
    let empty = super::ServerMsg::Response(super::Response {
        id: 0,
        result: Ok(super::Reply::Inspection(super::Inspection::Nodes {
            nodes: Vec::new(),
            next: next.map(str::to_owned),
        })),
    });
    // An empty page with a name of at most the packet cap always encodes.
    let page = empty
        .encode(&crate::Schema::new())
        .map_or(usize::MAX, |body| body.len());
    page.saturating_add(nodes)
}
