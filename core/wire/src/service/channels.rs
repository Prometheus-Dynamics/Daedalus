//! Inter-pipeline channel bus listing and external bridge types on the service wire.

use super::fields::{get_opt_str, put_opt_str};
use crate::WireError;
use crate::codec::{Reader, Writer};

/// One currently published channel on the host's inter-pipeline channel bus.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct ChannelInfo {
    /// Name of the graph publishing onto this channel.
    pub graph: String,
    /// Channel name within the publishing graph (default `"out"`).
    pub channel: String,
    /// Fully qualified channel key (e.g. `<graph>.<channel>`, `<topic>`, or `<peer>|<topic>`).
    pub full_name: String,
    /// Type name of the published payload.
    pub type_name: String,
    /// Monotonic sequence number of the latest published value.
    pub seq: u64,
    /// Milliseconds elapsed since the latest publish.
    pub age_ms: f64,
    /// Estimated publish rate in hertz.
    pub rate_hz: f32,
    /// Canonical topic name (e.g. `vision.<graph>.<topic>` or verbatim topic with `/` or `.`).
    pub topic: String,
    /// Remote peer identifier (empty for local board channels).
    pub peer: String,
    /// Type expression text of the published payload.
    pub type_expr: String,
}

impl ChannelInfo {
    pub(crate) fn encode(&self, out: &mut Writer) -> Result<(), WireError> {
        out.record(|out| {
            out.str(&self.graph)?;
            out.str(&self.channel)?;
            out.str(&self.full_name)?;
            out.str(&self.type_name)?;
            out.u64(self.seq);
            out.f64(self.age_ms);
            out.f32(self.rate_hz);
            // Additive tail fields for topic/peer/type_expr metadata.
            out.str(&self.topic)?;
            out.str(&self.peer)?;
            out.str(&self.type_expr)?;
            Ok(())
        })
    }

    pub(crate) fn decode(input: &mut Reader<'_>) -> Result<ChannelInfo, WireError> {
        input.record(|input| {
            let graph = input.str()?;
            let channel = input.str()?;
            let full_name = input.str()?;
            let type_name = input.str()?;
            let seq = input.u64()?;
            let age_ms = input.f64()?;
            let rate_hz = input.f32()?;
            let (topic, peer, type_expr) = if input.more() {
                (input.str()?, input.str()?, input.str()?)
            } else {
                (full_name.clone(), String::new(), type_name.clone())
            };
            Ok(ChannelInfo {
                graph,
                channel,
                full_name,
                type_name,
                seq,
                age_ms,
                rate_hz,
                topic,
                peer,
                type_expr,
            })
        })
    }
}

/// Latest value read from a channel on the host's bus via `read_channel`.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ChannelSample {
    /// Canonical topic name.
    pub topic: String,
    /// Remote peer identifier (empty for local).
    pub peer: String,
    /// Monotonic sequence number of this sample.
    pub seq: u64,
    /// Unix timestamp in nanoseconds when published.
    pub timestamp_ns: u64,
    /// Type expression text of the payload.
    pub type_expr: String,
    /// JSON rendering of the payload, when decodable.
    pub json: Option<String>,
    /// Raw payload bytes (inline/shared wire bytes, or UTF-8 JSON bytes when typed-only).
    pub bytes: Vec<u8>,
}

impl ChannelSample {
    pub(crate) fn encode(&self, out: &mut Writer) -> Result<(), WireError> {
        out.record(|out| {
            out.str(&self.topic)?;
            out.str(&self.peer)?;
            out.u64(self.seq);
            out.u64(self.timestamp_ns);
            out.str(&self.type_expr)?;
            put_opt_str(out, &self.json)?;
            out.bytes(&self.bytes)?;
            Ok(())
        })
    }

    pub(crate) fn decode(input: &mut Reader<'_>) -> Result<ChannelSample, WireError> {
        input.record(|input| {
            Ok(ChannelSample {
                topic: input.str()?,
                peer: input.str()?,
                seq: input.u64()?,
                timestamp_ns: input.u64()?,
                type_expr: input.str()?,
                json: get_opt_str(input)?,
                bytes: input.bytes()?,
            })
        })
    }
}
