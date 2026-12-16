//! The nodes a host can run, listed in pages and gathered here.

use daedalus_wire::service::{
    ErrorCode, InspectTarget, Inspection, NodeInfo, Op, Reply, ServiceError,
};

use crate::connect::{Client, ClientError};

/// What a host answers `inspect nodes` with when it was built before that target: it reads the
/// request as one it can't, and says so with these words.
const OLDER_HOST: &str = "unknown inspect target tag";

/// What [`Client::nodes`] gives for a host built before nodes were listed.
pub const PREDATES_NODES: &str = "this host does not list nodes; it predates K11";

/// Which nodes a listing asks for. Empty, it asks for every one.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
#[non_exhaustive]
pub struct NodeFilter {
    /// Only the nodes of the loaded plugin of this name.
    pub plugin: Option<String>,
    /// Only the nodes whose id starts with this.
    pub prefix: Option<String>,
}

impl NodeFilter {
    /// Every node.
    pub fn all() -> NodeFilter {
        NodeFilter::default()
    }

    /// Only the nodes of the loaded plugin `name`.
    pub fn plugin(mut self, name: impl Into<String>) -> NodeFilter {
        self.plugin = Some(name.into());
        self
    }

    /// Only the nodes whose id starts with `prefix`.
    pub fn prefix(mut self, prefix: impl Into<String>) -> NodeFilter {
        self.prefix = Some(prefix.into());
        self
    }
}

/// One page of a listing: its nodes, and the id to ask for the next page after, when there is one.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
#[non_exhaustive]
pub struct NodePage {
    pub nodes: Vec<NodeInfo>,
    pub next: Option<String>,
}

impl Client {
    /// One page of the nodes the host can run, sorted by id: the ones after the id `after`, at
    /// most `limit` of them (zero is as many as fit the host's page). A host built before nodes
    /// were listed is refused as `unsupported`, with [`PREDATES_NODES`].
    pub fn nodes_page(
        &self,
        filter: &NodeFilter,
        after: Option<&str>,
        limit: u32,
    ) -> Result<NodePage, ClientError> {
        let target = InspectTarget::Nodes {
            plugin: filter.plugin.clone(),
            prefix: filter.prefix.clone(),
            after: after.map(str::to_owned),
            limit,
        };
        match self.call(Op::Inspect { target }) {
            Ok(Reply::Inspection(Inspection::Nodes { nodes, next })) => {
                Ok(NodePage { nodes, next })
            }
            Ok(other) => Err(ClientError::Unexpected {
                op: "inspect",
                reply: format!("{other:?}"),
            }),
            Err(ClientError::Service(error))
                if error.code == ErrorCode::InvalidRequest
                    && error.message.starts_with(OLDER_HOST) =>
            {
                Err(ClientError::Service(ServiceError::new(
                    ErrorCode::Unsupported,
                    PREDATES_NODES,
                )))
            }
            Err(error) => Err(error),
        }
    }

    /// Every node the host can run that `filter` asks for, sorted by id, gathered page by page.
    ///
    /// Each page is consistent, but the whole is not a snapshot: a plugin loaded or taken out
    /// while the pages are read shows in the pages after it. No node is listed twice.
    pub fn nodes(&self, filter: &NodeFilter) -> Result<Vec<NodeInfo>, ClientError> {
        let mut all = Vec::new();
        let mut after: Option<String> = None;
        loop {
            let page = self.nodes_page(filter, after.as_deref(), 0)?;
            all.extend(page.nodes);
            let Some(next) = page.next else {
                return Ok(all);
            };
            // A page that doesn't move past the last would be asked for again, forever.
            if after.as_ref().is_some_and(|before| next <= *before) {
                return Err(ClientError::Unexpected {
                    op: "inspect",
                    reply: format!("a page of nodes that ends at `{next}`, not past it"),
                });
            }
            after = Some(next);
        }
    }
}
