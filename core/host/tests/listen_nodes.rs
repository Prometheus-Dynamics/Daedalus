//! `inspect nodes` over the service: the host's nodes with their ports, filtered by plugin and by
//! prefix, in pages bounded by a count and by bytes, a node too big for any page refused by name,
//! and a plugin taken out between two pages. Part of the `listen_made` binary.

use std::net::SocketAddr;
use std::sync::Arc;

use daedalus_backend::Backend;
use daedalus_client::{Client, ClientError, Endpoint, Options};
use daedalus_graph::Lit as DocLit;
use daedalus_host::listen::{PluginLoader, ServiceHost};
use daedalus_registry::{OwnedBody, OwnedDecl, OwnedPort, Registry, TypeRef};
use daedalus_types::Scalar;
use daedalus_wire::service::{
    ErrorCode, InspectTarget, Inspection, Lit, NodeInfo, PluginInfo, PluginOut, ServiceError,
    nodes_answer_len,
};

use crate::listen_support::{TestBackend, registry};

/// The nodes of plugin `q`, all on its backend `q`.
const Q_NODES: [&str; 6] = ["q.a", "q.b", "q.c", "q.d", "q.e", "q.f"];

/// A loader with one plugin, `q`, loaded from the path `q`: six nodes on its backend `q`, and
/// `q.a` with every field of a port set.
#[derive(Default)]
struct QLoader {
    loaded: bool,
}

fn decl(id: &str, backend: &str, input: OwnedPort) -> OwnedDecl {
    let u32_ty = TypeRef::Key(Scalar::U32.key());
    OwnedDecl::new(
        id.to_string(),
        "plugin q",
        vec![input],
        vec![OwnedPort::new("out", u32_ty)],
        OwnedBody {
            backend: backend.to_string(),
            text: id.to_string(),
            code: None,
        },
    )
}

fn dressed() -> OwnedPort {
    let mut port = OwnedPort::new("in", TypeRef::Key(Scalar::U32.key()));
    port.optional = true;
    port.label = "In".to_string();
    port.unit = "px".to_string();
    port.description = "how far".to_string();
    port.default = Some(DocLit::Int(3));
    port.rule.min = Some(DocLit::Int(1));
    port.rule.max = Some(DocLit::Int(9));
    port.rule.step = Some(DocLit::Int(2));
    port.rule.odd = true;
    port.rule.options = vec!["sgbm".to_string(), "bm".to_string()];
    port
}

impl PluginLoader for QLoader {
    fn load(
        &mut self,
        path: &str,
        registry: &mut Registry,
        _: &mut Vec<Arc<dyn Backend>>,
    ) -> Result<PluginInfo, String> {
        assert_eq!(path, "q");
        for id in Q_NODES {
            let input = match id {
                "q.a" => dressed(),
                _ => OwnedPort::new("in", TypeRef::Key(Scalar::U32.key())),
            };
            let mut decl = decl(id, "q", input);
            if id == "q.a" {
                decl.label = "Quite A".to_string();
            }
            registry
                .register_owned(decl)
                .map_err(|error| error.to_string())?;
        }
        self.loaded = true;
        Ok(PluginInfo {
            name: "q".to_string(),
            generation: 1,
            nodes: Q_NODES.iter().map(|id| id.to_string()).collect(),
            backends: vec!["q".to_string()],
        })
    }

    fn plugin_backends(&self, name: &str) -> Option<Vec<String>> {
        (name == "q" && self.loaded).then(|| vec!["q".to_string()])
    }

    fn take_out(
        &mut self,
        name: &str,
        registry: &mut Registry,
        _: &mut Vec<Arc<dyn Backend>>,
    ) -> Option<PluginOut> {
        if name != "q" || !self.loaded {
            return None;
        }
        self.loaded = false;
        let taken = registry.take_out(&["q"]);
        let mut out = PluginOut::new(name, 1);
        out.nodes = taken.nodes.iter().map(|id| id.to_string()).collect();
        out.backends = vec!["q".to_string()];
        Some(out)
    }
}

fn serving(registry: Registry, page_bytes: Option<usize>) -> (Arc<ServiceHost>, Client) {
    let mut builder = ServiceHost::builder(registry)
        .backend(Arc::new(TestBackend))
        .plugins(Box::new(QLoader::default()));
    if let Some(bytes) = page_bytes {
        builder = builder.node_page_bytes(bytes);
    }
    let host = builder.build();
    let (_listener, addr): (_, SocketAddr) =
        host.listen_tcp("127.0.0.1:0".parse().unwrap()).unwrap();
    let client = Client::connect(Endpoint::tcp(addr).unwrap(), Options::default()).unwrap();
    client.load_plugin("q").unwrap();
    (host, client)
}

fn page(
    client: &Client,
    plugin: Option<&str>,
    prefix: Option<&str>,
    after: Option<&str>,
    limit: u32,
) -> Result<(Vec<NodeInfo>, Option<String>), ClientError> {
    let target = InspectTarget::Nodes {
        plugin: plugin.map(str::to_string),
        prefix: prefix.map(str::to_string),
        after: after.map(str::to_string),
        limit,
    };
    match client.inspect(target)? {
        Inspection::Nodes { nodes, next } => Ok((nodes, next)),
        other => panic!("expected a page of nodes, got {other:?}"),
    }
}

/// Every page from the start, each as its ids.
fn pages(
    client: &Client,
    plugin: Option<&str>,
    prefix: Option<&str>,
    limit: u32,
) -> Vec<Vec<String>> {
    let (mut all, mut after) = (Vec::new(), None::<String>);
    loop {
        let (nodes, next) = page(client, plugin, prefix, after.as_deref(), limit).unwrap();
        all.push(nodes.iter().map(|node| node.id.clone()).collect());
        match next {
            Some(next) => {
                assert_eq!(
                    Some(&next),
                    nodes.last().map(|node| &node.id),
                    "next is the last id"
                );
                after = Some(next);
            }
            None => return all,
        }
    }
}

fn ids(registry: &Registry) -> Vec<String> {
    registry
        .entries()
        .map(|entry| entry.decl.id.to_string())
        .collect()
}

/// The pages' ids, one after another.
fn flat(pages: &[Vec<String>]) -> Vec<String> {
    pages.iter().flatten().cloned().collect()
}

fn refused<T: std::fmt::Debug>(result: Result<T, ClientError>) -> ServiceError {
    match result {
        Err(ClientError::Service(error)) => error,
        other => panic!("expected a service error, got {other:?}"),
    }
}

#[test]
fn the_host_lists_its_nodes_with_their_ports_and_plugin() {
    let (_host, client) = serving(registry(), None);
    let (nodes, next) = page(&client, None, None, None, 0).unwrap();
    assert_eq!(next, None, "one page holds them all");
    let mut expected = ids(&registry());
    expected.extend(Q_NODES.iter().map(|id| id.to_string()));
    expected.sort();
    let listed: Vec<&str> = nodes.iter().map(|node| node.id.as_str()).collect();
    assert_eq!(listed, expected);

    let a = nodes.iter().find(|node| node.id == "q.a").unwrap();
    assert_eq!(a.plugin.as_deref(), Some("q"));
    assert_eq!(a.backends, ["q"]);
    assert!(!a.ports_only);
    let port = &a.inputs[0];
    assert_eq!(
        (&port.name[..], &port.type_key[..], port.optional),
        ("in", "u32", true)
    );
    assert_eq!(
        (&port.label[..], &port.unit[..], &port.description[..]),
        ("In", "px", "how far")
    );
    assert_eq!(port.default, Some(Lit::Int(3)));
    assert_eq!(
        (&port.min, &port.max, &port.step, port.odd),
        (
            &Some(Lit::Int(1)),
            &Some(Lit::Int(9)),
            &Some(Lit::Int(2)),
            true
        )
    );
    assert_eq!(port.options, ["sgbm", "bm"]);
    assert_eq!(a.label, "Quite A");
    assert_eq!(a.outputs[0].name, "out");
    let b = nodes.iter().find(|node| node.id == "q.b").unwrap();
    assert_eq!(b.label, "", "a node with no title lists none");
    assert_eq!((&b.inputs[0].min, b.inputs[0].odd), (&None, false));
    assert!(b.inputs[0].options.is_empty());
    let double = nodes.iter().find(|node| node.id == "t.double").unwrap();
    assert_eq!(double.plugin, None, "built into the host");
    assert_eq!(double.backends, ["t"]);
}

#[test]
fn a_listing_filters_by_plugin_and_by_prefix() {
    let (_host, client) = serving(registry(), None);
    assert_eq!(flat(&pages(&client, Some("q"), None, 0)), Q_NODES);
    let echoes = flat(&pages(&client, None, Some("t.echo."), 0));
    assert!(!echoes.is_empty());
    assert!(echoes.iter().all(|id| id.starts_with("t.echo.")));
    assert_eq!(
        flat(&pages(&client, Some("q"), Some("q.c"), 0)),
        ["q.c"],
        "both filters at once"
    );
    let error = refused(page(&client, Some("absent"), None, None, 0));
    assert_eq!(error.message, "no plugin named absent; loaded: q");
    assert!(flat(&pages(&client, None, Some("zz"), 0)).is_empty());
}

#[test]
fn small_pages_list_every_node_once_in_order() {
    let (_host, client) = serving(registry(), None);
    let whole = flat(&pages(&client, None, None, 0));
    for limit in [1, 2, 3, 5] {
        let paged = pages(&client, None, None, limit);
        assert!(paged.len() > 1, "limit {limit} pages");
        assert!(paged.iter().all(|page| page.len() <= limit as usize));
        assert_eq!(flat(&paged), whole, "limit {limit}");
    }
    let q = pages(&client, Some("q"), None, 2);
    assert_eq!(q.len(), 3, "the last page ends the listing: {q:?}");
    assert_eq!(flat(&q), Q_NODES);
}

#[test]
fn pages_stay_under_the_byte_bound_and_list_every_node_once() {
    let one = {
        let (host, _client) = serving(registry(), None);
        let (nodes, _) = host.node_page(None, None, None, 1).unwrap();
        nodes[0].wire_len().unwrap()
    };
    // Room for about three nodes a page.
    let bound = nodes_answer_len(one * 3, Some("t.typed.string"));
    let (_host, client) = serving(registry(), Some(bound));
    let paged = pages(&client, None, None, 0);
    assert!(paged.len() > 3, "{paged:?}");
    let (whole_host, _c) = serving(registry(), None);
    let (all, _) = whole_host.node_page(None, None, None, 0).unwrap();
    let whole: Vec<String> = all.iter().map(|node| node.id.clone()).collect();
    assert_eq!(flat(&paged), whole);
    let mut after = None::<String>;
    for _ in &paged {
        let (nodes, next) = page(&client, None, None, after.as_deref(), 0).unwrap();
        let bytes: usize = nodes.iter().map(|node| node.wire_len().unwrap()).sum();
        assert!(nodes_answer_len(bytes, next.as_deref()) <= bound);
        after = next;
    }
}

#[test]
fn a_node_too_big_for_any_page_is_refused_by_name_and_size() {
    let mut big = registry();
    let mut port = OwnedPort::new("in", TypeRef::Key(Scalar::U32.key()));
    port.description = "d".repeat(100_000);
    big.register_owned(decl("t.huge", "t", port)).unwrap();
    let (_host, client) = serving(big, Some(64 * 1024));
    // The pages before it hold what fits, and stop short of it.
    let (nodes, next) = page(&client, None, Some("t."), None, 0).unwrap();
    assert!(!nodes.is_empty());
    assert!(nodes.iter().all(|node| node.id.as_str() < "t.huge"));
    assert_eq!(next.as_deref(), nodes.last().map(|node| node.id.as_str()));
    // The page that starts with it has nothing smaller to give: refused, never cut short.
    let error = refused(page(&client, None, Some("t."), next.as_deref(), 0));
    assert_eq!(error.code, ErrorCode::FrameTooLarge);
    assert!(error.message.contains("`t.huge`"), "{}", error.message);
    assert!(error.message.contains("takes 100"), "{}", error.message);
    assert!(error.message.contains("65536"), "{}", error.message);
    // Past it, the listing goes on.
    let (rest, _) = page(&client, None, Some("t."), Some("t.huge"), 0).unwrap();
    assert!(rest.iter().all(|node| node.id.as_str() > "t.huge"));
}

/// Paging is by id, so a take-out between two pages leaves the listing well formed: no node
/// twice, in order, and the plugin's nodes past the boundary simply gone.
#[test]
fn a_plugin_taken_out_between_pages_leaves_the_listing_well_formed() {
    let (_host, client) = serving(registry(), None);
    let (first, next) = page(&client, None, None, Some("p"), 3).unwrap();
    let first: Vec<String> = first.iter().map(|node| node.id.clone()).collect();
    assert_eq!(first, ["q.a", "q.b", "q.c"]);
    client.take_out_plugin("q").unwrap();
    let mut seen = first.clone();
    let mut after = next;
    while let Some(from) = after {
        let (nodes, next) = page(&client, None, None, Some(&from), 3).unwrap();
        seen.extend(nodes.iter().map(|node| node.id.clone()));
        after = next;
    }
    let mut sorted = seen.clone();
    sorted.sort();
    sorted.dedup();
    assert_eq!(seen, sorted, "in order, none twice");
    for gone in ["q.d", "q.e", "q.f"] {
        assert!(
            !seen.iter().any(|id| id == gone),
            "{gone} left with its plugin"
        );
    }
    assert!(seen.iter().any(|id| id == "t.double"));
    // From the start, none of it is left.
    let after_out = flat(&pages(&client, None, None, 0));
    assert!(after_out.iter().all(|id| !id.starts_with("q.")));
    // A first page of the plugin taken out is refused, the loaded list now empty.
    let error = refused(page(&client, Some("q"), None, None, 0));
    assert_eq!(error.message, "no plugin named q; loaded: none");
}

/// A plugin the host doesn't hold is named on the first page: refused in words that list what is
/// loaded, rather than an empty listing that looks like a plugin with no nodes.
#[test]
fn an_unknown_plugin_on_the_first_page_is_refused_naming_it_and_the_loaded_ones() {
    let (_host, client) = serving(registry(), None);
    let error = refused(page(&client, Some("nope"), None, None, 0));
    assert_eq!(error.code, ErrorCode::InvalidRequest);
    assert_eq!(error.message, "no plugin named nope; loaded: q");
}

/// A later page of a plugin that has gone, because it was taken out mid-listing, is an empty page
/// with no next page: the plugin may have been taken out between two pages, so it is not refused.
#[test]
fn a_later_page_of_a_plugin_taken_out_mid_listing_is_empty() {
    let (_host, client) = serving(registry(), None);
    let (first, next) = page(&client, Some("q"), None, None, 2).unwrap();
    assert!(!first.is_empty());
    let next = next.expect("more q nodes follow");
    client.take_out_plugin("q").unwrap();
    let (nodes, after) = page(&client, Some("q"), None, Some(&next), 2).unwrap();
    assert!(nodes.is_empty(), "{nodes:?}");
    assert_eq!(after, None);
    // A later page of a name never loaded is empty too.
    let (nodes, after) = page(&client, Some("nope"), None, Some("a"), 2).unwrap();
    assert!(nodes.is_empty());
    assert_eq!(after, None);
}

#[test]
fn unit_enum_types_and_explicit_options_reach_inspect_nodes_and_json() {
    use daedalus_types::{TypeExpr, TypeKey, Variant};

    static UNIT_VARIANTS: [Variant; 2] = [
        Variant {
            name: "Sgbm",
            payload: None,
        },
        Variant {
            name: "Bm",
            payload: None,
        },
    ];
    static MIXED_VARIANTS: [Variant; 2] = [
        Variant {
            name: "Off",
            payload: None,
        },
        Variant {
            name: "Custom",
            payload: Some(TypeExpr::Scalar(Scalar::U32)),
        },
    ];

    let mut reg = registry();
    let algo_key = TypeKey::new("t:stereo_algo");
    let mixed_key = TypeKey::new("t:mixed_mode");

    let mut unit_port = OwnedPort::new("algo", TypeRef::Key(algo_key.clone()));
    unit_port.expr = Some(TypeExpr::Enum(&UNIT_VARIANTS));

    let mut override_port = OwnedPort::new("override_algo", TypeRef::Key(algo_key));
    override_port.rule.options = vec!["sgbm".to_string(), "bm".to_string()];

    let mut mixed_port = OwnedPort::new("mixed", TypeRef::Key(mixed_key));
    mixed_port.expr = Some(TypeExpr::Enum(&MIXED_VARIANTS));

    let stereo = OwnedDecl::new(
        "t.stereo",
        "enum test",
        vec![unit_port, override_port, mixed_port],
        vec![OwnedPort::new("out", TypeRef::Key(Scalar::U32.key()))],
        OwnedBody::text("t", "t.stereo"),
    );
    reg.register_owned(stereo).unwrap();

    let (_host, client) = serving(reg, None);
    let (nodes, _) = page(&client, None, Some("t.stereo"), None, 0).unwrap();
    let stereo = nodes.iter().find(|n| n.id == "t.stereo").unwrap();
    assert_eq!(stereo.inputs[0].options, ["Sgbm", "Bm"]);
    assert_eq!(stereo.inputs[1].options, ["sgbm", "bm"]);
    assert!(stereo.inputs[2].options.is_empty());
}
