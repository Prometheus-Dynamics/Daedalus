//! The macros that write a plugin's two symbols, [`export_plugin!`](crate::export_plugin) and
//! [`export_plugin_spec!`](crate::export_plugin_spec), over [`crate::export`].

/// Declares a plugin: writes `daedalus_plugin_shapes` and `daedalus_plugin_describe`, which the
/// loader calls in that order.
///
/// ```ignore
/// static NODES: [daedalus_loader::export::NodeDef; 1] = [/* ... */];
/// daedalus_loader::export_plugin!(daedalus_loader::export::PluginDef {
///     name: "example",
///     backends: &["example.cpu"],
///     nodes: &NODES,
/// });
/// ```
#[macro_export]
macro_rules! export_plugin {
    ($def:expr) => {
        struct __DaedalusPluginSpec;

        impl $crate::export::PluginSpec for __DaedalusPluginSpec {
            fn def() -> ::core::result::Result<&'static $crate::export::PluginDef, &'static str> {
                static DEF: $crate::export::PluginDef = $def;
                ::core::result::Result::Ok(&DEF)
            }
        }

        $crate::export_plugin_spec!(__DaedalusPluginSpec);
    };
}

/// Writes the two symbols the loader calls, for a type that says what the plugin declares
/// ([`PluginSpec`](crate::export::PluginSpec)). [`export_plugin!`] is this with the definition
/// written out; a crate that builds its definition when it is first asked uses this.
#[macro_export]
macro_rules! export_plugin_spec {
    ($spec:ty) => {
        /// Describes this build's shapes to the loader, which checks them before anything
        /// else.
        ///
        /// # Safety
        /// Called by the loader with an `AbiDesc` it owns.
        #[unsafe(no_mangle)]
        pub unsafe extern "C" fn daedalus_plugin_shapes(
            out: *mut $crate::abi::AbiDesc,
        ) -> $crate::abi::Status {
            // SAFETY: the loader passes an `AbiDesc` it owns, as `shapes` requires.
            unsafe { $crate::export::shapes(out) }
        }

        /// The entry point the loader calls, once it has found this build's shapes to fit.
        ///
        /// # Safety
        /// Called by the loader with `room` bytes of a `PluginEntry` it owns.
        #[unsafe(no_mangle)]
        pub unsafe extern "C" fn daedalus_plugin_describe(
            out: *mut $crate::abi::PluginEntry,
            room: usize,
        ) -> $crate::abi::Status {
            // SAFETY: the loader passes a `PluginEntry` it owns, as `entry` requires.
            unsafe { $crate::export::entry::<$spec>(out, room) }
        }
    };
}
