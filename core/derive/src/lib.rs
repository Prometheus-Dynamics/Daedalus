//! `#[derive(NodeConfig)]`, `#[derive(Type)]` and `#[derive(FromLiteral)]`. A proc-macro crate exports only macros, and the
//! attribute macro has its own crate, so these live here.

#![forbid(unsafe_code)]

mod config;
mod literal;
mod plain;
mod ty;

use proc_macro::TokenStream;
use proc_macro2::TokenStream as Tokens;
use quote::quote_spanned;
use syn::spanned::Spanned;

/// Generates `FIELDS`, `RULES`, `CHECKERS` and `from_literals` on a config struct.
#[proc_macro_derive(NodeConfig, attributes(port, validate))]
pub fn derive_node_config(input: TokenStream) -> TokenStream {
    let input = syn::parse_macro_input!(input as syn::DeriveInput);
    config::derive(input)
        .unwrap_or_else(syn::Error::into_compile_error)
        .into()
}

/// Generates `Typed` for a struct or enum. The type is named by its path, or by `#[type_key]`.
/// With `#[structural]` it has no name and is compared by what it is made of, as a worker's port of
/// the same fields is. With `#[type_rules(copy = "refused")]` the planner refuses every copy of it.
#[proc_macro_derive(Type, attributes(type_key, structural, type_rules))]
pub fn derive_type(input: TokenStream) -> TokenStream {
    let input = syn::parse_macro_input!(input as syn::DeriveInput);
    ty::derive(input)
        .unwrap_or_else(syn::Error::into_compile_error)
        .into()
}

/// Generates `WireForm` for a struct or enum: its value's wire form, written and read field by field
/// in the order its type expression lists them, so it can cross a process.
#[proc_macro_derive(WireForm)]
pub fn derive_wire_form(input: TokenStream) -> TokenStream {
    let input = syn::parse_macro_input!(input as syn::DeriveInput);
    ty::wire_form(&input)
        .unwrap_or_else(syn::Error::into_compile_error)
        .into()
}

/// Generates `FromLiteral` for a struct with named fields, so a graph can give it as a constant.
#[proc_macro_derive(FromLiteral)]
pub fn derive_from_literal(input: TokenStream) -> TokenStream {
    let input = syn::parse_macro_input!(input as syn::DeriveInput);
    literal::derive(input)
        .unwrap_or_else(syn::Error::into_compile_error)
        .into()
}

/// A check that this type's key is usable from the current crate.
fn local_key_check(ty: &syn::Type) -> Tokens {
    quote_spanned! {ty.span()=>
        const _: () = {
            static KEY: ::daedalus_registry::__private::TypeKey =
                <#ty as ::daedalus_registry::__private::Typed>::KEY;
            ::daedalus_registry::__private::require_local_key(&KEY, ::core::module_path!())
        };
    }
}

/// Gives a `repr(C)` struct the key in `#[plain(key = "...")]` and a layout hash, as
/// `daedalus_abi::PlainData`. The crate using it must depend on `daedalus-abi`.
#[proc_macro_derive(PlainData, attributes(plain))]
pub fn derive_plain_data(input: TokenStream) -> TokenStream {
    let input = syn::parse_macro_input!(input as syn::DeriveInput);
    plain::derive(input)
        .unwrap_or_else(syn::Error::into_compile_error)
        .into()
}
