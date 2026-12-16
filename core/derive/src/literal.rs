//! `#[derive(FromLiteral)]`.

use proc_macro2::TokenStream;
use quote::quote;
use syn::{Data, DeriveInput, Error, Fields, Result};

/// A struct with named fields (read by field name from a struct constant) or a unit-variant enum
/// (read by variant name from an enum or string constant). Every struct field must be in the
/// constant, and the constant may name no other, which is what the planner checks too.
pub(crate) fn derive(input: DeriveInput) -> Result<TokenStream> {
    let name = &input.ident;
    if !input.generics.params.is_empty() {
        return Err(Error::new_spanned(
            &input.generics,
            "FromLiteral is derived for types with no parameters",
        ));
    }
    let p = quote!(::daedalus_registry::__private);
    match &input.data {
        Data::Struct(data) => {
            let Fields::Named(fields) = &data.fields else {
                return Err(Error::new_spanned(
                    name,
                    "FromLiteral is derived for structs with named fields or unit-variant enums",
                ));
            };
            let count = fields.named.len();
            let rows = fields.named.iter().map(|field| {
                let ident = &field.ident;
                let text = ident.as_ref().map(ToString::to_string);
                quote!(#ident: #p::literal_field(fields, #text)?)
            });
            Ok(quote! {
                impl #p::FromLiteral for #name {
                    fn from_literal(value: &#p::Literal<'_>) -> ::core::result::Result<Self, #p::Error> {
                        let #p::Literal::Struct(fields) = value else {
                            return ::core::result::Result::Err(#p::Error::new(
                                #p::Code::InvalidLiteral,
                                "expected a struct",
                            ));
                        };
                        if fields.len() != #count {
                            return ::core::result::Result::Err(#p::Error::new(
                                #p::Code::InvalidLiteral,
                                "the struct constant has a field the type does not",
                            ));
                        }
                        ::core::result::Result::Ok(#name { #(#rows),* })
                    }
                }
            })
        }
        Data::Enum(data) => {
            let mut arms = Vec::with_capacity(data.variants.len());
            for variant in &data.variants {
                if !matches!(variant.fields, Fields::Unit) {
                    return Err(Error::new_spanned(
                        variant,
                        "FromLiteral is derived for enums with unit variants only",
                    ));
                }
                let ident = &variant.ident;
                let text = ident.to_string();
                arms.push(quote!(#text => ::core::result::Result::Ok(#name::#ident)));
            }
            Ok(quote! {
                impl #p::FromLiteral for #name {
                    fn from_literal(value: &#p::Literal<'_>) -> ::core::result::Result<Self, #p::Error> {
                        let variant = match value {
                            #p::Literal::Enum(variant, ::core::option::Option::None)
                            | #p::Literal::Str(variant) => *variant,
                            #p::Literal::Enum(_, ::core::option::Option::Some(_)) => {
                                return ::core::result::Result::Err(#p::Error::new(
                                    #p::Code::InvalidLiteral,
                                    "expected a unit enum variant with no payload",
                                ));
                            }
                            _ => {
                                return ::core::result::Result::Err(#p::Error::new(
                                    #p::Code::InvalidLiteral,
                                    "expected an enum variant",
                                ));
                            }
                        };
                        match variant {
                            #(#arms,)*
                            _ => ::core::result::Result::Err(#p::Error::new(
                                #p::Code::InvalidLiteral,
                                "unknown enum variant",
                            )),
                        }
                    }
                }
            })
        }
        Data::Union(_) => Err(Error::new_spanned(
            name,
            "FromLiteral is derived for structs with named fields or unit-variant enums",
        )),
    }
}
