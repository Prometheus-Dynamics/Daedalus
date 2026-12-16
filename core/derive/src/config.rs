//! `#[derive(NodeConfig)]`.

use proc_macro2::{Span, TokenStream};
use quote::{quote, quote_spanned};
use syn::parse::{Parse, ParseStream};
use syn::punctuated::Punctuated;
use syn::spanned::Spanned;
use syn::{
    Data, DeriveInput, Error, Expr, Fields, Ident, Lit, LitBool, LitStr, Path, Result, Token, Type,
    UnOp, bracketed,
};

use crate::local_key_check;

#[derive(Default)]
struct PortAttr {
    name: Option<LitStr>,
    source: Option<LitStr>,
    description: Option<LitStr>,
    label: Option<LitStr>,
    unit: Option<LitStr>,
    group: Option<LitStr>,
    policy: Option<LitStr>,
    options: Vec<LitStr>,
    advanced: bool,
    odd: bool,
    default: Option<Expr>,
    min: Option<Expr>,
    max: Option<Expr>,
    step: Option<Expr>,
    ty: Option<Type>,
}

fn value<T: Parse>(input: ParseStream<'_>) -> Result<T> {
    input.parse::<Token![=]>()?;
    input.parse()
}

fn flag(input: ParseStream<'_>) -> Result<bool> {
    if input.peek(Token![=]) {
        Ok(value::<LitBool>(input)?.value)
    } else {
        Ok(true)
    }
}

impl Parse for PortAttr {
    fn parse(input: ParseStream<'_>) -> Result<PortAttr> {
        let mut port = PortAttr::default();
        while !input.is_empty() {
            let key: Ident = input.parse()?;
            match key.to_string().as_str() {
                "name" => port.name = Some(value(input)?),
                "source" => port.source = Some(value(input)?),
                "description" => port.description = Some(value(input)?),
                "label" => port.label = Some(value(input)?),
                "unit" => port.unit = Some(value(input)?),
                "group" => port.group = Some(value(input)?),
                "policy" => port.policy = Some(value(input)?),
                "options" => {
                    input.parse::<Token![=]>()?;
                    let list;
                    bracketed!(list in input);
                    port.options = Punctuated::<LitStr, Token![,]>::parse_terminated(&list)?
                        .into_iter()
                        .collect();
                }
                "advanced" => port.advanced = flag(input)?,
                "odd" => port.odd = flag(input)?,
                "default" => port.default = Some(value(input)?),
                "min" => port.min = Some(value(input)?),
                "max" => port.max = Some(value(input)?),
                "step" => port.step = Some(value(input)?),
                "ty" => port.ty = Some(value(input)?),
                _ => return Err(Error::new(key.span(), "unsupported #[port] argument")),
            }
            if !input.is_empty() {
                input.parse::<Token![,]>()?;
            }
        }
        Ok(port)
    }
}

/// `#[validate(fn = path)]`.
struct ValidateAttr(Path);

impl Parse for ValidateAttr {
    fn parse(input: ParseStream<'_>) -> Result<ValidateAttr> {
        input.parse::<Token![fn]>()?;
        Ok(ValidateAttr(value(input)?))
    }
}

fn text(value: &Option<LitStr>) -> TokenStream {
    match value {
        Some(value) => quote!(#value),
        None => quote!(""),
    }
}

fn literal(expr: &Expr) -> Result<TokenStream> {
    let path = quote!(::daedalus_registry::__private::Literal);
    let unsupported = || Error::new_spanned(expr, "expected a bool, number or string");
    let (lit, negative) = match expr {
        Expr::Lit(lit) => (&lit.lit, false),
        Expr::Unary(unary) if matches!(unary.op, UnOp::Neg(_)) => match &*unary.expr {
            Expr::Lit(lit) => (&lit.lit, true),
            _ => return Err(unsupported()),
        },
        _ => return Err(unsupported()),
    };
    let sign = negative.then(|| quote!(-));
    Ok(match lit {
        Lit::Bool(value) if !negative => quote!(#path::Bool(#value)),
        Lit::Int(value) => {
            let value = value.base10_parse::<i64>()?;
            quote!(#path::Int(#sign #value))
        }
        Lit::Float(value) => {
            let value = value.base10_parse::<f64>()?;
            quote!(#path::Float(#sign #value))
        }
        Lit::Str(value) if !negative => quote!(#path::Str(#value)),
        _ => return Err(unsupported()),
    })
}

fn optional_literal(expr: &Option<Expr>) -> Result<TokenStream> {
    Ok(match expr {
        Some(expr) => {
            let value = literal(expr)?;
            quote!(::core::option::Option::Some(#value))
        }
        None => quote!(::core::option::Option::None),
    })
}

pub(crate) fn derive(input: DeriveInput) -> Result<TokenStream> {
    let name = &input.ident;
    if !input.generics.params.is_empty() {
        return Err(Error::new_spanned(
            &input.generics,
            "#[derive(NodeConfig)] takes no generics",
        ));
    }
    let Data::Struct(data) = &input.data else {
        return Err(Error::new(
            Span::call_site(),
            "#[derive(NodeConfig)] goes on a struct",
        ));
    };
    let Fields::Named(fields) = &data.fields else {
        return Err(Error::new(
            Span::call_site(),
            "#[derive(NodeConfig)] needs named fields",
        ));
    };
    let p = quote!(::daedalus_registry::__private);
    let r = quote!(::daedalus_registry);
    let mut ports = Vec::new();
    let mut reads = Vec::new();
    let mut self_checks = Vec::new();
    let mut checks = TokenStream::new();
    for field in &fields.named {
        let ident = field.ident.as_ref().expect("a named field");
        let field_ty = &field.ty;
        let mut port = PortAttr::default();
        for attr in &field.attrs {
            if attr.path().is_ident("port") {
                port = attr.parse_args()?;
            }
        }
        let port_name = port.name.as_ref().map_or(ident.to_string(), LitStr::value);
        let key_ty = port.ty.as_ref().unwrap_or(field_ty);
        checks.extend(local_key_check(key_ty));
        let default = optional_literal(&port.default)?;
        let (label, unit, group) = (text(&port.label), text(&port.unit), text(&port.group));
        let (description, source) = (text(&port.description), text(&port.source));
        let advanced = port.advanced;
        let (min, max) = (optional_literal(&port.min)?, optional_literal(&port.max)?);
        let step = optional_literal(&port.step)?;
        let (odd, policy) = (port.odd, text(&port.policy));
        let options = &port.options;
        let typed = quote! {{
            fn __probe() -> ::core::option::Option<#p::TypedParts> {
                if <#key_ty as #p::Typed>::STRUCTURAL {
                    ::core::option::Option::None
                } else {
                    ::core::option::Option::Some((
                        <#key_ty as #p::Typed>::KEY,
                        <#key_ty as #p::Typed>::COPY,
                        <#key_ty as #p::Typed>::EXPR,
                        ::core::option::Option::None,
                    ))
                }
            }
            ::core::option::Option::Some(#p::TypedRule::new(__probe))
        }};
        ports.push(quote! {
            #r::PortDecl {
                name: #port_name,
                ty: #r::port_type::<#key_ty>(),
                access: #p::Access::Read,
                optional: false,
                conditional: false,
                default: #default,
                label: #label,
                unit: #unit,
                group: #group,
                advanced: #advanced,
                description: #description,
                source: #source,
                copy: #r::__private::CopyRule::Allowed,
                typed: #typed,
                rule: #r::PortRule {
                    min: #min,
                    max: #max,
                    step: #step,
                    odd: #odd,
                    policy: #policy,
                    options: &[#(#options),*],
                },
            }
        });
        let at = self_checks.len();
        self_checks.push(quote! {
            {
                let field = &Self::FIELDS[#at];
                let value = &config.#ident;
                if let ::core::option::Option::Some(number) =
                    (&#r::self_check::Probe(value)).number()
                {
                    #r::self_check::rule(field.name, &field.rule, number, report);
                }
                if let ::core::option::Option::Some(declared) = &field.default {
                    match <#field_ty as #p::FromLiteral>::from_literal(declared) {
                        ::core::result::Result::Ok(declared) => {
                            (&#r::self_check::Pair(&declared, value)).same(field.name, report)
                        }
                        ::core::result::Result::Err(_) => report(
                            field.name,
                            ::core::format_args!("its declared default doesn't fit its type"),
                        ),
                    }
                }
            }
        });
        let absent = match &port.default {
            Some(expr) => {
                let value = literal(expr)?;
                quote!(<#field_ty as #p::FromLiteral>::from_literal(&#value)?)
            }
            None => {
                quote_spanned!(field_ty.span()=> <#field_ty as ::core::default::Default>::default())
            }
        };
        reads.push(quote! {
            #ident: match lookup(#port_name) {
                ::core::option::Option::Some(value) => {
                    <#field_ty as #p::FromLiteral>::from_literal(value)?
                }
                ::core::option::Option::None => #absent,
            }
        });
    }
    let rule_checks: Vec<TokenStream> = fields
        .named
        .iter()
        .enumerate()
        .map(|(at, field)| {
            let ident = field.ident.as_ref().expect("a named field");
            quote! {
                {
                    let field = &Self::FIELDS[#at];
                    if let ::core::option::Option::Some(number) =
                        (&#r::self_check::Probe(&self.#ident)).number()
                    {
                        if let ::core::option::Option::Some(breach) =
                            #r::self_check::breach(&field.rule, number)
                        {
                            return ::core::result::Result::Err(
                                #r::self_check::ConfigFault::Field { field: field.name, breach },
                            );
                        }
                    }
                }
            }
        })
        .collect();
    let mut checkers = Vec::new();
    for attr in &input.attrs {
        if attr.path().is_ident("validate") {
            let ValidateAttr(path) = attr.parse_args()?;
            checkers.push(path);
        }
    }
    let bounds = quote_spanned! {name.span()=>
        const _: () = {
            const fn config_must_be_clone_send_sync_static<
                T: ::core::clone::Clone + ::core::marker::Send + ::core::marker::Sync + 'static,
            >() {}
            config_must_be_clone_send_sync_static::<#name>()
        };
    };
    Ok(quote! {
        #bounds
        #checks

        impl #name {
            /// One entry per field, each with its limits and step.
            pub const FIELDS: &'static [#r::PortDecl] = &[#(#ports),*];
            /// Whole-value checks, for the planner to run.
            pub const CHECKERS: &'static [fn(&Self) -> ::core::result::Result<(), &'static str>] =
                &[#(#checkers),*];

            /// Checks the value `Default` makes against this declaration, and reports each fault
            /// with its field (empty for the config as a whole): a field outside its own limits,
            /// a declared default that is not the value `Default` gives, a refusal by one of the
            /// config's own checks. `Registry::config_faults` calls this for every config.
            pub fn self_check(report: #r::self_check::Report<'_>) {
                #[allow(unused_imports)]
                use #r::self_check::{
                    Incomparable as _, MakeDefault as _, MakeNothing as _, NotANumber as _,
                    Number as _, Same as _,
                };
                let ::core::option::Option::Some(config) =
                    (&#r::self_check::Made::<Self>::new()).make()
                else {
                    report("", ::core::format_args!("has no `Default` to check"));
                    return;
                };
                #(#self_checks)*
                for check in Self::CHECKERS {
                    if let ::core::result::Result::Err(why) = check(&config) {
                        report("", ::core::format_args!("`Default` is refused by its own check: {why}"));
                    }
                }
            }

            /// Checks a value against each field's limits, then against the config's own checks,
            /// and returns the first fault. A config read from a plan or a patch is checked with it,
            /// so a value a rule refuses is refused whichever way it arrives.
            pub fn check_config(&self) -> ::core::result::Result<(), #r::self_check::ConfigFault> {
                #[allow(unused_imports)]
                use #r::self_check::{NotANumber as _, Number as _};
                #(#rule_checks)*
                for check in Self::CHECKERS {
                    if let ::core::result::Result::Err(why) = check(self) {
                        return ::core::result::Result::Err(
                            #r::self_check::ConfigFault::Check(why),
                        );
                    }
                }
                ::core::result::Result::Ok(())
            }

            /// Builds the value. A field `lookup` doesn't find takes its default.
            pub fn from_literals<'a>(
                lookup: impl ::core::ops::Fn(&str) -> ::core::option::Option<&'a #p::Literal<'a>>,
            ) -> ::core::result::Result<Self, #p::Error> {
                ::core::result::Result::Ok(Self { #(#reads),* })
            }
        }
    })
}
