//! Turning a signature and the attribute into ports.

use proc_macro2::{Group, Literal, Span, TokenStream, TokenTree};
use quote::{ToTokens, quote};
use syn::{
    Error, Expr, FnArg, GenericArgument, Lit, LitStr, Pat, PathArguments, Result, ReturnType,
    Signature, Type, UnOp,
};

use crate::args::{NodeArgs, PortArg};

/// Replaces an identifier everywhere in a type.
pub(crate) fn substitute(tokens: TokenStream, name: &syn::Ident, with: &Type) -> TokenStream {
    tokens
        .into_iter()
        .flat_map(|token| match token {
            TokenTree::Ident(ident) if ident == *name => with.to_token_stream(),
            TokenTree::Group(group) => {
                let inner = substitute(group.stream(), name, with);
                let mut copy = Group::new(group.delimiter(), inner);
                copy.set_span(group.span());
                TokenTree::Group(copy).into()
            }
            other => other.into(),
        })
        .collect()
}

fn same(a: &Type, b: &Type) -> bool {
    a.to_token_stream().to_string() == b.to_token_stream().to_string()
}

/// The argument of `Name<T>` if the last path segment is `name`.
pub(crate) fn generic_of<'a>(ty: &'a Type, name: &str) -> Option<Vec<&'a Type>> {
    let Type::Path(path) = ty else { return None };
    let last = path.path.segments.last()?;
    if last.ident != name {
        return None;
    }
    let PathArguments::AngleBracketed(arguments) = &last.arguments else {
        return None;
    };
    Some(
        arguments
            .args
            .iter()
            .filter_map(|arg| match arg {
                GenericArgument::Type(ty) => Some(ty),
                _ => None,
            })
            .collect(),
    )
}

/// The type a parameter's value is held as. `&[T]` reads a `Vec<T>` and `&str` a `String`: the
/// reference to the holder is passed, and is a reference to the slice wherever one is wanted.
fn held(ty: Type) -> Type {
    let Type::Reference(reference) = &ty else {
        return ty;
    };
    if reference.mutability.is_some() {
        return ty;
    }
    let holder: Type = match &*reference.elem {
        Type::Slice(slice) => {
            let element = &slice.elem;
            syn::parse_quote!(::daedalus_registry::__private::Vec<#element>)
        }
        Type::Path(path) if path.qself.is_none() && path.path.is_ident("str") => {
            syn::parse_quote!(::daedalus_registry::__private::String)
        }
        _ => return ty,
    };
    let mut reference = reference.clone();
    reference.elem = Box::new(holder);
    Type::Reference(reference)
}

fn unref(ty: &Type) -> &Type {
    match ty {
        Type::Reference(reference) => &reference.elem,
        other => other,
    }
}

pub(crate) struct Port {
    pub name: String,
    pub span: Span,
    pub type_ref: TokenStream,
    /// The port type's `CopyRule`.
    pub copy: TokenStream,
    /// The `TypedRule` of the port's Rust type, or `None` for a port with no Rust type.
    pub typed: TokenStream,
    pub access: TokenStream,
    pub optional: bool,
    pub conditional: bool,
    pub arg: PortArg,
}

pub(crate) struct FanIn {
    pub prefix: String,
    pub type_ref: TokenStream,
    /// The element type's `CopyRule`.
    pub copy: TokenStream,
    /// The `TypedRule` of the element type.
    pub typed: TokenStream,
}

/// What a signature comes to, for one generic instance or the plain function.
pub(crate) struct Shape {
    pub inputs: Vec<Port>,
    pub outputs: Vec<Port>,
    pub fanin: Vec<FanIn>,
    /// The parameters, with the instance's type filled in.
    pub params: TokenStream,
    pub ret: TokenStream,
    /// One `role position "port" name: Type,` per parameter, for a backend that binds them.
    pub bind: TokenStream,
    /// `plain | fallible, pattern, [value | option position name: Type, ..]`.
    pub returns: TokenStream,
    /// How many inputs aren't fan-in. Fan-in ports come after them.
    pub fixed: usize,
    /// A `Result` return's error type, which has to be `Display`.
    pub error: Option<Type>,
    pub modifies: bool,
}

/// The type's key, checked to be usable from this crate.
pub(crate) fn checked_key(ty: &Type) -> TokenStream {
    quote! {{
        const _: () = {
            static KEY: ::daedalus_registry::__private::TypeKey =
                <#ty as ::daedalus_registry::__private::Typed>::KEY;
            ::daedalus_registry::__private::require_local_key(&KEY, ::core::module_path!())
        };
        <#ty as ::daedalus_registry::__private::Typed>::KEY
    }}
}

/// The port type of a Rust type: its key, checked to be usable from this crate, or what it is
/// made of when it has no key of its own.
pub(crate) fn key_of(ty: &Type) -> TokenStream {
    quote! {{
        const _: () = {
            static KEY: ::daedalus_registry::__private::TypeKey =
                <#ty as ::daedalus_registry::__private::Typed>::KEY;
            ::daedalus_registry::__private::require_local_key(&KEY, ::core::module_path!())
        };
        ::daedalus_registry::port_type::<#ty>()
    }}
}

pub(crate) fn body_type() -> TokenStream {
    quote!(::daedalus_registry::TypeRef::Body)
}

/// The types a port's rule is read from: its Rust type without a reference or an `Option`, and, for
/// a slice or a `Vec`, its element. The whole type comes first: `Vec<u8>` is the bytes type, which
/// has a rule of its own, and a list's rule is its element's only when the list has none.
fn probed(ty: &Type) -> (Type, Option<Type>) {
    let ty = unref(ty);
    let ty = generic_of(ty, "Option")
        .and_then(|args| args.first().copied())
        .unwrap_or(ty);
    let ty = unref(ty).clone();
    let element = match &ty {
        Type::Slice(slice) => Some(unref(&slice.elem).clone()),
        _ => generic_of(&ty, "Vec")
            .and_then(|args| args.first().copied())
            .map(|element| unref(element).clone()),
    };
    (ty, element)
}

/// The `TypedRule` of a port of Rust type `ty`: a function the registry calls, which gives the key,
/// copy rule and expression of the type when it is `Typed` and not structural, with its held form
/// when it also has a wire form, and nothing otherwise. Written as autoref specialization, so a
/// type with no `Typed` or `WireForm` impl still compiles: it gives nothing.
pub(crate) fn typed_rule(ty: &Type) -> TokenStream {
    let (whole, element) = probed(ty);
    let probe = |ty: &Type| {
        quote! {
            (&__RuleProbe::<#ty>(::core::marker::PhantomData)).rule().map(|(key, copy, expr)| {
                (key, copy, expr, (&__HeldProbe::<#ty>(::core::marker::PhantomData)).held())
            })
        }
    };
    let whole_read = probe(&whole);
    let read = match element {
        Some(element) => {
            let element_read = probe(&element);
            quote! { #whole_read.or_else(|| #element_read) }
        }
        None => whole_read,
    };
    let parts = quote!((
        ::daedalus_registry::__private::TypeKey,
        ::daedalus_registry::__private::CopyRule,
        ::daedalus_registry::__private::TypeExpr
    ));
    let held = quote!(::core::option::Option<::daedalus_registry::__private::HeldForm>);
    quote! {{
        struct __RuleProbe<T: ?Sized>(::core::marker::PhantomData<fn() -> T>);
        trait __ViaTyped {
            fn rule(&self) -> ::core::option::Option<#parts>;
        }
        trait __ViaNone {
            fn rule(&self) -> ::core::option::Option<#parts>;
        }
        impl<T: ::daedalus_registry::__private::Typed + ?Sized> __ViaTyped for __RuleProbe<T> {
            fn rule(&self) -> ::core::option::Option<#parts> {
                if T::STRUCTURAL {
                    ::core::option::Option::None
                } else {
                    ::core::option::Option::Some((T::KEY, T::COPY, T::EXPR))
                }
            }
        }
        impl<T: ?Sized> __ViaNone for &__RuleProbe<T> {
            fn rule(&self) -> ::core::option::Option<#parts> {
                ::core::option::Option::None
            }
        }
        struct __HeldProbe<T: ?Sized>(::core::marker::PhantomData<fn() -> T>);
        trait __ViaWire {
            fn held(&self) -> #held;
        }
        trait __ViaNoWire {
            fn held(&self) -> #held;
        }
        impl<T: ::daedalus_registry::__private::WireForm + ::core::marker::Send + ::core::marker::Sync + 'static> __ViaWire for __HeldProbe<T> {
            fn held(&self) -> #held {
                ::daedalus_registry::__private::held_form::<T>()
            }
        }
        impl<T: ?Sized> __ViaNoWire for &__HeldProbe<T> {
            fn held(&self) -> #held {
                ::core::option::Option::None
            }
        }
        fn __probe() -> ::core::option::Option<::daedalus_registry::__private::TypedParts> {
            #read
        }
        ::core::option::Option::Some(::daedalus_registry::__private::TypedRule::new(__probe))
    }}
}

/// The copy rule of a port of type `ty`: its `Typed::COPY`. A port whose attribute names its type
/// by key alone has no Rust type to read it from, so it is allowed.
pub(crate) fn copy_of(arg: &PortArg, ty: &Type) -> TokenStream {
    if let Some(declared) = &arg.ty {
        return copy_of_type(declared);
    }
    if arg.type_key.is_some() {
        return quote!(::daedalus_registry::__private::CopyRule::Allowed);
    }
    copy_of_type(ty)
}

pub(crate) fn copy_of_type(ty: &Type) -> TokenStream {
    quote!(<#ty as ::daedalus_registry::__private::Typed>::COPY)
}

/// The type a port's attribute asks for, if it asks.
pub(crate) fn declared_type(arg: &PortArg) -> Option<TokenStream> {
    if let Some(key) = &arg.type_key {
        return Some(quote! {
            ::daedalus_registry::TypeRef::Key(::daedalus_registry::__private::TypeKey::new(#key))
        });
    }
    arg.ty.as_ref().map(key_of)
}

fn access(name: &str) -> TokenStream {
    let name = syn::Ident::new(name, Span::call_site());
    quote!(::daedalus_registry::__private::Access::#name)
}

/// The parameter `&Ctx`, which the runner fills. Recognized by name, like `FanIn`.
fn is_ctx(ty: &Type) -> bool {
    let Type::Reference(reference) = ty else {
        return false;
    };
    let Type::Path(path) = &*reference.elem else {
        return false;
    };
    reference.mutability.is_none() && path.path.segments.last().is_some_and(|s| s.ident == "Ctx")
}

fn role_of(mode: &str, optional: bool) -> syn::Ident {
    let role = match (mode, optional) {
        ("Modify", false) => "modify",
        ("Modify", true) => "opt_modify",
        ("Read", false) => "read",
        ("Read", true) => "opt_read",
        (_, false) => "take",
        (_, true) => "opt_take",
    };
    syn::Ident::new(role, Span::call_site())
}

fn input_port(name: String, span: Span, ty: &Type, arg: PortArg) -> (Port, bool, syn::Ident) {
    let inner = generic_of(ty, "Option").and_then(|args| args.first().copied());
    let optional = inner.is_some();
    let value = inner.unwrap_or(ty);
    let (mode, modifies) = match value {
        Type::Reference(reference) if reference.mutability.is_some() => ("Modify", true),
        Type::Reference(_) => ("Read", false),
        _ => ("Move", false),
    };
    let type_ref = declared_type(&arg).unwrap_or_else(|| key_of(unref(value)));
    let copy = copy_of(&arg, unref(value));
    let span = arg.name.as_ref().map_or(span, LitStr::span);
    let role = role_of(mode, optional);
    let port = Port {
        name,
        span,
        type_ref,
        copy,
        typed: typed_rule(ty),
        access: if mode == "Move" {
            quote! {{
                #[allow(unused_imports)]
                use ::daedalus_registry::__private::{MovedByValue as _, NotCounted as _};
                match ::daedalus_registry::__private::CountedByValue::<#value>::COUNTED {
                    true => ::daedalus_registry::__private::Access::Read,
                    false => ::daedalus_registry::__private::ByValue::<#value>::ACCESS,
                }
            }}
        } else {
            access(mode)
        },
        optional,
        conditional: false,
        arg,
    };
    (port, modifies, role)
}

fn take_arg(ports: &mut Option<std::vec::IntoIter<PortArg>>) -> PortArg {
    ports.as_mut().and_then(Iterator::next).unwrap_or_default()
}

fn output_types(ty: &Type) -> Vec<&Type> {
    match ty {
        Type::Tuple(tuple) => tuple.elems.iter().collect(),
        other => vec![other],
    }
}

/// Reads a function's signature against the attribute. `instance` fills in a generic parameter.
pub(crate) fn shape(
    args: &NodeArgs,
    inputs: Option<Vec<PortArg>>,
    outputs: Option<Vec<PortArg>>,
    signature: &Signature,
    instance: Option<(&syn::Ident, &Type)>,
) -> Result<Shape> {
    let fill = |tokens: TokenStream| -> TokenStream {
        match instance {
            Some((name, with)) => substitute(tokens, name, with),
            None => tokens,
        }
    };
    let fill_type = |ty: &Type| -> Result<Type> { syn::parse2(fill(ty.to_token_stream())) };
    let declared = inputs.as_ref().map(Vec::len);
    let mut names = inputs.map(Vec::into_iter);
    let mut shape = Shape {
        inputs: Vec::new(),
        outputs: Vec::new(),
        fanin: Vec::new(),
        params: TokenStream::new(),
        ret: quote!(()),
        bind: TokenStream::new(),
        returns: quote!(plain, (), []),
        fixed: 0,
        error: None,
        modifies: false,
    };
    // The bindings in parameter order. An output view's position is the output's, known once the
    // returned outputs are counted.
    let mut parts: Vec<Part> = Vec::new();
    let mut views: Vec<(String, Span, Type)> = Vec::new();
    for param in &signature.inputs {
        if !shape.bind.is_empty() {
            parts.push(Part::Tokens(std::mem::take(&mut shape.bind)));
        }
        let FnArg::Typed(param) = param else {
            return Err(Error::new_spanned(param, "a node can't take self"));
        };
        let Pat::Ident(pattern) = &*param.pat else {
            return Err(Error::new_spanned(
                &param.pat,
                "a node parameter needs a plain name",
            ));
        };
        let ident = &pattern.ident;
        let ty = fill_type(&param.ty)?;
        shape.params.extend(quote!(#ident: #ty,));
        // A `ListView<'_, T>` reads a `Vec<T>` input item by item, where its bytes are.
        let list_view = generic_of(&ty, "ListView")
            .and_then(|args| args.first().copied())
            .cloned();
        let ty: Type = match &list_view {
            Some(element) => syn::parse_quote!(&::daedalus_registry::__private::Vec<#element>),
            None => ty,
        };
        // A slice or a `str` is read out of the list or string that holds it.
        let slice = matches!(&ty, Type::Reference(r) if r.mutability.is_none() && matches!(&*r.elem, Type::Slice(_)));
        let ty = held(ty);
        let is_state = matches!(&ty, Type::Reference(r) if r.mutability.is_some())
            && args
                .state
                .as_ref()
                .is_some_and(|state| same(unref(&ty), state));
        let zero = Literal::usize_unsuffixed(0);
        let value = unref(&ty).clone();
        if is_state {
            shape.bind.extend(quote!(state #zero "" #ident: #value,));
            continue;
        }
        if args
            .config
            .as_ref()
            .is_some_and(|config| same(unref(&ty), config))
        {
            let role = match &ty {
                Type::Reference(_) => quote!(config_ref),
                _ => quote!(config_val),
            };
            shape.bind.extend(quote!(#role #zero "" #ident: #value,));
            continue;
        }
        if is_ctx(&ty) {
            shape.bind.extend(quote!(ctx #zero "" #ident: #value,));
            continue;
        }
        if let Some(element) = generic_of(&ty, "OutView").and_then(|a| a.first().copied()) {
            parts.push(Part::View(views.len(), ident.clone()));
            views.push((ident.to_string(), ident.span(), element.clone()));
            continue;
        }
        if let Some(element) = generic_of(&ty, "FanIn").and_then(|a| a.first().copied()) {
            let arg = take_arg(&mut names);
            let prefix = arg
                .name
                .as_ref()
                .map_or(ident.to_string(), |name| name.value());
            let type_ref = declared_type(&arg).unwrap_or_else(|| key_of(element));
            let copy = copy_of(&arg, element);
            shape.bind.extend(quote!(fanin #zero "" #ident: #element,));
            shape.fanin.push(FanIn {
                prefix,
                type_ref,
                copy,
                typed: typed_rule(element),
            });
            continue;
        }
        let arg = take_arg(&mut names);
        let name = arg
            .name
            .as_ref()
            .map_or(ident.to_string(), |name| name.value());
        let at = Literal::usize_unsuffixed(shape.inputs.len());
        let port_name = name.clone();
        let inner = generic_of(&ty, "Option").and_then(|a| a.first().copied());
        let value = unref(inner.unwrap_or(&ty)).clone();
        let (port, modifies, mut role) = input_port(name, ident.span(), &ty, arg);
        // A slice of a list's items, which a backend can view where the list's bytes are.
        if slice {
            role = syn::Ident::new("items", role.span());
        }
        if list_view.is_some() {
            role = syn::Ident::new("list_view", role.span());
        }
        shape
            .bind
            .extend(quote!(#role #at #port_name #ident: #value,));
        shape.modifies |= modifies;
        shape.inputs.push(port);
    }
    if let Some(declared) = declared {
        let used = shape.inputs.len() + shape.fanin.len();
        if declared != used {
            return Err(Error::new_spanned(
                &signature.ident,
                format!("inputs() names {declared} ports but the function has {used}"),
            ));
        }
    }
    if !shape.bind.is_empty() {
        parts.push(Part::Tokens(std::mem::take(&mut shape.bind)));
    }
    shape.fixed = shape.inputs.len();
    let mut written = TokenStream::new();
    let (mut flow, mut pattern) = (quote!(plain), quote!(()));
    match &signature.output {
        ReturnType::Type(_, returned) => {
            let (f, p) = returned_outputs(
                &mut shape,
                outputs,
                signature,
                returned,
                &fill_type,
                &mut written,
            )?;
            (flow, pattern) = (f, p);
        }
        ReturnType::Default => {
            if outputs.as_ref().is_some_and(|names| !names.is_empty()) {
                return Err(Error::new_spanned(
                    &signature.ident,
                    "outputs() on a function with no return",
                ));
            }
        }
    }
    // Output views come after the returned outputs.
    let returned = shape.outputs.len();
    for (index, (name, span, element)) in views.iter().enumerate() {
        let at = Literal::usize_unsuffixed(returned + index);
        let list: Type = syn::parse_quote!(::daedalus_registry::__private::Vec<#element>);
        written.extend(quote!(view #at __view: #list,));
        shape.outputs.push(Port {
            name: name.clone(),
            span: *span,
            type_ref: key_of(&list),
            copy: copy_of_type(&list),
            typed: typed_rule(&list),
            access: access("Read"),
            optional: false,
            conditional: false,
            arg: PortArg::default(),
        });
    }
    for part in parts {
        match part {
            Part::Tokens(tokens) => shape.bind.extend(tokens),
            Part::View(index, ident) => {
                let (name, _, element) = &views[index];
                let at = Literal::usize_unsuffixed(returned + index);
                shape
                    .bind
                    .extend(quote!(out_view #at #name #ident: #element,));
            }
        }
    }
    shape.returns = quote!(#flow, #pattern, [#written]);
    Ok(shape)
}

/// One binding, in parameter order.
enum Part {
    Tokens(TokenStream),
    /// The output view with this index among the views, and its parameter.
    View(usize, syn::Ident),
}

/// Reads the returned outputs into `shape.outputs`, and their bindings into `written`. Gives the
/// flow and the pattern the returned value is bound with.
fn returned_outputs(
    shape: &mut Shape,
    outputs: Option<Vec<PortArg>>,
    signature: &Signature,
    returned: &Type,
    fill_type: &dyn Fn(&Type) -> Result<Type>,
    written: &mut TokenStream,
) -> Result<(TokenStream, TokenStream)> {
    let returned = fill_type(returned)?;
    shape.ret = returned.to_token_stream();
    let mut value = &returned;
    let fallible = generic_of(&returned, "Result").is_some();
    if let Some(parts) = generic_of(&returned, "Result") {
        value = parts.first().copied().unwrap_or(value);
        shape.error = parts.get(1).map(|error| (*error).clone());
    }
    // One named output and a tuple returned: the tuple is that output's value. With several
    // names, or none, a tuple is one output for each of its parts.
    let whole = outputs.as_ref().is_some_and(|names| names.len() == 1);
    let is_tuple = matches!(value, Type::Tuple(_)) && !whole;
    let types = match is_tuple {
        true => output_types(value),
        false => vec![value],
    };
    if let Some(names) = &outputs
        && names.len() != types.len()
    {
        return Err(Error::new_spanned(
            &signature.output,
            format!(
                "outputs() names {} ports but the function returns {}",
                names.len(),
                types.len()
            ),
        ));
    }
    let single = types.len() == 1;
    let mut names = outputs.map(Vec::into_iter);
    let mut bound = Vec::new();
    for (index, ty) in types.into_iter().enumerate() {
        let arg = take_arg(&mut names);
        let fallback = if single {
            "out".to_string()
        } else {
            format!("out{index}")
        };
        let name = arg.name.as_ref().map_or(fallback, |name| name.value());
        let inner = generic_of(ty, "Option").and_then(|args| args.first().copied());
        let type_ref = declared_type(&arg).unwrap_or_else(|| key_of(inner.unwrap_or(ty)));
        let copy = copy_of(&arg, inner.unwrap_or(ty));
        let conditional = inner.is_some();
        let (kind, held) = match inner {
            Some(inner) => (quote!(option), inner),
            None => (quote!(value), ty),
        };
        let (at, out) = (
            Literal::usize_unsuffixed(index),
            syn::Ident::new(&format!("__out{index}"), Span::call_site()),
        );
        written.extend(quote!(#kind #at #out: #held,));
        bound.push(out);
        shape.outputs.push(Port {
            name,
            span: arg
                .name
                .as_ref()
                .map_or(signature.ident.span(), LitStr::span),
            type_ref,
            copy,
            typed: typed_rule(inner.unwrap_or(ty)),
            access: access("Read"),
            optional: false,
            conditional,
            arg,
        });
    }
    let pattern = match (is_tuple, bound.as_slice()) {
        (false, [only]) => quote!(#only),
        (_, [only]) => quote!((#only,)),
        (_, many) => quote!((#(#many),*)),
    };
    let flow = if fallible {
        quote!(fallible)
    } else {
        quote!(plain)
    };
    Ok((flow, pattern))
}

/// A `default = ..` literal as a `Literal` expression.
pub(crate) fn literal(expr: &Expr) -> Result<TokenStream> {
    let path = quote!(::daedalus_registry::__private::Literal);
    let unsupported = || Error::new_spanned(expr, "a default must be a bool, number or string");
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
