use proc_macro2::TokenStream;
use quote::quote;
use syn::parse::{Parse, ParseStream};
use syn::spanned::Spanned;
use syn::{FnArg, Ident, ItemFn, ReturnType, Token, Type};

pub struct HandlerArgs {
    state: Option<Type>,
}

impl Parse for HandlerArgs {
    fn parse(input: ParseStream) -> syn::Result<Self> {
        if input.is_empty() {
            return Ok(HandlerArgs { state: None });
        }
        let ident: Ident = input.parse()?;
        if ident != "state" {
            return Err(syn::Error::new(
                ident.span(),
                "expected `state` argument (e.g. `#[shai::handler(state = u64)]`)",
            ));
        }
        input.parse::<Token![=]>()?;
        let state: Type = input.parse()?;
        Ok(HandlerArgs { state: Some(state) })
    }
}

pub fn handler_impl(attr: HandlerArgs, item_fn: ItemFn) -> TokenStream {
    let mut state_type = attr.state;

    if state_type.is_none() {
        for arg in &item_fn.sig.inputs {
            if let FnArg::Typed(pat) = arg
                && let Type::Path(path) = &*pat.ty
                && let Some(last) = path.path.segments.last()
                && last.ident == "State"
                && let syn::PathArguments::AngleBracketed(args) = &last.arguments
                && let Some(syn::GenericArgument::Type(ty)) = args.args.first()
            {
                state_type = Some(ty.clone());
                break;
            }
        }
    }

    let state_ty = state_type.unwrap_or_else(|| syn::parse_quote!(()));
    let fn_span = item_fn.sig.ident.span();

    if item_fn.sig.asyncness.is_none() {
        return syn::Error::new(fn_span, "handlers must be `async fn`").to_compile_error();
    }

    let mut arg_types = Vec::new();
    for arg in &item_fn.sig.inputs {
        match arg {
            FnArg::Typed(pat_type) => {
                arg_types.push(&*pat_type.ty);
            }
            FnArg::Receiver(recv) => {
                return syn::Error::new(recv.span(), "handlers cannot take `self`")
                    .to_compile_error();
            }
        }
    }

    let checks = arg_types.iter().enumerate().map(|(i, ty)| {
        let struct_name = quote::format_ident!("__ShaiCheckArg{}", i);
        quote::quote_spanned! { ty.span() =>
            #[allow(non_camel_case_types)]
            struct #struct_name<T>(::std::marker::PhantomData<T>);

            impl<T> #struct_name<T>
            where
                T: ::shai::FromRequest<#state_ty>
            {}

            let _ = #struct_name::<#ty>(::std::marker::PhantomData);
        }
    });

    let ret_check = match &item_fn.sig.output {
        ReturnType::Type(_, ty) => {
            quote::quote_spanned! { ty.span() =>
                const _: fn() = || {
                    fn assert_is_result<R: ::shai::rpc::Archive + ::shai::rpc::Serialize>() {}
                    assert_is_result::<#ty>();
                };
            }
        }
        ReturnType::Default => {
            quote::quote_spanned! { item_fn.sig.span() => }
        }
    };

    let output = quote! {
        #item_fn

        #[allow(warnings)]
        const _: () = {
            #(#checks)*
            #ret_check
        };
    };

    output
}
