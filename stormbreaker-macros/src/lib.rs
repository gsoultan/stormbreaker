//! `#[derive(Model)]` for stormbreaker.
//!
//! Emits, at compile time, everything storm's code generator emits for a
//! table: the table definition as a constant, a row decoder that reads
//! columns positionally with no reflection, and one typed column handle per
//! field as an associated constant.
//!
//! ```ignore
//! #[derive(Model)]
//! #[storm(table = "users")]
//! #[storm(index(name = "users_org_email", columns("org_id", "email"), unique))]
//! struct User {
//!     #[storm(primary_key, auto_increment)]
//!     id: i64,
//!     #[storm(unique, max_len = 255)]
//!     email: String,
//!     #[storm(column = "full_name", renamed_from = "name", default = "''")]
//!     name: String,
//!     #[storm(index)]
//!     org_id: i64,
//!     #[storm(skip)]
//!     cached: Option<String>, // not a column; Default on read
//! }
//! ```

use proc_macro::TokenStream;
use proc_macro2::{Span, TokenStream as TokenStream2};
use quote::{format_ident, quote};
use syn::{parse_macro_input, spanned::Spanned, Data, DeriveInput, Error, Fields, LitInt, LitStr};

#[proc_macro_derive(Model, attributes(storm))]
pub fn derive_model(input: TokenStream) -> TokenStream {
    let input = parse_macro_input!(input as DeriveInput);
    expand(input).unwrap_or_else(Error::into_compile_error).into()
}

#[derive(Default)]
struct FieldOpts {
    column: Option<String>,
    primary_key: bool,
    auto_increment: bool,
    unique: bool,
    index: bool,
    skip: bool,
    max_len: Option<u32>,
    default: Option<String>,
    renamed_from: Option<String>,
}

struct IndexOpts {
    name: String,
    columns: Vec<String>,
    unique: bool,
}

fn snake_case(s: &str) -> String {
    let mut out = String::new();
    for (i, ch) in s.chars().enumerate() {
        if ch.is_uppercase() {
            if i > 0 {
                out.push('_');
            }
            out.extend(ch.to_lowercase());
        } else {
            out.push(ch);
        }
    }
    out
}

fn expand(input: DeriveInput) -> syn::Result<TokenStream2> {
    let ident = &input.ident;
    if !input.generics.params.is_empty() {
        return Err(Error::new(input.generics.span(), "a Model cannot be generic"));
    }

    let mut table = snake_case(&ident.to_string());
    let mut indexes: Vec<IndexOpts> = Vec::new();
    for attr in input.attrs.iter().filter(|a| a.path().is_ident("storm")) {
        attr.parse_nested_meta(|m| {
            if m.path.is_ident("table") {
                table = m.value()?.parse::<LitStr>()?.value();
                Ok(())
            } else if m.path.is_ident("index") {
                let mut ix = IndexOpts {
                    name: String::new(),
                    columns: Vec::new(),
                    unique: false,
                };
                m.parse_nested_meta(|im| {
                    if im.path.is_ident("name") {
                        ix.name = im.value()?.parse::<LitStr>()?.value();
                    } else if im.path.is_ident("unique") {
                        ix.unique = true;
                    } else if im.path.is_ident("columns") {
                        let content;
                        syn::parenthesized!(content in im.input);
                        let cols = content.parse_terminated(|p| p.parse::<LitStr>(), syn::Token![,])?;
                        ix.columns = cols.iter().map(|c| c.value()).collect();
                    } else {
                        return Err(im.error("expected name, columns(...) or unique"));
                    }
                    Ok(())
                })?;
                if ix.name.is_empty() || ix.columns.is_empty() {
                    return Err(m.error("an index needs name = \"...\" and columns(\"...\")"));
                }
                indexes.push(ix);
                Ok(())
            } else {
                Err(m.error("expected table = \"...\" or index(...)"))
            }
        })?;
    }

    let fields = match &input.data {
        Data::Struct(s) => match &s.fields {
            Fields::Named(f) => &f.named,
            _ => return Err(Error::new(ident.span(), "a Model needs named fields")),
        },
        _ => return Err(Error::new(ident.span(), "a Model must be a struct")),
    };

    let mut col_defs = Vec::new();
    let mut col_consts = Vec::new();
    let mut decode = Vec::new();
    let mut encode = Vec::new();
    let mut set_key = None;
    let mut index = 0usize;
    let mut pk_count = 0;
    let mut column_names: Vec<String> = Vec::new();

    for f in fields {
        let fident = f.ident.as_ref().expect("named field");
        let ty = &f.ty;
        let mut o = FieldOpts::default();
        for attr in f.attrs.iter().filter(|a| a.path().is_ident("storm")) {
            attr.parse_nested_meta(|m| {
                let p = &m.path;
                if p.is_ident("column") {
                    o.column = Some(m.value()?.parse::<LitStr>()?.value());
                } else if p.is_ident("primary_key") {
                    o.primary_key = true;
                } else if p.is_ident("auto_increment") {
                    o.auto_increment = true;
                } else if p.is_ident("unique") {
                    o.unique = true;
                } else if p.is_ident("index") {
                    o.index = true;
                } else if p.is_ident("skip") {
                    o.skip = true;
                } else if p.is_ident("max_len") {
                    o.max_len = Some(m.value()?.parse::<LitInt>()?.base10_parse()?);
                } else if p.is_ident("default") {
                    o.default = Some(m.value()?.parse::<LitStr>()?.value());
                } else if p.is_ident("renamed_from") {
                    o.renamed_from = Some(m.value()?.parse::<LitStr>()?.value());
                } else {
                    return Err(m.error(
                        "expected column, primary_key, auto_increment, unique, index, skip, max_len, default or renamed_from",
                    ));
                }
                Ok(())
            })?;
        }
        if o.skip {
            decode.push(quote! { #fident: ::core::default::Default::default() });
            continue;
        }
        if o.auto_increment && !o.primary_key {
            return Err(Error::new(fident.span(), "auto_increment needs primary_key"));
        }
        if o.primary_key {
            pk_count += 1;
        }
        let name = o.column.clone().unwrap_or_else(|| fident.to_string());
        if column_names.contains(&name) {
            return Err(Error::new(fident.span(), format!("column {name} is declared twice")));
        }
        column_names.push(name.clone());

        let col_ty = match o.max_len {
            Some(n) => quote! { ::stormbreaker::schema::ColumnType::Varchar(#n) },
            None => quote! { <#ty as ::stormbreaker::SqlType>::COLUMN_TYPE },
        };
        let opt = |s: &Option<String>| match s {
            Some(v) => quote! { ::core::option::Option::Some(#v) },
            None => quote! { ::core::option::Option::None },
        };
        let (pk, ai, uq, ix) = (o.primary_key, o.auto_increment, o.unique, o.index);
        let default = opt(&o.default);
        let renamed = opt(&o.renamed_from);
        col_defs.push(quote! {
            ::stormbreaker::schema::ColumnDef {
                name: #name,
                ty: #col_ty,
                nullable: <#ty as ::stormbreaker::SqlType>::NULLABLE,
                primary_key: #pk,
                auto_increment: #ai,
                unique: #uq,
                indexed: #ix,
                default: #default,
                renamed_from: #renamed,
            }
        });
        let const_ident = format_ident!("{}", fident.to_string().to_uppercase(), span = fident.span());
        let doc = format!("The `{name}` column.");
        col_consts.push(quote! {
            #[doc = #doc]
            pub const #const_ident: ::stormbreaker::Col<#ident, #ty> = ::stormbreaker::Col::new(#index, #name);
        });
        decode.push(quote! { #fident: ::stormbreaker::model::take::<#ty>(&mut __it, #name)? });
        encode.push(quote! { ::stormbreaker::SqlType::to_value(&self.#fident) });
        if o.auto_increment {
            set_key = Some(quote! {
                self.#fident = <#ty as ::stormbreaker::SqlType>::from_value(value)
                    .map_err(|e| ::stormbreaker::Error::Decode(e.in_column(#name)))?;
                ::core::result::Result::Ok(())
            });
        }
        index += 1;
    }

    if pk_count > 1 {
        return Err(Error::new(
            ident.span(),
            "one primary_key field per model; declare a composite key with index(..., unique)",
        ));
    }
    for ix in &indexes {
        for c in &ix.columns {
            if !column_names.contains(c) {
                return Err(Error::new(
                    Span::call_site(),
                    format!("index {} names unknown column {c}", ix.name),
                ));
            }
        }
    }
    let index_defs = indexes.iter().map(|ix| {
        let (n, cols, u) = (&ix.name, &ix.columns, ix.unique);
        quote! { ::stormbreaker::schema::IndexDef { name: #n, columns: &[#(#cols),*], unique: #u } }
    });
    let set_key = set_key.unwrap_or_else(|| quote! { let _ = value; ::core::result::Result::Ok(()) });

    Ok(quote! {
        impl ::stormbreaker::Model for #ident {
            const TABLE: &'static ::stormbreaker::schema::TableDef = &::stormbreaker::schema::TableDef {
                name: #table,
                columns: &[#(#col_defs),*],
                indexes: &[#(#index_defs),*],
            };

            fn from_row(row: ::stormbreaker::Row) -> ::stormbreaker::Result<Self> {
                let mut __it = row.into_iter();
                ::core::result::Result::Ok(Self { #(#decode),* })
            }

            fn to_values(&self) -> ::std::vec::Vec<::stormbreaker::Value> {
                ::std::vec![#(#encode),*]
            }

            fn set_generated_key(&mut self, value: ::stormbreaker::Value) -> ::stormbreaker::Result<()> {
                #set_key
            }
        }

        impl #ident {
            #(#col_consts)*
        }
    })
}
