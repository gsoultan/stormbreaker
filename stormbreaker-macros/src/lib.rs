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

mod check;

use proc_macro::TokenStream;
use proc_macro2::{Span, TokenStream as TokenStream2};
use quote::{format_ident, quote, quote_spanned};
use syn::{parse_macro_input, spanned::Spanned, Data, DeriveInput, Error, Fields, LitInt, LitStr};

/// A raw SQL statement with its values bound: `sql!("... {} ...", value)`.
/// Checked at compile time: the SQL must be a string literal, each `{}`
/// takes one argument and every argument fills a `{}`, and a `{}` inside a
/// quoted SQL string is refused (it would be bound, not spliced, which is
/// never what a quoted placeholder means). `{{` and `}}` are literal braces.
///
/// With the `check-sqlite` or `check-postgres` feature and
/// `STORMBREAKER_CHECK_URL` set (`sqlite:dev.db`, relative to the crate, or
/// `postgres://...`), each statement is also prepared, never run, on that
/// database, so a wrong table or column name fails the build.
#[proc_macro]
pub fn sql(input: TokenStream) -> TokenStream {
    expand_sql(input.into())
        .unwrap_or_else(Error::into_compile_error)
        .into()
}

struct SqlInput {
    text: LitStr,
    args: Vec<syn::Expr>,
}

impl syn::parse::Parse for SqlInput {
    fn parse(input: syn::parse::ParseStream) -> syn::Result<Self> {
        let text: LitStr = input
            .parse()
            .map_err(|e| Error::new(e.span(), "sql! takes a string literal, then the values to bind"))?;
        let mut args = Vec::new();
        while !input.is_empty() {
            input.parse::<syn::Token![,]>()?;
            if input.is_empty() {
                break;
            }
            args.push(input.parse()?);
        }
        Ok(SqlInput { text, args })
    }
}

/// Splits SQL text at its `{}` placeholders.
fn split_sql(text: &str, span: Span) -> syn::Result<Vec<String>> {
    let mut parts = vec![String::new()];
    let mut chars = text.chars().peekable();
    let mut quote: Option<char> = None;
    while let Some(c) = chars.next() {
        match c {
            '\'' | '"' if quote.is_none() => quote = Some(c),
            c2 if quote == Some(c2) => quote = None,
            '{' if chars.peek() == Some(&'{') => {
                chars.next();
                parts.last_mut().expect("one part").push('{');
                continue;
            }
            '}' if chars.peek() == Some(&'}') => {
                chars.next();
                parts.last_mut().expect("one part").push('}');
                continue;
            }
            '{' => {
                if chars.next() != Some('}') {
                    return Err(Error::new(
                        span,
                        "a placeholder is {} with nothing inside; write {{ for a brace",
                    ));
                }
                if quote.is_some() {
                    return Err(Error::new(
                        span,
                        "a {} inside a quoted SQL string would be bound as a value, not spliced: remove the quotes",
                    ));
                }
                parts.push(String::new());
                continue;
            }
            '}' => return Err(Error::new(span, "unmatched }; write }} for a brace")),
            _ => {}
        }
        parts.last_mut().expect("one part").push(c);
    }
    if let Some(q) = quote {
        return Err(Error::new(span, format!("unterminated {q}-quoted string in the SQL")));
    }
    Ok(parts)
}

fn expand_sql(input: TokenStream2) -> syn::Result<TokenStream2> {
    let SqlInput { text, args } = syn::parse2(input)?;
    let parts = split_sql(&text.value(), text.span())?;
    let holes = parts.len() - 1;
    if holes != args.len() {
        return Err(Error::new(
            text.span(),
            format!(
                "the SQL has {holes} placeholder(s) but {} value(s) were given",
                args.len()
            ),
        ));
    }
    check::check(&parts).map_err(|e| Error::new(text.span(), e))?;
    Ok(quote! {
        ::stormbreaker::raw::Raw::new(
            &[#(#parts),*],
            ::std::vec![#(::stormbreaker::raw::Bind::bind(&(#args))),*],
        )
    })
}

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
    soft_delete: bool,
    fulltext: bool,
    generated: Option<String>,
    references: Option<(String, String)>,
    on_delete: Option<String>,
    shard_key: bool,
}

struct ForeignKeyOpts {
    name: Option<String>,
    columns: Vec<String>,
    ref_table: String,
    ref_columns: Vec<String>,
    on_delete: String,
}

/// Normalises an ON DELETE action, or says what is accepted.
fn on_delete_action(s: &str, span: Span) -> syn::Result<String> {
    let norm = s.trim().to_ascii_uppercase().replace('_', " ");
    match norm.as_str() {
        "CASCADE" | "RESTRICT" | "SET NULL" | "SET DEFAULT" | "NO ACTION" => Ok(norm),
        _ => Err(Error::new(
            span,
            "on_delete must be cascade, restrict, set null, set default or no action",
        )),
    }
}

/// Parses `table(column)`.
fn parse_reference(s: &str, span: Span) -> syn::Result<(String, String)> {
    let err = || Error::new(span, "references must look like \"table(column)\"");
    let (t, rest) = s.split_once('(').ok_or_else(err)?;
    let c = rest.strip_suffix(')').ok_or_else(err)?;
    if t.trim().is_empty() || c.trim().is_empty() {
        return Err(err());
    }
    Ok((t.trim().to_string(), c.trim().to_string()))
}

fn string_list(input: syn::parse::ParseStream) -> syn::Result<Vec<String>> {
    let content;
    syn::parenthesized!(content in input);
    let items = content.parse_terminated(|p| p.parse::<LitStr>(), syn::Token![,])?;
    Ok(items.iter().map(|c| c.value()).collect())
}

struct IndexOpts {
    name: String,
    columns: Vec<String>,
    unique: bool,
    using: Option<String>,
    predicate: Option<String>,
}

/// The column an index entry names: `"created DESC"` names `created`.
fn column_of_index_entry(entry: &str) -> &str {
    let e = entry.trim();
    let upper = e.to_ascii_uppercase();
    for suffix in [" DESC", " ASC"] {
        if upper.ends_with(suffix) {
            return e[..e.len() - suffix.len()].trim_end();
        }
    }
    e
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
    let mut fks: Vec<ForeignKeyOpts> = Vec::new();
    let mut hooks = false;
    let mut table_checks: Vec<(String, String)> = Vec::new();
    for attr in input.attrs.iter().filter(|a| a.path().is_ident("storm")) {
        attr.parse_nested_meta(|m| {
            if m.path.is_ident("table") {
                table = m.value()?.parse::<LitStr>()?.value();
                Ok(())
            } else if m.path.is_ident("hooks") {
                hooks = true;
                Ok(())
            } else if m.path.is_ident("foreign_key") {
                let mut fk = ForeignKeyOpts {
                    name: None,
                    columns: Vec::new(),
                    ref_table: String::new(),
                    ref_columns: Vec::new(),
                    on_delete: "NO ACTION".into(),
                };
                m.parse_nested_meta(|fm| {
                    if fm.path.is_ident("name") {
                        fk.name = Some(fm.value()?.parse::<LitStr>()?.value());
                    } else if fm.path.is_ident("columns") {
                        fk.columns = string_list(fm.input)?;
                    } else if fm.path.is_ident("references") {
                        fk.ref_table = fm.value()?.parse::<LitStr>()?.value();
                    } else if fm.path.is_ident("ref_columns") {
                        fk.ref_columns = string_list(fm.input)?;
                    } else if fm.path.is_ident("on_delete") {
                        let v = fm.value()?.parse::<LitStr>()?;
                        fk.on_delete = on_delete_action(&v.value(), v.span())?;
                    } else {
                        return Err(fm.error("expected name, columns(...), references, ref_columns(...) or on_delete"));
                    }
                    Ok(())
                })?;
                if fk.columns.is_empty() || fk.ref_table.is_empty() || fk.columns.len() != fk.ref_columns.len() {
                    return Err(m.error(
                        "a foreign_key needs columns(...), references = \"table\" and as many ref_columns(...)",
                    ));
                }
                fks.push(fk);
                Ok(())
            } else if m.path.is_ident("check") {
                let (mut name, mut expr) = (String::new(), String::new());
                m.parse_nested_meta(|cm| {
                    if cm.path.is_ident("name") {
                        name = cm.value()?.parse::<LitStr>()?.value();
                    } else if cm.path.is_ident("expr") {
                        expr = cm.value()?.parse::<LitStr>()?.value();
                    } else {
                        return Err(cm.error("expected name = \"...\" or expr = \"...\""));
                    }
                    Ok(())
                })?;
                if name.is_empty() || expr.is_empty() {
                    return Err(m.error("a check needs name = \"...\" and expr = \"...\""));
                }
                table_checks.push((name, expr));
                Ok(())
            } else if m.path.is_ident("index") {
                let mut ix = IndexOpts {
                    name: String::new(),
                    columns: Vec::new(),
                    unique: false,
                    using: None,
                    predicate: None,
                };
                m.parse_nested_meta(|im| {
                    if im.path.is_ident("name") {
                        ix.name = im.value()?.parse::<LitStr>()?.value();
                    } else if im.path.is_ident("unique") {
                        ix.unique = true;
                    } else if im.path.is_ident("columns") {
                        ix.columns = string_list(im.input)?;
                    } else if im.path.is_ident("using") {
                        ix.using = Some(im.value()?.parse::<LitStr>()?.value());
                    } else if im.path.is_ident("predicate") {
                        ix.predicate = Some(im.value()?.parse::<LitStr>()?.value());
                    } else {
                        return Err(im.error("expected name, columns(...), unique, using or predicate"));
                    }
                    Ok(())
                })?;
                if ix.name.is_empty() || ix.columns.is_empty() {
                    return Err(m.error("an index needs name = \"...\" and columns(\"...\")"));
                }
                indexes.push(ix);
                Ok(())
            } else {
                Err(m.error("expected table = \"...\", hooks, index(...), foreign_key(...) or check(...)"))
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
    let mut stream = Vec::new();
    let mut encode = Vec::new();
    let mut set_key = None;
    let mut index = 0usize;
    let mut pk_count = 0;
    let mut auto_increment_count = 0;
    let mut column_names: Vec<String> = Vec::new();
    let mut soft_delete_count = 0;
    let mut checks = Vec::new();
    let mut shard_key: Option<(syn::Ident, String, Span)> = None;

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
                } else if p.is_ident("soft_delete") {
                    o.soft_delete = true;
                } else if p.is_ident("shard_key") {
                    o.shard_key = true;
                } else if p.is_ident("fulltext") {
                    o.fulltext = true;
                } else if p.is_ident("generated") {
                    o.generated = Some(m.value()?.parse::<LitStr>()?.value());
                } else if p.is_ident("references") {
                    let v = m.value()?.parse::<LitStr>()?;
                    o.references = Some(parse_reference(&v.value(), v.span())?);
                } else if p.is_ident("on_delete") {
                    let v = m.value()?.parse::<LitStr>()?;
                    o.on_delete = Some(on_delete_action(&v.value(), v.span())?);
                } else {
                    return Err(m.error(
                        "expected column, primary_key, auto_increment, unique, index, skip, max_len, default, \
                         renamed_from, soft_delete, shard_key, fulltext, generated, references or on_delete",
                    ));
                }
                Ok(())
            })?;
        }
        if o.skip {
            decode.push(quote! { #fident: ::core::default::Default::default() });
            stream.push(quote! { #fident: ::core::default::Default::default() });
            continue;
        }
        if o.auto_increment && !o.primary_key {
            return Err(Error::new(fident.span(), "auto_increment needs primary_key"));
        }
        if o.primary_key {
            pk_count += 1;
        }
        if o.auto_increment {
            auto_increment_count += 1;
        }
        if o.generated.is_some() && (o.primary_key || o.default.is_some() || o.soft_delete) {
            return Err(Error::new(
                fident.span(),
                "a generated column cannot be a primary_key, have a default or be soft_delete",
            ));
        }
        let name = o.column.clone().unwrap_or_else(|| fident.to_string());
        if column_names.contains(&name) {
            return Err(Error::new(fident.span(), format!("column {name} is declared twice")));
        }
        column_names.push(name.clone());
        if o.on_delete.is_some() && o.references.is_none() {
            return Err(Error::new(
                fident.span(),
                "on_delete needs references = \"table(column)\"",
            ));
        }
        if let Some((rt, rc)) = &o.references {
            fks.push(ForeignKeyOpts {
                name: None,
                columns: vec![name.clone()],
                ref_table: rt.clone(),
                ref_columns: vec![rc.clone()],
                on_delete: o.on_delete.clone().unwrap_or_else(|| "NO ACTION".into()),
            });
        }
        if o.shard_key {
            if shard_key.is_some() {
                return Err(Error::new(fident.span(), "one shard_key field per model"));
            }
            if o.soft_delete {
                return Err(Error::new(
                    fident.span(),
                    "a shard_key cannot be the soft_delete column",
                ));
            }
            shard_key = Some((fident.clone(), name.clone(), fident.span()));
        }
        if o.soft_delete {
            soft_delete_count += 1;
            let msg = format!("soft_delete column {name} must be an Option, so live rows can hold NULL");
            checks.push(quote! {
                const _: () = ::core::assert!(<#ty as ::stormbreaker::SqlType>::NULLABLE, #msg);
            });
        }

        let col_ty = match o.max_len {
            Some(n) => quote! { ::stormbreaker::schema::ColumnType::Varchar(#n) },
            None => quote! { <#ty as ::stormbreaker::SqlType>::COLUMN_TYPE },
        };
        let opt = |s: &Option<String>| match s {
            Some(v) => quote! { ::core::option::Option::Some(#v) },
            None => quote! { ::core::option::Option::None },
        };
        let (pk, ai, uq, ix, sd, ft) = (
            o.primary_key,
            o.auto_increment,
            o.unique,
            o.index,
            o.soft_delete,
            o.fulltext,
        );
        if ft {
            let msg = format!("fulltext column {name} must be text");
            checks.push(quote! {
                const _: () = ::core::assert!(
                    ::core::matches!(
                        <#ty as ::stormbreaker::SqlType>::COLUMN_TYPE,
                        ::stormbreaker::schema::ColumnType::Text | ::stormbreaker::schema::ColumnType::Varchar(_)
                    ),
                    #msg
                );
            });
        }
        let default = opt(&o.default);
        let renamed = opt(&o.renamed_from);
        let generated = opt(&o.generated);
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
                soft_delete: #sd,
                full_text: #ft,
                generated: #generated,
            }
        });
        let const_ident = format_ident!("{}", fident.to_string().to_uppercase(), span = fident.span());
        let doc = format!("The `{name}` column.");
        col_consts.push(quote! {
            #[doc = #doc]
            pub const #const_ident: ::stormbreaker::Col<#ident, #ty> = ::stormbreaker::Col::new(#index, #name);
        });
        decode.push(quote! { #fident: ::stormbreaker::model::take::<#ty>(&mut __it, #name)? });
        stream.push(quote! { #fident: ::stormbreaker::model::take_next::<#ty>(__it, #name)? });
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

    if soft_delete_count > 1 {
        return Err(Error::new(ident.span(), "one soft_delete column per model"));
    }
    if pk_count > 1 && auto_increment_count > 0 {
        return Err(Error::new(
            ident.span(),
            "a composite primary key cannot be auto_increment",
        ));
    }
    for ix in &indexes {
        for c in &ix.columns {
            let c = column_of_index_entry(c);
            if !column_names.iter().any(|n| n == c) {
                return Err(Error::new(
                    Span::call_site(),
                    format!("index {} names unknown column {c}", ix.name),
                ));
            }
        }
    }
    let index_defs = indexes.iter().map(|ix| {
        let (n, cols, u) = (&ix.name, &ix.columns, ix.unique);
        let opt = |s: &Option<String>| match s {
            Some(v) => quote! { ::core::option::Option::Some(#v) },
            None => quote! { ::core::option::Option::None },
        };
        let (using, predicate) = (opt(&ix.using), opt(&ix.predicate));
        quote! {
            ::stormbreaker::schema::IndexDef {
                name: #n,
                columns: &[#(#cols),*],
                unique: #u,
                using: #using,
                predicate: #predicate,
            }
        }
    });
    for fk in &fks {
        for c in &fk.columns {
            if !column_names.contains(c) {
                return Err(Error::new(
                    Span::call_site(),
                    format!("foreign_key names unknown column {c}"),
                ));
            }
        }
    }
    let fk_defs = fks.iter().map(|f| {
        let name = f
            .name
            .clone()
            .unwrap_or_else(|| format!("{table}_{}_fkey", f.columns.join("_")));
        let (cols, rt, rcols, od) = (&f.columns, &f.ref_table, &f.ref_columns, &f.on_delete);
        quote! {
            ::stormbreaker::schema::ForeignKeyDef {
                name: #name,
                columns: &[#(#cols),*],
                ref_table: #rt,
                ref_columns: &[#(#rcols),*],
                on_delete: #od,
            }
        }
    });
    let check_defs = table_checks.iter().map(|(name, expr)| {
        quote! { ::stormbreaker::schema::CheckDef { name: #name, expr: #expr } }
    });
    let hook_fns = if hooks {
        let fwd = |name: &str, mutable: bool| {
            let inner = format_ident!("__{}", name);
            let outer = format_ident!("{}", name);
            let recv = if mutable { quote!(&mut self) } else { quote!(&self) };
            quote! {
                fn #inner<E: ::stormbreaker::Executor + ?::core::marker::Sized>(#recv, db: &E)
                    -> ::stormbreaker::Result<()>
                {
                    <Self as ::stormbreaker::Hooks>::#outer(self, db)
                }
            }
        };
        let fns = [
            fwd("before_create", true),
            fwd("after_create", true),
            fwd("before_update", true),
            fwd("after_update", true),
            fwd("before_delete", false),
            fwd("after_delete", false),
            fwd("after_find", true),
        ];
        quote! { #(#fns)* }
    } else {
        quote! {}
    };
    let (placement, shard_impl) = match &shard_key {
        Some((field, column, span)) => (
            quote! { ::stormbreaker::shard::Sharded },
            quote_spanned! {*span=>
                impl ::stormbreaker::shard::ShardKeyed for #ident {
                    const SHARD_COLUMN: &'static str = #column;
                    fn shard_key(&self) -> ::stormbreaker::shard::Key {
                        ::stormbreaker::shard::IntoKey::shard_key(&self.#field)
                    }
                }
            },
        ),
        None => (quote! { ::stormbreaker::shard::Unsharded }, quote! {}),
    };
    let set_key = set_key.unwrap_or_else(|| quote! { let _ = value; ::core::result::Result::Ok(()) });

    Ok(quote! {
        impl ::stormbreaker::Model for #ident {
            const TABLE: &'static ::stormbreaker::schema::TableDef = &::stormbreaker::schema::TableDef {
                name: #table,
                columns: &[#(#col_defs),*],
                indexes: &[#(#index_defs),*],
                foreign_keys: &[#(#fk_defs),*],
                checks: &[#(#check_defs),*],
            };

            type Shard = #placement;

            fn from_row(row: ::stormbreaker::Row) -> ::stormbreaker::Result<Self> {
                let mut __it = row.into_iter();
                ::core::result::Result::Ok(Self { #(#decode),* })
            }

            fn from_values(
                __it: &mut dyn ::core::iter::Iterator<Item = ::stormbreaker::Result<::stormbreaker::Value>>,
            ) -> ::stormbreaker::Result<Self> {
                ::core::result::Result::Ok(Self { #(#stream),* })
            }

            fn to_values(&self) -> ::std::vec::Vec<::stormbreaker::Value> {
                ::std::vec![#(#encode),*]
            }

            fn set_generated_key(&mut self, value: ::stormbreaker::Value) -> ::stormbreaker::Result<()> {
                #set_key
            }

            #hook_fns
        }

        #(#checks)*

        #shard_impl

        impl #ident {
            #(#col_consts)*
        }
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn split(s: &str) -> Result<Vec<String>, String> {
        split_sql(s, Span::call_site()).map_err(|e| e.to_string())
    }

    #[test]
    fn placeholders_split_the_text() {
        assert_eq!(
            split("SELECT a FROM t WHERE b = {} AND c > {}").unwrap(),
            ["SELECT a FROM t WHERE b = ", " AND c > ", ""]
        );
        assert_eq!(
            split("SELECT '{{x}}', \"a\"\"b\" FROM t").unwrap(),
            ["SELECT '{x}', \"a\"\"b\" FROM t"]
        );
        assert_eq!(split("SELECT 'it''s' = {}").unwrap(), ["SELECT 'it''s' = ", ""]);
    }

    #[test]
    fn quoted_or_malformed_placeholders_are_refused() {
        assert!(split("SELECT '{}'").unwrap_err().contains("quoted"));
        assert!(split("SELECT {x}").unwrap_err().contains("nothing inside"));
        assert!(split("SELECT }").unwrap_err().contains("unmatched"));
        assert!(split("SELECT 'open").unwrap_err().contains("unterminated"));
    }
}
