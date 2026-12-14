//! The diff: models on one side, a live schema on the other, a [`Plan`]
//! between them. Pure — no I/O — so every rule here is unit-tested.

use super::{Change, ChangeKind, Object, Plan};
use crate::dialect::Dialect;
use crate::schema::{Column, ColumnType, Index, Table};

const FIXED: [ColumnType; 8] = [
    ColumnType::Bool,
    ColumnType::SmallInt,
    ColumnType::Int,
    ColumnType::BigInt,
    ColumnType::Real,
    ColumnType::Double,
    ColumnType::Text,
    ColumnType::Bytes,
];

/// Maps a normalised type name back to the logical type, where one matches.
fn parse_type<D: Dialect>(name: &str) -> Option<ColumnType> {
    if let Some(t) = FIXED.iter().copied().find(|t| D::type_name(*t, false) == name) {
        return Some(t);
    }
    let lower = name.to_ascii_lowercase();
    let n = lower.strip_prefix("varchar(")?.strip_suffix(')')?.parse().ok()?;
    Some(ColumnType::Varchar(n))
}

/// The model's columns with their type names rendered for `D`.
fn render<D: Dialect>(t: &Table) -> Table {
    let mut t = t.clone();
    for c in &mut t.columns {
        if let Some(ty) = c.ty {
            c.type_name = D::type_name(ty, c.auto_increment);
        }
    }
    t
}

fn typed(c: &Column) -> Vec<(Column, String)> {
    vec![(c.clone(), c.type_name.clone())]
}

fn change(kind: ChangeKind, object: Object, table: &str, name: &str, statements: Vec<String>) -> Change {
    Change {
        kind,
        object,
        table: table.to_string(),
        name: name.to_string(),
        statements,
        destructive: false,
        why: None,
    }
}

fn destructive(mut c: Change, why: String) -> Change {
    c.destructive = true;
    c.why = Some(why);
    c
}

/// What changing column `have` into `want` can lose, if anything.
fn column_loss<D: Dialect>(table: &str, have: &Column, want: &Column) -> Vec<String> {
    let mut why = Vec::new();
    if have.type_name != want.type_name {
        let narrows = match (parse_type::<D>(&have.type_name), want.ty) {
            (Some(from), Some(to)) => from.narrows_to(to),
            _ => true,
        };
        if narrows {
            why.push(format!(
                "changes {table}.{} from {} to {}, which can lose or reject data",
                want.name, have.type_name, want.type_name
            ));
        }
    }
    if have.nullable && !want.nullable {
        why.push(format!(
            "makes {table}.{} NOT NULL; existing NULLs make it fail",
            want.name
        ));
    }
    why
}

/// Computes the steps that take `have` to `want`. Tables in `have` that no
/// model declares are dropped unless `declared_only`.
pub fn diff<D: Dialect>(want: &[Table], have: &[Table], declared_only: bool) -> Plan {
    let want: Vec<Table> = want.iter().map(render::<D>).collect();
    let mut changes = Vec::new();
    let mut created = Vec::new();

    for w in &want {
        match have.iter().find(|h| h.name == w.name) {
            Some(h) => changes.extend(alter_table::<D>(w, h, have)),
            None => {
                let cols: Vec<_> = w.columns.iter().flat_map(typed).collect();
                created.push(change(
                    ChangeKind::CreateTable,
                    Object::Table,
                    &w.name,
                    &w.name,
                    vec![D::create_table(&w.name, &cols)],
                ));
                for i in &w.indexes {
                    created.push(change(
                        ChangeKind::CreateIndex,
                        Object::Index,
                        &w.name,
                        &i.name,
                        vec![D::create_index(&w.name, i)],
                    ));
                }
            }
        }
    }
    changes.extend(created);

    if !declared_only {
        for h in have.iter().filter(|h| !want.iter().any(|w| w.name == h.name)) {
            changes.push(destructive(
                change(
                    ChangeKind::DropTable,
                    Object::Table,
                    &h.name,
                    &h.name,
                    vec![D::drop_table(&h.name)],
                ),
                format!("drops table {} and every row in it", h.name),
            ));
        }
    }
    Plan { changes }
}

fn alter_table<D: Dialect>(w: &Table, h: &Table, all: &[Table]) -> Vec<Change> {
    let t = &w.name;
    let mut drop_idx = Vec::new();
    let mut renames = Vec::new();
    let mut adds = Vec::new();
    let mut alters = Vec::new();
    let mut drops = Vec::new();
    let mut create_idx = Vec::new();
    // Why a rebuild is needed, and what it would lose. SQLite only.
    let mut rebuild_for: Vec<String> = Vec::new();
    let mut rebuild_loses: Vec<String> = Vec::new();
    // Live columns a model column is fed from, by rename.
    let mut consumed: Vec<&str> = Vec::new();

    for wc in &w.columns {
        let (hc, renamed) = match h.column(&wc.name) {
            Some(hc) => (Some(hc), false),
            None => match wc.renamed_from.as_deref().and_then(|old| h.column(old)) {
                Some(old) if w.column(&old.name).is_none() => (Some(old), true),
                _ => (None, false),
            },
        };
        match hc {
            Some(hc) => {
                consumed.push(&hc.name);
                if renamed {
                    renames.push(change(
                        ChangeKind::RenameColumn,
                        Object::Column,
                        t,
                        &wc.name,
                        vec![D::rename_column(t, &hc.name, &wc.name)],
                    ));
                }
                let type_changed = hc.type_name != wc.type_name;
                let null_changed = hc.nullable != wc.nullable;
                if !type_changed && !null_changed {
                    continue;
                }
                let loss = column_loss::<D>(t, hc, wc);
                if D::REBUILD_TO_ALTER {
                    rebuild_for.push(format!("alters {}", wc.name));
                    rebuild_loses.extend(loss);
                    continue;
                }
                let stmts = D::alter_column(t, wc, &wc.type_name, type_changed, null_changed);
                let c = change(ChangeKind::AlterColumn, Object::Column, t, &wc.name, stmts);
                alters.push(if loss.is_empty() {
                    c
                } else {
                    destructive(c, loss.join("; "))
                });
            }
            None => {
                let no_default_not_null = !wc.nullable && wc.default.is_none() && !wc.auto_increment;
                let loss = if no_default_not_null {
                    Some(format!(
                        "adds NOT NULL column {t}.{} with no default; it fails on a table with rows",
                        wc.name
                    ))
                } else {
                    None
                };
                // SQLite's ADD COLUMN takes neither a key nor a NOT NULL
                // column without a default.
                if D::REBUILD_TO_ALTER && (wc.primary_key || no_default_not_null) {
                    rebuild_for.push(format!("adds {}", wc.name));
                    rebuild_loses.extend(loss);
                    continue;
                }
                let c = change(
                    ChangeKind::AddColumn,
                    Object::Column,
                    t,
                    &wc.name,
                    vec![D::add_column(t, wc, &wc.type_name)],
                );
                adds.push(match loss {
                    Some(why) => destructive(c, why),
                    None => c,
                });
            }
        }
    }

    for hc in h
        .columns
        .iter()
        .filter(|hc| w.column(&hc.name).is_none() && !consumed.contains(&hc.name.as_str()))
    {
        let why = format!("drops column {t}.{} and its data", hc.name);
        if D::REBUILD_TO_ALTER {
            rebuild_for.push(format!("drops {}", hc.name));
            rebuild_loses.push(why);
            continue;
        }
        drops.push(destructive(
            change(
                ChangeKind::DropColumn,
                Object::Column,
                t,
                &hc.name,
                vec![D::drop_column(t, &hc.name)],
            ),
            why,
        ));
    }

    let index_loss = |i: &Index| {
        if i.unique {
            format!("drops unique index {} on {t}; uniqueness stops being enforced", i.name)
        } else {
            format!("drops index {} on {t}; queries that use it slow down", i.name)
        }
    };

    if !rebuild_for.is_empty() {
        // The rebuild drops the old table and with it every index, so the
        // index steps are part of it rather than beside it.
        for hi in h
            .indexes
            .iter()
            .filter(|hi| !w.indexes.iter().any(|wi| wi.name == hi.name))
        {
            rebuild_loses.push(index_loss(hi));
        }
        for other in all.iter().filter(|o| o.name != *t) {
            if other.foreign_keys.iter().any(|f| f.ref_table == *t) {
                rebuild_loses.push(format!(
                    "rebuilds {t}, which {} references; its ON DELETE actions fire as the old table is dropped",
                    other.name
                ));
            }
        }
        let c = change(
            ChangeKind::RebuildTable,
            Object::Table,
            t,
            t,
            rebuild::<D>(w, h, &rebuild_for),
        );
        let mut out = c;
        if !rebuild_loses.is_empty() {
            out = destructive(out, rebuild_loses.join("; "));
        }
        return vec![out];
    }

    for hi in &h.indexes {
        match w.indexes.iter().find(|wi| wi.name == hi.name) {
            Some(wi) if wi.columns == hi.columns && wi.unique == hi.unique => {}
            Some(wi) => {
                drop_idx.push(destructive(
                    change(
                        ChangeKind::DropIndex,
                        Object::Index,
                        t,
                        &hi.name,
                        vec![D::drop_index(t, &hi.name)],
                    ),
                    format!(
                        "replaces index {} on {t}; it is missing while the new one builds",
                        hi.name
                    ),
                ));
                create_idx.push(change(
                    ChangeKind::CreateIndex,
                    Object::Index,
                    t,
                    &wi.name,
                    vec![D::create_index(t, wi)],
                ));
            }
            None => drop_idx.push(destructive(
                change(
                    ChangeKind::DropIndex,
                    Object::Index,
                    t,
                    &hi.name,
                    vec![D::drop_index(t, &hi.name)],
                ),
                index_loss(hi),
            )),
        }
    }
    for wi in w
        .indexes
        .iter()
        .filter(|wi| !h.indexes.iter().any(|hi| hi.name == wi.name))
    {
        create_idx.push(change(
            ChangeKind::CreateIndex,
            Object::Index,
            t,
            &wi.name,
            vec![D::create_index(t, wi)],
        ));
    }

    // Indexes go before the columns they cover, and come back after.
    let mut out = drop_idx;
    out.extend(renames);
    out.extend(adds);
    out.extend(alters);
    out.extend(drops);
    out.extend(create_idx);
    out
}

/// SQLite's rebuild: a new table with the model's shape, the rows copied
/// across, the old table dropped and the new one renamed into its place, the
/// indexes recreated. All inside the migration's transaction.
fn rebuild<D: Dialect>(w: &Table, h: &Table, _why: &[String]) -> Vec<String> {
    let t = &w.name;
    let tmp = format!("_stormbreaker_new_{t}");
    let cols: Vec<_> = w.columns.iter().flat_map(typed).collect();
    let mut out = vec![D::create_table(&tmp, &cols)];

    let mut into = String::new();
    let mut from = String::new();
    for wc in &w.columns {
        let src = if h.column(&wc.name).is_some() {
            Some(wc.name.as_str())
        } else {
            wc.renamed_from.as_deref().filter(|old| h.column(old).is_some())
        };
        if let Some(src) = src {
            if !into.is_empty() {
                into.push_str(", ");
                from.push_str(", ");
            }
            D::quote(&mut into, &wc.name);
            D::quote(&mut from, src);
        }
    }
    if !into.is_empty() {
        let mut s = String::from("INSERT INTO ");
        D::quote(&mut s, &tmp);
        s.push_str(" (");
        s.push_str(&into);
        s.push_str(") SELECT ");
        s.push_str(&from);
        s.push_str(" FROM ");
        D::quote(&mut s, t);
        out.push(s);
    }
    out.push(D::drop_table(t));
    out.push(D::rename_table(&tmp, t));
    for i in &w.indexes {
        out.push(D::create_index(t, i));
    }
    out
}

#[cfg(test)]
#[allow(clippy::cloned_ref_to_slice_refs)]
mod tests {
    use super::*;
    use crate::dialect::{Postgres, Sqlite};

    fn col(name: &str, ty: ColumnType, nullable: bool) -> Column {
        Column {
            name: name.into(),
            ty: Some(ty),
            type_name: String::new(),
            nullable,
            primary_key: false,
            auto_increment: false,
            default: None,
            renamed_from: None,
        }
    }

    fn pk() -> Column {
        Column {
            primary_key: true,
            auto_increment: true,
            ..col("id", ColumnType::BigInt, false)
        }
    }

    fn table(name: &str, columns: Vec<Column>) -> Table {
        Table {
            name: name.into(),
            columns,
            indexes: vec![],
            foreign_keys: vec![],
        }
    }

    /// The live side, as introspection would read it back for dialect D.
    fn live<D: Dialect>(t: Table) -> Table {
        let mut t = render::<D>(&t);
        for c in &mut t.columns {
            c.ty = None;
            c.renamed_from = None;
        }
        t
    }

    #[test]
    fn no_change_is_an_empty_plan() {
        let w = table("users", vec![pk(), col("email", ColumnType::Text, false)]);
        let plan = diff::<Postgres>(&[w.clone()], &[live::<Postgres>(w)], false);
        assert!(plan.is_empty(), "{plan:?}");
    }

    #[test]
    fn creates_missing_table_with_its_indexes() {
        let mut w = table("users", vec![pk(), col("email", ColumnType::Varchar(255), false)]);
        w.indexes.push(Index {
            name: "users_email_key".into(),
            columns: vec!["email".into()],
            unique: true,
        });
        let plan = diff::<Postgres>(&[w], &[], false);
        assert_eq!(plan.changes.len(), 2);
        assert_eq!(
            plan.changes[0].statements[0],
            "CREATE TABLE \"users\" (\n    \"id\" bigint GENERATED BY DEFAULT AS IDENTITY PRIMARY KEY,\n    \"email\" varchar(255) NOT NULL\n)"
        );
        assert_eq!(
            plan.changes[1].statements[0],
            "CREATE UNIQUE INDEX \"users_email_key\" ON \"users\" (\"email\")"
        );
        assert!(plan.destructive().next().is_none());
    }

    #[test]
    fn dropping_a_column_is_destructive() {
        let have = live::<Postgres>(table("users", vec![pk(), col("email", ColumnType::Text, false)]));
        let w = table("users", vec![pk()]);
        let plan = diff::<Postgres>(&[w], &[have], false);
        assert_eq!(plan.changes.len(), 1);
        let c = &plan.changes[0];
        assert_eq!(c.kind, ChangeKind::DropColumn);
        assert!(c.destructive);
        assert_eq!(c.statements[0], "ALTER TABLE \"users\" DROP COLUMN \"email\"");
    }

    #[test]
    fn a_rename_is_not_a_drop() {
        let have = live::<Postgres>(table("users", vec![pk(), col("name", ColumnType::Text, true)]));
        let mut renamed = col("full_name", ColumnType::Text, true);
        renamed.renamed_from = Some("name".into());
        let plan = diff::<Postgres>(&[table("users", vec![pk(), renamed])], &[have], false);
        assert_eq!(plan.changes.len(), 1, "{plan:?}");
        assert_eq!(plan.changes[0].kind, ChangeKind::RenameColumn);
        assert!(!plan.changes[0].destructive);
    }

    #[test]
    fn widening_is_safe_and_narrowing_is_not() {
        let have = live::<Postgres>(table("t", vec![pk(), col("n", ColumnType::Int, true)]));
        let plan = diff::<Postgres>(
            &[table("t", vec![pk(), col("n", ColumnType::BigInt, true)])],
            &[have.clone()],
            false,
        );
        assert_eq!(plan.changes.len(), 1);
        assert!(!plan.changes[0].destructive);
        assert_eq!(
            plan.changes[0].statements[0],
            "ALTER TABLE \"t\" ALTER COLUMN \"n\" TYPE bigint USING \"n\"::bigint"
        );

        let plan = diff::<Postgres>(
            &[table("t", vec![pk(), col("n", ColumnType::SmallInt, true)])],
            &[have],
            false,
        );
        assert!(plan.changes[0].destructive);
    }

    #[test]
    fn not_null_without_default_is_destructive() {
        let have = live::<Postgres>(table("t", vec![pk()]));
        let plan = diff::<Postgres>(
            &[table("t", vec![pk(), col("x", ColumnType::Text, false)])],
            &[have.clone()],
            false,
        );
        assert!(plan.changes[0].destructive);
        let mut with_default = col("x", ColumnType::Text, false);
        with_default.default = Some("''".into());
        let plan = diff::<Postgres>(&[table("t", vec![pk(), with_default])], &[have], false);
        assert!(!plan.changes[0].destructive);
    }

    #[test]
    fn undeclared_tables_are_dropped_unless_declared_only() {
        let have = live::<Postgres>(table("legacy", vec![pk()]));
        let plan = diff::<Postgres>(&[], &[have.clone()], false);
        assert_eq!(plan.changes[0].kind, ChangeKind::DropTable);
        assert!(plan.changes[0].destructive);
        assert!(diff::<Postgres>(&[], &[have], true).is_empty());
    }

    #[test]
    fn sqlite_rebuilds_for_a_type_change() {
        let have = live::<Sqlite>(table("t", vec![pk(), col("n", ColumnType::Text, true)]));
        let plan = diff::<Sqlite>(
            &[table("t", vec![pk(), col("n", ColumnType::BigInt, true)])],
            &[have],
            false,
        );
        assert_eq!(plan.changes.len(), 1);
        let c = &plan.changes[0];
        assert_eq!(c.kind, ChangeKind::RebuildTable);
        assert!(c.destructive, "text to bigint narrows");
        assert_eq!(
            c.statements,
            vec![
                "CREATE TABLE \"_stormbreaker_new_t\" (\n    \"id\" INTEGER PRIMARY KEY AUTOINCREMENT,\n    \"n\" BIGINT\n)".to_string(),
                "INSERT INTO \"_stormbreaker_new_t\" (\"id\", \"n\") SELECT \"id\", \"n\" FROM \"t\"".to_string(),
                "DROP TABLE \"t\"".to_string(),
                "ALTER TABLE \"_stormbreaker_new_t\" RENAME TO \"t\"".to_string(),
            ]
        );
    }

    #[test]
    fn sqlite_adds_a_nullable_column_in_place() {
        let have = live::<Sqlite>(table("t", vec![pk()]));
        let plan = diff::<Sqlite>(
            &[table("t", vec![pk(), col("x", ColumnType::Text, true)])],
            &[have],
            false,
        );
        assert_eq!(plan.changes[0].kind, ChangeKind::AddColumn);
        assert_eq!(plan.changes[0].statements[0], "ALTER TABLE \"t\" ADD COLUMN \"x\" TEXT");
    }

    #[test]
    fn dropping_an_index_is_destructive() {
        let mut have = live::<Postgres>(table("t", vec![pk(), col("x", ColumnType::Text, true)]));
        have.indexes.push(Index {
            name: "t_x_idx".into(),
            columns: vec!["x".into()],
            unique: false,
        });
        let plan = diff::<Postgres>(
            &[table("t", vec![pk(), col("x", ColumnType::Text, true)])],
            &[have],
            false,
        );
        assert_eq!(plan.changes[0].kind, ChangeKind::DropIndex);
        assert!(plan.changes[0].destructive);
        assert_eq!(plan.changes[0].object, Object::Index);
    }
}
