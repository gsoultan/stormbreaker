//! Migrations: diff the models against a live database, and apply the plan
//! only when asked, only when it cannot lose data unless that was allowed.
//!
//! This is storm's `migrate` package. Its rules carry over unchanged:
//!
//! - nothing applies DDL unless you call [`auto`];
//! - [`auto`] refuses the **whole** plan if any step can lose data — dropping
//!   a table, column or index, narrowing a type, tightening a column to NOT
//!   NULL, adding a NOT NULL column with no default — unless
//!   [`AutoOptions::allow_destructive`] or [`AutoOptions::accept`] lets that
//!   step through, because a half-applied schema is worse than an unapplied
//!   one;
//! - it serialises concurrent migrators (a transaction-scoped advisory lock on
//!   PostgreSQL, a named lock on MySQL) and computes the plan *after* taking the lock, so replicas
//!   that waited re-diff against the winner's work and find nothing to do;
//! - it applies every step in one transaction, so a failure half way leaves
//!   the schema where it began, on PostgreSQL and SQLite. MySQL commits
//!   around every DDL statement, so there a failure half way leaves the
//!   steps before it applied; the destructive-step guard still refuses the
//!   whole plan before anything runs;
//! - on SQLite, which has no `ALTER COLUMN`, a change it cannot alter in place
//!   becomes one table rebuild, with the guard applied to what the rebuild
//!   would lose.
//!
//! [`plan`] is the reviewed path: it returns the steps and their SQL without
//! applying anything.

mod diff;
mod introspect;

use std::fmt;

pub use diff::diff;
pub use introspect::Introspect;

use crate::dialect::Dialect;
use crate::error::{Error, Result};
use crate::executor::{Database, Executor, Transaction};
use crate::schema::TableDef;
use crate::value::Value;

/// What a step adds, changes or drops.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Object {
    Table,
    Column,
    Index,
    ForeignKey,
    Check,
}

/// What a step does.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ChangeKind {
    CreateTable,
    DropTable,
    AddColumn,
    DropColumn,
    RenameColumn,
    AlterColumn,
    /// SQLite's copy-into-a-new-table for changes it cannot ALTER.
    RebuildTable,
    CreateIndex,
    DropIndex,
    AddForeignKey,
    DropForeignKey,
    AddCheck,
    DropCheck,
}

/// One step of a plan.
#[derive(Debug, Clone, PartialEq)]
pub struct Change {
    pub kind: ChangeKind,
    pub object: Object,
    pub table: String,
    /// The column or index the step is about; the table's name for a table step.
    pub name: String,
    /// The statements, in order.
    pub statements: Vec<String>,
    /// Whether the step can lose data or break a running deployment.
    pub destructive: bool,
    /// Why a destructive step is destructive.
    pub why: Option<String>,
}

/// An ordered list of steps.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct Plan {
    pub changes: Vec<Change>,
}

impl Plan {
    pub fn is_empty(&self) -> bool {
        self.changes.is_empty()
    }

    /// The destructive steps.
    pub fn destructive(&self) -> impl Iterator<Item = &Change> {
        self.changes.iter().filter(|c| c.destructive)
    }

    /// The plan as a reviewable SQL script, each destructive step preceded by
    /// a comment saying what it loses.
    pub fn sql(&self) -> String {
        let mut s = String::new();
        for c in &self.changes {
            if let Some(why) = &c.why {
                s.push_str("-- DESTRUCTIVE: ");
                s.push_str(why);
                s.push('\n');
            }
            for st in &c.statements {
                s.push_str(st);
                s.push_str(";\n");
            }
        }
        s
    }
}

/// Decides whether one destructive step may run.
pub type AcceptFn = Box<dyn Fn(&Change) -> bool + Send + Sync>;

/// Options for [`plan`] and [`auto`]. The default is the safe one: no
/// destructive step, every table the database has considered.
#[derive(Default)]
pub struct AutoOptions {
    /// Permits every destructive step.
    pub allow_destructive: bool,
    /// Permits each destructive step it returns true for — say, the index
    /// replacements of a reviewed plan — while still refusing the rest.
    pub accept: Option<AcceptFn>,
    /// Leaves alone every table no model declares, rather than dropping it.
    pub declared_only: bool,
}

impl AutoOptions {
    pub fn allow_destructive(mut self) -> Self {
        self.allow_destructive = true;
        self
    }

    pub fn accept(mut self, f: impl Fn(&Change) -> bool + Send + Sync + 'static) -> Self {
        self.accept = Some(Box::new(f));
        self
    }

    pub fn declared_only(mut self) -> Self {
        self.declared_only = true;
        self
    }

    fn refused(&self, plan: &Plan) -> Vec<Change> {
        if self.allow_destructive {
            return Vec::new();
        }
        plan.destructive()
            .filter(|c| !self.accept.as_ref().is_some_and(|f| f(c)))
            .cloned()
            .collect()
    }
}

impl fmt::Debug for AutoOptions {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("AutoOptions")
            .field("allow_destructive", &self.allow_destructive)
            .field("accept", &self.accept.is_some())
            .field("declared_only", &self.declared_only)
            .finish()
    }
}

/// A plan held destructive steps nobody allowed. Nothing was applied.
#[derive(Debug, Clone)]
pub struct DestructiveError {
    pub plan: Plan,
    /// The steps that were refused.
    pub refused: Vec<Change>,
}

impl fmt::Display for DestructiveError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        writeln!(
            f,
            "stormbreaker: migration refused, nothing applied: {} step(s) can lose data:",
            self.refused.len()
        )?;
        for c in &self.refused {
            writeln!(
                f,
                "  - {}.{}: {}",
                c.table,
                c.name,
                c.why.as_deref().unwrap_or("destructive")
            )?;
        }
        write!(
            f,
            "Read them, then set AutoOptions::allow_destructive or accept the steps you reviewed."
        )
    }
}

/// The steps that would bring the database to the models, without applying
/// them.
pub fn plan<E>(db: &E, models: &[&'static TableDef], opts: &AutoOptions) -> Result<Plan>
where
    E: Executor + ?Sized,
    E::Dialect: Introspect,
{
    let live = <E::Dialect as Introspect>::tables(db)?;
    let want: Vec<_> = models.iter().map(|t| t.to_table()).collect();
    Ok(diff::<E::Dialect>(&want, &live, opts.declared_only))
}

/// Brings the database to the models, in one transaction. See the module
/// documentation for what it refuses and why.
pub fn auto<DB>(db: &DB, models: &[&'static TableDef], opts: AutoOptions) -> Result<Plan>
where
    DB: Database,
    DB::Dialect: Introspect,
{
    let tx = db.begin()?;
    let locked = match <DB::Dialect as Dialect>::migration_lock() {
        Some(lock) => {
            let rows = tx.query(lock, &[])?;
            // GET_LOCK answers 0 when it timed out and NULL on an error.
            let got = rows.first().and_then(|r| r.first()).cloned();
            if matches!(got, Some(Value::I64(0) | Value::Null(_))) {
                tx.rollback()?;
                return Err(Error::Unsupported("timed out waiting for the migration lock".into()));
            }
            true
        }
        None => false,
    };
    let result = apply::<DB>(&tx, models, &opts);
    if locked {
        if let Some(unlock) = <DB::Dialect as Dialect>::migration_unlock() {
            // On a pooled connection a named lock outlives the transaction.
            let _ = tx.query(unlock, &[]);
        }
    }
    match result {
        Ok(plan) => {
            tx.commit()?;
            Ok(plan)
        }
        Err(e) => {
            tx.rollback()?;
            Err(e)
        }
    }
}

fn apply<DB>(tx: &DB::Tx, models: &[&'static TableDef], opts: &AutoOptions) -> Result<Plan>
where
    DB: Database,
    DB::Dialect: Introspect,
{
    let plan = plan(tx, models, opts)?;
    let refused = opts.refused(&plan);
    if !refused.is_empty() {
        return Err(Error::Destructive(DestructiveError { plan, refused }));
    }
    for c in &plan.changes {
        for st in &c.statements {
            tx.execute(st, &[])?;
        }
    }
    <DB::Dialect as Introspect>::before_commit(tx)?;
    Ok(plan)
}
