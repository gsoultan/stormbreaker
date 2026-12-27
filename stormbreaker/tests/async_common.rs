//! The async API, the same on every engine it runs on.

#![allow(dead_code)]

use stormbreaker::aio::{AsyncCrud, AsyncDatabase, AsyncExecutor, AsyncTransaction};
use stormbreaker::prelude::*;
use stormbreaker::schema::TableDef;
use stormbreaker::{ConstraintKind, Error, OnConflict, Tracked};

#[derive(Model, Debug, Clone, PartialEq)]
#[storm(table = "notes")]
#[storm(hooks)]
pub struct Note {
    #[storm(primary_key, auto_increment)]
    pub id: i64,
    #[storm(unique, max_len = 100)]
    pub slug: String,
    pub body: String,
    pub stars: i32,
    #[storm(soft_delete)]
    pub deleted_at: Option<chrono::DateTime<chrono::Utc>>,
    #[storm(skip)]
    pub found: bool,
}

impl Hooks for Note {
    // Changes only the row: runs under the async API as it does blocking.
    fn before_create<E: Executor + ?Sized>(&mut self, _db: &E) -> stormbreaker::Result<()> {
        if self.slug.is_empty() {
            return Err(Error::Unsupported("a note needs a slug".into()));
        }
        self.slug = self.slug.to_lowercase();
        Ok(())
    }

    fn after_find<E: Executor + ?Sized>(&mut self, _db: &E) -> stormbreaker::Result<()> {
        self.found = true;
        Ok(())
    }

    // Queries: refused under the async API.
    fn before_delete<E: Executor + ?Sized>(&self, db: &E) -> stormbreaker::Result<()> {
        if self.body == "audited" {
            db.execute("SELECT 1", &[])?;
        }
        Ok(())
    }
}

/// A table with a key the model supplies, for inserts that read no key.
#[derive(Model, Debug, Clone, PartialEq)]
#[storm(table = "tags")]
pub struct Tag {
    #[storm(primary_key, max_len = 40)]
    pub name: String,
    pub uses: i64,
}

pub const MODELS: &[&TableDef] = &[Note::TABLE, Tag::TABLE];

fn note(slug: &str, stars: i32) -> Note {
    Note {
        id: 0,
        slug: slug.into(),
        body: "b".into(),
        stars,
        deleted_at: None,
        found: false,
    }
}

pub async fn shared<DB: AsyncDatabase>(db: &DB) {
    // Inserts write keys back; the hook changed the row first.
    let mut a = note("Alpha", 3);
    a.insert_async(db).await.unwrap();
    assert!(a.id > 0);
    assert_eq!(a.slug, "alpha");
    let mut many = vec![note("b", 1), note("c", 5), note("d", 2)];
    Note::insert_many_async(&mut many, db).await.unwrap();
    let ids: Vec<i64> = many.iter().map(|n| n.id).collect();
    assert!(ids.windows(2).all(|w| w[1] > w[0]) && ids[0] > a.id, "{ids:?}");
    assert!(matches!(note("", 0).insert_async(db).await, Err(Error::Unsupported(_))));

    // Reads run after_find.
    let got = Note::get_async(db, a.id).await.unwrap();
    assert!(got.found);
    assert_eq!(got.slug, "alpha");
    assert!(Note::find_async(db, -1).await.unwrap().is_none());
    assert!(matches!(Note::get_async(db, -1).await, Err(Error::NotFound)));

    let q = Note::query().filter(Note::STARS.gt(1)).order_by(Note::STARS.desc());
    let top: Vec<String> = q.all_async(db).await.unwrap().into_iter().map(|n| n.slug).collect();
    assert_eq!(top, ["c", "alpha", "d"]);
    assert_eq!(q.count_async(db).await.unwrap(), 3);
    assert!(q.exists_async(db).await.unwrap());
    assert_eq!(q.first_async(db).await.unwrap().unwrap().slug, "c");
    assert_eq!(q.pluck_async(db, Note::STARS).await.unwrap(), [5, 3, 2]);
    assert_eq!(
        q.project_async(db, (Note::SLUG, Note::STARS)).await.unwrap()[0],
        ("c".to_string(), 5)
    );
    assert_eq!(
        Note::query()
            .filter(Note::STARS.lt(5))
            .count_by_async(db, Note::STARS)
            .await
            .unwrap(),
        [(1, 1), (2, 1), (3, 1)]
    );
    assert!(!Note::query()
        .filter(Note::STARS.gt(100))
        .exists_async(db)
        .await
        .unwrap());

    // Updates.
    let mut c = many[1].clone();
    c.body = "changed".into();
    assert_eq!(c.update_async(db).await.unwrap(), 1);
    c.stars = 6;
    c.body = "not saved".into();
    assert_eq!(c.update_columns_async(db, &[Note::STARS.any()]).await.unwrap(), 1);
    let c2 = Note::get_async(db, c.id).await.unwrap();
    assert_eq!((c2.stars, c2.body.as_str()), (6, "changed"));
    let mut t = Tracked::new(c2);
    assert_eq!(t.save_async(db).await.unwrap(), 0);
    t.stars = 7;
    assert_eq!(t.save_async(db).await.unwrap(), 1);
    assert_eq!(t.save_async(db).await.unwrap(), 0);
    let n = Note::query()
        .filter(Note::SLUG.eq("b"))
        .update_async(db, vec![Note::STARS.set(9)])
        .await
        .unwrap();
    assert_eq!(n, 1);
    assert!(matches!(
        Note::query().update_async(db, vec![Note::STARS.set(0)]).await,
        Err(Error::Unsupported(_))
    ));

    // Upserts.
    let mut dup = note("alpha", 1);
    assert!(!dup
        .upsert_async(db, OnConflict::columns([Note::SLUG.any()]))
        .await
        .unwrap());
    let mut dup = note("ALPHA", 8);
    assert!(dup
        .upsert_async(db, OnConflict::columns([Note::SLUG.any()]).update([Note::STARS.any()]))
        .await
        .unwrap());
    assert_eq!(dup.id, a.id);
    assert_eq!(Note::get_async(db, a.id).await.unwrap().stars, 8);
    let mut tag = Tag {
        name: "rust".into(),
        uses: 1,
    };
    tag.insert_async(db).await.unwrap();
    let mut tags = vec![
        Tag {
            name: "orm".into(),
            uses: 2,
        },
        Tag {
            name: "sql".into(),
            uses: 3,
        },
    ];
    Tag::insert_many_async(&mut tags, db).await.unwrap();
    assert_eq!(Tag::query().count_async(db).await.unwrap(), 3);

    // Constraint errors come through as they do blocking.
    match note("alpha", 0).insert_async(db).await {
        Err(Error::Constraint(c)) => assert_eq!(c.kind, ConstraintKind::Unique),
        other => panic!("expected a unique violation, got {other:?}"),
    }

    // Soft delete, restore, force delete.
    let d = many[2].clone();
    assert_eq!(d.delete_async(db).await.unwrap(), 1);
    assert!(Note::find_async(db, d.id).await.unwrap().is_none());
    assert_eq!(d.restore_async(db).await.unwrap(), 1);
    assert!(Note::find_async(db, d.id).await.unwrap().is_some());
    assert_eq!(d.force_delete_async(db).await.unwrap(), 1);
    assert_eq!(
        Note::query().filter(Note::SLUG.eq("b")).delete_async(db).await.unwrap(),
        1
    );
    assert_eq!(
        Note::query()
            .filter(Note::SLUG.eq("b"))
            .restore_async(db)
            .await
            .unwrap(),
        1
    );
    assert!(matches!(
        Note::query().delete_async(db).await,
        Err(Error::Unsupported(_))
    ));

    // A hook that queries is refused before the write.
    let mut audited = note("audited", 0);
    audited.body = "audited".into();
    audited.insert_async(db).await.unwrap();
    match audited.delete_async(db).await {
        Err(Error::Unsupported(m)) => assert!(m.contains("async"), "{m}"),
        other => panic!("expected the hook to be refused, got {other:?}"),
    }
    assert!(Note::find_async(db, audited.id).await.unwrap().is_some());

    // Raw SQL.
    let total: i64 = Note::query().count_async(db).await.unwrap();
    let raw = stormbreaker::sql!("SELECT COUNT(*) FROM notes WHERE stars >= {}", 0i32);
    let (n,): (i64,) = raw.query_as_async(db).await.unwrap().pop().unwrap();
    assert_eq!(n, total);
    let gone = stormbreaker::sql!("DELETE FROM tags WHERE uses > {}", 2i64);
    assert_eq!(gone.execute_async(db).await.unwrap(), 1);

    // Transactions: commit keeps, rollback and drop discard.
    let tx = db.begin().await.unwrap();
    let mut x = note("tx-commit", 1);
    x.insert_async(&tx).await.unwrap();
    assert!(Note::find_async(&tx, x.id).await.unwrap().is_some());
    tx.commit().await.unwrap();
    assert!(Note::find_async(db, x.id).await.unwrap().is_some());

    let tx = db.begin().await.unwrap();
    let mut y = note("tx-rollback", 1);
    y.insert_async(&tx).await.unwrap();
    tx.rollback().await.unwrap();
    assert!(Note::find_async(db, y.id).await.unwrap().is_none());

    let tx = db.begin().await.unwrap();
    let mut z = note("tx-dropped", 1);
    z.insert_async(&tx).await.unwrap();
    drop(tx);
    assert!(Note::query()
        .filter(Note::SLUG.eq("tx-dropped"))
        .first_async(db)
        .await
        .unwrap()
        .is_none());

    // Executors pass by reference, too.
    let by_ref: &DB = db;
    assert_eq!(AsyncExecutor::query(&by_ref, "SELECT 1", &[]).await.unwrap().len(), 1);
}
