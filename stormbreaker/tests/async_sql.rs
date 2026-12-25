//! The async API sends the statements the blocking API sends. No database:
//! an executor that records what it is given.

use std::cell::RefCell;

use stormbreaker::aio::{AsyncCrud, AsyncExecutor};
use stormbreaker::prelude::*;
use stormbreaker::{Row, Value};

#[derive(Model, Debug, Clone, PartialEq)]
#[storm(table = "items")]
struct Item {
    #[storm(primary_key, auto_increment)]
    id: i64,
    name: String,
    #[storm(soft_delete)]
    deleted_at: Option<chrono::DateTime<chrono::Utc>>,
}

#[derive(Default)]
struct Recorder {
    sent: RefCell<Vec<(String, Vec<Value>)>>,
}

impl AsyncExecutor for Recorder {
    type Dialect = Postgres;

    async fn query(&self, sql: &str, args: &[Value]) -> stormbreaker::Result<Vec<Row>> {
        self.sent.borrow_mut().push((sql.to_string(), args.to_vec()));
        Ok(vec![vec![Value::I64(7)]])
    }

    async fn execute(&self, sql: &str, args: &[Value]) -> stormbreaker::Result<u64> {
        self.sent.borrow_mut().push((sql.to_string(), args.to_vec()));
        Ok(1)
    }
}

#[test]
fn async_calls_send_the_blocking_statements() {
    kinetio::block_on(async {
        let db = Recorder::default();
        let q = Item::query().filter(Item::NAME.eq("x")).limit(5);
        assert_eq!(q.count_async(&db).await.unwrap(), 7);
        q.update_async(&db, vec![Item::NAME.set("y".to_string())])
            .await
            .unwrap();
        q.delete_async(&db).await.unwrap();
        let mut it = Item {
            id: 0,
            name: "n".into(),
            deleted_at: None,
        };
        it.insert_async(&db).await.unwrap();
        assert_eq!(it.id, 7);

        let sent = db.sent.borrow();
        let sql: Vec<&str> = sent.iter().map(|(s, _)| s.as_str()).collect();
        assert_eq!(
            sql,
            [
                "SELECT COUNT(*) FROM \"items\" WHERE (\"name\" = $1 AND \"deleted_at\" IS NULL)",
                "UPDATE \"items\" SET \"name\" = $1 WHERE (\"name\" = $2 AND \"deleted_at\" IS NULL)",
                "UPDATE \"items\" SET \"deleted_at\" = CURRENT_TIMESTAMP WHERE (\"name\" = $1 AND \"deleted_at\" IS NULL)",
                "INSERT INTO \"items\" (\"name\", \"deleted_at\") VALUES ($1, $2) RETURNING \"id\"",
            ]
        );
        assert_eq!(sent[1].1, [Value::Text("y".into()), Value::Text("x".into())]);
    });
}
