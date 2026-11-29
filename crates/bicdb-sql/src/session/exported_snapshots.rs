//! `pg_export_snapshot()` and `SET TRANSACTION SNAPSHOT 'id'`: a
//! transaction exports its current MVCC snapshot, and another
//! session's repeatable-read transaction adopts exactly that snapshot before
//! its first query, as PostgreSQL's exported snapshots work.
//!
//! Exported snapshots are registered per database and are valid while the
//! exporting transaction is pending; the identifier only names a registered
//! entry, so a forged identifier cannot select an arbitrary snapshot.

use crate::*;
use bicdb_core::{TransactionIsolation, TransactionSnapshotExport};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{LazyLock, Mutex};

static NEXT_EXPORT: AtomicU64 = AtomicU64::new(1);

static EXPORTED: LazyLock<Mutex<HashMap<(u64, String), TransactionSnapshotExport>>> =
    LazyLock::new(|| Mutex::new(HashMap::new()));

fn invalid_identifier(id: &str) -> SqlError {
    SqlError::invalid_parameter_value(format!("invalid snapshot identifier: \"{id}\""))
}

fn missing_snapshot(id: &str) -> SqlError {
    SqlError::undefined_object(format!("snapshot \"{id}\" does not exist"))
}

fn well_formed(id: &str) -> bool {
    !id.is_empty()
        && id
            .bytes()
            .all(|byte| matches!(byte, b'0'..=b'9' | b'A'..=b'F' | b'-'))
}

fn snapshot_already_acquired() -> SqlError {
    SqlError::data_exception_public(
        "25001",
        "SET TRANSACTION SNAPSHOT must be called before any query",
        None,
    )
}

#[inline(never)]
pub(crate) fn is_export_snapshot_call(function: &Function) -> bool {
    let FunctionArguments::List(args) = &function.args else {
        return false;
    };
    if !args.args.is_empty() {
        return false;
    }
    match object_name_parts(&function.name).as_slice() {
        [name] => name == "pg_export_snapshot",
        [schema, name] => schema == "pg_catalog" && name == "pg_export_snapshot",
        _ => false,
    }
}

pub(super) fn query_exports_snapshot(query: &Query) -> bool {
    use std::ops::ControlFlow;

    sqlparser::ast::visit_expressions(query, |expr| {
        if matches!(expr, Expr::Function(function) if is_export_snapshot_call(function)) {
            ControlFlow::Break(())
        } else {
            ControlFlow::Continue(())
        }
    })
    .is_break()
}

pub(crate) fn export_snapshot(
    db: &BicDb,
    tx: Option<&Transaction>,
    in_subtransaction: bool,
) -> Result<SqlValue> {
    if in_subtransaction {
        return Err(SqlError::data_exception_public(
            "25001",
            "cannot export a snapshot from a subtransaction",
            None,
        ));
    }
    let tx = tx.ok_or_else(|| SqlError::InvalidTransactionState {
        message: "pg_export_snapshot requires an active statement transaction".into(),
    })?;
    let instance = db.instance_id();
    let exported = tx.export_read_snapshot()?;
    let mut registry = EXPORTED.lock().unwrap_or_else(|poison| poison.into_inner());
    registry.retain(|(database, _), entry| {
        *database != instance || (entry.is_live() && db.transaction_is_pending(entry.exporter()))
    });
    let id = format!(
        "{:08X}-{:08X}-{}",
        exported.exporter().0,
        exported.watermark(),
        NEXT_EXPORT.fetch_add(1, Ordering::Relaxed)
    );
    registry.insert((instance, id.clone()), exported);
    Ok(SqlValue::String(id))
}

fn snapshot_requires_fixed_isolation() -> SqlError {
    SqlError::Unsupported(
        "a snapshot-importing transaction must have isolation level SERIALIZABLE or REPEATABLE READ".into(),
    )
}

impl SqlSession<'_> {
    /// `SET TRANSACTION SNAPSHOT 'id'`.
    pub(crate) fn set_transaction_snapshot(&mut self, id: &str) -> Result<()> {
        if self.tx.is_none() {
            let isolation = self.default_transaction_isolation()?;
            if !matches!(isolation, "repeatable read" | "serializable") {
                return Err(snapshot_requires_fixed_isolation());
            }
            return self.with_statement_transaction(|session| {
                session.adopt_transaction_snapshot(id, isolation == "serializable")
            });
        }
        let serializable = self
            .session_gucs
            .get("transaction_isolation")
            .is_some_and(|level| level == "serializable");
        self.adopt_transaction_snapshot(id, serializable)
    }

    fn adopt_transaction_snapshot(&mut self, id: &str, serializable: bool) -> Result<()> {
        let instance = self.db_ref().instance_id();
        let tx = self
            .tx
            .as_ref()
            .expect("snapshot import has an owning transaction");
        if tx.statement_snapshot_acquired()
            || tx.write_len() != 0
            || tx.lock_len() != 0
            || self.in_subtransaction()
        {
            return Err(snapshot_already_acquired());
        }
        if tx.isolation() != TransactionIsolation::RepeatableRead {
            return Err(snapshot_requires_fixed_isolation());
        }
        let read_only = self.transaction_read_only();
        let deferrable = self
            .session_gucs
            .get("transaction_deferrable")
            .is_some_and(|value| value == "on");
        if !well_formed(id) {
            return Err(invalid_identifier(id));
        }
        let entry = EXPORTED
            .lock()
            .unwrap_or_else(|poison| poison.into_inner())
            .get(&(instance, id.to_string()))
            .cloned()
            .filter(|entry| {
                entry.is_live() && self.db_ref().transaction_is_pending(entry.exporter())
            })
            .ok_or_else(|| missing_snapshot(id))?;
        let tx = self.tx.as_mut().expect("checked above");
        let adopted = if serializable {
            tx.adopt_postgres_serializable_snapshot(&entry, read_only, deferrable)
        } else {
            tx.adopt_read_snapshot(&entry)
        };
        adopted.map_err(|error| match error {
            BicDbError::TransactionConflict(message)
                if message.contains("before transaction access") =>
            {
                snapshot_already_acquired()
            }
            BicDbError::TransactionConflict(_) => missing_snapshot(id),
            BicDbError::Unsupported(message) => SqlError::Unsupported(message),
            other => other.into(),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn embedded_statement_exports_expire_at_statement_end() {
        let dir = tempfile::tempdir().unwrap();
        let mut db = BicDb::open(dir.path()).unwrap();
        let mut session = SqlSession::new(&mut db);
        for sql in [
            "SELECT pg_export_snapshot()",
            "SELECT pg_catalog.pg_export_snapshot() FROM (VALUES (1)) AS row_view(n)",
        ] {
            let rows = session.execute(sql).unwrap().rows;
            let SqlValue::String(id) = &rows[0][0] else {
                panic!("expected an exported snapshot identifier: {rows:?}");
            };
            assert!(well_formed(id));
            session
                .execute("BEGIN ISOLATION LEVEL REPEATABLE READ")
                .unwrap();
            let error = session
                .execute(&format!("SET TRANSACTION SNAPSHOT '{id}'"))
                .unwrap_err();
            assert!(error.to_string().contains("does not exist"), "{error}");
            session.execute("ROLLBACK").unwrap();
        }
    }
    #[test]
    fn plpgsql_exception_block_runs_in_a_subtransaction() {
        let dir = tempfile::tempdir().unwrap();
        let mut db = BicDb::open(dir.path()).unwrap();
        let mut session = SqlSession::new(&mut db);
        session
            .execute(
                "CREATE FUNCTION export_in_exception_block() RETURNS boolean LANGUAGE plpgsql AS $$
             BEGIN
                 PERFORM pg_export_snapshot();
                 RETURN false;
             EXCEPTION WHEN SQLSTATE '25001' THEN
                 RETURN true;
             END $$",
            )
            .unwrap();
        let result = session
            .execute("SELECT export_in_exception_block()")
            .unwrap();
        assert_eq!(result.rows, vec![vec![SqlValue::Bool(true)]]);
    }
}
