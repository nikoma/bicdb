//! The session-local rows of PostgreSQL's pg_prepared_statements view.
use crate::*;
use std::sync::{Arc, Mutex};

pub(crate) const COLUMNS: [(&str, &str); 8] = [
    ("name", "text"),
    ("statement", "text"),
    ("prepare_time", "timestamptz"),
    ("parameter_types", "regtype[]"),
    ("result_types", "regtype[]"),
    ("from_sql", "bool"),
    ("generic_plans", "int8"),
    ("custom_plans", "int8"),
];

/// Metadata held alongside prepared statements by the PostgreSQL frontend.
pub struct PreparedStatementCatalogEntry {
    statement: String,
    prepare_time: String,
    parameter_oids: Vec<i32>,
    result_oids: Option<Vec<i32>>,
    from_sql: bool,
    generic_plans: i64,
    custom_plans: i64,
}

impl PreparedStatementCatalogEntry {
    pub fn new(
        statement: String,
        parameter_oids: Vec<i32>,
        result_oids: Option<Vec<i32>>,
        from_sql: bool,
    ) -> Self {
        Self {
            statement,
            prepare_time: unix_now_timestamp_string(),
            parameter_oids,
            result_oids,
            from_sql,
            generic_plans: 0,
            custom_plans: 0,
        }
    }

    fn row(&self, name: &str) -> BTreeMap<String, SqlValue> {
        let types = |oids: &[i32]| {
            SqlValue::json(JsonValue::Array(
                oids.iter().copied().map(JsonValue::from).collect(),
            ))
        };
        virtual_row([
            ("name", SqlValue::String(name.to_string())),
            ("statement", SqlValue::String(self.statement.clone())),
            ("prepare_time", SqlValue::String(self.prepare_time.clone())),
            ("parameter_types", types(&self.parameter_oids)),
            (
                "result_types",
                self.result_oids
                    .as_deref()
                    .map(types)
                    .unwrap_or(SqlValue::Null),
            ),
            ("from_sql", SqlValue::Bool(self.from_sql)),
            ("generic_plans", SqlValue::Int(self.generic_plans)),
            ("custom_plans", SqlValue::Int(self.custom_plans)),
        ])
    }
}

#[derive(Clone, Default)]
pub struct PreparedStatementCatalog {
    entries: Arc<Mutex<BTreeMap<String, PreparedStatementCatalogEntry>>>,
}

impl std::fmt::Debug for PreparedStatementCatalog {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("PreparedStatementCatalog")
            .finish_non_exhaustive()
    }
}

impl PreparedStatementCatalog {
    pub fn insert(&self, name: String, entry: PreparedStatementCatalogEntry) {
        self.entries.lock().unwrap().insert(name, entry);
    }

    pub fn remove(&self, name: &str) {
        self.entries.lock().unwrap().remove(name);
    }

    pub fn clear(&self) {
        self.entries.lock().unwrap().clear();
    }

    pub fn record_plan(&self, name: &str, generic: bool) {
        if let Some(entry) = self.entries.lock().unwrap().get_mut(name) {
            let counter = if generic {
                &mut entry.generic_plans
            } else {
                &mut entry.custom_plans
            };
            *counter = counter.saturating_add(1);
        }
    }

    pub fn memory_estimate(&self) -> usize {
        self.entries
            .lock()
            .unwrap()
            .iter()
            .fold(0, |bytes, (name, entry)| {
                bytes.saturating_add(
                    size_of::<PreparedStatementCatalogEntry>()
                        + name.capacity()
                        + entry.statement.capacity()
                        + entry.prepare_time.capacity()
                        + size_of::<i32>()
                            * (entry.parameter_oids.capacity()
                                + entry.result_oids.as_ref().map_or(0, Vec::capacity)),
                )
            })
    }
}

thread_local! {
    static ACTIVE: RefCell<Option<PreparedStatementCatalog>> = const { RefCell::new(None) };
}

/// Makes the connected frontend's prepared statements visible during execution.
pub struct PreparedStatementCatalogScope(Option<PreparedStatementCatalog>);

impl PreparedStatementCatalogScope {
    pub fn enter(catalog: &PreparedStatementCatalog) -> Self {
        Self(ACTIVE.with(|active| active.replace(Some(catalog.clone()))))
    }
}

impl Drop for PreparedStatementCatalogScope {
    fn drop(&mut self) {
        ACTIVE.with(|active| active.replace(self.0.take()));
    }
}

pub(crate) fn rows() -> Vec<BTreeMap<String, SqlValue>> {
    ACTIVE.with(|active| {
        active.borrow().as_ref().map_or_else(Vec::new, |catalog| {
            catalog
                .entries
                .lock()
                .unwrap()
                .iter()
                .map(|(name, entry)| entry.row(name))
                .collect()
        })
    })
}
