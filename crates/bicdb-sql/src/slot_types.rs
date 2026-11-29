//! Declared types of the relations a query's FROM clause materialized.
//!
//! Slot rows name their columns `qualifier.column` but carry no types: a
//! date and a timestamp both travel as text. Every comparison needs the
//! operands' SQL types to apply PostgreSQL's cross-type rules (a date
//! equals the timestamp at its midnight; `char(n)` ignores trailing blanks;
//! NUMERIC compares by value), so each relation the executor materializes
//! (base table, view, CTE reference, derived table) is recorded here under
//! its qualifiers, in a frame scoped to the query being executed.
//!
//! Lookups search the innermost frame first, as SQL name resolution does:
//! an inner subquery's alias shadows an outer one. A qualifier registered
//! twice in one frame with different column types answers "unknown" rather
//! than guessing, so the caller falls back to its untyped-safe path.

use crate::{CteResult, TableSchema};
use std::cell::RefCell;
use std::rc::Rc;
use std::sync::Arc;

#[derive(Clone)]
enum RelationTypes {
    Schema(Arc<TableSchema>),
    Columns {
        columns: Rc<[RelationColumn]>,
        row_schema: Option<Arc<TableSchema>>,
        materialized_derived: bool,
    },
}

#[derive(Clone)]
struct RelationColumn {
    name: String,
    pg_type: Option<String>,
    collation: Option<String>,
}

impl RelationTypes {
    /// `None` = the relation has no such column; `Some(None)` = it has the
    /// column but its type is unknown.
    fn column(&self, column: &str) -> Option<Option<String>> {
        match self {
            Self::Schema(schema) => schema
                .column(column)
                .map(|column| {
                    // A column with an explicit collation compares by that
                    // collation; its declared type alone does not decide.
                    column
                        .collation
                        .as_deref()
                        .is_none_or(|collation| collation == "default")
                        .then(|| column.pg_type.clone())
                })
                .or_else(|| {
                    crate::postgres_system_column_pg_type(column).map(|kind| Some(kind.to_string()))
                }),
            Self::Columns { columns, .. } => {
                columns
                    .iter()
                    .find(|entry| entry.name == column)
                    .map(|entry| {
                        entry
                            .collation
                            .as_deref()
                            .is_none_or(|name| name == "default")
                            .then(|| entry.pg_type.clone())
                            .flatten()
                    })
            }
        }
    }
}

#[derive(Default)]
struct Frame {
    relations: Vec<(String, RelationTypes)>,
}

thread_local! {
    static FRAMES: RefCell<Vec<Frame>> = const { RefCell::new(Vec::new()) };
}

/// Keeps a frame open for the duration of one query execution.
pub(crate) struct SlotTypeFrame(std::marker::PhantomData<Rc<()>>);

impl Drop for SlotTypeFrame {
    fn drop(&mut self) {
        FRAMES.with(|frames| {
            frames.borrow_mut().pop();
        });
    }
}

pub(crate) fn push_frame() -> SlotTypeFrame {
    FRAMES.with(|frames| frames.borrow_mut().push(Frame::default()));
    SlotTypeFrame(std::marker::PhantomData)
}

fn register(qualifier: &str, types: RelationTypes) {
    FRAMES.with(|frames| {
        if let Some(frame) = frames.borrow_mut().last_mut() {
            frame
                .relations
                .push((qualifier.to_ascii_lowercase(), types));
        }
    });
}

/// A base table (or partition) scanned under `qualifier`.
pub(crate) fn register_table(qualifier: &str, schema: &Arc<TableSchema>) {
    register(qualifier, RelationTypes::Schema(Arc::clone(schema)));
}

/// A relation materialized from a query result (derived table, view, CTE):
/// `columns` are its visible column names, `types` the result's column types
/// aligned with them (shorter or empty = unknown).
pub(crate) fn register_columns(qualifier: &str, columns: &[String], types: &[Option<String>]) {
    register_columns_with_collations(qualifier, columns, types, &[]);
}

pub(crate) fn register_columns_with_collations(
    qualifier: &str,
    columns: &[String],
    types: &[Option<String>],
    collations: &[Option<String>],
) {
    register_projected_columns(qualifier, columns, types, collations, None, false);
}

pub(crate) fn register_derived_columns(
    qualifier: &str,
    columns: &[String],
    types: &[Option<String>],
) {
    register_projected_columns(qualifier, columns, types, &[], None, true);
}

pub(crate) fn register_view(
    qualifier: &str,
    columns: &[String],
    cte: &CteResult,
    row_schema: Arc<TableSchema>,
) {
    register_projected_columns(
        qualifier,
        columns,
        &cte.column_types,
        &[],
        Some(row_schema),
        false,
    );
}

fn register_projected_columns(
    qualifier: &str,
    columns: &[String],
    types: &[Option<String>],
    collations: &[Option<String>],
    row_schema: Option<Arc<TableSchema>>,
    materialized_derived: bool,
) {
    let columns = columns
        .iter()
        .enumerate()
        .map(|(index, name)| RelationColumn {
            name: name.clone(),
            pg_type: types.get(index).cloned().flatten(),
            collation: collations.get(index).cloned().flatten(),
        })
        .collect::<Rc<[_]>>();
    register(
        qualifier,
        RelationTypes::Columns {
            columns,
            row_schema,
            materialized_derived,
        },
    );
}

pub(crate) fn register_cte(qualifier: &str, columns: &[String], cte: &CteResult) {
    register_columns(qualifier, columns, &cte.column_types);
}

/// A schema-qualified table reference cannot bind to an alias of a different
/// physical relation. The row layout alone loses that distinction: scanning
/// `other AS source` produces `source.payload` slots, which must not satisfy
/// `public.source.payload` from an outer query. Consult only this query's frame;
/// an outer row retains its own scope and is tried separately by the evaluator.
pub(crate) fn current_schema_qualifier_matches(parts: &[String]) -> Option<bool> {
    let [_, qualifier, _] = parts else {
        return None;
    };
    let relation = crate::relation_name_from_parts(&parts[..2]).ok()?;
    FRAMES.with(|frames| {
        let frames = frames.borrow();
        let frame = frames.last()?;
        let mut matches = None;
        for (alias, types) in &frame.relations {
            if !alias.eq_ignore_ascii_case(qualifier) {
                continue;
            }
            let same = match types {
                RelationTypes::Schema(schema)
                | RelationTypes::Columns {
                    row_schema: Some(schema),
                    ..
                } => schema.name == relation,
                RelationTypes::Columns {
                    row_schema: None, ..
                } => false,
            };
            matches = Some(matches.unwrap_or(true) && same);
        }
        matches
    })
}

/// The types emitted by the materialized derived query in this exact frame.
pub(crate) fn derived_record_array_fields(qualifier: &str) -> Option<Vec<String>> {
    FRAMES.with(|frames| {
        let frames = frames.borrow();
        let mut sources = frames
            .last()?
            .relations
            .iter()
            .filter(|(name, _)| name.eq_ignore_ascii_case(qualifier));
        let RelationTypes::Columns {
            columns,
            materialized_derived: true,
            ..
        } = &sources.next()?.1
        else {
            return None;
        };
        if sources.next().is_some() || columns.len() < 2 {
            return None;
        }
        Some(
            columns
                .iter()
                .filter(|column| {
                    column.pg_type.as_deref() == Some("record[]")
                        && columns
                            .iter()
                            .filter(|entry| entry.name == column.name)
                            .count()
                            == 1
                })
                .map(|column| column.name.clone())
                .collect(),
        )
    })
}

/// The exact named relation bound to a whole-row reference in this query.
pub(crate) fn current_row_schema(qualifier: &str) -> Option<Arc<TableSchema>> {
    FRAMES.with(|frames| {
        let frames = frames.borrow();
        let mut sources = frames
            .last()?
            .relations
            .iter()
            .filter(|(name, _)| name.eq_ignore_ascii_case(qualifier));
        let schema = match &sources.next()?.1 {
            RelationTypes::Schema(schema)
            | RelationTypes::Columns {
                row_schema: Some(schema),
                ..
            } => schema,
            RelationTypes::Columns {
                row_schema: None, ..
            } => return None,
        };
        sources.next().is_none().then(|| Arc::clone(schema))
    })
}

/// The declared type of `qualifier.column` as registered by the innermost
/// frame that knows `qualifier`: `None` = no frame registered the qualifier
/// (the caller may resolve it another way), `Some(None)` = registered but
/// unknown or ambiguous, `Some(Some(type))` = the column's type.
pub(crate) fn lookup(qualifier: &str, column: &str) -> Option<Option<String>> {
    lookup_attribute(qualifier, column, |types, column| {
        types.column(column).flatten()
    })
}

fn lookup_attribute(
    qualifier: &str,
    column: &str,
    attribute: impl Fn(&RelationTypes, &str) -> Option<String>,
) -> Option<Option<String>> {
    FRAMES.with(|frames| {
        let frames = frames.borrow();
        for frame in frames.iter().rev() {
            let mut found: Option<Option<String>> = None;
            for (name, types) in &frame.relations {
                if !name.eq_ignore_ascii_case(qualifier) {
                    continue;
                }
                let pg_type = attribute(types, column);
                found = Some(match found {
                    None => pg_type,
                    Some(previous) if previous == pg_type => previous,
                    Some(_) => None,
                });
            }
            if found.is_some() {
                return found;
            }
        }
        None
    })
}

/// Find a qualified row slot for a single quoted column containing dots.
pub(crate) fn quoted_dotted_column_slot<'a>(
    columns: impl IntoIterator<Item = &'a str>,
    column: &str,
) -> Option<usize> {
    columns.into_iter().position(|key| {
        key.strip_suffix(column)
            .and_then(|prefix| prefix.strip_suffix('.'))
            .and_then(|qualifier| lookup(qualifier, column))
            .flatten()
            .is_some()
    })
}

/// `lookup` for a slot column key (`qualifier.column`).
pub(crate) fn lookup_key(key: &str) -> Option<Option<String>> {
    // A quoted column name can itself contain dots. Try registered relation
    // qualifiers before interpreting a dot inside the column as a boundary.
    for (index, _) in key.match_indices('.').rev() {
        if let Some(found) = lookup(&key[..index], &key[index + 1..]) {
            return Some(found);
        }
    }
    None
}

pub(crate) fn lookup_key_collation(key: &str) -> Option<Option<String>> {
    for (index, _) in key.match_indices('.').rev() {
        let found = lookup_attribute(
            &key[..index],
            &key[index + 1..],
            |types, column| match types {
                RelationTypes::Schema(schema) => schema.column(column)?.collation.clone(),
                RelationTypes::Columns { columns, .. } => columns
                    .iter()
                    .find(|entry| entry.name == column)?
                    .collation
                    .clone(),
            },
        );
        if found.is_some() {
            return found;
        }
    }
    None
}
