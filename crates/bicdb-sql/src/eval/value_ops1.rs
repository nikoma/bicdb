//! Split out of the parent module to keep files digestible; behavior
//! unchanged. Items are re-exported from the parent via `pub(crate) use`.
use super::*;
#[allow(unused_imports)]
use crate::*;

pub(crate) fn eval_privilege_function_value(
    db: &BicDb,
    transaction: Option<&Transaction>,
    name: &str,
    args: &[SqlValue],
    session_gucs: &HashMap<String, String>,
) -> Result<Option<SqlValue>> {
    match name {
        "has_schema_privilege" | "pg_catalog.has_schema_privilege" => {
            if matches!(args.len(), 2 | 3)
                && args.iter().any(|value| matches!(value, SqlValue::Null))
            {
                return Ok(Some(SqlValue::Null));
            }
            Ok(Some(SqlValue::Bool(has_schema_privilege(db, args)?)))
        }
        "has_table_privilege" | "pg_catalog.has_table_privilege" => {
            if matches!(args.len(), 2 | 3)
                && args.iter().any(|value| matches!(value, SqlValue::Null))
            {
                return Ok(Some(SqlValue::Null));
            }
            Ok(Some(SqlValue::Bool(has_table_privilege_as(
                db,
                args,
                &current_user_from_gucs(session_gucs),
            )?)))
        }
        "pg_partition_root" | "pg_catalog.pg_partition_root" => {
            if args.len() != 1 {
                return Err(SqlError::undefined_function(
                    "function pg_partition_root expects one argument",
                ));
            }
            Ok(Some(crate::partition_info::partition_root(db, &args[0])?))
        }
        "has_column_privilege"
        | "pg_catalog.has_column_privilege"
        | "has_any_column_privilege"
        | "pg_catalog.has_any_column_privilege" => {
            crate::column_privileges::has_column_privilege_value(
                db,
                name,
                args,
                &current_user_from_gucs(session_gucs),
            )
        }
        "has_function_privilege" | "pg_catalog.has_function_privilege" => {
            if args.iter().any(|value| matches!(value, SqlValue::Null)) {
                return Ok(Some(SqlValue::Null));
            }
            Ok(Some(SqlValue::Bool(has_function_privilege(db, args)?)))
        }
        "has_largeobject_privilege" | "pg_catalog.has_largeobject_privilege" => Ok(Some(
            crate::pg_large_objects::functions::has_largeobject_privilege(
                db,
                args,
                &current_user_from_gucs(session_gucs),
            )?,
        )),
        "has_foreign_data_wrapper_privilege"
        | "pg_catalog.has_foreign_data_wrapper_privilege"
        | "has_server_privilege"
        | "pg_catalog.has_server_privilege" => Ok(Some(crate::foreign_data::has_privilege_value(
            db,
            transaction,
            name,
            args,
            &current_user_from_gucs(session_gucs),
        )?)),
        "has_type_privilege" | "pg_catalog.has_type_privilege" => {
            if args.iter().any(|value| matches!(value, SqlValue::Null)) {
                return Ok(Some(SqlValue::Null));
            }
            Ok(Some(SqlValue::Bool(has_type_privilege(
                db,
                args,
                &current_user_from_gucs(session_gucs),
            )?)))
        }
        "obj_description" | "pg_catalog.obj_description"
            if args.len() >= 2
                && sql_value_text(&args[1])
                    .is_some_and(|catalog| catalog.eq_ignore_ascii_case("pg_type")) =>
        {
            Ok(Some(
                args.first()
                    .and_then(sql_value_i64)
                    .map(|oid| user_type_comment_by_oid(db, oid))
                    .transpose()?
                    .flatten()
                    .map(SqlValue::String)
                    .unwrap_or(SqlValue::Null),
            ))
        }
        "obj_description" | "pg_catalog.obj_description"
            if matches!(args.len(), 1 | 2)
                && args.get(1).is_none_or(|catalog| {
                    sql_value_text(catalog)
                        .is_some_and(|catalog| catalog.eq_ignore_ascii_case("pg_class"))
                }) =>
        {
            Ok(Some(
                args.first()
                    .and_then(|value| relation_oid_argument(db, value))
                    .map(|oid| relation_comment_by_oid(db, oid, None))
                    .transpose()?
                    .flatten()
                    .map(SqlValue::String)
                    .unwrap_or(SqlValue::Null),
            ))
        }
        "col_description" | "pg_catalog.col_description" if args.len() == 2 => {
            let (Some(oid), Some(attnum)) =
                (relation_oid_argument(db, &args[0]), sql_value_i64(&args[1]))
            else {
                return Ok(Some(SqlValue::Null));
            };
            Ok(Some(
                relation_comment_by_oid(db, oid, Some(attnum))?
                    .map(SqlValue::String)
                    .unwrap_or(SqlValue::Null),
            ))
        }
        "pg_get_userbyid" | "pg_catalog.pg_get_userbyid" => {
            let [value] = args else {
                return Err(SqlError::InvalidSql(
                    "pg_get_userbyid expects one OID".into(),
                ));
            };
            if matches!(value, SqlValue::Null) {
                return Ok(Some(SqlValue::Null));
            }
            let oid = sql_value_i64(value)
                .ok_or_else(|| SqlError::InvalidSql("pg_get_userbyid requires an OID".into()))?;
            if oid == crate::planner::PG_DATABASE_OWNER_OID {
                return Ok(Some(SqlValue::String("pg_database_owner".into())));
            }
            let name = list_roles(db)?
                .into_iter()
                .find(|role| role_oid(&role.name) == oid)
                .map(|role| role.name)
                .unwrap_or_else(|| format!("unknown (OID={oid})"));
            Ok(Some(SqlValue::String(name)))
        }
        "pg_has_role" | "pg_catalog.pg_has_role" => {
            if args.iter().any(|value| matches!(value, SqlValue::Null)) {
                return Ok(Some(SqlValue::Null));
            }
            Ok(Some(SqlValue::Bool(pg_has_role(
                db,
                args,
                &current_user_from_gucs(session_gucs),
            )?)))
        }
        _ => Ok(None),
    }
}

pub(crate) fn eval_db_catalog_function_value(
    db: &BicDb,
    name: &str,
    args: &[SqlValue],
    snapshot_watermark: Option<u64>,
    session_gucs: Option<&HashMap<String, String>>,
) -> Result<Option<SqlValue>> {
    // Fixed-name metadata/operator callers have no application execution
    // engine. Application expression paths use the explicit context variant.
    eval_db_catalog_function_value_with_engine(
        db,
        name,
        args,
        snapshot_watermark,
        session_gucs,
        None,
    )
}

/// `pg_table_is_visible(oid)` for a table: whether its unqualified name
/// resolves to it through the search path (the temporary schema first). A
/// table hidden by an earlier schema's relation of the same name, or in a
/// schema off the path, is not visible. `None` when the OID is not a table.
fn table_is_visible(db: &BicDb, oid: &SqlValue) -> Result<Option<SqlValue>> {
    let Some(oid) = sql_value_i64(oid).or_else(|| oid.to_cell().trim().parse::<i64>().ok()) else {
        return Ok(Some(SqlValue::Null));
    };
    let Some(schema) = list_schemas(db)?
        .into_iter()
        .find(|schema| table_relation_oid(schema) == oid)
    else {
        return Ok(None);
    };
    let logical = catalog_display_name(&schema.name);
    let path = crate::search_path::active_path()
        .map(|path| path.to_vec())
        .unwrap_or_else(|| vec!["public".to_string()]);
    for namespace in path {
        let encoded = relation_name_from_parts(&[namespace.clone(), logical.clone()])?;
        if resolve_relation_name_memoized(db, &encoded).is_some() {
            return Ok(Some(SqlValue::Bool(namespace == schema.schema_name)));
        }
    }
    Ok(Some(SqlValue::Bool(false)))
}

/// The regclass argument of `pg_partition_ancestors`: an OID or a relation
/// name. Outlined: the catalog function evaluator's frame is large.
#[inline(never)]
fn partition_ancestor_oid_argument(db: &BicDb, value: &SqlValue) -> Result<Option<i64>> {
    if matches!(value, SqlValue::Null) {
        return Ok(None);
    }
    if let Some(oid) = sql_value_i64(value).or_else(|| value.to_cell().trim().parse::<i64>().ok()) {
        return Ok(Some(oid));
    }
    resolve_regclass_oid(db, value.to_cell().trim())
}

/// Result types shared by PostgreSQL projection typing and Describe.
pub(crate) fn temp_schema_function_pg_type(name: &str, arity: usize) -> Option<&'static str> {
    match (name.strip_prefix("pg_catalog.").unwrap_or(name), arity) {
        ("pg_my_temp_schema", 0) => Some("oid"),
        ("pg_is_other_temp_schema", 1) => Some("bool"),
        _ => None,
    }
}

pub(crate) fn eval_db_catalog_function_value_with_engine(
    db: &BicDb,
    name: &str,
    args: &[SqlValue],
    snapshot_watermark: Option<u64>,
    session_gucs: Option<&HashMap<String, String>>,
    query_engine: Option<&SqlEngine<'_>>,
) -> Result<Option<SqlValue>> {
    let bare_name = name.strip_prefix("pg_catalog.").unwrap_or(name);
    if matches!(
        bare_name,
        "table_to_xml"
            | "query_to_xml"
            | "table_to_xmlschema"
            | "table_to_xml_and_xmlschema"
            | "query_to_xmlschema"
            | "query_to_xml_and_xmlschema"
            | "cursor_to_xmlschema"
            | "schema_to_xml"
            | "schema_to_xmlschema"
            | "schema_to_xml_and_xmlschema"
            | "cursor_to_xml"
            | "database_to_xml"
            | "database_to_xmlschema"
            | "database_to_xml_and_xmlschema"
    ) {
        if let Some(engine) = query_engine {
            return engine.eval_xml_mapping(bare_name, args);
        }
    }

    if bare_name == "pg_partition_ancestors" && args.len() == 1 {
        if let Some(oid) =
            sql_value_i64(&args[0]).or_else(|| args[0].to_cell().trim().parse::<i64>().ok())
        {
            if let Some(schema) = list_schemas(db)?
                .into_iter()
                .find(|schema| table_relation_oid(schema) == oid)
            {
                // A table outside a partition tree is its only ancestor; a
                // partition's chain is a set (the SELECT-list form is
                // rewritten through `bicdb_partition_ancestor_oids`).
                if schema.partition_of.is_some() {
                    return Err(SqlError::Unsupported(
                        "pg_partition_ancestors of a partition is not supported here".to_string(),
                    ));
                }
                return Ok(Some(SqlValue::Int(oid)));
            }
        }
    }
    if bare_name == "bicdb_partition_ancestor_oids" && args.len() == 1 {
        let Some(oid) = partition_ancestor_oid_argument(db, &args[0])? else {
            return Ok(Some(SqlValue::Null));
        };
        let schemas = list_schemas(db)?;
        let mut chain = Vec::new();
        let mut current = schemas
            .iter()
            .find(|schema| table_relation_oid(schema) == oid);
        while let Some(schema) = current {
            chain.push(SqlValue::Int(table_relation_oid(schema)));
            current = schema.partition_of.as_ref().and_then(|link| {
                schemas
                    .iter()
                    .find(|candidate| candidate.name == link.parent_table)
            });
            if chain.len() > schemas.len() {
                break;
            }
        }
        return Ok(Some(array_value(chain)));
    }
    if bare_name == "pg_table_is_visible" && args.len() == 1 {
        if let Some(visible) = table_is_visible(db, &args[0])? {
            return Ok(Some(visible));
        }
    }
    if oracle::current_time::pg_type(bare_name).is_some() {
        return oracle::current_time::evaluate(db, bare_name, args).map(Some);
    }
    if bare_name == "bicdb_oracle_sys_context" {
        if let Some(gucs) = session_gucs {
            return oracle::session_context::evaluate(db, args, gucs).map(Some);
        }
        return Err(SqlError::Unsupported(
            "SYS_CONTEXT requires a session execution context".into(),
        ));
    }
    // These evaluators receive values only and cannot access database state.
    // Resolve registered Oracle scalar helpers before the administrative gate;
    // unknown names still pass through the normal privilege checks below.
    if !bare_name.contains('.') && bare_name.starts_with("bicdb_oracle_") {
        if let Some(value) = eval_pg_scalar_extra(bare_name, args)? {
            return Ok(Some(value));
        }
    }
    // IS JSON lowers to a value-only predicate, including inside CHECK
    // constraints. It must remain usable by ordinary writers just like the
    // SQL predicate itself. Match this exact helper, never the bicdb_ prefix:
    // administrative functions below still require the effective superuser.
    if bare_name == "bicdb_is_json" {
        return crate::jsonb::eval_json_function_value(bare_name, args);
    }
    // A qualified user-schema name is not a builtin name, even when that
    // schema starts with bicdb_. Catalog builtins are unqualified or pg_catalog.
    if !bare_name.contains('.') && (bare_name.starts_with("bicdb_") || bare_name == "travel_time") {
        // Authorization keys on the EFFECTIVE role, never `session_user`:
        // `SET ROLE` must drop privilege here exactly as it does at the table
        // gate. Keying on `session_user` left every bicdb_* admin function —
        // including state-mutating ones like bicdb_advance_transaction_floor —
        // callable for the life of a superuser-authenticated pooled connection
        // that had lowered its role per tenant. See the doctrine on
        // `SqlSession::current_user_is_superuser`.
        let role = session_gucs
            .map(current_user_from_gucs)
            .unwrap_or_else(current_role_name);
        let superuser = role == BOOTSTRAP_ROLE_NAME
            || load_role_schema(db, &role)?.is_some_and(|role| role.superuser);
        if !superuser {
            return Err(SqlError::BicDb(BicDbError::Authorization(format!(
                "permission denied for function {bare_name}: superuser is required"
            ))));
        }
    }
    // Resolve a commit reported with SQLSTATE 08007 (outcome unknown) by
    // the incarnation and commit sequence in its DETAIL. Superuser only
    // (the bicdb_ gate above). See docs/durability-failure-handling.md.
    if bare_name == "bicdb_commit_outcome" {
        if args.len() != 2 {
            return Err(SqlError::InvalidSql(format!(
                "bicdb_commit_outcome expects 2 arguments (incarnation, commit_seq), got {}",
                args.len()
            )));
        }
        if args
            .iter()
            .any(|argument| matches!(argument, SqlValue::Null))
        {
            return Ok(Some(SqlValue::Null));
        }
        let SqlValue::String(incarnation) = &args[0] else {
            return Err(SqlError::InvalidSql(
                "bicdb_commit_outcome: incarnation must be text".into(),
            ));
        };
        let sequence = sql_value_i64(&args[1])
            .and_then(|sequence| u64::try_from(sequence).ok())
            .ok_or_else(|| {
                SqlError::InvalidSql(
                    "bicdb_commit_outcome: commit_seq must be a non-negative integer".into(),
                )
            })?;
        let resolution = db.resolve_commit_outcome(incarnation, sequence)?;
        return Ok(Some(SqlValue::String(resolution.as_str().to_string())));
    }
    if let Some(value) = eval_fts_db_function_value(db, name, args, session_gucs, query_engine)? {
        return Ok(Some(value));
    }
    // Flashback SCN functions (Oracle DBMS_FLASHBACK / SCN_TO_TIMESTAMP).
    // They expose only the clock, never data, so they need no privilege.
    match bare_name {
        "current_scn" => {
            require_arg_count(bare_name, args, 0)?;
            let scn = db.current_scn()?;
            return Ok(Some(SqlValue::Int(i64::try_from(scn).map_err(|_| {
                SqlError::InvalidSql(format!("SCN {scn} exceeds int8"))
            })?)));
        }
        "scn_to_timestamp" => {
            require_arg_count(bare_name, args, 1)?;
            if matches!(args[0], SqlValue::Null) {
                return Ok(Some(SqlValue::Null));
            }
            let scn = sql_value_i64(&args[0])
                .and_then(|scn| u64::try_from(scn).ok())
                .ok_or_else(|| {
                    SqlError::InvalidSql(format!("invalid SCN {}", args[0].to_cell()))
                })?;
            return Ok(Some(SqlValue::String(
                crate::engine::flashback::timestamp_text_from_unix_micros(
                    bicdb_core::scn_to_unix_micros(scn),
                ),
            )));
        }
        "timestamp_to_scn" => {
            require_arg_count(bare_name, args, 1)?;
            if matches!(args[0], SqlValue::Null) {
                return Ok(Some(SqlValue::Null));
            }
            let micros =
                crate::engine::flashback::unix_micros_from_timestamp_text(&args[0].to_cell())?;
            return Ok(Some(SqlValue::Int(
                bicdb_core::unix_micros_to_scn(micros) as i64
            )));
        }
        "pg_relation_size" | "pg_table_size" | "pg_total_relation_size" | "pg_indexes_size" => {
            return pg_relation_storage_size(db, bare_name, args, session_gucs).map(Some);
        }
        // Disk space of the connected database (its data directory). Each
        // database is its own store, so another database's size is not
        // visible from here.
        "pg_database_size" => {
            require_arg_count(bare_name, args, 1)?;
            let current = session_gucs
                .map(current_database_from_gucs)
                .unwrap_or_else(|| "bicdb".to_string());
            match &args[0] {
                SqlValue::Null => return Ok(Some(SqlValue::Null)),
                SqlValue::String(requested) => {
                    if *requested != current {
                        return Err(SqlError::data_exception(
                            "3D000",
                            format!("database \"{requested}\" does not exist"),
                            None,
                        ));
                    }
                }
                value @ SqlValue::Int(_) => {
                    let oid = i64::from(oid_value(value)?);
                    let database = pg_database_rows(db)?.into_iter().find(|row| {
                        matches!(row.get("oid"), Some(SqlValue::Int(candidate)) if *candidate == oid)
                    });
                    let Some(database) = database else {
                        return Err(SqlError::undefined_object(format!(
                            "database with OID {oid} does not exist"
                        )));
                    };
                    if !matches!(database.get("datname"), Some(SqlValue::String(name)) if *name == current)
                    {
                        return Err(SqlError::Unsupported(
                            "pg_database_size requires access to the connected database's storage"
                                .to_string(),
                        ));
                    }
                }
                _ => {
                    return Err(SqlError::undefined_function(
                        "pg_database_size expects a database name or OID",
                    ));
                }
            }
            return Ok(Some(SqlValue::Int(
                i64::try_from(directory_size_bytes(db.data_path())).unwrap_or(i64::MAX),
            )));
        }
        _ => {}
    }
    match name {
        // REPAIR: advance the transaction floor past a corrupt future xid
        // (permanently-unwritable-row corruption). Online and durable: the
        // store checkpoints before this returns.
        // SURGICAL repair: replace one row's corrupt header stamp with the
        // structural committed marker; expected-value guarded, idempotent.
        "bicdb_repair_row_xid" => {
            require_arg_count(name, args, 4)?;
            if args.iter().any(|arg| matches!(arg, SqlValue::Null)) {
                return Ok(Some(SqlValue::Null));
            }
            let text = |value: &SqlValue| -> Result<String> {
                match value {
                    SqlValue::String(text) => Ok(text.clone()),
                    other => Err(SqlError::InvalidSql(format!(
                        "bicdb_repair_row_xid expects text arguments, got {other:?}"
                    ))),
                }
            };
            let collection = text(&args[0])?;
            let pk = text(&args[1])?;
            let field = text(&args[2])?;
            let expected = match &args[3] {
                SqlValue::Int(value) if *value >= 0 => *value as u64,
                other => {
                    return Err(SqlError::InvalidSql(format!(
                        "bicdb_repair_row_xid expects a non-negative integer stamp, got {other:?}"
                    )));
                }
            };
            let report = db
                .repair_row_transaction_stamp(&collection, &pk, &field, expected)
                .map_err(SqlError::from)?;
            return Ok(Some(SqlValue::String(report)));
        }
        // Mesh conflict review: unresolved concurrent writes surfaced by the
        // causal resolver, as JSON. One-arg form lists a collection's
        // conflicts; two-arg form inspects a single record (NULL when none).
        // The space observability surface: physical bytes by category plus
        // the paged store's logical accounting — what autovacuum, tail
        // reclaim, and hole punching act on. You can't keep lean what you
        // can't see.
        // Memory attribution: where the resident set actually goes. The
        // engine already computed this per collection and per index; it had
        // no caller, which is why an incident could only guess. Refreshes the
        // index-size sidecar on the way through, since that number is
        // otherwise only written at index build time.
        "bicdb_memory_report" => {
            require_arg_count(name, args, 0)?;
            let _ = db.refresh_index_maintenance_sizes();
            let report = db.residency_report().map_err(SqlError::from)?;
            let mut collections: Vec<serde_json::Value> = report
                .collections
                .iter()
                .map(|collection| {
                    serde_json::json!({
                        "name": collection.name,
                        "record_count": collection.record_count,
                        "version_count": collection.version_count,
                        "rows_bytes": collection.rows_bytes,
                        "version_chains_bytes": collection.version_chains_bytes,
                        "primary_key_maps_bytes": collection.primary_key_maps_bytes,
                        "exact_vectors_bytes": collection.exact_vectors_bytes,
                    })
                })
                .collect();
            // Biggest first: an operator reads the top of this list.
            collections
                .sort_by_key(|value| std::cmp::Reverse(value["rows_bytes"].as_u64().unwrap_or(0)));
            let mut indexes: Vec<serde_json::Value> = report
                .indexes
                .iter()
                .map(|index| {
                    serde_json::json!({
                        "name": index.name,
                        "collection": index.collection,
                        "entry_count": index.entry_count,
                        "store_bytes": index.store_bytes,
                        "spatial_bytes": index.spatial_bytes,
                    })
                })
                .collect();
            indexes
                .sort_by_key(|value| std::cmp::Reverse(value["store_bytes"].as_u64().unwrap_or(0)));
            return Ok(Some(SqlValue::String(
                serde_json::json!({
                    "accounted_bytes": report.accounted_bytes,
                    "process_resident_bytes": report.process_resident_bytes,
                    "unaccounted_bytes": report.unaccounted_bytes,
                    "rows_bytes": report.rows_bytes,
                    "version_chains_bytes": report.version_chains_bytes,
                    "primary_key_maps_bytes": report.primary_key_maps_bytes,
                    "secondary_indexes_bytes": report.secondary_indexes_bytes,
                    "collections": collections,
                    "indexes": indexes,
                })
                .to_string(),
            )));
        }
        "bicdb_space_report" => {
            require_arg_count(name, args, 0)?;
            let root = db.data_path().to_path_buf();
            // The directory walk is rate-limited and cached; this function is
            // also superuser-only at the SQL dispatch boundary.
            let (total, allocated, categories) = cached_space_usage(&root);
            let paged = db
                .paged_storage_snapshot()
                .map_err(SqlError::from)?
                .map(|snapshot| {
                    serde_json::json!({
                        "page_size": snapshot.page_size,
                        "page_count": snapshot.page_count,
                        "used_data_pages": snapshot.used_data_pages,
                        "free_pages": snapshot.free_pages,
                        "free_bytes": snapshot.free_bytes,
                        "logical_page_bytes": snapshot.logical_page_bytes,
                        "page_file_bytes": snapshot.page_file_bytes,
                        "wal_bytes": snapshot.wal_bytes,
                        "wal_max_bytes": snapshot.wal_max_bytes,
                        // Cheap counters from the same bounded snapshot. They
                        // distinguish file footprint from actual pool pressure.
                        "buffer_pool": {
                            "budget_bytes": snapshot.buffer_pool.budget_bytes,
                            "total_frames": snapshot.buffer_pool.total_frames,
                            "resident_pages": snapshot.buffer_pool.resident_pages,
                            "evictions": snapshot.buffer_pool.evictions,
                            "unlogged_pages": snapshot.buffer_pool.unlogged_pages,
                            "unlogged_steals": snapshot.buffer_pool.unlogged_steals,
                        },
                        // What vacuum + tail reclaim + hole punching can return:
                        // interior free pages plus tail slack beyond the logical
                        // page span.
                        "reclaimable_estimate_bytes": snapshot.free_bytes.saturating_add(
                            snapshot.page_file_bytes.saturating_sub(snapshot.logical_page_bytes),
                        ),
                    })
                });
            let report = serde_json::json!({
                "total_file_bytes": total,
                "allocated_file_bytes": allocated,
                "categories": categories,
                "paged": paged,
                "event_log_events": db.sync_status()?.total_events,
            });
            return Ok(Some(SqlValue::String(report.to_string())));
        }
        // Temporal geo: what did this record/boundary look like at time T?
        // Replays the audit stream (requires audit events on the writing
        // side). bicdb_record_asof -> JSON record or NULL;
        // bicdb_geometry_asof -> the intrinsic geometry value or NULL.
        "bicdb_record_asof" | "bicdb_geometry_asof" => {
            require_arg_count(name, args, 3)?;
            let (SqlValue::String(collection), SqlValue::String(record_id), SqlValue::Int(at)) =
                (&args[0], &args[1], &args[2])
            else {
                return Err(SqlError::InvalidSql(format!(
                    "{name} expects (collection, record_id, unix_seconds)"
                )));
            };
            let snapshot = db.snapshot_at(*at).map_err(SqlError::from)?;
            let Some(record) = snapshot.get(collection, record_id) else {
                return Ok(Some(SqlValue::Null));
            };
            if name == "bicdb_geometry_asof" {
                return Ok(Some(match &record.geometry {
                    Some(geometry) => SqlValue::Geometry(geometry.clone()),
                    None => SqlValue::Null,
                }));
            }
            return Ok(Some(SqlValue::String(
                serde_json::json!({
                    "id": record.id,
                    "metadata": record.metadata,
                    "geometry": record.geometry.as_ref().map(|g| g.to_wkt()),
                })
                .to_string(),
            )));
        }
        // Minimal raster support: grids stored as records with
        // {min_lon,min_lat,max_lon,max_lat,width,height,values[row-major,
        // row 0 = north]}. Sampling is bilinear; slope uses central
        // differences in meters; zonal mean iterates cell centers.
        "bicdb_raster_sample" | "bicdb_raster_slope" => {
            require_arg_count(name, args, 3)?;
            let SqlValue::String(table) = &args[0] else {
                return Err(SqlError::InvalidSql(format!(
                    "{name} expects a raster table name first"
                )));
            };
            let lon = sql_value_f64(&args[1])
                .ok_or_else(|| SqlError::InvalidSql(format!("{name} lon must be a number")))?;
            let lat = sql_value_f64(&args[2])
                .ok_or_else(|| SqlError::InvalidSql(format!("{name} lat must be a number")))?;
            let Some(raster) = raster_covering(db, table, lon, lat)? else {
                return Ok(Some(SqlValue::Null));
            };
            let value = if name == "bicdb_raster_sample" {
                raster.sample(lon, lat)
            } else {
                raster.slope_degrees(lon, lat)
            };
            return Ok(Some(match value {
                Some(value) => SqlValue::Float(value),
                None => SqlValue::Null,
            }));
        }
        "bicdb_raster_zonal_mean" => {
            require_arg_count(name, args, 2)?;
            let (SqlValue::String(table), SqlValue::String(zone_wkt)) = (&args[0], &args[1]) else {
                return Err(SqlError::InvalidSql(
                    "bicdb_raster_zonal_mean expects (table, polygon_wkt)".to_string(),
                ));
            };
            let zone = bicdb_core::Geometry::from_wkt(zone_wkt).map_err(SqlError::from)?;
            let polygons: Vec<geo::Polygon<f64>> = match &zone {
                bicdb_core::Geometry::Polygon(polygon) => vec![polygon.clone()],
                bicdb_core::Geometry::MultiPolygon(polygons) => polygons.0.clone(),
                _ => {
                    return Err(SqlError::InvalidSql(
                        "bicdb_raster_zonal_mean zone must be areal".to_string(),
                    ));
                }
            };
            const RASTER_ZONAL_WORK_CAP: u128 = 10_000_000;
            let zone_vertices = polygons
                .iter()
                .map(|polygon| {
                    polygon.exterior().0.len()
                        + polygon
                            .interiors()
                            .iter()
                            .map(|ring| ring.0.len())
                            .sum::<usize>()
                })
                .sum::<usize>()
                .max(1) as u128;
            let records = db.scan_collection(table).map_err(SqlError::from)?;
            let mut sum = 0.0_f64;
            let mut count = 0_u64;
            let mut estimated_work = 0_u128;
            for record in &records {
                let Ok(raster) = RasterGrid::from_record(record) else {
                    continue;
                };
                let raster_work = (raster.width as u128)
                    .saturating_mul(raster.height as u128)
                    .saturating_mul(zone_vertices);
                estimated_work = estimated_work.saturating_add(raster_work);
                if estimated_work > RASTER_ZONAL_WORK_CAP {
                    return Err(SqlError::InvalidSql(format!(
                        "bicdb_raster_zonal_mean exceeds the {RASTER_ZONAL_WORK_CAP}-operation work cap; use a smaller raster or simpler zone"
                    )));
                }
                for row in 0..raster.height {
                    for col in 0..raster.width {
                        let (lon, lat) = raster.cell_center(col, row);
                        let point = geo::Point::new(lon, lat);
                        if polygons
                            .iter()
                            .any(|polygon| geo::Contains::contains(polygon, &point))
                        {
                            sum += raster.values[row * raster.width + col];
                            count += 1;
                        }
                    }
                }
            }
            return Ok(Some(if count == 0 {
                SqlValue::Null
            } else {
                SqlValue::Float(sum / count as f64)
            }));
        }
        // The reachability headline: travel_time over a road graph.
        // bicdb_travel_time('graph', from_lon, from_lat, to_lon, to_lat, 'profile') -> seconds
        "bicdb_travel_time" | "travel_time" => {
            require_arg_count("bicdb_travel_time", args, 6)?;
            let SqlValue::String(graph) = &args[0] else {
                return Err(SqlError::InvalidSql(
                    "travel_time expects a road graph name first".to_string(),
                ));
            };
            let number = |value: &SqlValue, what: &str| -> Result<f64> {
                sql_value_f64(value).ok_or_else(|| {
                    SqlError::InvalidSql(format!("travel_time {what} must be a number"))
                })
            };
            let from = bicdb_core::Geometry::point(
                number(&args[1], "from_lon")?,
                number(&args[2], "from_lat")?,
            )
            .map_err(SqlError::from)?;
            let to = bicdb_core::Geometry::point(
                number(&args[3], "to_lon")?,
                number(&args[4], "to_lat")?,
            )
            .map_err(SqlError::from)?;
            let SqlValue::String(profile) = &args[5] else {
                return Err(SqlError::InvalidSql(
                    "travel_time expects a profile name last".to_string(),
                ));
            };
            let profile: bicdb_core::RouteProfile = profile.parse().map_err(SqlError::from)?;
            let seconds = db
                .travel_time_seconds(graph, &from, &to, profile)
                .map_err(SqlError::from)?;
            return Ok(Some(SqlValue::Float(seconds)));
        }
        // bicdb_travel_matrix('graph', '[[lon,lat],...]', '[[lon,lat],...]', 'profile')
        // -> JSON matrix of seconds (null = unreachable).
        "bicdb_travel_matrix" => {
            require_arg_count(name, args, 4)?;
            let (
                SqlValue::String(graph),
                SqlValue::String(origins),
                SqlValue::String(dests),
                SqlValue::String(profile),
            ) = (&args[0], &args[1], &args[2], &args[3])
            else {
                return Err(SqlError::InvalidSql(
                    "bicdb_travel_matrix expects (graph, origins_json, destinations_json, profile)"
                        .to_string(),
                ));
            };
            let parse_points = |text: &str, what: &str| -> Result<Vec<bicdb_core::Geometry>> {
                let raw: Vec<[f64; 2]> = serde_json::from_str(text).map_err(|error| {
                    SqlError::InvalidSql(format!(
                        "bicdb_travel_matrix {what} must be [[lon,lat],...]: {error}"
                    ))
                })?;
                if raw.is_empty() || raw.len() > 1_000 {
                    return Err(SqlError::InvalidSql(format!(
                        "bicdb_travel_matrix {what} must contain 1-1000 points"
                    )));
                }
                raw.into_iter()
                    .map(|[lon, lat]| bicdb_core::Geometry::point(lon, lat).map_err(SqlError::from))
                    .collect()
            };
            let origins = parse_points(origins, "origins")?;
            let dests = parse_points(dests, "destinations")?;
            let profile: bicdb_core::RouteProfile = profile.parse().map_err(SqlError::from)?;
            let matrix = db
                .travel_time_matrix(graph, &origins, &dests, profile)
                .map_err(SqlError::from)?;
            return Ok(Some(SqlValue::String(
                serde_json::to_string(&matrix).map_err(|error| {
                    SqlError::InvalidSql(format!("matrix serialization failed: {error}"))
                })?,
            )));
        }
        // bicdb_isochrone('graph', lon, lat, seconds, 'profile') -> POLYGON
        "bicdb_isochrone" => {
            require_arg_count(name, args, 5)?;
            let SqlValue::String(graph) = &args[0] else {
                return Err(SqlError::InvalidSql(
                    "bicdb_isochrone expects a road graph name first".to_string(),
                ));
            };
            let number = |value: &SqlValue, what: &str| -> Result<f64> {
                sql_value_f64(value).ok_or_else(|| {
                    SqlError::InvalidSql(format!("bicdb_isochrone {what} must be a number"))
                })
            };
            let origin =
                bicdb_core::Geometry::point(number(&args[1], "lon")?, number(&args[2], "lat")?)
                    .map_err(SqlError::from)?;
            let seconds = number(&args[3], "seconds")?;
            let SqlValue::String(profile) = &args[4] else {
                return Err(SqlError::InvalidSql(
                    "bicdb_isochrone expects a profile name last".to_string(),
                ));
            };
            let profile: bicdb_core::RouteProfile = profile.parse().map_err(SqlError::from)?;
            let polygon = db
                .isochrone(graph, &origin, seconds, profile)
                .map_err(SqlError::from)?;
            return Ok(Some(SqlValue::Geometry(polygon)));
        }
        // Forward geocode: FTS-ranked search over a names table.
        // bicdb_geocode('fts_index_name', 'query', limit) -> JSON results.
        "bicdb_geocode" => {
            require_arg_count(name, args, 3)?;
            let (SqlValue::String(index_name), SqlValue::String(query), SqlValue::Int(limit)) =
                (&args[0], &args[1], &args[2])
            else {
                return Err(SqlError::InvalidSql(
                    "bicdb_geocode expects (index_name, query, limit)".to_string(),
                ));
            };
            let limit = usize::try_from(*limit)
                .ok()
                .filter(|limit| (1..=1_000).contains(limit))
                .ok_or_else(|| {
                    SqlError::InvalidSql("bicdb_geocode limit must be 1-1000".to_string())
                })?;
            let terms = crate::fts::fts_index_terms(&SqlValue::String(query.clone()))?;
            if terms.is_empty() {
                return Ok(Some(SqlValue::String("[]".to_string())));
            }
            let term_refs: Vec<&str> = terms.iter().map(String::as_str).collect();
            let collection = db
                .index_definitions()
                .into_iter()
                .find(|definition| definition.name == *index_name)
                .ok_or_else(|| {
                    SqlError::InvalidSql(format!("bicdb_geocode: index `{index_name}` not found"))
                })?
                .collection;
            let hits = db
                .full_text_bm25_top_k(index_name, &term_refs, Default::default(), limit, false)
                .map_err(SqlError::from)?
                .unwrap_or_default();
            let mut results = Vec::new();
            for hit in hits {
                let Some(record) = db
                    .get(&collection, &hit.primary_key)
                    .map_err(SqlError::from)?
                else {
                    continue;
                };
                results.push(serde_json::json!({
                    "id": record.id,
                    "score": hit.score,
                    "metadata": record.metadata,
                }));
            }
            return Ok(Some(SqlValue::String(
                serde_json::Value::Array(results).to_string(),
            )));
        }
        // Reverse geocode: nearest named features by geodesic distance.
        // bicdb_reverse_geocode('collection', 'geom_field', lon, lat, limit)
        "bicdb_reverse_geocode" => {
            require_arg_count(name, args, 5)?;
            let (SqlValue::String(collection), SqlValue::String(field)) = (&args[0], &args[1])
            else {
                return Err(SqlError::InvalidSql(
                    "bicdb_reverse_geocode expects (collection, geom_field, lon, lat, limit)"
                        .to_string(),
                ));
            };
            let lon = sql_value_f64(&args[2]).ok_or_else(|| {
                SqlError::InvalidSql("bicdb_reverse_geocode lon must be a number".to_string())
            })?;
            let lat = sql_value_f64(&args[3]).ok_or_else(|| {
                SqlError::InvalidSql("bicdb_reverse_geocode lat must be a number".to_string())
            })?;
            let SqlValue::Int(limit) = args[4] else {
                return Err(SqlError::InvalidSql(
                    "bicdb_reverse_geocode limit must be an integer".to_string(),
                ));
            };
            let limit = usize::try_from(limit)
                .ok()
                .filter(|limit| (1..=1_000).contains(limit))
                .ok_or_else(|| {
                    SqlError::InvalidSql("bicdb_reverse_geocode limit must be 1-1000".to_string())
                })?;
            let hits = db
                .nearest(collection, field, lon, lat, limit)
                .map_err(SqlError::from)?;
            let results: Vec<serde_json::Value> = hits
                .into_iter()
                .map(|hit| {
                    serde_json::json!({
                        "id": hit.record.id,
                        "distance_meters": hit.distance_meters,
                        "metadata": hit.record.metadata,
                    })
                })
                .collect();
            return Ok(Some(SqlValue::String(
                serde_json::Value::Array(results).to_string(),
            )));
        }
        // Administrative containment hierarchy:
        // bicdb_admin_hierarchy('collection', 'geom_field', 'level_field', lon, lat)
        // -> JSON array of containing boundaries ordered by level (country
        // first, neighborhood last).
        "bicdb_admin_hierarchy" => {
            require_arg_count(name, args, 5)?;
            let (
                SqlValue::String(collection),
                SqlValue::String(geom_field),
                SqlValue::String(level_field),
            ) = (&args[0], &args[1], &args[2])
            else {
                return Err(SqlError::InvalidSql(
                    "bicdb_admin_hierarchy expects (collection, geom_field, level_field, lon, lat)"
                        .to_string(),
                ));
            };
            let lon = sql_value_f64(&args[3]).ok_or_else(|| {
                SqlError::InvalidSql("bicdb_admin_hierarchy lon must be a number".to_string())
            })?;
            let lat = sql_value_f64(&args[4]).ok_or_else(|| {
                SqlError::InvalidSql("bicdb_admin_hierarchy lat must be a number".to_string())
            })?;
            let point = geo::Point::new(lon, lat);
            let records = db.scan_collection(collection).map_err(SqlError::from)?;
            let mut containing = Vec::new();
            for record in records {
                let Some(geom_value) = record.metadata.get(geom_field) else {
                    continue;
                };
                let geometry = match geom_value {
                    serde_json::Value::String(text) => {
                        let trimmed = text.trim_start();
                        if trimmed.starts_with('{') {
                            bicdb_core::Geometry::from_geojson_str(text)
                        } else {
                            bicdb_core::Geometry::from_wkt(text)
                        }
                    }
                    other @ serde_json::Value::Object(_) => {
                        bicdb_core::Geometry::from_geojson_value(other.clone())
                    }
                    _ => continue,
                };
                let Ok(geometry) = geometry else { continue };
                let contains = match &geometry {
                    bicdb_core::Geometry::Polygon(polygon) => {
                        geo::Contains::contains(polygon, &point)
                    }
                    bicdb_core::Geometry::MultiPolygon(polygons) => {
                        geo::Contains::contains(polygons, &point)
                    }
                    bicdb_core::Geometry::Envelope(rect) => {
                        geo::Contains::contains(&rect.to_polygon(), &point)
                    }
                    _ => false,
                };
                if !contains {
                    continue;
                }
                let level = record
                    .metadata
                    .get(level_field)
                    .and_then(serde_json::Value::as_i64)
                    .unwrap_or(i64::MAX);
                containing.push((level, record));
            }
            containing.sort_by_key(|(level, record)| (*level, record.id.clone()));
            let results: Vec<serde_json::Value> = containing
                .into_iter()
                .map(|(level, record)| {
                    serde_json::json!({
                        "level": if level == i64::MAX { serde_json::Value::Null } else { serde_json::json!(level) },
                        "id": record.id,
                        "metadata": record.metadata,
                    })
                })
                .collect();
            return Ok(Some(SqlValue::String(
                serde_json::Value::Array(results).to_string(),
            )));
        }
        // MVT tile from a table: bicdb_tile_mvt('table','geom_col',z,x,y,'layer')
        // -> hex-encoded Mapbox Vector Tile. Non-geometry columns become
        // feature tags. Buffered clipping + integer-snap generalization.
        "bicdb_tile_mvt" => {
            require_arg_count(name, args, 6)?;
            let text = |value: &SqlValue, what: &str| -> Result<String> {
                match value {
                    SqlValue::String(text) => Ok(text.clone()),
                    other => Err(SqlError::InvalidSql(format!(
                        "bicdb_tile_mvt expects text {what}, got {other:?}"
                    ))),
                }
            };
            let integer = |value: &SqlValue, what: &str| -> Result<u32> {
                match value {
                    SqlValue::Int(number) if *number >= 0 => u32::try_from(*number).map_err(|_| {
                        SqlError::InvalidSql(format!("bicdb_tile_mvt {what} out of range"))
                    }),
                    other => Err(SqlError::InvalidSql(format!(
                        "bicdb_tile_mvt expects a non-negative integer {what}, got {other:?}"
                    ))),
                }
            };
            let table = text(&args[0], "table name")?;
            let geom_column = text(&args[1], "geometry column")?;
            let z = integer(&args[2], "zoom")?;
            if z > 24 {
                return Err(SqlError::InvalidSql(
                    "bicdb_tile_mvt zoom is capped at 24".to_string(),
                ));
            }
            let x = integer(&args[3], "x")?;
            let y = integer(&args[4], "y")?;
            let layer = text(&args[5], "layer name")?;
            let records = db.scan_collection(&table).map_err(SqlError::from)?;
            let mut features = Vec::new();
            for (index, record) in records.iter().enumerate() {
                let Some(geom_value) = record.metadata.get(&geom_column) else {
                    continue;
                };
                let geometry = match geom_value {
                    serde_json::Value::String(text) => {
                        let trimmed = text.trim_start();
                        if trimmed.starts_with('{') {
                            bicdb_core::Geometry::from_geojson_str(text)
                        } else {
                            bicdb_core::Geometry::from_wkt(text)
                        }
                    }
                    other @ serde_json::Value::Object(_) => {
                        bicdb_core::Geometry::from_geojson_value(other.clone())
                    }
                    _ => continue,
                };
                let Ok(geometry) = geometry else { continue };
                let mut tags = vec![(
                    "id".to_string(),
                    crate::mvt::TileValue::Text(record.id.clone()),
                )];
                if let serde_json::Value::Object(fields) = &record.metadata {
                    for (key, value) in fields {
                        if key == &geom_column {
                            continue;
                        }
                        let tag_value = match value {
                            serde_json::Value::String(text) => {
                                crate::mvt::TileValue::Text(text.clone())
                            }
                            serde_json::Value::Bool(flag) => crate::mvt::TileValue::Bool(*flag),
                            serde_json::Value::Number(number) => {
                                if let Some(int) = number.as_i64() {
                                    crate::mvt::TileValue::Int(int)
                                } else if let Some(float) = number.as_f64() {
                                    crate::mvt::TileValue::Float(float)
                                } else {
                                    continue;
                                }
                            }
                            _ => continue,
                        };
                        tags.push((key.clone(), tag_value));
                    }
                }
                if let Some(feature) =
                    crate::mvt::tile_feature(index as u64 + 1, &geometry, z, x, y, tags)
                {
                    features.push(feature);
                }
            }
            let tile = crate::mvt::encode_tile(&layer, &features);
            return Ok(Some(SqlValue::String(format!("\\x{}", hex::encode(tile)))));
        }
        "bicdb_record_conflicts" => {
            require_arg_count(name, args, 1)?;
            let SqlValue::String(collection) = &args[0] else {
                if matches!(args[0], SqlValue::Null) {
                    return Ok(Some(SqlValue::Null));
                }
                return Err(SqlError::InvalidSql(format!(
                    "bicdb_record_conflicts expects a collection name, got {:?}",
                    args[0]
                )));
            };
            let conflicts = db
                .list_record_conflicts(collection)
                .map_err(SqlError::from)?;
            let json = serde_json::to_string(&conflicts).map_err(|error| {
                SqlError::InvalidSql(format!("conflict serialization failed: {error}"))
            })?;
            return Ok(Some(SqlValue::String(json)));
        }
        "bicdb_record_conflict" => {
            require_arg_count(name, args, 2)?;
            if args.iter().any(|arg| matches!(arg, SqlValue::Null)) {
                return Ok(Some(SqlValue::Null));
            }
            let (SqlValue::String(collection), SqlValue::String(record_id)) = (&args[0], &args[1])
            else {
                return Err(SqlError::InvalidSql(format!(
                    "bicdb_record_conflict expects (collection, record_id) text arguments, got {args:?}"
                )));
            };
            let conflict = db
                .record_conflict(collection, record_id)
                .map_err(SqlError::from)?;
            return Ok(Some(match conflict {
                Some(conflict) => {
                    SqlValue::String(serde_json::to_string(&conflict).map_err(|error| {
                        SqlError::InvalidSql(format!("conflict serialization failed: {error}"))
                    })?)
                }
                None => SqlValue::Null,
            }));
        }
        "bicdb_advance_transaction_floor" => {
            require_arg_count(name, args, 1)?;
            if matches!(args[0], SqlValue::Null) {
                return Ok(Some(SqlValue::Null));
            }
            let beyond = match &args[0] {
                SqlValue::Int(value) if *value >= 0 => *value as u64,
                other => {
                    return Err(SqlError::InvalidSql(format!(
                        "bicdb_advance_transaction_floor expects a non-negative integer, got {other:?}"
                    )));
                }
            };
            let Some((frozen, next)) = db
                .advance_transaction_floor(beyond)
                .map_err(SqlError::from)?
            else {
                return Err(SqlError::Unsupported(
                    "bicdb_advance_transaction_floor requires a paged store".to_string(),
                ));
            };
            return Ok(Some(SqlValue::String(format!(
                "transaction floor advanced: frozen_xid={frozen} next_xid={next} (checkpointed)"
            ))));
        }
        "pg_current_snapshot"
        | "pg_catalog.pg_current_snapshot"
        | "txid_current_snapshot"
        | "pg_catalog.txid_current_snapshot" => {
            require_arg_count(name, args, 0)?;
            let watermark = snapshot_watermark.unwrap_or_else(|| db.current_visibility_watermark());
            let boundary = watermark.saturating_add(1).max(1);
            Ok(Some(SqlValue::String(
                PgSnapshot::new(boundary, boundary, Vec::new())
                    .expect("a visibility watermark always forms a valid snapshot")
                    .to_postgres_text(),
            )))
        }
        "pg_snapshot_xmin"
        | "pg_catalog.pg_snapshot_xmin"
        | "pg_snapshot_xmax"
        | "pg_catalog.pg_snapshot_xmax"
        | "txid_snapshot_xmin"
        | "pg_catalog.txid_snapshot_xmin"
        | "txid_snapshot_xmax"
        | "pg_catalog.txid_snapshot_xmax" => {
            require_arg_count(name, args, 1)?;
            let Some(snapshot) = pg_snapshot_argument(&args[0], name)? else {
                return Ok(Some(SqlValue::Null));
            };
            let value = if name.contains("xmin") {
                snapshot.xmin
            } else {
                snapshot.xmax
            };
            Ok(Some(snapshot_xid_result(name, value)?))
        }
        "pg_visible_in_snapshot"
        | "pg_catalog.pg_visible_in_snapshot"
        | "txid_visible_in_snapshot"
        | "pg_catalog.txid_visible_in_snapshot" => {
            require_arg_count(name, args, 2)?;
            if args.iter().any(|value| matches!(value, SqlValue::Null)) {
                return Ok(Some(SqlValue::Null));
            }
            let xid = snapshot_xid_argument(name, &args[0])?;
            let snapshot =
                pg_snapshot_argument(&args[1], name)?.expect("NULL snapshot was handled above");
            let visible = xid < snapshot.xmin
                || (xid < snapshot.xmax && snapshot.in_progress.binary_search(&xid).is_err());
            Ok(Some(SqlValue::Bool(visible)))
        }
        "pg_current_wal_lsn" | "pg_catalog.pg_current_wal_lsn" => {
            require_arg_count("pg_current_wal_lsn", args, 0)?;
            if db.is_replication_standby() {
                return Err(SqlError::object_not_in_prerequisite_state(
                    "recovery is in progress",
                ));
            }
            Ok(Some(SqlValue::String(format_pg_lsn(
                db.current_wal_write_lsn(),
            ))))
        }
        "pg_current_wal_insert_lsn" | "pg_catalog.pg_current_wal_insert_lsn" => {
            require_arg_count("pg_current_wal_insert_lsn", args, 0)?;
            if db.is_replication_standby() {
                return Err(SqlError::object_not_in_prerequisite_state(
                    "recovery is in progress",
                ));
            }
            Ok(Some(SqlValue::String(format_pg_lsn(
                db.current_wal_insert_lsn(),
            ))))
        }
        "pg_current_wal_flush_lsn" | "pg_catalog.pg_current_wal_flush_lsn" => {
            require_arg_count("pg_current_wal_flush_lsn", args, 0)?;
            if db.is_replication_standby() {
                return Err(SqlError::object_not_in_prerequisite_state(
                    "recovery is in progress",
                ));
            }
            Ok(Some(SqlValue::String(format_pg_lsn(
                db.current_wal_flush_lsn(),
            ))))
        }
        "pg_last_wal_receive_lsn"
        | "pg_catalog.pg_last_wal_receive_lsn"
        | "pg_last_wal_replay_lsn"
        | "pg_catalog.pg_last_wal_replay_lsn" => {
            require_arg_count(name, args, 0)?;
            Ok(Some(if db.is_replication_standby() {
                SqlValue::String(format_pg_lsn(db.last_applied_commit_seq()))
            } else {
                SqlValue::Null
            }))
        }
        "pg_wal_lsn_diff" | "pg_catalog.pg_wal_lsn_diff" => {
            require_arg_count("pg_wal_lsn_diff", args, 2)?;
            if args.iter().any(|value| matches!(value, SqlValue::Null)) {
                return Ok(Some(SqlValue::Null));
            }
            let left = pg_lsn_argument(&args[0])?;
            let right = pg_lsn_argument(&args[1])?;
            Ok(Some(SqlValue::String(
                (BigInt::from(left) - BigInt::from(right)).to_string(),
            )))
        }
        "format_type" | "pg_catalog.format_type" => {
            require_arg_count("format_type", args, 2)?;
            if matches!(args.first(), Some(SqlValue::Null) | None) {
                return Ok(Some(SqlValue::Null));
            }
            let oid = args.first().and_then(sql_value_i64).unwrap_or_default();
            let typmod = args.get(1).and_then(sql_value_i64).unwrap_or(-1) as i32;
            if oid == 0 {
                return Ok(Some(SqlValue::String("-".to_string())));
            }
            let formatted = i32::try_from(oid)
                .ok()
                .and_then(|oid| pg_format_type(oid, typmod));
            let formatted = match formatted {
                Some(formatted) => formatted,
                None => {
                    let standalone = list_user_types(db)?.into_iter().find_map(|user_type| {
                        if user_type.oid == oid {
                            Some(user_type.column_type(false).formatted_name())
                        } else if user_type.array_oid == oid {
                            Some(user_type.column_type(true).formatted_name())
                        } else {
                            None
                        }
                    });
                    match standalone {
                        Some(name) => name,
                        None => {
                            pg_table_row_regtype_name(db, oid)?.unwrap_or_else(|| "???".to_string())
                        }
                    }
                }
            };
            Ok(Some(SqlValue::String(formatted)))
        }
        "pg_my_temp_schema" | "pg_catalog.pg_my_temp_schema" if args.is_empty() => {
            let Some(name) = crate::search_path::active_temp_schema() else {
                return Ok(Some(SqlValue::Int(0)));
            };
            let oid =
                load_namespace(db, &name)?.map_or(0, |namespace| namespace_oid(&namespace.name));
            Ok(Some(SqlValue::Int(oid)))
        }
        "pg_is_other_temp_schema" | "pg_catalog.pg_is_other_temp_schema" if args.len() == 1 => {
            if matches!(args[0], SqlValue::Null) {
                return Ok(Some(SqlValue::Null));
            }
            let Some(oid) = sql_value_i64(&args[0]) else {
                return Ok(None);
            };
            let own = crate::search_path::active_temp_schema();
            let other = list_namespaces(db)?.iter().any(|namespace| {
                crate::search_path::is_temp_schema(&namespace.name)
                    && own.as_deref() != Some(namespace.name.as_str())
                    && namespace_oid(&namespace.name) == oid
            });
            Ok(Some(SqlValue::Bool(other)))
        }
        "to_regnamespace" | "pg_catalog.to_regnamespace" => {
            require_arg_count("to_regnamespace", args, 1)?;
            if matches!(args.first(), Some(SqlValue::Null) | None) {
                return Ok(Some(SqlValue::Null));
            }
            Ok(Some(
                resolve_regnamespace_oid(db, &args[0].to_cell())?
                    .map(|oid| SqlValue::Int(i64::from(oid)))
                    .unwrap_or(SqlValue::Null),
            ))
        }
        "to_regrole"
        | "pg_catalog.to_regrole"
        | "to_regcollation"
        | "pg_catalog.to_regcollation"
        | "to_regoper"
        | "pg_catalog.to_regoper"
        | "to_regoperator"
        | "pg_catalog.to_regoperator"
        | "to_regtypemod"
        | "pg_catalog.to_regtypemod" => {
            crate::pg_float_text_functions::eval_pg_to_reg_function(db, bare_name, args)
        }
        "to_regtype" | "pg_catalog.to_regtype" => {
            require_arg_count("to_regtype", args, 1)?;
            if matches!(args.first(), Some(SqlValue::Null) | None) {
                return Ok(Some(SqlValue::Null));
            }
            let value = args[0].to_cell();
            let Some(oid) = resolve_regtype_oid(db, &value)? else {
                return Ok(Some(SqlValue::Null));
            };
            let formatted = eval_db_catalog_function_value_with_engine(
                db,
                "format_type",
                &[SqlValue::Int(i64::from(oid)), SqlValue::Int(-1)],
                snapshot_watermark,
                session_gucs,
                query_engine,
            )?
            .unwrap_or(SqlValue::Null);
            Ok(Some(formatted))
        }
        "pg_get_statisticsobjdef"
        | "pg_catalog.pg_get_statisticsobjdef"
        | "pg_get_statisticsobjdef_columns"
        | "pg_catalog.pg_get_statisticsobjdef_columns" => {
            require_arg_count(bare_name, args, 1)?;
            if matches!(args[0], SqlValue::Null) {
                return Ok(Some(SqlValue::Null));
            }
            let value = cast_value_to_pg_type(args[0].clone(), "oid")?;
            let oid = sql_value_i64(&value)
                .ok_or_else(|| SqlError::cannot_coerce("statistics definition requires an oid"))?;
            let definition = crate::stats_ext::statistics_definition_for_oid(
                db,
                oid,
                bare_name == "pg_get_statisticsobjdef_columns",
            )?;
            Ok(Some(
                definition.map(SqlValue::String).unwrap_or(SqlValue::Null),
            ))
        }
        "pg_get_constraintdef" | "pg_catalog.pg_get_constraintdef" => {
            if !(1..=2).contains(&args.len()) {
                return Err(SqlError::InvalidSql(format!(
                    "pg_get_constraintdef expects one or two arguments, got {}",
                    args.len()
                )));
            }
            if args.iter().any(|value| matches!(value, SqlValue::Null)) {
                return Ok(Some(SqlValue::Null));
            }
            let pretty = args
                .get(1)
                .map(|value| {
                    sql_value_bool(value).ok_or_else(|| {
                        SqlError::invalid_text_representation(
                            "boolean",
                            format!("\"{}\"", value.to_cell()),
                        )
                    })
                })
                .transpose()?
                .unwrap_or(false);
            let definition = args
                .first()
                .and_then(sql_value_i64)
                .map(|oid| pg_constraint_definition_for_oid(db, oid, pretty))
                .transpose()?
                .flatten()
                .map(SqlValue::String)
                .unwrap_or(SqlValue::Null);
            Ok(Some(definition))
        }
        "pg_get_indexdef" | "pg_catalog.pg_get_indexdef" => {
            if !matches!(args.len(), 1 | 3) {
                return Err(SqlError::InvalidSql(
                    "pg_get_indexdef expects one or three arguments".into(),
                ));
            }
            if args.iter().any(|value| matches!(value, SqlValue::Null)) {
                return Ok(Some(SqlValue::Null));
            }
            let Some(indexrelid) = args.first().and_then(sql_value_i64) else {
                return Err(SqlError::InvalidSql(
                    "pg_get_indexdef requires an index OID".into(),
                ));
            };
            let column = if args.len() == 3 {
                sql_value_i64(&args[1]).ok_or_else(|| {
                    SqlError::InvalidSql("pg_get_indexdef column number must be an integer".into())
                })?
            } else {
                0
            };
            let definition = pg_indexdef_for_oid(db, indexrelid)?;
            let definition = match definition {
                Some(definition) if column != 0 => {
                    let statements = Parser::parse_sql(&PostgreSqlDialect {}, &definition)
                        .map_err(|error| SqlError::InvalidSql(error.to_string()))?;
                    let Some(Statement::CreateIndex(index)) = statements.into_iter().next() else {
                        return Err(SqlError::InvalidSql(
                            "invalid stored index definition".into(),
                        ));
                    };
                    let expression = column
                        .checked_sub(1)
                        .and_then(|position| usize::try_from(position).ok())
                        .and_then(|position| index.columns.get(position))
                        .map(|column| column.column.expr.to_string())
                        .unwrap_or_default();
                    Some(expression)
                }
                other => other,
            };
            Ok(Some(
                definition.map(SqlValue::String).unwrap_or(SqlValue::Null),
            ))
        }
        "to_regproc"
        | "pg_catalog.to_regproc"
        | "to_regprocedure"
        | "pg_catalog.to_regprocedure" => {
            require_arg_count(name, args, 1)?;
            let Some(value) = sql_value_text(&args[0]) else {
                return Ok(Some(SqlValue::Null));
            };
            let kind = if name.ends_with("procedure") {
                "regprocedure"
            } else {
                "regproc"
            };
            Ok(Some(
                resolve_regprocedure_oid(db, kind, &value)?
                    .map(|oid| SqlValue::Int(i64::from(oid)))
                    .unwrap_or(SqlValue::Null),
            ))
        }
        "pg_get_functiondef" | "pg_catalog.pg_get_functiondef" => {
            require_arg_count(name, args, 1)?;
            let Some(oid) = args.first().and_then(sql_value_i64) else {
                return Ok(Some(SqlValue::Null));
            };
            let definition = routine_for_oid(db, oid)?.map(|routine| {
                let mut sql = routine.definition.trim().to_owned();
                if routine.leakproof {
                    let location = ["RETURN", "BEGIN"]
                        .iter()
                        .filter_map(|keyword| find_top_level_keyword(&sql, keyword))
                        .min()
                        .unwrap_or(sql.len());
                    sql.insert_str(location, " LEAKPROOF ");
                }
                let sql = sql.trim();
                if let Some(rest) = strip_prefix_ci(sql, "CREATE FUNCTION ") {
                    format!("CREATE OR REPLACE FUNCTION {rest}")
                } else if let Some(rest) = strip_prefix_ci(sql, "CREATE PROCEDURE ") {
                    format!("CREATE OR REPLACE PROCEDURE {rest}")
                } else {
                    sql.to_owned()
                }
            });
            Ok(Some(
                definition.map(SqlValue::String).unwrap_or(SqlValue::Null),
            ))
        }
        "to_regclass" | "pg_catalog.to_regclass" => {
            let Some(SqlValue::String(name)) = args.first() else {
                return Ok(Some(SqlValue::Null));
            };
            Ok(Some(
                resolve_regclass_oid(db, name)?
                    .map(SqlValue::Int)
                    .unwrap_or(SqlValue::Null),
            ))
        }
        "pg_get_serial_sequence" | "pg_catalog.pg_get_serial_sequence" => {
            Ok(Some(pg_get_serial_sequence(db, args)?))
        }
        "bicdb_referential_checks_enabled" => referential_checks_enabled(db, args).map(Some),
        "bicdb_oracle_column_type" => oracle::temporal_columns::catalog_type(db, args).map(Some),
        "pg_get_partkeydef" | "pg_catalog.pg_get_partkeydef" => {
            Ok(Some(pg_get_partkeydef(db, args)?))
        }
        "pg_get_viewdef" | "pg_catalog.pg_get_viewdef" => {
            Ok(Some(pg_get_viewdef(db, args, session_gucs)?))
        }
        "pg_get_function_arguments" | "pg_catalog.pg_get_function_arguments" => {
            Ok(Some(pg_get_function_arguments(db, args, true)?))
        }
        "pg_get_function_identity_arguments" | "pg_catalog.pg_get_function_identity_arguments" => {
            Ok(Some(pg_get_function_arguments(db, args, false)?))
        }
        "pg_get_function_result" | "pg_catalog.pg_get_function_result" => {
            Ok(Some(pg_get_function_result(db, args)?))
        }
        "pg_get_function_sqlbody" | "pg_catalog.pg_get_function_sqlbody" => {
            require_arg_count("pg_get_function_sqlbody", args, 1)?;
            Ok(Some(SqlValue::Null))
        }
        _ => Ok(None),
    }
}

fn pg_relation_storage_size(
    db: &BicDb,
    function: &str,
    args: &[SqlValue],
    session_gucs: Option<&HashMap<String, String>>,
) -> Result<SqlValue> {
    let relation_size = function == "pg_relation_size";
    if args.len() != 1 && !(relation_size && args.len() == 2) {
        return Err(SqlError::undefined_function(if relation_size {
            "pg_relation_size expects one or two arguments".to_string()
        } else {
            format!("{function} expects one argument")
        }));
    }
    if args.iter().any(|value| matches!(value, SqlValue::Null)) {
        return Ok(SqlValue::Null);
    }
    let oid = i64::from(oid_value(&resolve_oid_alias_value(
        db,
        "regclass",
        args[0].clone(),
    )?)?);
    let unsupported = || {
        SqlError::Unsupported(format!(
            "{function} requires a relation with individually measured storage"
        ))
    };
    let postgres_profile = session_gucs
        .and_then(|gucs| gucs.get("bicdb.sql_profile"))
        .is_none_or(|profile| profile == oracle::POSTGRES_PROFILE)
        && !oracle::is_oracle_database(db)?;
    let (relation, partitioned_index) = match catalog_relation_target_for_oid(db, oid)? {
        Some(CatalogRelationTarget::Relation(relation)) => (relation, false),
        Some(_) => return Err(unsupported()),
        None => {
            if virtual_catalog_name_for_oid(oid).is_some() {
                return Err(unsupported());
            }
            let oids = BTreeSet::from([oid]);
            let rows = pg_class_rows_filtered(db, None, None, Some(&oids))?;
            let [row] = rows.as_slice() else {
                return if rows.is_empty() {
                    Ok(SqlValue::Null)
                } else {
                    Err(unsupported())
                };
            };
            if !postgres_profile
                || !matches!(row.get("relkind"), Some(SqlValue::String(kind)) if kind == "I")
            {
                return Err(unsupported());
            }
            let indexes = pg_index_rows_filtered(db, None, None, Some(&oids))?;
            let [index] = indexes.as_slice() else {
                return Err(unsupported());
            };
            let Some(SqlValue::Int(parent_oid)) = index.get("indrelid") else {
                return Err(unsupported());
            };
            let Some(CatalogRelationTarget::Relation(parent)) =
                catalog_relation_target_for_oid(db, *parent_oid)?
            else {
                return Err(unsupported());
            };
            (parent, true)
        }
    };
    let role = session_gucs
        .map(rls_check_user_from_gucs)
        .unwrap_or_else(current_role_name);
    // As with pg_class relation statistics, keep another tenant's storage
    // footprint private when the current role cannot read that relation.
    if !role_has_table_privilege(db, &role, &relation, "SELECT")? {
        return Ok(SqlValue::Null);
    }
    if relation_size {
        if let Some(fork) = args.get(1) {
            match fork.to_cell().as_str() {
                // The shared allocator and visibility state are not per-relation forks.
                "fsm" | "vm" | "init" => return Ok(SqlValue::Int(0)),
                "main" => {}
                _ => {
                    return Err(SqlError::coded(
                        "22023",
                        "invalid fork name",
                        None,
                        Some(r#"Valid fork names are "main", "fsm", "vm", and "init"."#.into()),
                    ));
                }
            }
        }
    }
    let ordinary_view = (relation_size || postgres_profile)
        && load_view(db, &relation)?.is_some_and(|view| !view.materialized);
    let partitioned_relation = postgres_profile
        && load_schema_raw_shared(db, &relation)?
            .is_some_and(|schema| schema.partitioning.is_some());
    if partitioned_index || ordinary_view || partitioned_relation {
        // These catalog objects have no SQL heap or index files of their own.
        // In particular, the partition tree's storage belongs to its leaves.
        return Ok(SqlValue::Int(0));
    }
    if !relation_size {
        if function == "pg_table_size" {
            // The embedded heap segment does not include its indexes. The
            // attachment store still has to be absent before these are all
            // of a table's bytes.
            if !postgres_profile || is_internal_sql_collection(&relation) {
                return Err(unsupported());
            }
        } else if !pg_relation_without_indexes(db, &relation, session_gucs)? {
            return Err(unsupported());
        }
        if function == "pg_indexes_size" {
            return Ok(SqlValue::Int(0));
        }
        if db.is_server_paged()
            && (function == "pg_table_size"
                || db.paged_collection_has_concurrent_index_reservation(&relation))
        {
            return Err(unsupported());
        }
        // Attachments share a content-addressed store across collections.
        // Directory absence proves there are no blob files to attribute.
        match std::fs::symlink_metadata(db.data_path().join(bicdb_core::DEFAULT_LARGE_VALUES_DIR)) {
            Ok(_) => return Err(unsupported()),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
            Err(error) => return Err(BicDbError::from(error).into()),
        }
    }
    if db.is_server_paged() {
        if postgres_profile
            && !is_internal_sql_collection(&relation)
            && db.paged_collection_has_no_row_heads(&relation)?
        {
            // The relation owns no row storage. The shared page allocator and
            // its WAL are not physical forks of the relation.
            return Ok(SqlValue::Int(0));
        }
        return Err(unsupported());
    }
    let bytes = db
        .embedded_collection_size_bytes(&relation)?
        .ok_or_else(unsupported)?;
    Ok(SqlValue::Int(i64::try_from(bytes).map_err(|_| {
        SqlError::numeric_value_out_of_range("relation size exceeds bigint")
    })?))
}

fn pg_relation_without_indexes(
    db: &BicDb,
    relation: &str,
    session_gucs: Option<&HashMap<String, String>>,
) -> Result<bool> {
    if session_gucs
        .and_then(|gucs| gucs.get("bicdb.sql_profile"))
        .is_some_and(|profile| profile != oracle::POSTGRES_PROFILE)
        || oracle::is_oracle_database(db)?
        || is_internal_sql_collection(relation)
        || !db.has_collection(relation)
    {
        return Ok(false);
    }
    let Some(schema) = load_schema_raw_shared(db, relation)? else {
        return Ok(false);
    };
    if crate::search_path::is_temp_schema(&schema.schema_name)
        || schema.partitioning.is_some()
        || schema.partition_of.is_some()
        || schema.oracle_partitioning.is_some()
        || !schema.indexes.is_empty()
        || !primary_key_columns_for_schema(&schema).is_empty()
        || schema.constraints.iter().any(|constraint| {
            matches!(
                constraint,
                ConstraintSchema::Unique { .. }
                    | ConstraintSchema::UniqueWithNullPolicy { .. }
                    | ConstraintSchema::Exclusion { .. }
            )
        })
    {
        return Ok(false);
    }
    // Native indexes can exist without a SQL schema descriptor.
    Ok(!index_definitions_shared(db)
        .iter()
        .any(|index| index.collection == relation)
        && !db
            .memory_indexes()
            .iter()
            .any(|index| index.collection == relation)
        && !db.has_vector_index(relation)
        && db.vector_index_size_bytes(relation)? == 0)
}

pub(crate) fn pg_snapshot_argument(value: &SqlValue, function: &str) -> Result<Option<PgSnapshot>> {
    if matches!(value, SqlValue::Null) {
        return Ok(None);
    }
    let pg_type = if function.contains("txid_") {
        "txid_snapshot"
    } else {
        "pg_snapshot"
    };
    let text = value.to_cell();
    match parse_pg_canonical_special(pg_type, &text) {
        Ok(Some(PgCanonicalValue::Snapshot(snapshot))) => Ok(Some(snapshot)),
        _ => Err(SqlError::invalid_text_representation(
            pg_type,
            format!("invalid input syntax for type {pg_type}: \"{text}\""),
        )),
    }
}

pub(crate) fn snapshot_xid_argument(function: &str, value: &SqlValue) -> Result<u64> {
    let text = value.to_cell();
    if function.contains("txid_") {
        return text
            .parse::<u64>()
            .map_err(|_| SqlError::numeric_value_out_of_range("transaction ID is out of range"));
    }
    parse_pg_xid8(&text).map_err(|_| {
        SqlError::invalid_text_representation(
            "xid8",
            format!("invalid input syntax for type xid8: \"{text}\""),
        )
    })
}

pub(crate) fn snapshot_xid_result(function: &str, value: u64) -> Result<SqlValue> {
    if function.contains("txid_") {
        return i64::try_from(value)
            .map(SqlValue::Int)
            .map_err(|_| SqlError::numeric_value_out_of_range("bigint out of range"));
    }
    Ok(SqlValue::String(value.to_string()))
}

pub(crate) fn pg_snapshot_xip_values(function: &str, value: &SqlValue) -> Result<Vec<SqlValue>> {
    let Some(snapshot) = pg_snapshot_argument(value, function)? else {
        return Ok(Vec::new());
    };
    snapshot
        .in_progress
        .into_iter()
        .map(|xid| snapshot_xid_result(function, xid))
        .collect()
}

pub(crate) fn eval_pg_proc_row_function_value(
    db: &BicDb,
    row: &SqlRow,
    name: &str,
    args: &[SqlValue],
) -> Result<Option<SqlValue>> {
    match name {
        "pg_get_function_arguments" | "pg_catalog.pg_get_function_arguments" => Ok(Some(
            pg_get_function_arguments_from_pg_proc_row(db, row, args, true)?,
        )),
        "pg_get_function_identity_arguments" | "pg_catalog.pg_get_function_identity_arguments" => {
            Ok(Some(pg_get_function_arguments_from_pg_proc_row(
                db, row, args, false,
            )?))
        }
        "pg_get_function_result" | "pg_catalog.pg_get_function_result" => Ok(Some(
            pg_get_function_result_from_pg_proc_row(db, row, args)?,
        )),
        "pg_get_function_sqlbody" | "pg_catalog.pg_get_function_sqlbody" => {
            require_arg_count("pg_get_function_sqlbody", args, 1)?;
            Ok(Some(SqlValue::Null))
        }
        _ => Ok(None),
    }
}

pub(crate) fn pg_get_function_arguments_from_pg_proc_row(
    db: &BicDb,
    row: &SqlRow,
    args: &[SqlValue],
    include_defaults: bool,
) -> Result<SqlValue> {
    require_arg_count("pg_get_function_arguments", args, 1)?;
    let Some(oid) = args.first().and_then(sql_value_i64) else {
        return Ok(SqlValue::Null);
    };
    if let Some(routine) = routine_for_oid(db, oid)? {
        return Ok(SqlValue::String(routine_argument_signature(
            &routine.args,
            include_defaults,
        )));
    }
    if pg_proc_row_value(row, "oid")
        .as_ref()
        .and_then(sql_value_i64)
        != Some(oid)
    {
        return pg_get_function_arguments(db, args, include_defaults);
    }
    if pg_proc_row_text(row, "proname").is_some() {
        return Ok(SqlValue::String(String::new()));
    }
    Ok(SqlValue::Null)
}

pub(crate) fn pg_get_function_result_from_pg_proc_row(
    db: &BicDb,
    row: &SqlRow,
    args: &[SqlValue],
) -> Result<SqlValue> {
    require_arg_count("pg_get_function_result", args, 1)?;
    let Some(oid) = args.first().and_then(sql_value_i64) else {
        return Ok(SqlValue::Null);
    };
    if let Some(routine) = routine_for_oid(db, oid)? {
        return Ok(SqlValue::String(routine_function_result(&routine)));
    }
    if pg_proc_row_value(row, "oid")
        .as_ref()
        .and_then(sql_value_i64)
        != Some(oid)
    {
        return pg_get_function_result(db, args);
    }
    let Some(return_type_oid) =
        pg_proc_row_value(row, "prorettype").and_then(|value| sql_value_i64(&value))
    else {
        return Ok(SqlValue::Null);
    };
    let mut rendered = pg_type_name_from_oid(return_type_oid)
        .unwrap_or("unknown")
        .to_string();
    if pg_proc_row_value(row, "proretset")
        .and_then(|value| sql_value_bool(&value))
        .unwrap_or(false)
    {
        rendered = format!("SETOF {rendered}");
    }
    Ok(SqlValue::String(rendered))
}

pub(crate) fn pg_proc_row_text(row: &SqlRow, field: &str) -> Option<String> {
    pg_proc_row_value(row, field).and_then(|value| sql_value_text(&value))
}

pub(crate) fn pg_proc_row_value(row: &SqlRow, field: &str) -> Option<SqlValue> {
    let parts = vec!["pg_proc".to_string(), field.to_string()];
    let value = row_value_from_parts(row, &parts);
    if !matches!(value, SqlValue::Null) {
        return Some(value);
    }
    let parts = vec!["p".to_string(), field.to_string()];
    let value = row_value_from_parts(row, &parts);
    if !matches!(value, SqlValue::Null) {
        return Some(value);
    }
    let parts = vec![field.to_string()];
    let value = row_value_from_parts(row, &parts);
    (!matches!(value, SqlValue::Null)).then_some(value)
}

pub(crate) fn pg_get_partkeydef(db: &BicDb, args: &[SqlValue]) -> Result<SqlValue> {
    require_arg_count("pg_get_partkeydef", args, 1)?;
    let Some(oid) = args.first().and_then(sql_value_i64) else {
        return Ok(SqlValue::Null);
    };
    let Some(relation) = catalog_relation_name_for_table_oid(db, oid)? else {
        return Ok(SqlValue::Null);
    };
    let Some(schema) = load_schema(db, &relation)? else {
        return Ok(SqlValue::Null);
    };
    let Some(partitioning) = schema.partitioning.as_ref() else {
        return Ok(SqlValue::Null);
    };
    let keys = partitioning
        .key_columns
        .iter()
        .enumerate()
        .map(|(index, column)| match partitioning.key_expression(index) {
            Some(sql) => partition::deparse_key_definition(sql),
            None => pg_partition_key_identifier(column),
        })
        .collect::<Vec<_>>()
        .join(", ");
    Ok(SqlValue::String(format!(
        "{} ({keys})",
        partitioning.strategy.to_ascii_uppercase()
    )))
}

pub(crate) fn pg_get_viewdef(
    db: &BicDb,
    args: &[SqlValue],
    session_gucs: Option<&HashMap<String, String>>,
) -> Result<SqlValue> {
    if args.is_empty() || args.len() > 2 {
        return Err(SqlError::InvalidSql(format!(
            "pg_get_viewdef expects 1 or 2 arguments, got {}",
            args.len()
        )));
    }
    if args.iter().any(|arg| matches!(arg, SqlValue::Null)) {
        return Ok(SqlValue::Null);
    }
    let oid = match &args[0] {
        SqlValue::String(name) => view_definition_relation_oid(db, name, session_gucs)?,
        value => {
            let Some(oid) = sql_value_i64(value) else {
                return Ok(SqlValue::Null);
            };
            oid
        }
    };
    let Some(relation) = catalog_relation_name_for_table_oid(db, oid)? else {
        return Ok(SqlValue::Null);
    };
    let (wrap_column, parenthesize) = match args.get(1) {
        Some(SqlValue::Int(width)) => (usize::try_from(*width).ok(), false),
        Some(SqlValue::Bool(true)) => (Some(0), false),
        _ => (Some(0), true),
    };
    if let Some(view) = load_view(db, &relation)? {
        return Ok(SqlValue::String(render_postgres_view_definition(
            &view.query_sql,
            wrap_column,
            parenthesize,
        )));
    }
    for table in graph_virtual_table_names() {
        if table.eq_ignore_ascii_case(&relation) {
            return Ok(SqlValue::String(render_postgres_view_definition(
                &graph_virtual_view_definition(table),
                wrap_column,
                parenthesize,
            )));
        }
    }
    Ok(SqlValue::Null)
}

fn view_definition_relation_oid(
    db: &BicDb,
    name: &str,
    session_gucs: Option<&HashMap<String, String>>,
) -> Result<i64> {
    let invalid_name = || SqlError::data_exception_public("42602", "invalid name syntax", None);
    let mut parts = Vec::new();
    let mut rest = name.trim_ascii_start();
    loop {
        if rest.is_empty() {
            return Err(invalid_name());
        }
        let (mut part, tail) = if rest.starts_with('"') {
            parse_leading_sql_identifier(rest).map_err(|_| invalid_name())?
        } else {
            let end = rest
                .find(|ch: char| ch == '.' || ch.is_ascii_whitespace())
                .unwrap_or(rest.len());
            if end == 0 {
                return Err(invalid_name());
            }
            (rest[..end].to_ascii_lowercase(), &rest[end..])
        };
        let mut end = part.len().min(63);
        while !part.is_char_boundary(end) {
            end -= 1;
        }
        part.truncate(end);
        parts.push(part);
        let tail = tail.trim_ascii_start();
        if tail.is_empty() {
            break;
        }
        rest = tail
            .strip_prefix('.')
            .ok_or_else(invalid_name)?
            .trim_ascii_start();
    }
    let target = match parts.as_slice() {
        [database, _, _] => {
            let current = crate::search_path::current_catalog_name();
            if database != &current {
                return Err(SqlError::data_exception_public(
                    "0A000",
                    format!(
                        "cross-database references are not implemented: \"{}\"",
                        parts.join(".")
                    ),
                    None,
                ));
            }
            &parts[1..]
        }
        [_] | [_, _] => parts.as_slice(),
        _ => {
            return Err(SqlError::data_exception_public(
                "42601",
                format!("improper relation name (too many dotted names): {name}"),
                None,
            ))
        }
    };
    if let [schema, _] = target {
        let temp;
        let namespace = if schema == "pg_temp" {
            temp = crate::search_path::active_temp_schema();
            temp.as_deref().unwrap_or(schema)
        } else {
            schema
        };
        if !matches!(namespace, "pg_catalog" | "information_schema" | "pg_toast")
            && load_namespace(db, namespace)?.is_none()
        {
            return Err(SqlError::data_exception_public(
                "3F000",
                format!("schema \"{schema}\" does not exist"),
                None,
            ));
        }
        if let Some(gucs) = session_gucs {
            let role = current_user_from_gucs(gucs);
            if !role_can_use_schema(db, &role, namespace)? {
                return Err(SqlError::data_exception_public(
                    "42501",
                    format!("permission denied for schema {schema}"),
                    None,
                ));
            }
        }
    }
    let qualified = target
        .iter()
        .map(|part| pg_quote_ident(part))
        .collect::<Vec<_>>()
        .join(".");
    resolve_regclass_oid(db, &qualified)?
        .ok_or_else(|| SqlError::InvalidCollection(target.join(".")))
}

pub(crate) fn postgres_view_definition(definition: &str) -> String {
    render_postgres_view_definition(definition, Some(0), true)
}

fn render_postgres_view_definition(
    definition: &str,
    wrap_column: Option<usize>,
    parenthesize: bool,
) -> String {
    if let Some(pretty) = pretty_simple_view_definition(definition, wrap_column, parenthesize) {
        return pretty;
    }
    let definition = definition.trim_end();
    if definition.ends_with(';') {
        definition.to_string()
    } else {
        format!("{definition};")
    }
}

/// Whether `text` closes every parenthesis it opens, outside quotes.
fn balanced_parentheses(text: &str) -> bool {
    let mut depth = 0i64;
    let mut quote: Option<char> = None;
    for ch in text.chars() {
        match (quote, ch) {
            (Some(open), ch) if ch == open => quote = None,
            (Some(_), _) => {}
            (None, '\'' | '"') => quote = Some(ch),
            (None, '(') => depth += 1,
            (None, ')') => {
                depth -= 1;
                if depth < 0 {
                    return false;
                }
            }
            _ => {}
        }
    }
    depth == 0 && quote.is_none()
}

// Apply the non-pretty operator layout to simple expression trees. Leave
// expressions with unsupported nodes in their stored form.
fn parenthesized_view_expression(expression: &Expr) -> Option<String> {
    let render = parenthesized_view_expression;
    match expression {
        Expr::Identifier(ident) => Some(pg_partition_key_identifier(&ident_value(ident))),
        Expr::Value(value) => match &value.value {
            Value::Number(_, _) => Some(value.to_string()),
            Value::Boolean(value) => Some(value.to_string()),
            _ => None,
        },
        Expr::Nested(inner) => render(inner),
        Expr::BinaryOp { left, op, right } => match op {
            BinaryOperator::And | BinaryOperator::Or => {
                let mut operands = vec![right.as_ref()];
                let mut leading = unwrap_nested_expr(left);
                while let Expr::BinaryOp {
                    left,
                    op: leading_op,
                    right,
                } = leading
                {
                    if leading_op != op {
                        break;
                    }
                    operands.push(right.as_ref());
                    leading = unwrap_nested_expr(left);
                }
                operands.push(leading);
                let separator = format!(" {op} ");
                let pretty = operands
                    .into_iter()
                    .rev()
                    .map(render)
                    .collect::<Option<Vec<_>>>()?;
                Some(format!("({})", pretty.join(&separator)))
            }
            BinaryOperator::Plus
            | BinaryOperator::Minus
            | BinaryOperator::Multiply
            | BinaryOperator::Divide
            | BinaryOperator::Modulo
            | BinaryOperator::Gt
            | BinaryOperator::Lt
            | BinaryOperator::GtEq
            | BinaryOperator::LtEq
            | BinaryOperator::Eq
            | BinaryOperator::NotEq => Some(format!("({} {op} {})", render(left)?, render(right)?)),
            _ => None,
        },
        Expr::UnaryOp {
            op: UnaryOperator::Not,
            expr,
        } => Some(format!("(NOT {})", render(expr)?)),
        Expr::IsNull(inner) => Some(format!("({} IS NULL)", render(inner)?)),
        Expr::IsNotNull(inner) => Some(format!("({} IS NOT NULL)", render(inner)?)),
        Expr::IsTrue(inner) => Some(format!("({} IS TRUE)", render(inner)?)),
        Expr::IsFalse(inner) => Some(format!("({} IS FALSE)", render(inner)?)),
        Expr::IsNotTrue(inner) => Some(format!("({} IS NOT TRUE)", render(inner)?)),
        Expr::IsNotFalse(inner) => Some(format!("({} IS NOT FALSE)", render(inner)?)),
        Expr::IsDistinctFrom(left, right) => Some(format!(
            "({} IS DISTINCT FROM {})",
            render(left)?,
            render(right)?
        )),
        Expr::IsNotDistinctFrom(left, right) => Some(format!(
            "({} IS NOT DISTINCT FROM {})",
            render(left)?,
            render(right)?
        )),
        _ => None,
    }
}

/// PostgreSQL's layout of a view definition (`pg_get_viewdef`) for a plain
/// single-table SELECT: ` SELECT a,\n    b\n   FROM t\n  WHERE ...;`. Other
/// shapes keep their stored text.
fn pretty_simple_view_definition(
    definition: &str,
    wrap_column: Option<usize>,
    parenthesize: bool,
) -> Option<String> {
    use sqlparser::ast::Spanned;
    let statements = Parser::parse_sql(&PostgreSqlDialect {}, definition).ok()?;
    // Each part keeps the text it was written with (`x::text`, not the
    // parser's rendering), sliced from the stored definition by its span.
    let line_starts = std::iter::once(0)
        .chain(definition.match_indices('\n').map(|(index, _)| index + 1))
        .collect::<Vec<_>>();
    let offset = |location: sqlparser::tokenizer::Location| -> Option<usize> {
        let start = *line_starts.get(usize::try_from(location.line).ok()?.checked_sub(1)?)?;
        let column = usize::try_from(location.column).ok()?.checked_sub(1)?;
        definition[start..]
            .char_indices()
            .map(|(index, _)| start + index)
            .chain(std::iter::once(definition.len()))
            .nth(column)
    };
    let source = |span: sqlparser::tokenizer::Span| -> Option<String> {
        if span.start.line == 0 {
            return None;
        }
        let (start, end) = (offset(span.start)?, offset(span.end)?);
        let text = (start < end).then(|| definition[start..end].trim().to_string())?;
        // Some nodes' spans leave out their own parentheses (a nested join
        // `(a CROSS JOIN b)`); such a slice is not valid SQL, so the stored
        // text is kept instead.
        balanced_parentheses(&text).then_some(text)
    };
    let [Statement::Query(query)] = statements.as_slice() else {
        return None;
    };
    if query.with.is_some() || query.fetch.is_some() || !query.locks.is_empty() {
        return None;
    }
    let SetExpr::Select(select) = query.body.as_ref() else {
        return None;
    };
    if select.distinct.is_some()
        || select.having.is_some()
        || select.top.is_some()
        || select.into.is_some()
        || !select.named_window.is_empty()
        || select.qualify.is_some()
        || select.from.len() > 1
        || select.from.iter().any(|from| !from.joins.is_empty())
    {
        return None;
    }
    let mut text = String::from(" SELECT ");
    let mut line_length = text.len();
    let mut prior_target_multiline = false;
    let projection = |item: &SelectItem| -> Option<String> {
        if parenthesize {
            let calculation = match item {
                SelectItem::UnnamedExpr(expression) => parenthesized_view_expression(expression),
                SelectItem::ExprWithAlias { expr, alias } => parenthesized_view_expression(expr)
                    .map(|expression| {
                        format!(
                            "{expression} AS {}",
                            pg_partition_key_identifier(&ident_value(alias))
                        )
                    }),
                _ => None,
            };
            if calculation.is_some() {
                return calculation;
            }
        }
        source(item.span())
    };
    for (index, item) in select.projection.iter().enumerate() {
        let target = projection(item)?;
        if index > 0 {
            if wrap_column.is_some_and(|width| {
                prior_target_multiline || line_length + ", ".len() + target.len() > width
            }) {
                text.push_str(",\n    ");
                line_length = 4;
            } else {
                text.push_str(", ");
                line_length += ", ".len();
            }
        }
        text.push_str(&target);
        if let Some((_, last_line)) = target.rsplit_once('\n') {
            line_length = last_line.len();
            prior_target_multiline = true;
        } else {
            line_length += target.len();
            prior_target_multiline = false;
        }
    }
    if let Some(from) = select.from.first() {
        text.push_str("\n   FROM ");
        text.push_str(&source(from.relation.span())?);
    }
    if let Some(selection) = &select.selection {
        text.push_str("\n  WHERE ");
        let condition = if parenthesize {
            parenthesized_view_expression(selection).or_else(|| source(selection.span()))?
        } else {
            // A leading parenthesized expression can have a span that omits
            // its opening delimiter. Render the parsed expression in that case.
            source(selection.span()).unwrap_or_else(|| selection.to_string())
        };
        text.push_str(&condition);
    }
    match &select.group_by {
        GroupByExpr::Expressions(exprs, modifiers) if !exprs.is_empty() && modifiers.is_empty() => {
            text.push_str("\n  GROUP BY ");
            text.push_str(
                &exprs
                    .iter()
                    .map(|expr| source(expr.span()))
                    .collect::<Option<Vec<_>>>()?
                    .join(", "),
            );
        }
        GroupByExpr::Expressions(exprs, _) if exprs.is_empty() => {}
        _ => return None,
    }
    if let Some(order_by) = &query.order_by {
        let OrderByKind::Expressions(exprs) = &order_by.kind else {
            return None;
        };
        text.push_str("\n  ORDER BY ");
        text.push_str(
            &exprs
                .iter()
                .map(|expr| {
                    let rendered = source(expr.expr.span())?;
                    Some(match expr.options.asc {
                        Some(false) => format!("{rendered} DESC"),
                        _ => rendered,
                    })
                })
                .collect::<Option<Vec<_>>>()?
                .join(", "),
        );
        if exprs.iter().any(|expr| expr.options.nulls_first.is_some()) {
            return None;
        }
    }
    if let Some(limit) = &query.limit_clause {
        match limit {
            LimitClause::LimitOffset {
                limit,
                offset,
                limit_by,
            } if limit_by.is_empty() => {
                if let Some(offset) = offset {
                    text.push_str(&format!("\n OFFSET {}", offset.value));
                }
                if let Some(limit) = limit {
                    text.push_str(&format!("\n LIMIT {limit}"));
                }
            }
            _ => return None,
        }
    }
    text.push(';');
    Some(text)
}

pub(crate) fn catalog_relation_name_for_table_oid(db: &BicDb, oid: i64) -> Result<Option<String>> {
    Ok((*table_oids(db))
        .clone()
        .into_iter()
        .find_map(|(relation, relation_oid)| (relation_oid == oid).then_some(relation)))
}

pub(crate) fn graph_virtual_view_definition(table: &str) -> String {
    let columns = graph_virtual_table_columns(table)
        .into_iter()
        .map(|column| {
            format!(
                "NULL::{} AS {}",
                pg_function_result_type(&column.pg_type),
                pg_partition_key_identifier(&column.name)
            )
        })
        .collect::<Vec<_>>()
        .join(", ");
    format!("SELECT {columns} WHERE false")
}

pub(crate) fn pg_partition_key_identifier(column: &str) -> String {
    if is_unquoted_pg_identifier(column) {
        column.to_string()
    } else {
        format!("\"{}\"", column.replace('"', "\"\""))
    }
}

pub(crate) fn is_unquoted_pg_identifier(value: &str) -> bool {
    let mut bytes = value.bytes();
    let Some(first) = bytes.next() else {
        return false;
    };
    matches!(first, b'a'..=b'z' | b'_')
        && bytes.all(|byte| matches!(byte, b'a'..=b'z' | b'0'..=b'9' | b'_' | b'$'))
        && !is_pg_reserved_identifier(value)
}

pub(crate) fn is_pg_reserved_identifier(value: &str) -> bool {
    matches!(
        value,
        "all"
            | "analyse"
            | "analyze"
            | "and"
            | "any"
            | "array"
            | "as"
            | "asc"
            | "asymmetric"
            | "both"
            | "case"
            | "cast"
            | "check"
            | "collate"
            | "column"
            | "constraint"
            | "create"
            | "current_catalog"
            | "current_date"
            | "current_role"
            | "current_time"
            | "current_timestamp"
            | "current_user"
            | "default"
            | "deferrable"
            | "desc"
            | "distinct"
            | "do"
            | "else"
            | "end"
            | "except"
            | "false"
            | "fetch"
            | "for"
            | "foreign"
            | "from"
            | "grant"
            | "group"
            | "having"
            | "in"
            | "initially"
            | "intersect"
            | "into"
            | "lateral"
            | "leading"
            | "limit"
            | "localtime"
            | "localtimestamp"
            | "not"
            | "null"
            | "offset"
            | "on"
            | "only"
            | "or"
            | "order"
            | "placing"
            | "primary"
            | "references"
            | "returning"
            | "select"
            | "session_user"
            | "some"
            | "symmetric"
            | "table"
            | "then"
            | "to"
            | "trailing"
            | "true"
            | "union"
            | "unique"
            | "user"
            | "using"
            | "variadic"
            | "when"
            | "where"
            | "window"
            | "with"
    )
}

pub(crate) fn pg_get_function_arguments(
    db: &BicDb,
    args: &[SqlValue],
    include_defaults: bool,
) -> Result<SqlValue> {
    require_arg_count("pg_get_function_arguments", args, 1)?;
    let Some(oid) = args.first().and_then(sql_value_i64) else {
        return Ok(SqlValue::Null);
    };
    if let Some(routine) = routine_for_oid(db, oid)? {
        return Ok(SqlValue::String(routine_argument_signature(
            &routine.args,
            include_defaults,
        )));
    }
    if pg_builtin_proc_return_type_oid(oid).is_some() {
        return Ok(SqlValue::String(String::new()));
    }
    Ok(SqlValue::Null)
}

pub(crate) fn pg_get_function_result(db: &BicDb, args: &[SqlValue]) -> Result<SqlValue> {
    require_arg_count("pg_get_function_result", args, 1)?;
    let Some(oid) = args.first().and_then(sql_value_i64) else {
        return Ok(SqlValue::Null);
    };
    if let Some(routine) = routine_for_oid(db, oid)? {
        return Ok(SqlValue::String(routine_function_result(&routine)));
    }
    if let Some(return_type_oid) = pg_builtin_proc_return_type_oid(oid) {
        return Ok(SqlValue::String(
            pg_type_name_from_oid(return_type_oid)
                .unwrap_or("unknown")
                .to_string(),
        ));
    }
    Ok(SqlValue::Null)
}

fn routine_function_result(routine: &RoutineSchema) -> String {
    if let Ok(statements) = Parser::parse_sql(&PostgreSqlDialect {}, &routine.definition) {
        if let [Statement::CreateFunction(function)] = statements.as_slice() {
            if let Some(
                FunctionReturnType::DataType(data_type) | FunctionReturnType::SetOf(data_type),
            ) = &function.return_type
            {
                if matches!(
                    data_type,
                    DataType::Table(Some(_)) | DataType::NamedTable { .. }
                ) {
                    return data_type.to_string();
                }
            }
        }
    }
    let rendered = routine.formatted_return_type();
    if routine.returns_set {
        format!("SETOF {rendered}")
    } else {
        rendered
    }
}

pub(crate) fn routine_for_oid(db: &BicDb, oid: i64) -> Result<Option<RoutineSchema>> {
    Ok(list_routines(db)?
        .into_iter()
        .find(|routine| catalog_routine_oid(&routine) == oid))
}

pub(crate) fn pg_builtin_proc_return_type_oid(oid: i64) -> Option<i64> {
    PG_BUILTIN_PROC_ROWS
        .iter()
        .find_map(|&(proc_oid, _, return_type, _)| (proc_oid == oid).then_some(return_type))
        .or_else(|| {
            PG_STRING_PROC_ROWS
                .iter()
                .find_map(|&(proc_oid, _, return_type, _, _)| {
                    (proc_oid == oid).then_some(return_type)
                })
        })
        .or_else(|| {
            PG_PLPGSQL_PROC_ROWS
                .iter()
                .find_map(|&(proc_oid, _, return_type, _, _, _)| {
                    (proc_oid == oid).then_some(return_type)
                })
        })
}

pub(crate) fn routine_argument_signature(args: &[String], include_defaults: bool) -> String {
    args.iter()
        .map(|arg| routine_argument(arg, include_defaults))
        .filter(|arg| !arg.is_empty())
        .collect::<Vec<_>>()
        .join(", ")
}

pub(crate) fn routine_argument(arg: &str, include_defaults: bool) -> String {
    let arg = collapse_sql_whitespace(arg.trim());
    let (signature, default_clause) = split_routine_argument_default(&arg);
    let signature = normalize_routine_argument_signature(signature);
    if include_defaults {
        match default_clause {
            Some(default_clause) => format!("{signature}{default_clause}"),
            None => signature,
        }
    } else {
        signature
    }
}

pub(crate) fn split_routine_argument_default(arg: &str) -> (&str, Option<&str>) {
    let lower = arg.to_ascii_lowercase();
    match lower.find(" default ").or_else(|| lower.find(" = ")) {
        Some(idx) => (arg[..idx].trim(), Some(&arg[idx..])),
        None => (arg, None),
    }
}

pub(crate) fn normalize_routine_argument_signature(signature: &str) -> String {
    let tokens = signature.split_whitespace().collect::<Vec<_>>();
    if tokens.is_empty() {
        return String::new();
    }
    let mut output = Vec::new();
    let mut type_start = 0;
    if routine_argument_mode(tokens[0]).is_some() {
        output.push(tokens[0].to_ascii_lowercase());
        type_start = 1;
    }
    if tokens.len().saturating_sub(type_start) > 1 {
        output.push(normalize_routine_identifier_token(tokens[type_start]));
        type_start += 1;
    }
    output.push(normalize_routine_type_tokens(&tokens[type_start..]));
    output
        .into_iter()
        .filter(|part| !part.is_empty())
        .collect::<Vec<_>>()
        .join(" ")
}

pub(crate) fn routine_argument_mode(token: &str) -> Option<&'static str> {
    match token.to_ascii_lowercase().as_str() {
        "in" => Some("in"),
        "out" => Some("out"),
        "inout" => Some("inout"),
        "variadic" => Some("variadic"),
        _ => None,
    }
}

pub(crate) fn normalize_routine_identifier_token(token: &str) -> String {
    if token.starts_with('"') {
        token.to_string()
    } else {
        token.to_ascii_lowercase()
    }
}

pub(crate) fn normalize_routine_type_tokens(tokens: &[&str]) -> String {
    let rendered = tokens.join(" ");
    if rendered.is_empty() {
        return rendered;
    }
    let lower = rendered.to_ascii_lowercase();
    pg_type_regtype_name(&lower)
        .map(|pg_type| pg_function_result_type(&pg_type))
        .unwrap_or(lower)
}

pub(crate) fn collapse_sql_whitespace(value: &str) -> String {
    value.split_whitespace().collect::<Vec<_>>().join(" ")
}

pub(crate) fn pg_function_result_type(return_type: &str) -> String {
    let trimmed = collapse_sql_whitespace(return_type.trim());
    if let Some(pg_type) = pg_type_regtype_name(&trimmed) {
        if let Some(name) = pg_type_name_from_oid(pg_type_oid(&pg_type)) {
            return name.to_string();
        }
        return pg_type;
    }
    trimmed
}

pub(crate) fn pg_get_serial_sequence(db: &BicDb, args: &[SqlValue]) -> Result<SqlValue> {
    if args.len() != 2 {
        return Err(SqlError::InvalidSql(format!(
            "pg_get_serial_sequence expects 2 arguments, got {}",
            args.len()
        )));
    }
    let Some(table) = sql_value_text(&args[0]) else {
        return Ok(SqlValue::Null);
    };
    let Some(column) = sql_value_text(&args[1]) else {
        return Ok(SqlValue::Null);
    };
    // SQL name lookup folds and qualifies the relation; the column
    // argument is already the literal catalog name of the attribute.
    let parts = crate::virtual_tables::sql_identifier_parts(table.trim())
        .map_err(|_| SqlError::data_exception_public("42602", "invalid name syntax", None))?;
    if parts.is_empty() {
        return Err(SqlError::data_exception_public(
            "42602",
            "invalid name syntax",
            None,
        ));
    }
    let (name, candidates) = match parts.as_slice() {
        [name] => {
            let path = crate::search_path::active_path().unwrap_or_else(|| {
                let mut path = Vec::new();
                path.extend(crate::search_path::active_temp_schema());
                path.extend(["pg_catalog".to_string(), "public".to_string()]);
                path.into()
            });
            let candidates = path
                .iter()
                .map(|schema| relation_name_from_parts(&[schema.clone(), name.clone()]))
                .collect::<Result<Vec<_>>>()?;
            (name, candidates)
        }
        [_, name] => (name, vec![relation_name_from_parts(&parts)?]),
        [catalog, _, name] => {
            if *catalog != crate::search_path::current_catalog_name() {
                return Err(SqlError::data_exception_public(
                    "0A000",
                    format!(
                        "cross-database references are not implemented: \"{}\"",
                        parts.join(".")
                    ),
                    None,
                ));
            }
            (name, vec![relation_name_from_parts(&parts[1..])?])
        }
        _ => {
            return Err(SqlError::data_exception_public(
                "42601",
                format!("improper relation name (too many dotted names): {table}"),
                None,
            ));
        }
    };
    for candidate in candidates {
        let (relation, columns) = if let Some(columns) = virtual_table_columns(&candidate) {
            (candidate, columns)
        } else if let Some(relation) = resolve_relation_name_memoized(db, &candidate) {
            let columns = catalog_columns_for_relation(db, &relation)?
                .into_iter()
                .map(|column| column.name)
                .collect::<Vec<_>>();
            (relation, columns)
        } else {
            continue;
        };
        if !columns.contains(&column)
            && !(crate::engine::is_postgres_system_column(&column)
                && (db.has_collection(&relation) || relation.starts_with("pg_catalog.")))
        {
            return Err(SqlError::data_exception_public(
                "42703",
                format!("column \"{column}\" of relation \"{name}\" does not exist"),
                None,
            ));
        }
        let found = list_sequences(db)?.into_iter().find(|sequence| {
            sequence.owned_by_table.as_deref() == Some(relation.as_str())
                && sequence.owned_by_column.as_deref() == Some(column.as_str())
        });
        let Some(sequence) = found else {
            return Ok(SqlValue::Null);
        };
        let namespace = sequence_catalog_namespace(db, &sequence.name)?;
        let namespace =
            if crate::search_path::active_temp_schema().as_deref() == Some(namespace.as_str()) {
                "pg_temp"
            } else {
                &namespace
            };
        return Ok(SqlValue::String(format!(
            "{}.{}",
            pg_quote_ident(namespace),
            pg_quote_ident(&sequence_catalog_name(&sequence.name))
        )));
    }
    Err(SqlError::data_exception_public(
        "42P01",
        format!("relation \"{}\" does not exist", parts.join(".")),
        None,
    ))
}

/// Logical types shared by scalar projection and metadata-only inference.
/// Runtime values use text internally, which must not become their wire type.
pub(crate) fn current_datetime_function_pg_type(name: &str, arity: usize) -> Option<&'static str> {
    if arity != 0 {
        return None;
    }
    let name = name.strip_prefix("pg_catalog.").unwrap_or(name);
    match name {
        "current_date" => Some("date"),
        "now"
        | "current_timestamp"
        | "transaction_timestamp"
        | "statement_timestamp"
        | "clock_timestamp" => Some("timestamptz"),
        _ => oracle::current_time::pg_type(name),
    }
}

pub(crate) fn eval_catalog_function_value(name: &str, args: &[SqlValue]) -> Option<SqlValue> {
    match name {
        "current_database" | "pg_catalog.current_database" => {
            Some(SqlValue::String("bicdb".to_string()))
        }
        "current_schema" | "pg_catalog.current_schema" => {
            Some(crate::search_path::current_schema_value())
        }
        "current_date" | "pg_catalog.current_date" => {
            Some(SqlValue::String(unix_now_date_string()))
        }
        "now"
        | "pg_catalog.now"
        | "current_timestamp"
        | "pg_catalog.current_timestamp"
        | "transaction_timestamp"
        | "pg_catalog.transaction_timestamp"
        // Stable within a statement like now(); BicDB fixes the timestamp per
        // transaction, so inside a multi-statement transaction this is the
        // transaction's start rather than the statement's.
        | "statement_timestamp"
        | "pg_catalog.statement_timestamp" => {
            Some(SqlValue::String(transaction_timestamp_string()))
        }
        "clock_timestamp" | "pg_catalog.clock_timestamp" => {
            Some(SqlValue::String(unix_now_timestamp_string()))
        }
        "set_config" | "pg_catalog.set_config" if args.len() == 3 => args.get(1).cloned(),
        "concat" | "pg_catalog.concat" if oracle::simple_case::enabled() => Some(SqlValue::String(
            args.iter()
                .filter(|value| !matches!(value, SqlValue::Null))
                .map(SqlValue::to_cell)
                .collect::<String>(),
        )),
        "hashtextextended" | "pg_catalog.hashtextextended" if args.len() == 2 => {
            if args.iter().any(|arg| matches!(arg, SqlValue::Null)) {
                Some(SqlValue::Null)
            } else {
                sql_value_i64(&args[1]).map(|seed| {
                    SqlValue::Int(crate::pg_hash::hash_text_extended(&args[0].to_cell(), seed))
                })
            }
        }
        "hashtext" | "pg_catalog.hashtext" if args.len() == 1 => {
            let mut hasher = std::collections::hash_map::DefaultHasher::new();
            args[0].to_cell().hash(&mut hasher);
            Some(SqlValue::Int(hasher.finish() as i32 as i64))
        }
        "quote_ident" | "pg_catalog.quote_ident" if args.len() == 1 => {
            sql_value_text(&args[0]).map(|value| SqlValue::String(pg_quote_ident(&value)))
        }
        "quote_literal" | "pg_catalog.quote_literal" if args.len() == 1 => {
            if matches!(args[0], SqlValue::Null) {
                Some(SqlValue::Null)
            } else {
                Some(SqlValue::String(pg_quote_literal(&args[0].to_cell())))
            }
        }
        "pg_advisory_xact_lock" | "pg_catalog.pg_advisory_xact_lock" if args.len() == 1 => {
            Some(SqlValue::Null)
        }
        "format_type" | "pg_catalog.format_type" => {
            args.first().and_then(sql_value_i64).map(|oid| {
                let typmod = args.get(1).and_then(sql_value_i64).unwrap_or(-1) as i32;
                SqlValue::String(
                    i32::try_from(oid)
                        .ok()
                        .and_then(|oid| pg_format_type(oid, typmod))
                        .unwrap_or_else(|| "???".to_string()),
                )
            })
        }
        "array_to_string" | "pg_catalog.array_to_string" => eval_array_to_string(args),
        "to_regtype" | "pg_catalog.to_regtype" => args
            .first()
            .and_then(|arg| pg_type_regtype_name(&arg.to_cell()))
            .map(SqlValue::String)
            .or(Some(SqlValue::Null)),
        "pg_get_expr" | "pg_catalog.pg_get_expr" => args.first().cloned(),
        "acldefault" | "pg_catalog.acldefault" => eval_acldefault(args),
        "pg_table_is_visible"
        | "pg_catalog.pg_table_is_visible"
        | "pg_type_is_visible"
        | "pg_catalog.pg_type_is_visible"
        | "pg_function_is_visible"
        | "pg_catalog.pg_function_is_visible"
        | "has_column_privilege"
        | "pg_catalog.has_column_privilege" => Some(SqlValue::Bool(true)),
        "pg_encoding_to_char" | "pg_catalog.pg_encoding_to_char" => match args {
            [SqlValue::Null] => Some(SqlValue::Null),
            [value] => sql_value_i64(value).map(|id| {
                SqlValue::String(crate::pg_encoding::postgres_encoding_name(id).to_string())
            }),
            _ => None,
        },
        "pg_char_to_encoding" | "pg_catalog.pg_char_to_encoding" => match args {
            [SqlValue::Null] => Some(SqlValue::Null),
            [value] => {
                let name = clip_postgres_name(value.to_cell());
                Some(SqlValue::Int(crate::pg_encoding::postgres_encoding_id(&name)))
            }
            _ => None,
        },
        "obj_description"
        | "pg_catalog.obj_description"
        | "shobj_description"
        | "pg_catalog.shobj_description"
        | "col_description"
        | "pg_catalog.col_description" => Some(SqlValue::Null),
        "pg_tablespace_location" | "pg_catalog.pg_tablespace_location" => {
            Some(SqlValue::String(String::new()))
        }
        "num_nonnulls" | "pg_catalog.num_nonnulls" => Some(SqlValue::Int(
            args.iter()
                .filter(|value| !matches!(value, SqlValue::Null))
                .count() as i64,
        )),
        "json_typeof" | "pg_catalog.json_typeof" | "jsonb_typeof" | "pg_catalog.jsonb_typeof" => {
            args.first().map(json_typeof_value)
        }
        _ => None,
    }
}

pub(crate) fn pg_quote_ident(value: &str) -> String {
    if is_unquoted_pg_identifier(value) {
        value.to_string()
    } else {
        format!("\"{}\"", value.replace('"', "\"\""))
    }
}

/// PostgreSQL's quote_literal: quotes doubled, and a value holding a
/// backslash written as an escape string with the backslashes doubled, so
/// the text reads back the same whatever standard_conforming_strings is.
pub(crate) fn pg_quote_literal(value: &str) -> String {
    let quoted = value.replace('\'', "''");
    if value.contains('\\') {
        format!("E'{}'", quoted.replace('\\', "\\\\"))
    } else {
        format!("'{quoted}'")
    }
}

pub(crate) fn eval_array_to_string(args: &[SqlValue]) -> Option<SqlValue> {
    if !(args.len() == 2 || args.len() == 3) {
        return None;
    }
    if matches!(args.first(), Some(SqlValue::Null)) || matches!(args.get(1), Some(SqlValue::Null)) {
        return Some(SqlValue::Null);
    }
    let delimiter = sql_value_text(args.get(1)?)?;
    let null_string = args.get(2).and_then(sql_value_text);
    let values = array_like_values(args.first()?)?;
    let mut rendered = Vec::new();
    for value in values {
        match value {
            SqlValue::Null => {
                if let Some(null_string) = &null_string {
                    rendered.push(null_string.clone());
                }
            }
            value => rendered.push(value.to_cell()),
        }
    }
    Some(SqlValue::String(rendered.join(&delimiter)))
}

pub(crate) fn eval_acldefault(args: &[SqlValue]) -> Option<SqlValue> {
    if args.len() != 2 || args.iter().any(|arg| matches!(arg, SqlValue::Null)) {
        return Some(SqlValue::Null);
    }
    let object_kind = sql_value_text(&args[0])?.chars().next()?;
    let owner = acl_owner_name(&args[1]);
    let (owner_privileges, public_privileges) = match object_kind {
        'd' => ("CTc", Some("Tc")),
        'f' => ("X", Some("X")),
        'n' => ("UC", None),
        'F' | 'S' => ("U", None),
        'r' | 'p' | 'v' | 'm' => ("arwdDxtm", None),
        's' => ("rwU", None),
        'T' | 'l' => ("U", Some("U")),
        _ => return Some(SqlValue::Null),
    };
    let mut entries = Vec::new();
    if let Some(public_privileges) = public_privileges {
        entries.push(format!("={public_privileges}/{owner}"));
    }
    entries.push(format!("{owner}={owner_privileges}/{owner}"));
    Some(SqlValue::String(format!("{{{}}}", entries.join(","))))
}

pub(crate) fn acl_owner_name(value: &SqlValue) -> String {
    match sql_value_i64(value) {
        Some(10) => "bicdb".to_string(),
        Some(crate::planner::PG_DATABASE_OWNER_OID) => "pg_database_owner".to_string(),
        Some(oid) => oid.to_string(),
        None => value.to_cell(),
    }
}

pub(crate) fn json_typeof_value(value: &SqlValue) -> SqlValue {
    let value_type = match value {
        SqlValue::Null => return SqlValue::Null,
        SqlValue::JsonText(value) => match value.parsed() {
            JsonValue::Null => "null",
            JsonValue::Bool(_) => "boolean",
            JsonValue::Number(_) => "number",
            JsonValue::String(_) => "string",
            JsonValue::Array(_) => "array",
            JsonValue::Object(_) => "object",
        },
        SqlValue::Json(json) => match &**json {
            JsonValue::Null => "null",
            JsonValue::Bool(_) => "boolean",
            JsonValue::Number(_) => "number",
            JsonValue::String(_) => "string",
            JsonValue::Array(_) => "array",
            JsonValue::Object(_) => "object",
        },
        _ => return SqlValue::Null,
    };
    SqlValue::String(value_type.to_string())
}

fn trusted_identity_guc<'a>(
    session_gucs: &'a HashMap<String, String>,
    suffix: &str,
) -> Option<&'a str> {
    session_gucs
        .get(&format!("bicdb.{suffix}"))
        .or_else(|| session_gucs.get(&format!("carrier.{suffix}")))
        .map(String::as_str)
        .filter(|value| !value.is_empty())
}

/// Whether this session carries a host-bound trusted identity. The protected
/// `bicdb.current_user` setting exists only when a `SecurityContext` was bound
/// to the connection; SQL cannot set it.
pub(crate) fn has_trusted_identity(session_gucs: &HashMap<String, String>) -> bool {
    trusted_identity_guc(session_gucs, "current_user").is_some()
}

/// The Carrier policy-context payload derived from the trusted identity, in
/// the shape `carrier_private.current_tenant()`, `current_roles()`, and
/// `"current_user"()` read (`tenant`, `roles`, `user`).
pub(crate) fn trusted_identity_context(
    session_gucs: &HashMap<String, String>,
) -> Option<JsonValue> {
    let user_id = trusted_identity_guc(session_gucs, "current_user")?;
    let list = |suffix: &str| -> JsonValue {
        JsonValue::Array(
            trusted_identity_guc(session_gucs, suffix)
                .map(|value| {
                    value
                        .split(',')
                        .filter(|entry| !entry.is_empty())
                        .map(|entry| JsonValue::String(entry.to_string()))
                        .collect()
                })
                .unwrap_or_default(),
        )
    };
    let text = |suffix: &str| -> JsonValue {
        trusted_identity_guc(session_gucs, suffix)
            .map(|value| JsonValue::String(value.to_string()))
            .unwrap_or(JsonValue::Null)
    };
    let mut user = serde_json::Map::new();
    user.insert("id".to_string(), JsonValue::String(user_id.to_string()));
    user.insert("email".to_string(), text("current_email"));
    user.insert("name".to_string(), text("current_name"));
    user.insert("roles".to_string(), list("current_roles"));
    user.insert("scopes".to_string(), list("current_scopes"));
    user.insert("tenant_id".to_string(), text("current_tenant"));
    user.insert("workspace_id".to_string(), text("current_workspace"));
    let mut payload = serde_json::Map::new();
    payload.insert(
        "source".to_string(),
        JsonValue::String("bicdb_trusted_identity".to_string()),
    );
    payload.insert(
        "subject".to_string(),
        JsonValue::String(user_id.to_string()),
    );
    payload.insert("tenant".to_string(), text("current_tenant"));
    payload.insert("hub".to_string(), text("current_workspace"));
    payload.insert("client".to_string(), text("current_client"));
    payload.insert("session".to_string(), text("current_session"));
    payload.insert(
        "authentication_strength".to_string(),
        text("authentication_strength"),
    );
    payload.insert("roles".to_string(), list("current_roles"));
    payload.insert("scopes".to_string(), list("current_scopes"));
    payload.insert("user".to_string(), JsonValue::Object(user));
    Some(JsonValue::Object(payload))
}

pub(crate) fn eval_session_function_value(
    name: &str,
    args: &[SqlValue],
    session_gucs: &HashMap<String, String>,
) -> Result<Option<SqlValue>> {
    match name {
        "version" | "pg_catalog.version" if args.is_empty() => {
            Ok(Some(SqlValue::String(sql_version_banner(session_gucs))))
        }
        "bicdb_version" | "pg_catalog.bicdb_version" if args.is_empty() => {
            Ok(Some(SqlValue::String(BICDB_VERSION.to_string())))
        }
        "current_database" | "pg_catalog.current_database" if args.is_empty() => Ok(Some(
            SqlValue::String(current_database_from_gucs(session_gucs)),
        )),
        // CURRENT_USER / CURRENT_ROLE / USER / SESSION_USER parse as
        // zero-argument keyword functions.
        "current_user" | "pg_catalog.current_user" | "current_role" | "user" if args.is_empty() => {
            Ok(Some(SqlValue::String(current_user_from_gucs(session_gucs))))
        }
        "session_user" | "pg_catalog.session_user" if args.is_empty() => {
            Ok(Some(SqlValue::String(session_user_from_gucs(session_gucs))))
        }
        "current_trusted_tenant" if args.is_empty() => Ok(Some(
            session_gucs
                .get("bicdb.current_tenant")
                .or_else(|| session_gucs.get("carrier.current_tenant"))
                .filter(|tenant| !tenant.is_empty())
                .cloned()
                .map(SqlValue::String)
                .unwrap_or(SqlValue::Null),
        )),
        // Identity comes from the authenticated login or verified transaction
        // delegation. Synthesize the identity payload from protected host
        // settings. Mutation authorization still requires its separately
        // verified Carrier operation envelope; this does not grant writes.
        // Unbound logins fall through to the authored function.
        "carrier_private.current_context" if args.is_empty() => {
            Ok(trusted_identity_context(session_gucs).map(SqlValue::json))
        }
        "current_trusted_tenant" => Err(SqlError::InvalidSql(format!(
            "current_trusted_tenant expects no arguments, got {}",
            args.len()
        ))),
        "current_setting" | "pg_catalog.current_setting" => {
            if args.is_empty() || args.len() > 2 {
                return Err(SqlError::InvalidSql(format!(
                    "current_setting expects 1 or 2 argument(s), got {}",
                    args.len()
                )));
            }
            let SqlValue::String(setting) = &args[0] else {
                return Err(SqlError::InvalidSql(
                    "current_setting name must be text".to_string(),
                ));
            };
            let key = setting.to_ascii_lowercase();
            if let Some(value) = current_setting_value(&key, session_gucs) {
                return Ok(Some(SqlValue::String(value)));
            }
            let missing_ok = args
                .get(1)
                .and_then(|value| match value {
                    SqlValue::Bool(value) => Some(*value),
                    SqlValue::String(value) => value.parse().ok(),
                    _ => None,
                })
                .unwrap_or(false);
            if missing_ok {
                Ok(Some(SqlValue::Null))
            } else {
                Err(SqlError::undefined_object(format!(
                    "unrecognized configuration parameter \"{setting}\""
                )))
            }
        }
        "similar_to_escape"
        | "pg_catalog.similar_to_escape"
        | "similar_escape"
        | "pg_catalog.similar_escape"
            if matches!(args.len(), 1 | 2) =>
        {
            let legacy = name.ends_with("similar_escape");
            // similar_escape(pattern, NULL) is the default escape; the
            // newer similar_to_escape is strict.
            let escape = match args.get(1) {
                Some(SqlValue::Null) if legacy => None,
                Some(SqlValue::Null) => return Ok(Some(SqlValue::Null)),
                Some(value) => Some(value.to_cell()),
                None => None,
            };
            if matches!(args[0], SqlValue::Null) {
                return Ok(Some(SqlValue::Null));
            }
            Ok(Some(SqlValue::String(
                crate::similar_to::similar_to_escape(&args[0].to_cell(), escape.as_deref())?,
            )))
        }
        "bicdb_json_value" | "bicdb_json_query" | "bicdb_json_exists" => {
            crate::sql_json::eval_sql_json_function(name, args)
        }
        crate::similar_to::SIMILAR_SUBSTRING_FUNCTION if args.len() == 3 => {
            if args.iter().any(|value| matches!(value, SqlValue::Null)) {
                return Ok(Some(SqlValue::Null));
            }
            Ok(Some(
                crate::similar_to::similar_substring(
                    &args[0].to_cell(),
                    &args[1].to_cell(),
                    &args[2].to_cell(),
                )?
                .map(SqlValue::String)
                .unwrap_or(SqlValue::Null),
            ))
        }
        "replace" | "pg_catalog.replace" => {
            require_arg_count("replace", args, 3)?;
            if args.iter().any(|value| matches!(value, SqlValue::Null)) {
                return Ok(Some(SqlValue::Null));
            }
            Ok(Some(SqlValue::String(args[0].to_cell().replace(
                args[1].to_cell().as_str(),
                args[2].to_cell().as_str(),
            ))))
        }
        "left" | "pg_catalog.left" | "right" | "pg_catalog.right" => {
            let from_left = name.ends_with("left");
            require_arg_count(if from_left { "left" } else { "right" }, args, 2)?;
            if args.iter().any(|value| matches!(value, SqlValue::Null)) {
                return Ok(Some(SqlValue::Null));
            }
            let count = match &args[1] {
                SqlValue::Int(value) => *value,
                value => value.to_cell().trim().parse::<i64>().map_err(|_| {
                    SqlError::invalid_parameter_value("character count must be an integer")
                })?,
            };
            // PostgreSQL: n characters from that end; a negative n means all but |n| from the other end.
            let chars = args[0].to_cell().chars().collect::<Vec<_>>();
            let len = chars.len() as i64;
            let keep = if count >= 0 {
                count.min(len)
            } else {
                (len + count).max(0)
            } as usize;
            let text = if from_left {
                chars[..keep].iter().collect::<String>()
            } else {
                chars[chars.len() - keep..].iter().collect::<String>()
            };
            Ok(Some(SqlValue::String(text)))
        }
        "translate" | "pg_catalog.translate" => {
            require_arg_count("translate", args, 3)?;
            if args.iter().any(|value| matches!(value, SqlValue::Null)) {
                return Ok(Some(SqlValue::Null));
            }
            // PostgreSQL: each character of `from` maps to the character at the same position in
            // `to`; characters of `from` beyond the end of `to` are deleted. The first occurrence
            // of a repeated `from` character decides.
            let from = args[1].to_cell().chars().collect::<Vec<_>>();
            let to = args[2].to_cell().chars().collect::<Vec<_>>();
            let translated = args[0]
                .to_cell()
                .chars()
                .filter_map(
                    |ch| match from.iter().position(|candidate| *candidate == ch) {
                        Some(index) => to.get(index).copied(),
                        None => Some(ch),
                    },
                )
                .collect::<String>();
            Ok(Some(SqlValue::String(translated)))
        }
        "split_part" | "pg_catalog.split_part" => {
            require_arg_count("split_part", args, 3)?;
            if args.iter().any(|value| matches!(value, SqlValue::Null)) {
                return Ok(Some(SqlValue::Null));
            }

            let source = args[0].to_cell();
            let delimiter = args[1].to_cell();
            let field = match &args[2] {
                SqlValue::Int(value) => *value,
                value => value.to_cell().parse::<i64>().map_err(|_| {
                    SqlError::invalid_parameter_value("field position must be an integer")
                })?,
            };
            if field == 0 {
                return Err(SqlError::invalid_parameter_value(
                    "field position must not be zero",
                ));
            }

            let parts = if delimiter.is_empty() {
                vec![source.as_str()]
            } else {
                source.split(delimiter.as_str()).collect::<Vec<_>>()
            };
            let index = if field > 0 {
                i128::from(field) - 1
            } else {
                parts.len() as i128 + i128::from(field)
            };
            let part = usize::try_from(index)
                .ok()
                .and_then(|index| parts.get(index))
                .copied()
                .unwrap_or_default();
            Ok(Some(SqlValue::String(part.to_string())))
        }
        "regexp_replace" | "pg_catalog.regexp_replace" => {
            if !(3..=4).contains(&args.len()) {
                return Err(SqlError::InvalidSql(format!(
                    "regexp_replace expects 3 or 4 arguments, got {}",
                    args.len()
                )));
            }
            if args.iter().any(|value| matches!(value, SqlValue::Null)) {
                return Ok(Some(SqlValue::Null));
            }

            let source = args[0].to_cell();
            let mut pattern = args[1].to_cell();
            let replacement = postgres_regex_replacement(&args[2].to_cell());
            let flags = args.get(3).map(SqlValue::to_cell).unwrap_or_default();
            let mut global = false;
            let mut case_insensitive = false;
            let mut multi_line = false;
            let mut dot_matches_new_line = true;
            let mut ignore_whitespace = false;
            for flag in flags.chars() {
                match flag {
                    'g' => global = true,
                    'i' => case_insensitive = true,
                    'm' | 'n' => {
                        multi_line = true;
                        dot_matches_new_line = false;
                    }
                    'p' => dot_matches_new_line = false,
                    's' => {
                        multi_line = false;
                        dot_matches_new_line = true;
                    }
                    'w' => {
                        multi_line = true;
                        dot_matches_new_line = true;
                    }
                    'x' => ignore_whitespace = true,
                    'q' => pattern = regex::escape(&pattern),
                    other => {
                        return Err(SqlError::invalid_parameter_value(format!(
                            "invalid regular expression option: {other}"
                        )));
                    }
                }
            }
            let regex = match RegexBuilder::new(&pattern)
                .case_insensitive(case_insensitive)
                .multi_line(multi_line)
                .dot_matches_new_line(dot_matches_new_line)
                .ignore_whitespace(ignore_whitespace)
                .build()
            {
                Ok(regex) => regex,
                // PostgreSQL's advanced regular expressions include lookaround,
                // which only the backtracking engine supports.
                Err(error) => {
                    let regex = fancy_regex::RegexBuilder::new(&pattern)
                        .case_insensitive(case_insensitive)
                        .multi_line(multi_line)
                        .dot_matches_new_line(dot_matches_new_line)
                        .ignore_whitespace(ignore_whitespace)
                        .build()
                        .map_err(|_| {
                            SqlError::invalid_parameter_value(format!(
                                "invalid regular expression: {error}"
                            ))
                        })?;
                    let value = regex
                        .try_replacen(&source, if global { 0 } else { 1 }, replacement.as_str())
                        .map_err(|error| {
                            SqlError::invalid_parameter_value(format!(
                                "regular expression failed: {error}"
                            ))
                        })?;
                    return Ok(Some(SqlValue::String(value.into_owned())));
                }
            };
            let value = if global {
                regex.replace_all(&source, replacement.as_str())
            } else {
                regex.replace(&source, replacement.as_str())
            };
            Ok(Some(SqlValue::String(value.into_owned())))
        }
        "to_timestamp" | "pg_catalog.to_timestamp" => Ok(Some(eval_pg_to_timestamp(args)?)),
        _ => Ok(None),
    }
}

pub(crate) fn postgres_regex_replacement(value: &str) -> String {
    let mut replacement = String::with_capacity(value.len());
    let mut chars = value.chars();
    while let Some(ch) = chars.next() {
        match ch {
            '$' => replacement.push_str("$$"),
            '\\' => match chars.next() {
                Some('&') => replacement.push_str("$0"),
                Some(group @ '1'..='9') => {
                    replacement.push_str("${");
                    replacement.push(group);
                    replacement.push('}');
                }
                Some('\\') => replacement.push('\\'),
                Some(other) => {
                    replacement.push('\\');
                    replacement.push(other);
                }
                None => replacement.push('\\'),
            },
            other => replacement.push(other),
        }
    }
    replacement
}

/// Bytes stored below `path` (files of nested directories included; symbolic
/// links are not followed). Unreadable entries count as empty.
pub(crate) fn directory_size_bytes(path: &std::path::Path) -> u64 {
    let mut total = 0u64;
    let mut pending = vec![path.to_path_buf()];
    while let Some(directory) = pending.pop() {
        let Ok(entries) = std::fs::read_dir(&directory) else {
            continue;
        };
        for entry in entries.flatten() {
            let Ok(metadata) = entry.metadata() else {
                continue;
            };
            if metadata.is_dir() {
                pending.push(entry.path());
            } else if metadata.is_file() {
                total = total.saturating_add(metadata.len());
            }
        }
    }
    total
}

pub(crate) fn current_database_from_gucs(session_gucs: &HashMap<String, String>) -> String {
    session_gucs
        .get("database")
        .filter(|value| !value.trim().is_empty())
        .cloned()
        .unwrap_or_else(|| "bicdb".to_string())
}

#[derive(Default)]
pub(crate) struct TimestampTemplateParts {
    pub(crate) year: Option<i32>,
    pub(crate) month: Option<u32>,
    pub(crate) day: Option<u32>,
    pub(crate) hour: Option<u32>,
    pub(crate) minute: Option<u32>,
    pub(crate) second: Option<u32>,
}

/// float8 text as PostgreSQL prints it in messages: shortest digits, exponent form (`1e+20`)
/// from an exponent of 15 up or below -4.
fn pg_float8_text(value: f64) -> String {
    let exponent = if value == 0.0 {
        0
    } else {
        value.abs().log10().floor() as i32
    };
    if !(-4..15).contains(&exponent) {
        let text = format!("{value:e}");
        if let Some((mantissa, exponent)) = text.split_once('e') {
            let (sign, digits) = match exponent.strip_prefix('-') {
                Some(digits) => ('-', digits),
                None => ('+', exponent),
            };
            return format!("{mantissa}e{sign}{digits:0>2}");
        }
        return text;
    }
    value.to_string()
}

/// PostgreSQL `to_timestamp`: the epoch form, or the template parser of
/// the formatting functions for `to_timestamp(text, text)`.
pub(crate) fn eval_pg_to_timestamp(args: &[SqlValue]) -> Result<SqlValue> {
    if args.len() == 2 {
        if args.iter().any(|value| matches!(value, SqlValue::Null)) {
            return Ok(SqlValue::Null);
        }
        let input = sql_value_text(&args[0]).unwrap_or_else(|| args[0].to_cell());
        let format = sql_value_text(&args[1]).unwrap_or_else(|| args[1].to_cell());
        return crate::datetime_template::to_timestamp(&input, &format).map(SqlValue::String);
    }
    eval_to_timestamp(args)
}

pub(crate) fn eval_to_timestamp(args: &[SqlValue]) -> Result<SqlValue> {
    if args.len() != 1 && args.len() != 2 {
        return Err(SqlError::InvalidSql(format!(
            "to_timestamp expects 1 or 2 argument(s), got {}",
            args.len()
        )));
    }
    if args.iter().any(|value| matches!(value, SqlValue::Null)) {
        return Ok(SqlValue::Null);
    }
    if args.len() == 1 {
        let epoch_seconds = sql_value_f64(&args[0]).ok_or_else(|| {
            SqlError::InvalidSql("to_timestamp first argument must be numeric".to_string())
        })?;
        // PostgreSQL: +/-Infinity map to the infinite timestamps, NaN and values outside the
        // timestamp range are errors. They used to saturate into a nonsense year (or overflow).
        if epoch_seconds.is_nan() {
            return Err(SqlError::data_exception(
                "22008",
                "timestamp cannot be NaN",
                None,
            ));
        }
        if epoch_seconds.is_infinite() {
            return Ok(SqlValue::String(
                if epoch_seconds > 0.0 {
                    "infinity"
                } else {
                    "-infinity"
                }
                .to_string(),
            ));
        }
        // 4714-11-24 00:00:00 BC .. 294277-01-01 00:00:00 (exclusive), in Unix seconds.
        if !(-210_866_803_200.0..9_224_318_016_000.0).contains(&epoch_seconds) {
            return Err(SqlError::data_exception(
                "22008",
                format!(
                    "timestamp out of range: \"{}\"",
                    pg_float8_text(epoch_seconds)
                ),
                None,
            ));
        }
        return Ok(SqlValue::String(unix_seconds_to_utc_timestamp(
            epoch_seconds.floor() as i64,
        )));
    }
    let input = sql_value_text(&args[0]).ok_or_else(|| {
        SqlError::InvalidSql("to_timestamp first argument must be text".to_string())
    })?;
    let format = sql_value_text(&args[1]).ok_or_else(|| {
        SqlError::InvalidSql("to_timestamp second argument must be text".to_string())
    })?;
    let parts = parse_timestamp_template(&input, &format)?;
    let year = parts.year.ok_or_else(|| {
        SqlError::InvalidSql("to_timestamp format must include YYYY or YY".to_string())
    })?;
    let month = parts
        .month
        .ok_or_else(|| SqlError::InvalidSql("to_timestamp format must include MM".to_string()))?;
    let day = parts
        .day
        .ok_or_else(|| SqlError::InvalidSql("to_timestamp format must include DD".to_string()))?;
    let hour = parts.hour.unwrap_or(0);
    let minute = parts.minute.unwrap_or(0);
    let second = parts.second.unwrap_or(0);
    validate_timestamp_parts(year, month, day, hour, minute, second)?;
    Ok(SqlValue::String(format!(
        "{year:04}-{month:02}-{day:02} {hour:02}:{minute:02}:{second:02}"
    )))
}

pub(crate) fn parse_timestamp_template(
    input: &str,
    format: &str,
) -> Result<TimestampTemplateParts> {
    let input = input.trim();
    let format = format.trim().to_ascii_uppercase();
    let input_bytes = input.as_bytes();
    let format_bytes = format.as_bytes();
    let mut input_pos = 0;
    let mut format_pos = 0;
    let mut parts = TimestampTemplateParts::default();

    while format_pos < format_bytes.len() {
        if format[format_pos..].starts_with("YYYY") {
            parts.year = Some(consume_timestamp_digits(input, &mut input_pos, 4, "YYYY")? as i32);
            format_pos += 4;
        } else if format[format_pos..].starts_with("HH24") {
            parts.hour = Some(consume_timestamp_digits(input, &mut input_pos, 2, "HH24")?);
            format_pos += 4;
        } else if format[format_pos..].starts_with("YY") {
            let year = consume_timestamp_digits(input, &mut input_pos, 2, "YY")? as i32;
            parts.year = Some(if year >= 70 { 1900 + year } else { 2000 + year });
            format_pos += 2;
        } else if format[format_pos..].starts_with("MM") {
            parts.month = Some(consume_timestamp_digits(input, &mut input_pos, 2, "MM")?);
            format_pos += 2;
        } else if format[format_pos..].starts_with("DD") {
            parts.day = Some(consume_timestamp_digits(input, &mut input_pos, 2, "DD")?);
            format_pos += 2;
        } else if format[format_pos..].starts_with("MI") {
            parts.minute = Some(consume_timestamp_digits(input, &mut input_pos, 2, "MI")?);
            format_pos += 2;
        } else if format[format_pos..].starts_with("SS") {
            parts.second = Some(consume_timestamp_digits(input, &mut input_pos, 2, "SS")?);
            format_pos += 2;
        } else {
            let expected = format_bytes[format_pos];
            if expected.is_ascii_whitespace() {
                while format_pos < format_bytes.len()
                    && format_bytes[format_pos].is_ascii_whitespace()
                {
                    format_pos += 1;
                }
                while input_pos < input_bytes.len() && input_bytes[input_pos].is_ascii_whitespace()
                {
                    input_pos += 1;
                }
            } else if expected.is_ascii_alphabetic() {
                return Err(SqlError::Unsupported(format!(
                    "to_timestamp format token {} is not supported",
                    format[format_pos..]
                        .chars()
                        .take_while(|ch| ch.is_ascii_alphabetic() || ch.is_ascii_digit())
                        .collect::<String>()
                )));
            } else {
                let Some(actual) = input_bytes.get(input_pos).copied() else {
                    return Err(SqlError::InvalidSql(format!(
                        "to_timestamp input ended before literal '{}'",
                        expected as char
                    )));
                };
                if !actual.eq_ignore_ascii_case(&expected) {
                    return Err(SqlError::InvalidSql(format!(
                        "to_timestamp expected literal '{}' at input byte {}",
                        expected as char, input_pos
                    )));
                }
                input_pos += 1;
                format_pos += 1;
            }
        }
    }

    while input_pos < input_bytes.len() && input_bytes[input_pos].is_ascii_whitespace() {
        input_pos += 1;
    }
    if input_pos != input_bytes.len() {
        return Err(SqlError::InvalidSql(format!(
            "to_timestamp input has trailing text at byte {input_pos}"
        )));
    }
    Ok(parts)
}

pub(crate) fn consume_timestamp_digits(
    input: &str,
    input_pos: &mut usize,
    digits: usize,
    field: &str,
) -> Result<u32> {
    let bytes = input.as_bytes();
    let end = input_pos.saturating_add(digits);
    if end > bytes.len() || !bytes[*input_pos..end].iter().all(u8::is_ascii_digit) {
        return Err(SqlError::InvalidSql(format!(
            "to_timestamp expected {digits} digit(s) for {field} at input byte {}",
            *input_pos
        )));
    }
    let value = input[*input_pos..end]
        .parse::<u32>()
        .map_err(|error| SqlError::InvalidSql(error.to_string()))?;
    *input_pos = end;
    Ok(value)
}

pub(crate) fn validate_timestamp_parts(
    year: i32,
    month: u32,
    day: u32,
    hour: u32,
    minute: u32,
    second: u32,
) -> Result<()> {
    if !(1..=12).contains(&month) {
        return Err(SqlError::InvalidSql(format!(
            "to_timestamp month {month} is out of range"
        )));
    }
    let max_day = days_in_month(year, month);
    if day == 0 || day > max_day {
        return Err(SqlError::InvalidSql(format!(
            "to_timestamp day {day} is out of range for month {month}"
        )));
    }
    if hour > 23 {
        return Err(SqlError::InvalidSql(format!(
            "to_timestamp hour {hour} is out of range"
        )));
    }
    if minute > 59 {
        return Err(SqlError::InvalidSql(format!(
            "to_timestamp minute {minute} is out of range"
        )));
    }
    if second > 59 {
        return Err(SqlError::InvalidSql(format!(
            "to_timestamp second {second} is out of range"
        )));
    }
    Ok(())
}

pub(crate) fn days_in_month(year: i32, month: u32) -> u32 {
    match month {
        1 | 3 | 5 | 7 | 8 | 10 | 12 => 31,
        4 | 6 | 9 | 11 => 30,
        2 if is_leap_year(year) => 29,
        2 => 28,
        _ => 0,
    }
}

pub(crate) fn is_leap_year(year: i32) -> bool {
    (year % 4 == 0 && year % 100 != 0) || year % 400 == 0
}

/// A relation argument given as an OID or (a regclass rendered as) its name.
fn relation_oid_argument(db: &BicDb, value: &SqlValue) -> Option<i64> {
    sql_value_i64(value).or_else(|| {
        let name = sql_value_text(value)?;
        let name = resolve_session_relation_name_if_exists(db, &normalize_object_name(&name));
        table_oids(db).get(&name).copied()
    })
}

/// The comment on the relation with `oid` (`attnum` None) or on its column
/// `attnum`, as `obj_description(oid, 'pg_class')` / `col_description` read.
pub(crate) fn relation_comment_by_oid(
    db: &BicDb,
    oid: i64,
    attnum: Option<i64>,
) -> Result<Option<String>> {
    let Some(table) = table_oids(db)
        .iter()
        .find(|(_, table_oid)| **table_oid == oid)
        .map(|(name, _)| name.clone())
    else {
        return Ok(None);
    };
    let Some(schema) = load_schema(db, &table)? else {
        return Ok(None);
    };
    Ok(match attnum {
        None => schema.comment,
        Some(attnum) => usize::try_from(attnum)
            .ok()
            .and_then(|attnum| attnum.checked_sub(1))
            .and_then(|index| schema.columns.get(index))
            .filter(|column| !column.hidden)
            .and_then(|column| column.comment.clone()),
    })
}

pub(crate) fn current_setting_value(key: &str, gucs: &HashMap<String, String>) -> Option<String> {
    if crate::timeout_guc::is_timeout(key) {
        return Some(crate::timeout_guc::display_setting(
            gucs.get(key).map(String::as_str),
        ));
    }
    if let Some(value) = gucs.get(key) {
        return Some(value.clone());
    }
    match key {
        "transaction_isolation" => Some(
            gucs.get("default_transaction_isolation")
                .cloned()
                .unwrap_or_else(|| "read committed".into()),
        ),
        "max_prepared_transactions" => {
            Some(bicdb_core::configured_max_prepared_transactions().to_string())
        }
        _ => default_session_guc(key).map(str::to_string),
    }
}

pub(crate) fn default_session_guc(name: &str) -> Option<&'static str> {
    match name {
        "bicdb_version" => Some(BICDB_VERSION),
        "server_version" => Some(POSTGRES_COMPATIBILITY_VERSION),
        "server_version_num" => Some(POSTGRES_COMPATIBILITY_VERSION_NUM),
        "server_encoding" => Some("UTF8"),
        "application_name" => Some(""),
        "client_encoding" => Some("UTF8"),
        "client_min_messages" => Some("notice"),
        "datestyle" => Some("ISO, MDY"),
        "timezone" => Some("UTC"),
        "bytea_output" => Some("hex"),
        "xmlbinary" => Some("base64"),
        "xmloption" => Some("content"),
        "intervalstyle" => Some("postgres"),
        "jit" => Some("off"),
        "search_path" => Some(crate::search_path::DEFAULT_SEARCH_PATH),
        "default_transaction_isolation" => Some("read committed"),
        "transaction_deferrable" => Some("off"),
        "standard_conforming_strings" => Some("on"),
        "escape_string_warning" => Some("on"),
        "extra_float_digits" => Some("1"),
        "default_text_search_config" => Some("pg_catalog.english"),
        name if crate::timeout_guc::is_timeout(name) => Some("0"),
        _ => crate::session::planner_gucs::planner_guc_default(name),
    }
}

pub(crate) fn bytea_argument(value: &SqlValue) -> Result<Option<Vec<u8>>> {
    if let SqlValue::OracleLob(blob) = value {
        return Ok(Some(blob.read_bytes()?.to_vec()));
    }
    if matches!(value, SqlValue::Null) {
        return Ok(None);
    }
    let text = value.to_cell();
    parse_bytea_text(&text)
        .map(Some)
        .map_err(|error| match error {
            PgCanonicalValueError::InvalidByteaHex => SqlError::invalid_parameter_value(format!(
                "invalid hexadecimal digit in bytea value: {text}"
            )),
            _ => SqlError::invalid_text_representation(
                "bytea",
                format!("invalid input syntax for type bytea: \"{text}\""),
            ),
        })
}

pub(crate) fn bit_argument(value: &SqlValue) -> Result<Option<PgBitString>> {
    if matches!(value, SqlValue::Null) {
        return Ok(None);
    }
    let text = value.to_cell();
    PgBitString::from_bit_text(&text).map(Some).map_err(|_| {
        SqlError::invalid_text_representation(
            "bit",
            format!("invalid input syntax for type bit: \"{text}\""),
        )
    })
}

pub(crate) fn bytea_index(args: &[SqlValue], index: usize) -> Result<usize> {
    sql_value_i64(&args[index])
        .and_then(|value| usize::try_from(value).ok())
        .ok_or_else(|| SqlError::data_exception("2202E", "index out of valid range", None))
}

pub(crate) fn crc32c(bytes: &[u8]) -> u32 {
    let mut crc = u32::MAX;
    for byte in bytes {
        crc ^= u32::from(*byte);
        for _ in 0..8 {
            crc = (crc >> 1) ^ (0x82f6_3b78 & (0_u32.wrapping_sub(crc & 1)));
        }
    }
    !crc
}

pub(crate) fn format_base64(bytes: &[u8]) -> String {
    let encoded = base64::engine::general_purpose::STANDARD.encode(bytes);
    encoded
        .as_bytes()
        .chunks(76)
        .map(|chunk| std::str::from_utf8(chunk).expect("base64 is ASCII"))
        .collect::<Vec<_>>()
        .join("\n")
}

pub(crate) fn normalized_encoding_name(value: &SqlValue) -> Result<&'static str> {
    match value
        .to_cell()
        .replace(['-', '_'], "")
        .to_ascii_uppercase()
        .as_str()
    {
        "UTF8" | "UNICODE" => Ok("UTF8"),
        "LATIN1" | "ISO88591" => Ok("LATIN1"),
        name => Err(SqlError::invalid_parameter_value(format!(
            "invalid encoding name: \"{name}\""
        ))),
    }
}

pub(crate) fn decode_server_text(bytes: &[u8], encoding: &str) -> Result<String> {
    match encoding {
        "UTF8" => std::str::from_utf8(bytes).map(str::to_string).map_err(|_| {
            SqlError::data_exception("22021", "invalid byte sequence for encoding \"UTF8\"", None)
        }),
        "LATIN1" => Ok(bytes.iter().map(|byte| char::from(*byte)).collect()),
        _ => unreachable!("encoding names are normalized"),
    }
}

pub(crate) fn encode_server_text(value: &str, encoding: &str) -> Result<Vec<u8>> {
    match encoding {
        "UTF8" => Ok(value.as_bytes().to_vec()),
        "LATIN1" => value
            .chars()
            .map(|character| {
                u8::try_from(u32::from(character)).map_err(|_| {
                    SqlError::data_exception(
                        "22P05",
                        "character has no equivalent in encoding \"LATIN1\"",
                        None,
                    )
                })
            })
            .collect(),
        _ => unreachable!("encoding names are normalized"),
    }
}

pub(crate) fn trim_bytea(
    mut bytes: &[u8],
    characters: &[u8],
    leading: bool,
    trailing: bool,
) -> Vec<u8> {
    if leading {
        while bytes.first().is_some_and(|byte| characters.contains(byte)) {
            bytes = &bytes[1..];
        }
    }
    if trailing {
        while bytes.last().is_some_and(|byte| characters.contains(byte)) {
            bytes = &bytes[..bytes.len() - 1];
        }
    }
    bytes.to_vec()
}

pub(crate) fn eval_bit_function_value(
    name: &str,
    args: &[SqlValue],
    arg_types: Option<&[Option<String>]>,
) -> Result<Option<SqlValue>> {
    let name = name.strip_prefix("pg_catalog.").unwrap_or(name);
    let first_type = arg_types
        .and_then(|types| types.first())
        .and_then(Option::as_deref);
    if !matches!(first_type, Some("bit" | "varbit")) {
        return Ok(None);
    }
    if args.iter().any(|value| matches!(value, SqlValue::Null)) {
        return Ok(Some(SqlValue::Null));
    }
    let bits = bit_argument(&args[0])?.unwrap();
    match name {
        "length" | "bit_length" => {
            require_arg_count(name, args, 1)?;
            Ok(Some(SqlValue::Int(bits.bit_len() as i64)))
        }
        "octet_length" => {
            require_arg_count(name, args, 1)?;
            Ok(Some(SqlValue::Int(bits.bit_len().div_ceil(8) as i64)))
        }
        "bit_count" => {
            require_arg_count(name, args, 1)?;
            let count = bits
                .bytes()
                .iter()
                .map(|byte| i64::from(byte.count_ones()))
                .sum();
            Ok(Some(SqlValue::Int(count)))
        }
        "get_bit" => {
            require_arg_count(name, args, 2)?;
            let index = bytea_index(args, 1)?;
            if index >= bits.bit_len() {
                return Err(SqlError::data_exception(
                    "2202E",
                    format!(
                        "bit index {index} out of valid range (0..{})",
                        bits.bit_len().saturating_sub(1)
                    ),
                    None,
                ));
            }
            Ok(Some(SqlValue::Int(i64::from(
                (bits.bytes()[index / 8] >> (7 - index % 8)) & 1,
            ))))
        }
        "set_bit" => {
            require_arg_count(name, args, 3)?;
            let index = bytea_index(args, 1)?;
            if index >= bits.bit_len() {
                return Err(SqlError::data_exception(
                    "2202E",
                    format!(
                        "bit index {index} out of valid range (0..{})",
                        bits.bit_len().saturating_sub(1)
                    ),
                    None,
                ));
            }
            let replacement = sql_value_i64(&args[2])
                .ok_or_else(|| SqlError::invalid_parameter_value("new bit must be 0 or 1"))?;
            if !matches!(replacement, 0 | 1) {
                return Err(SqlError::invalid_parameter_value("new bit must be 0 or 1"));
            }
            let mut text = bits.to_bit_text().into_bytes();
            text[index] = if replacement == 0 { b'0' } else { b'1' };
            Ok(Some(SqlValue::String(
                String::from_utf8(text).expect("bit text is ASCII"),
            )))
        }
        _ => Ok(None),
    }
}

pub(crate) fn eval_bytea_function_value(
    name: &str,
    args: &[SqlValue],
    arg_types: Option<&[Option<String>]>,
) -> Result<Option<SqlValue>> {
    let name = name.strip_prefix("pg_catalog.").unwrap_or(name);
    let name = name.strip_prefix("public.").unwrap_or(name);
    let first_is_bytea = arg_types
        .and_then(|types| types.first())
        .and_then(Option::as_deref)
        == Some("bytea");
    let bytea_overload = first_is_bytea
        || matches!(
            name,
            "get_byte"
                | "int2send"
                | "int4send"
                | "int8send"
                | "set_byte"
                | "get_bit"
                | "set_bit"
                | "encode"
                | "decode"
                | "convert"
                | "convert_from"
                | "convert_to"
                | "crc32"
                | "crc32c"
                | "digest"
                | "hmac"
                | "sha224"
                | "sha256"
                | "sha384"
                | "sha512"
        );
    if !bytea_overload {
        return Ok(None);
    }
    if args.iter().any(|value| matches!(value, SqlValue::Null)) {
        return Ok(Some(SqlValue::Null));
    }

    match name {
        "length" | "octet_length" => {
            require_arg_count(name, args, 1)?;
            Ok(Some(SqlValue::Int(
                bytea_argument(&args[0])?.unwrap().len() as i64,
            )))
        }
        "bit_length" => {
            require_arg_count(name, args, 1)?;
            let bits = bytea_argument(&args[0])?
                .unwrap()
                .len()
                .checked_mul(8)
                .ok_or_else(|| {
                    SqlError::numeric_value_out_of_range("bit length exceeds bigint range")
                })?;
            Ok(Some(SqlValue::Int(bits as i64)))
        }
        "bit_count" => {
            require_arg_count(name, args, 1)?;
            let bits = bytea_argument(&args[0])?
                .unwrap()
                .iter()
                .map(|byte| i64::from(byte.count_ones()))
                .sum();
            Ok(Some(SqlValue::Int(bits)))
        }
        "int2send" | "int4send" | "int8send" => {
            // The type's binary send format: big-endian two's complement.
            require_arg_count(name, args, 1)?;
            let value = sql_value_i64(&args[0])
                .ok_or_else(|| SqlError::invalid_parameter_value("argument is not an integer"))?;
            let out_of_range =
                || SqlError::numeric_value_out_of_range(format!("{name} argument out of range"));
            let bytes = match name {
                "int2send" => i16::try_from(value)
                    .map_err(|_| out_of_range())?
                    .to_be_bytes()
                    .to_vec(),
                "int4send" => i32::try_from(value)
                    .map_err(|_| out_of_range())?
                    .to_be_bytes()
                    .to_vec(),
                _ => value.to_be_bytes().to_vec(),
            };
            Ok(Some(SqlValue::String(format_bytea_hex(&bytes))))
        }
        "get_byte" | "get_bit" => {
            require_arg_count(name, args, 2)?;
            let bytes = bytea_argument(&args[0])?.unwrap();
            let index = bytea_index(args, 1)?;
            let value = if name == "get_byte" {
                i64::from(*bytes.get(index).ok_or_else(|| {
                    SqlError::data_exception("2202E", "index out of valid range", None)
                })?)
            } else {
                let byte = bytes.get(index / 8).ok_or_else(|| {
                    SqlError::data_exception("2202E", "index out of valid range", None)
                })?;
                i64::from((byte >> (index % 8)) & 1)
            };
            Ok(Some(SqlValue::Int(value)))
        }
        "set_byte" | "set_bit" => {
            require_arg_count(name, args, 3)?;
            let mut bytes = bytea_argument(&args[0])?.unwrap();
            let index = bytea_index(args, 1)?;
            let replacement = sql_value_i64(&args[2])
                .ok_or_else(|| SqlError::invalid_parameter_value("new value is not an integer"))?;
            if name == "set_byte" {
                let target = bytes.get_mut(index).ok_or_else(|| {
                    SqlError::data_exception("2202E", "index out of valid range", None)
                })?;
                *target = replacement as u8;
            } else {
                if !matches!(replacement, 0 | 1) {
                    return Err(SqlError::invalid_parameter_value("new bit must be 0 or 1"));
                }
                let target = bytes.get_mut(index / 8).ok_or_else(|| {
                    SqlError::data_exception("2202E", "index out of valid range", None)
                })?;
                let mask = 1_u8 << (index % 8);
                *target = (*target & !mask) | ((replacement as u8) * mask);
            }
            Ok(Some(SqlValue::String(format_bytea_hex(&bytes))))
        }
        "encode" => {
            require_arg_count(name, args, 2)?;
            let bytes = bytea_argument(&args[0])?.unwrap();
            let format = args[1].to_cell().to_ascii_lowercase();
            let encoded = match format.as_str() {
                "hex" => format_bytea_hex(&bytes)
                    .trim_start_matches("\\x")
                    .to_string(),
                "base64" => format_base64(&bytes),
                "escape" => format_bytea_escape(&bytes),
                _ => {
                    return Err(SqlError::invalid_parameter_value(format!(
                        "unrecognized encoding: {format}"
                    )));
                }
            };
            Ok(Some(SqlValue::String(encoded)))
        }
        "decode" => {
            require_arg_count(name, args, 2)?;
            let input = args[0].to_cell();
            let format = args[1].to_cell().to_ascii_lowercase();
            let bytes = match format.as_str() {
                "hex" => parse_bytea_text(&format!("\\x{input}")),
                "escape" => parse_bytea_text(&input),
                "base64" => base64::engine::general_purpose::STANDARD
                    .decode(
                        input
                            .bytes()
                            .filter(|byte| !byte.is_ascii_whitespace())
                            .collect::<Vec<_>>(),
                    )
                    .map_err(|_| PgCanonicalValueError::InvalidBytea),
                _ => {
                    return Err(SqlError::invalid_parameter_value(format!(
                        "unrecognized encoding: {format}"
                    )));
                }
            }
            .map_err(|error| match (format.as_str(), error) {
                ("escape", _) => SqlError::invalid_text_representation(
                    "bytea",
                    "invalid input syntax for decoding",
                ),
                _ => SqlError::invalid_parameter_value("invalid input syntax for decoding"),
            })?;
            Ok(Some(SqlValue::String(format_bytea_hex(&bytes))))
        }
        "substr" | "substring" => {
            if !(2..=3).contains(&args.len()) {
                return Err(SqlError::InvalidSql(format!(
                    "{name} expects 2 or 3 arguments"
                )));
            }
            let bytes = bytea_argument(&args[0])?.unwrap();
            let start = sql_value_i64(&args[1]).unwrap_or(1);
            let start_offset = i128::from(start) - 1;
            let skip = usize::try_from(start_offset.max(0)).unwrap_or(usize::MAX);
            let length = args.get(2).map(|value| sql_value_i64(value).unwrap_or(0));
            if length.is_some_and(|length| length < 0) {
                return Err(SqlError::data_exception(
                    "22011",
                    "negative substring length not allowed",
                    None,
                ));
            }
            let take = length
                .map(|length| (i128::from(length) + start_offset.min(0)).max(0))
                .map(|length| usize::try_from(length).unwrap_or(usize::MAX))
                .unwrap_or(usize::MAX);
            let slice = bytes
                .get(skip.min(bytes.len())..)
                .unwrap_or_default()
                .get(..take.min(bytes.len().saturating_sub(skip)))
                .unwrap_or_default();
            Ok(Some(SqlValue::String(format_bytea_hex(slice))))
        }
        "trim" | "btrim" | "ltrim" | "rtrim" => {
            if !(1..=2).contains(&args.len()) {
                return Err(SqlError::InvalidSql(format!(
                    "{name} expects 1 or 2 arguments"
                )));
            }
            let bytes = bytea_argument(&args[0])?.unwrap();
            let characters = args
                .get(1)
                .map(bytea_argument)
                .transpose()?
                .flatten()
                .unwrap_or_else(|| vec![b' ']);
            let (leading, trailing) = match name {
                "ltrim" => (true, false),
                "rtrim" => (false, true),
                _ => (true, true),
            };
            Ok(Some(SqlValue::String(format_bytea_hex(&trim_bytea(
                &bytes,
                &characters,
                leading,
                trailing,
            )))))
        }
        "convert_from" => {
            require_arg_count(name, args, 2)?;
            let bytes = bytea_argument(&args[0])?.unwrap();
            let source = normalized_encoding_name(&args[1])?;
            Ok(Some(SqlValue::String(decode_server_text(&bytes, source)?)))
        }
        "convert_to" => {
            require_arg_count(name, args, 2)?;
            let destination = normalized_encoding_name(&args[1])?;
            let bytes = encode_server_text(&args[0].to_cell(), destination)?;
            Ok(Some(SqlValue::String(format_bytea_hex(&bytes))))
        }
        "convert" => {
            require_arg_count(name, args, 3)?;
            let bytes = bytea_argument(&args[0])?.unwrap();
            let source = normalized_encoding_name(&args[1])?;
            let destination = normalized_encoding_name(&args[2])?;
            let text = decode_server_text(&bytes, source)?;
            Ok(Some(SqlValue::String(format_bytea_hex(
                &encode_server_text(&text, destination)?,
            ))))
        }
        "digest" => {
            require_arg_count(name, args, 2)?;
            let bytes = bytea_argument(&args[0])?.unwrap();
            let algorithm = args[1].to_cell().to_ascii_lowercase();
            let digest = match algorithm.as_str() {
                "md5" => Md5::digest(bytes).to_vec(),
                "sha1" => sha1::Sha1::digest(bytes).to_vec(),
                "sha224" => Sha224::digest(bytes).to_vec(),
                "sha256" => Sha256::digest(bytes).to_vec(),
                "sha384" => Sha384::digest(bytes).to_vec(),
                "sha512" => Sha512::digest(bytes).to_vec(),
                _ => {
                    return Err(SqlError::invalid_parameter_value(format!(
                        "Cannot use \"{algorithm}\": No such hash algorithm"
                    )));
                }
            };
            Ok(Some(SqlValue::String(format_bytea_hex(&digest))))
        }
        "hmac" => {
            require_arg_count(name, args, 3)?;
            let bytes = bytea_argument(&args[0])?.unwrap();
            let key = bytea_argument(&args[1])?.unwrap();
            let algorithm = args[2].to_cell().to_ascii_lowercase();
            macro_rules! mac {
                ($digest:ty) => {{
                    let mut mac = <Hmac<$digest> as Mac>::new_from_slice(&key).map_err(|_| {
                        SqlError::invalid_parameter_value("invalid HMAC key length")
                    })?;
                    mac.update(&bytes);
                    mac.finalize().into_bytes().to_vec()
                }};
            }
            let digest = match algorithm.as_str() {
                "md5" => mac!(Md5),
                "sha1" => mac!(sha1::Sha1),
                "sha224" => mac!(Sha224),
                "sha256" => mac!(Sha256),
                "sha384" => mac!(Sha384),
                "sha512" => mac!(Sha512),
                _ => {
                    return Err(SqlError::invalid_parameter_value(format!(
                        "Cannot use \"{algorithm}\": No such hash algorithm"
                    )));
                }
            };
            Ok(Some(SqlValue::String(format_bytea_hex(&digest))))
        }
        "reverse" => {
            require_arg_count(name, args, 1)?;
            let mut bytes = bytea_argument(&args[0])?.unwrap();
            bytes.reverse();
            Ok(Some(SqlValue::String(format_bytea_hex(&bytes))))
        }
        "md5" | "sha224" | "sha256" | "sha384" | "sha512" => {
            require_arg_count(name, args, 1)?;
            let bytes = bytea_argument(&args[0])?.unwrap();
            let digest = match name {
                "md5" => format!("{:x}", Md5::digest(bytes)),
                "sha224" => format_bytea_hex(&Sha224::digest(bytes)),
                "sha256" => format_bytea_hex(&Sha256::digest(bytes)),
                "sha384" => format_bytea_hex(&Sha384::digest(bytes)),
                "sha512" => format_bytea_hex(&Sha512::digest(bytes)),
                _ => unreachable!(),
            };
            Ok(Some(SqlValue::String(digest)))
        }
        "crc32" => {
            require_arg_count(name, args, 1)?;
            let bytes = bytea_argument(&args[0])?.unwrap();
            Ok(Some(SqlValue::Int(i64::from(crc32fast::hash(&bytes)))))
        }
        "crc32c" => {
            require_arg_count(name, args, 1)?;
            let bytes = bytea_argument(&args[0])?.unwrap();
            Ok(Some(SqlValue::Int(i64::from(crc32c(&bytes)))))
        }
        _ => Ok(None),
    }
}

/// The integer overloads of pg_catalog.float8 use the same conversions as
/// explicit casts. Leave resolution of a shadowing routine to the caller.
pub(crate) fn integer_float8_call_argument<'a>(
    function: &'a Function,
    name: &str,
) -> Option<&'a Expr> {
    if !matches!(name, "float8" | "pg_catalog.float8") || oracle::simple_case::enabled() {
        return None;
    }
    let path = object_name_parts(&function.name);
    match path.as_slice() {
        [name] if name == "float8" => {}
        [namespace, name] if namespace == "pg_catalog" && name == "float8" => {}
        _ => return None,
    }
    let FunctionArguments::List(list) = &function.args else {
        return None;
    };
    if function.uses_odbc_syntax
        || !matches!(function.parameters, FunctionArguments::None)
        || function.filter.is_some()
        || function.over.is_some()
        || function.null_treatment.is_some()
        || !function.within_group.is_empty()
        || list.duplicate_treatment.is_some()
        || !list.clauses.is_empty()
    {
        return None;
    }
    match list.args.as_slice() {
        [FunctionArg::Unnamed(FunctionArgExpr::Expr(arg))] => Some(arg),
        _ => None,
    }
}

pub(crate) fn is_integer_float8_input(pg_type: &str) -> bool {
    matches!(pg_type, "int2" | "int4" | "int8")
}

pub(crate) fn eval_integer_float8_call(
    function: &Function,
    name: &str,
    args: &[SqlValue],
    arg_types: &[Option<String>],
) -> Result<Option<SqlValue>> {
    if let ([value], [Some(pg_type)]) = (args, arg_types) {
        if is_integer_float8_input(pg_type)
            && integer_float8_call_argument(function, name).is_some()
        {
            return cast_value_to_pg_type(value.clone(), "float8").map(Some);
        }
    }
    Ok(None)
}

pub(crate) fn eval_compatibility_function_value_with_db(
    db: &BicDb,
    name: &str,
    args: &[SqlValue],
    arg_types: Option<&[Option<String>]>,
) -> Result<Option<SqlValue>> {
    if let Some(op) = crate::pg_scalar_extra::pg_int8_shift_operator(name) {
        return crate::pg_scalar_extra::eval_pg_int8_shift(Some(db), name, op, args, arg_types)
            .map(Some);
    }
    if matches!(name, "pg_input_is_valid" | "pg_catalog.pg_input_is_valid") {
        return eval_pg_input_is_valid(Some(db), args).map(Some);
    }
    if matches!(name, "pg_size_pretty" | "pg_catalog.pg_size_pretty") {
        return crate::pg_float_text_functions::pg_size_pretty(Some(db), name, args, arg_types)
            .map(Some);
    }
    if matches!(name, "format" | "pg_catalog.format") {
        let mut rendered = args.to_vec();
        if let Some(types) = arg_types {
            for (value, pg_type) in rendered.iter_mut().zip(types) {
                if let Some(pg_type) = pg_type.as_deref().filter(|name| is_oid_alias_type(name)) {
                    if !matches!(value, SqlValue::Null) {
                        *value = SqlValue::String(render_oid_alias_value(db, pg_type, value)?);
                    }
                }
                // An array argument formats as its text, not its storage form.
                if let Some(element) = pg_type.as_deref().and_then(|name| name.strip_suffix("[]")) {
                    if !matches!(value, SqlValue::Null | SqlValue::String(_)) {
                        *value = SqlValue::String(postgres_array_cast_text_value_of(
                            element,
                            value,
                            pg_type_delimiter_with_db(db, element)?,
                        )?);
                    }
                }
            }
        }
        return Ok(Some(eval_pg_format(&rendered)?));
    }
    eval_compatibility_function_value(name, args, arg_types)
}

fn scalar_argument_type(arg_types: Option<&[Option<String>]>, index: usize) -> Option<&str> {
    arg_types?.get(index)?.as_deref()
}

fn concat_arguments<'a>(
    args: &'a [SqlValue],
    arg_types: Option<&'a [Option<String>]>,
) -> impl Iterator<Item = String> + 'a {
    let oracle_mode = oracle::simple_case::enabled();
    args.iter()
        .enumerate()
        .filter(|(_, value)| !matches!(value, SqlValue::Null))
        .map(move |(index, value)| {
            if oracle_mode {
                return value.to_cell();
            }
            if let SqlValue::Bool(value) = value {
                return if *value { "t" } else { "f" }.to_owned();
            }
            let text = value.to_cell();
            scalar_argument_type(arg_types, index)
                .filter(|kind| matches!(*kind, "date" | "timestamp" | "timestamptz"))
                .and_then(pg_type_oid_by_name)
                .and_then(|oid| render_statement_temporal_output(oid, &text))
                .unwrap_or(text)
        })
}

fn eval_substring_call(
    args: &[SqlValue],
    arg_types: Option<&[Option<String>]>,
) -> Result<SqlValue> {
    if args.iter().any(|value| matches!(value, SqlValue::Null)) {
        return Ok(SqlValue::Null);
    }
    let text = |index| {
        scalar_argument_type(arg_types, index)
            .is_none_or(|kind| matches!(kind, "text" | "varchar" | "bpchar" | "unknown"))
    };
    if text(0) && text(1) {
        match args {
            [source, SqlValue::String(pattern)] => {
                return crate::pg_scalar_extra::regex_substring(&source.to_cell(), pattern);
            }
            [source, SqlValue::String(pattern), SqlValue::String(escape)] if text(2) => {
                return crate::similar_to::similar_substring(&source.to_cell(), pattern, escape)
                    .map(|value| value.map_or(SqlValue::Null, SqlValue::String));
            }
            _ => {}
        }
    }
    substr_value(args)
}

pub(crate) fn invalid_function_overload(
    name: &str,
    types: &[Option<String>],
    ambiguous: bool,
) -> SqlError {
    let inputs = types
        .iter()
        .map(|ty| crate::common_type_display(ty.as_deref().unwrap_or("unknown")))
        .collect::<Vec<_>>()
        .join(", ");
    let (state, suffix, hint) = if ambiguous {
        ("42725", "is not unique", "Could not choose a best candidate function. You might need to add explicit type casts.")
    } else {
        ("42883", "does not exist", "No function matches the given name and argument types. You might need to add explicit type casts.")
    };
    SqlError::coded(
        state,
        format!("function {name}({inputs}) {suffix}"),
        None,
        Some(hint.into()),
    )
}

fn eval_encoded_length(
    name: &str,
    bytes: &SqlValue,
    encoding: &SqlValue,
    arg_types: Option<&[Option<String>]>,
) -> Result<SqlValue> {
    let source_type = scalar_argument_type(arg_types, 0).unwrap_or("unknown");
    let encoding_type = scalar_argument_type(arg_types, 1).unwrap_or("unknown");
    let accepts = |source, target| {
        source == "unknown" || pg_cast_allows(source, target, PgCastContext::Implicit)
    };
    // Resolve the signature before checking NULLs, as PostgreSQL does.
    if !accepts(source_type, "bytea") || !accepts(encoding_type, "name") {
        let types = [
            Some(source_type.to_string()),
            Some(encoding_type.to_string()),
        ];
        return Err(invalid_function_overload(name, &types, false));
    }
    if matches!(bytes, SqlValue::Null) || matches!(encoding, SqlValue::Null) {
        return Ok(SqlValue::Null);
    }
    let bytes = bytea_argument(bytes)?.expect("NULL bytea handled above");
    let encoding = encoding.to_cell();
    let encoding = if encoding_type == "bpchar" {
        encoding.trim_end_matches(' ')
    } else {
        &encoding
    };
    // PostgreSQL's name input clips the encoding argument at 63 bytes.
    let encoding = &encoding[..encoding.floor_char_boundary(63)];
    let length = crate::pg_encoding::postgres_encoded_length(&bytes, encoding)?;
    Ok(SqlValue::Int(length as i64))
}

pub(crate) fn eval_compatibility_function_value(
    name: &str,
    args: &[SqlValue],
    arg_types: Option<&[Option<String>]>,
) -> Result<Option<SqlValue>> {
    // These functions use the output type of each argument and skip NULLs.
    // The strict bit and bytea dispatchers below must not handle their calls.
    match name {
        "concat" | "pg_catalog.concat" => {
            return Ok(Some(SqlValue::String(
                concat_arguments(args, arg_types).collect(),
            )));
        }
        "concat_ws" | "pg_catalog.concat_ws" => {
            let Some(separator) = args.first() else {
                return Err(SqlError::InvalidSql(
                    "concat_ws expects a separator argument".to_string(),
                ));
            };
            if matches!(separator, SqlValue::Null) {
                return Ok(Some(SqlValue::Null));
            }
            return Ok(Some(SqlValue::String(
                concat_arguments(&args[1..], arg_types.and_then(|types| types.get(1..)))
                    .collect::<Vec<_>>()
                    .join(&separator.to_cell()),
            )));
        }
        "pg_size_pretty" | "pg_catalog.pg_size_pretty" => {
            return crate::pg_float_text_functions::pg_size_pretty(None, name, args, arg_types)
                .map(Some);
        }
        _ => {}
    }
    // The session and bound evaluators also call this shared dispatcher.
    // Resolve typed length overloads before entering the string fallback.
    if matches!(name, "length" | "pg_catalog.length") && !oracle::simple_case::enabled() {
        match args {
            [bytes, encoding] => {
                return eval_encoded_length(name, bytes, encoding, arg_types).map(Some)
            }
            [_] => {
                if let Some(arg_types) = arg_types {
                    match arg_types {
                        [Some(pg_type)] if pg_type == "tsvector" => {
                            return eval_fts_function_value(name, args, Some(arg_types));
                        }
                        [Some(pg_type)] if matches!(pg_type.as_str(), "lseg" | "path") => {
                            return eval_geometric_function_value(name, args, arg_types);
                        }
                        _ => {}
                    }
                }
            }
            _ => {}
        }
    }
    if arg_types.is_some_and(|arg_types| geometric_function_pg_type(name, arg_types).is_some()) {
        return Ok(None);
    }
    if matches!(name, "pg_input_is_valid" | "pg_catalog.pg_input_is_valid") {
        return eval_pg_input_is_valid(None, args).map(Some);
    }
    if let Some(value) = crate::pg_functions_more::eval_pg_function_more(name, args, arg_types)? {
        return Ok(Some(value));
    }
    if let Some(value) = crate::pg_number_input::eval_pg_number_input(name, args)? {
        return Ok(Some(value));
    }
    if let Some(value) = crate::pg_float_text_functions::eval_pg_float_text_function(name, args)? {
        return Ok(Some(value));
    }
    if let Some(value) = crate::pg_random::evaluate(name, args, arg_types)? {
        return Ok(Some(value));
    }
    if name == "bicdb_variadic_call" {
        if args.len() < 2 {
            return Err(SqlError::InvalidSql(
                "VARIADIC call requires a function name and array argument".to_string(),
            ));
        }
        let target = args[0].to_cell().to_ascii_lowercase();
        let argument = &args[args.len() - 1];
        let argument_type = scalar_argument_type(arg_types, args.len() - 1);
        if matches!(argument, SqlValue::Null) {
            return if matches!(target.as_str(), "format" | "pg_catalog.format") {
                eval_pg_format(&args[1..args.len() - 1]).map(Some)
            } else {
                Ok(Some(SqlValue::Null))
            };
        }
        let not_an_array =
            || SqlError::data_exception("42804", "VARIADIC argument must be an array", None);
        if matches!(argument_type, Some("json" | "jsonb"))
            || !matches!(argument, SqlValue::Json(json)
                if json.is_array() || json.get("$bicdb_array_input").is_some())
        {
            return Err(not_an_array());
        }
        let (array, _) = array_json_parts(argument, "VARIADIC")?.ok_or_else(not_an_array)?;
        let mut flattened = Vec::new();
        flatten_array_json(array, &mut flattened);
        let mut expanded = args[1..args.len() - 1].to_vec();
        expanded.extend(flattened.into_iter().map(json_to_sql_value));
        if matches!(
            target.as_str(),
            "concat" | "pg_catalog.concat" | "concat_ws" | "pg_catalog.concat_ws"
        ) {
            let element_type = argument_type.and_then(|pg_type| pg_type.strip_suffix("[]"));
            let mut expanded_types = (1..args.len() - 1)
                .map(|index| scalar_argument_type(arg_types, index).map(str::to_owned))
                .collect::<Vec<_>>();
            expanded_types.resize_with(expanded.len(), || element_type.map(str::to_owned));
            return eval_compatibility_function_value(&target, &expanded, Some(&expanded_types));
        }
        return eval_compatibility_function_value(&target, &expanded, None);
    }
    if let Some(value) = crate::pg_hash::eval_scalar_hash(name, args, arg_types)? {
        return Ok(Some(value));
    }
    if let Some(value) = eval_bit_function_value(name, args, arg_types)? {
        return Ok(Some(value));
    }
    if let Some(value) = eval_bytea_function_value(name, args, arg_types)? {
        return Ok(Some(value));
    }
    let bare_name = name.strip_prefix("pg_catalog.").unwrap_or(name);
    if !oracle::simple_case::enabled() {
        let first_type = arg_types
            .and_then(|types| types.first())
            .and_then(Option::as_deref);
        match (bare_name, args) {
            ("power" | "pow", [base, exponent])
                if arg_types.is_some_and(|types| {
                    uses_numeric_power(types.iter().flatten().map(String::as_str))
                }) =>
            {
                return super::numeric_power::pg_numeric_power_value(base, exponent).map(Some);
            }
            ("ln" | "log" | "log10" | "sqrt", [arg])
                if first_type.map_or_else(|| numeric_operand(arg), |kind| kind == "numeric") =>
            {
                if bare_name == "sqrt" {
                    return super::numeric_power::numeric_sqrt(arg).map(Some);
                }
                let base_ten = SqlValue::Int(10);
                return super::numeric_power::numeric_logarithm(
                    (bare_name != "ln").then_some(&base_ten),
                    arg,
                )
                .map(Some);
            }
            ("log", [base, arg]) => {
                if arg_types.is_some_and(|types| {
                    types
                        .iter()
                        .flatten()
                        .any(|kind| matches!(kind.as_str(), "float4" | "float8"))
                }) {
                    return Err(SqlError::undefined_function(
                        "function log does not exist for these argument types",
                    ));
                }
                return super::numeric_power::numeric_logarithm(Some(base), arg).map(Some);
            }
            ("round" | "trunc" | "ceil" | "ceiling" | "floor", [arg])
                if first_type == Some("numeric") =>
            {
                if matches!(arg, SqlValue::Null) {
                    return Ok(Some(SqlValue::Null));
                }
                return match bare_name {
                    "round" => super::numeric_power::round_pg_numeric(arg, 0),
                    "trunc" => truncate_numeric_value(arg, 0, true),
                    _ => super::numeric_power::pg_numeric_ceil_floor(arg, bare_name != "floor"),
                }
                .map(Some);
            }
            ("round", [arg, scale]) => {
                if matches!(arg, SqlValue::Null) || matches!(scale, SqlValue::Null) {
                    return Ok(Some(SqlValue::Null));
                }
                if matches!(first_type, Some("float4" | "float8")) {
                    return Err(SqlError::undefined_function(
                        "function round does not exist for these argument types",
                    ));
                }
                let scale = sql_value_i64(scale).ok_or_else(|| {
                    SqlError::invalid_parameter_value("round requires an integer scale")
                })?;
                let scale = i32::try_from(scale).map_err(|_| {
                    SqlError::numeric_value_out_of_range("round scale is out of range")
                })?;
                return super::numeric_power::round_pg_numeric(arg, scale).map(Some);
            }
            _ => {}
        }
    }
    // After the bytea overloads (reverse/ltrim/rtrim/btrim on bytea), which need argument types.
    if let Some(value) =
        crate::pg_scalar_extra::eval_pg_scalar_extra_with_types(name, args, arg_types)?
    {
        return Ok(Some(value));
    }
    if let Some(value) = eval_polymorphic_array_function_value(name, args)? {
        return Ok(Some(value));
    }
    if let Some(value) = crate::pgcrypto::eval_pgcrypto_function(name, args)? {
        return Ok(Some(value));
    }
    if let Some(value) = crate::hstore::eval_hstore_function(name, args)? {
        return Ok(Some(value));
    }
    match name {
        "uuidv4"
        | "pg_catalog.uuidv4"
        | "gen_random_uuid"
        | "pg_catalog.gen_random_uuid"
        | "uuid_generate_v4"
        | "public.uuid_generate_v4" => {
            require_arg_count(name, args, 0)?;
            Ok(Some(SqlValue::String(uuid::Uuid::new_v4().to_string())))
        }
        "gen_random_bytes" | "public.gen_random_bytes" => {
            // pgcrypto: n cryptographically random bytes, 1 <= n <= 1024.
            require_arg_count(name, args, 1)?;
            if matches!(args[0], SqlValue::Null) {
                return Ok(Some(SqlValue::Null));
            }
            let count = args[0]
                .to_cell()
                .trim()
                .parse::<i64>()
                .ok()
                .filter(|n| (1..=1024).contains(n))
                .ok_or_else(|| SqlError::invalid_parameter_value("Length not in range"))?;
            let mut bytes = vec![0u8; count as usize];
            getrandom::fill(&mut bytes)
                .map_err(|error| SqlError::Unsupported(format!("gen_random_bytes: {error}")))?;
            Ok(Some(SqlValue::String(format_bytea_hex(&bytes))))
        }
        "uuidv7" | "pg_catalog.uuidv7" => eval_uuid_v7(args).map(Some),
        "uuid_extract_version" | "pg_catalog.uuid_extract_version" => {
            require_arg_count("uuid_extract_version", args, 1)?;
            if matches!(args[0], SqlValue::Null) {
                return Ok(Some(SqlValue::Null));
            }
            let bytes = parse_postgres_uuid(&args[0].to_cell()).map_err(|_| {
                SqlError::invalid_text_representation("uuid", format!("\"{}\"", args[0].to_cell()))
            })?;
            Ok(Some(if uuid_has_rfc_variant(&bytes) {
                SqlValue::Int(i64::from(bytes[6] >> 4))
            } else {
                SqlValue::Null
            }))
        }
        "uuid_extract_timestamp" | "pg_catalog.uuid_extract_timestamp" => {
            require_arg_count("uuid_extract_timestamp", args, 1)?;
            if matches!(args[0], SqlValue::Null) {
                return Ok(Some(SqlValue::Null));
            }
            let bytes = parse_postgres_uuid(&args[0].to_cell()).map_err(|_| {
                SqlError::invalid_text_representation("uuid", format!("\"{}\"", args[0].to_cell()))
            })?;
            Ok(Some(
                uuid_timestamp(&bytes)
                    .map(render_timestamptz)
                    .map(SqlValue::String)
                    .unwrap_or(SqlValue::Null),
            ))
        }
        "abs" | "pg_catalog.abs" => {
            require_arg_count("abs", args, 1)?;
            if matches!(args[0], SqlValue::Null) {
                return Ok(Some(SqlValue::Null));
            }
            let pg_type = arg_types
                .and_then(|types| types.first())
                .and_then(Option::as_deref);
            let value = match pg_type {
                Some("numeric") => {
                    let absolute = match pg_numeric_from_sql_value(args[0].clone())? {
                        PgNumeric::Finite {
                            coefficient,
                            display_scale,
                            ..
                        } => PgNumeric::finite(false, coefficient, display_scale)
                            .expect("existing PgNumeric values remain canonical"),
                        PgNumeric::NegativeInfinity => PgNumeric::PositiveInfinity,
                        value => value,
                    };
                    SqlValue::String(absolute.to_decimal_text())
                }
                Some(pg_type @ ("int2" | "int4" | "int8")) => {
                    let value = sql_value_i64(&args[0]).ok_or_else(|| {
                        SqlError::InvalidSql(format!(
                            "abs expects numeric, got {}",
                            args[0].to_cell()
                        ))
                    })?;
                    let absolute = value
                        .checked_abs()
                        .map(SqlValue::Int)
                        .ok_or_else(|| integer_out_of_range(pg_type))?;
                    enforce_integer_value_type(absolute, Some(pg_type))?
                }
                Some("float4" | "float8") => {
                    let value = sql_value_f64(&args[0]).ok_or_else(|| {
                        SqlError::InvalidSql(format!(
                            "abs expects numeric, got {}",
                            args[0].to_cell()
                        ))
                    })?;
                    SqlValue::Float(value.abs())
                }
                _ => match &args[0] {
                    SqlValue::Int(value) => value
                        .checked_abs()
                        .map(SqlValue::Int)
                        .ok_or_else(|| integer_out_of_range("int8"))?,
                    SqlValue::Float(value) => SqlValue::Float(value.abs()),
                    SqlValue::String(value) if is_valid_numeric_text(value) => {
                        let absolute = match pg_numeric_from_sql_value(args[0].clone())? {
                            PgNumeric::Finite {
                                coefficient,
                                display_scale,
                                ..
                            } => PgNumeric::finite(false, coefficient, display_scale)
                                .expect("existing PgNumeric values remain canonical"),
                            PgNumeric::NegativeInfinity => PgNumeric::PositiveInfinity,
                            value => value,
                        };
                        SqlValue::String(absolute.to_decimal_text())
                    }
                    value => {
                        return Err(SqlError::InvalidSql(format!(
                            "abs expects numeric, got {}",
                            value.to_cell()
                        )));
                    }
                },
            };
            Ok(Some(value))
        }
        "trunc" | "pg_catalog.trunc" => {
            if args.len() == 2 {
                if args.iter().any(|arg| matches!(arg, SqlValue::Null)) {
                    return Ok(Some(SqlValue::Null));
                }
                if matches!(args[0], SqlValue::Float(_)) {
                    return Err(SqlError::Unsupported(
                        "two-argument trunc requires numeric input".into(),
                    ));
                }
                let scale = sql_value_i64(&args[1]).ok_or_else(|| {
                    SqlError::invalid_parameter_value("trunc requires an integer scale")
                })?;
                let scale = i32::try_from(scale).map_err(|_| {
                    SqlError::numeric_value_out_of_range("trunc scale is out of range")
                })?;
                return truncate_numeric_value(&args[0], i64::from(scale), true).map(Some);
            }
            require_arg_count("trunc", args, 1)?;
            if matches!(args[0], SqlValue::Null) {
                return Ok(Some(SqlValue::Null));
            }
            let value = sql_value_f64(&args[0]).ok_or_else(|| {
                SqlError::InvalidSql(format!("trunc expects numeric, got {}", args[0].to_cell()))
            })?;
            Ok(Some(SqlValue::Float(value.trunc())))
        }
        "round" | "pg_catalog.round" => {
            // round(numeric) and round(numeric, scale). The two-argument form
            // is exact numeric rounding, half away from zero, like PostgreSQL.
            if args.len() == 2 {
                if matches!(args[0], SqlValue::Null) || matches!(args[1], SqlValue::Null) {
                    return Ok(Some(SqlValue::Null));
                }
                let scale = sql_value_i64(&args[1]).ok_or_else(|| {
                    SqlError::InvalidSql(format!(
                        "round expects an integer scale, got {}",
                        args[1].to_cell()
                    ))
                })?;
                let value = crate::eval::operators_compare::decimal_value(&args[0]).ok_or_else(
                    || {
                        SqlError::InvalidSql(format!(
                            "round expects numeric, got {}",
                            args[0].to_cell()
                        ))
                    },
                )??;
                // The result has exactly `scale` fractional digits, as
                // PostgreSQL's numeric round does: round(1.2, 2) is 1.20.
                let mut rounded = round_decimal_half_away(value, scale);
                if let Ok(scale) = usize::try_from(scale.clamp(0, 1000)) {
                    let digits = rounded
                        .split_once('.')
                        .map_or(0, |(_, fraction)| fraction.len());
                    if digits < scale {
                        if digits == 0 {
                            rounded.push('.');
                        }
                        rounded.extend(std::iter::repeat_n('0', scale - digits));
                    }
                }
                return Ok(Some(SqlValue::String(rounded)));
            }
            require_arg_count("round", args, 1)?;
            if matches!(args[0], SqlValue::Null) {
                return Ok(Some(SqlValue::Null));
            }
            let value = sql_value_f64(&args[0]).ok_or_else(|| {
                SqlError::InvalidSql(format!("round expects numeric, got {}", args[0].to_cell()))
            })?;
            let rounded = if oracle::simple_case::enabled() {
                value.round()
            } else {
                value.round_ties_even()
            };
            Ok(Some(SqlValue::Float(rounded)))
        }
        "md5" | "pg_catalog.md5" => {
            require_arg_count("md5", args, 1)?;
            Ok(Some(if matches!(args[0], SqlValue::Null) {
                SqlValue::Null
            } else {
                SqlValue::String(format!("{:x}", Md5::digest(args[0].to_cell().as_bytes())))
            }))
        }
        "mod" | "pg_catalog.mod" => {
            require_arg_count("mod", args, 2)?;
            let left = sql_value_f64(&args[0]).ok_or_else(|| {
                SqlError::InvalidSql(format!("mod expects numeric, got {}", args[0].to_cell()))
            })?;
            let right = sql_value_f64(&args[1]).ok_or_else(|| {
                SqlError::InvalidSql(format!("mod expects numeric, got {}", args[1].to_cell()))
            })?;
            if right == 0.0 {
                return Err(SqlError::InvalidSql("division by zero".to_string()));
            }
            Ok(Some(
                if matches!((&args[0], &args[1]), (SqlValue::Int(_), SqlValue::Int(_))) {
                    SqlValue::Int(
                        sql_value_i64(&args[0]).unwrap() % sql_value_i64(&args[1]).unwrap(),
                    )
                } else {
                    SqlValue::Float(left % right)
                },
            ))
        }
        "chr" | "pg_catalog.chr" => {
            require_arg_count("chr", args, 1)?;
            if matches!(args[0], SqlValue::Null) {
                return Ok(Some(SqlValue::Null));
            }
            let code = sql_value_i64(&args[0]).ok_or_else(|| {
                SqlError::invalid_parameter_value(
                    "requested character is not valid for encoding UTF8",
                )
            })?;
            if code == 0 {
                return Err(SqlError::data_exception(
                    "54000",
                    "null character not permitted",
                    Some("text".to_string()),
                ));
            }
            let character = u32::try_from(code)
                .ok()
                .and_then(char::from_u32)
                .ok_or_else(|| {
                    if code < 0 {
                        SqlError::invalid_parameter_value(
                            "requested character is not valid for encoding UTF8",
                        )
                    } else {
                        SqlError::data_exception(
                            "54000",
                            "requested character is not valid for encoding UTF8",
                            Some("text".into()),
                        )
                    }
                })?;
            Ok(Some(SqlValue::String(character.to_string())))
        }
        "format" | "pg_catalog.format" => Ok(Some(eval_pg_format(args)?)),
        "to_char" | "pg_catalog.to_char" => {
            let float_type = arg_types
                .and_then(|types| types.first().cloned().flatten())
                .filter(|pg_type| matches!(pg_type.as_str(), "float4" | "real" | "float8"));
            match (float_type, args) {
                (Some(float_type), [SqlValue::Float(value), format]) if value.is_finite() => {
                    Ok(Some(eval_float_to_char(*value, &float_type, format)?))
                }
                _ => Ok(Some(eval_to_char(args)?)),
            }
        }
        "length" | "pg_catalog.length" if !oracle::simple_case::enabled() => {
            require_arg_count("length", args, 1)?;
            let pg_type = scalar_argument_type(arg_types, 0).unwrap_or("unknown");
            if pg_type != "unknown"
                && pg_type_oid_by_name(pg_type).is_some_and(|oid| {
                    !crate::routine_overloads::builtin_accepts_typed_arguments(
                        "length",
                        &[Some(oid)],
                    )
                })
            {
                return Err(SqlError::coded(
                    "42883",
                    format!("function {name}({}) does not exist", common_type_display(pg_type)),
                    None,
                    Some("No function matches the given name and argument types. You might need to add explicit type casts.".into()),
                ));
            }
            if let ("bpchar", SqlValue::String(value)) = (pg_type, &args[0]) {
                return Ok(Some(SqlValue::Int(
                    value.trim_end_matches(' ').chars().count() as i64,
                )));
            }
            Ok(Some(text_length_value(&args[0], false)))
        }
        "char_length"
        | "pg_catalog.char_length"
        | "character_length"
        | "pg_catalog.character_length"
        | "length"
        | "pg_catalog.length" => {
            require_arg_count("char_length", args, 1)?;
            Ok(Some(text_length_value(&args[0], false)))
        }
        "octet_length" | "pg_catalog.octet_length" => {
            require_arg_count("octet_length", args, 1)?;
            Ok(Some(text_length_value(&args[0], true)))
        }
        "substr" | "pg_catalog.substr" => Ok(Some(substr_value(args)?)),
        "substring" | "pg_catalog.substring" => eval_substring_call(args, arg_types).map(Some),
        "position" | "pg_catalog.position" => {
            require_arg_count("position", args, 2)?;
            eval_position_typed_value(
                args[1].clone(),
                args[0].clone(),
                [
                    scalar_argument_type(arg_types, 1),
                    scalar_argument_type(arg_types, 0),
                ],
            )
            .map(Some)
        }
        "overlay" | "pg_catalog.overlay" => {
            if !(3..=4).contains(&args.len()) {
                return Err(SqlError::undefined_function(format!(
                    "function {name} has no overload with {} arguments",
                    args.len()
                )));
            }
            eval_overlay_values(
                &args[0],
                &args[1],
                &args[2],
                args.get(3),
                scalar_argument_type(arg_types, 0) == Some("bytea"),
            )
            .map(Some)
        }
        "coalesce" | "pg_catalog.coalesce" => Ok(Some(
            args.iter()
                .find(|value| !matches!(value, SqlValue::Null))
                .cloned()
                .unwrap_or(SqlValue::Null),
        )),
        "greatest" | "pg_catalog.greatest" => Ok(Some(extreme_value(args, true)?)),
        "least" | "pg_catalog.least" => Ok(Some(extreme_value(args, false)?)),
        "trim" | "pg_catalog.trim" | "btrim" | "pg_catalog.btrim" => {
            if args.is_empty() || args.len() > 2 {
                return Err(SqlError::InvalidSql(format!(
                    "trim expects 1 or 2 argument(s), got {}",
                    args.len()
                )));
            }
            if matches!(args[0], SqlValue::Null) {
                return Ok(Some(SqlValue::Null));
            }
            let value = args[0].to_cell();
            let trimmed = if let Some(characters) = args.get(1) {
                value
                    .trim_matches(|ch| characters.to_cell().contains(ch))
                    .to_string()
            } else {
                value.trim().to_string()
            };
            Ok(Some(SqlValue::String(trimmed)))
        }
        "bicdb_oracle_national_upper_v1" | "bicdb_oracle_national_lower_v1" => {
            require_arg_count(name, args, 1)?;
            if matches!(args[0], SqlValue::Null) {
                return Ok(Some(SqlValue::Null));
            }
            let text = args[0].to_cell();
            Ok(Some(SqlValue::String(
                if name == "bicdb_oracle_national_upper_v1" {
                    bicdb_core::oracle_simple_national_upper_v1(&text)
                } else {
                    bicdb_core::oracle_simple_national_lower_v1(&text)
                },
            )))
        }
        "lower" | "pg_catalog.lower" | "upper" | "pg_catalog.upper" => {
            require_arg_count(name.rsplit('.').next().unwrap_or(name), args, 1)?;
            if matches!(args[0], SqlValue::Null) {
                return Ok(Some(SqlValue::Null));
            }
            let text = args[0].to_cell();
            let text = if !oracle::simple_case::enabled()
                && scalar_argument_type(arg_types, 0) == Some("bpchar")
            {
                text.trim_end_matches(' ')
            } else {
                &text
            };
            let mapped = match name {
                "lower" | "pg_catalog.lower" => oracle::simple_case::lower(text),
                _ => oracle::simple_case::upper(text),
            };
            Ok(Some(SqlValue::String(mapped)))
        }
        "initcap" | "pg_catalog.initcap" => {
            require_arg_count("initcap", args, 1)?;
            if matches!(args[0], SqlValue::Null) {
                return Ok(Some(SqlValue::Null));
            }
            let value = args[0].to_cell();
            let mut result = String::with_capacity(value.len());
            let mut inside_word = false;
            for character in value.chars() {
                if character.is_alphanumeric() {
                    if inside_word {
                        result.extend(character.to_lowercase());
                    } else {
                        result.extend(character.to_uppercase());
                        inside_word = true;
                    }
                } else {
                    result.push(character);
                    inside_word = false;
                }
            }
            Ok(Some(SqlValue::String(result)))
        }
        "nullif" | "pg_catalog.nullif" => {
            require_arg_count("nullif", args, 2)?;
            Ok(Some(if values_equal(&args[0], &args[1]) {
                SqlValue::Null
            } else {
                args[0].clone()
            }))
        }
        "justify_hours"
        | "pg_catalog.justify_hours"
        | "justify_days"
        | "pg_catalog.justify_days"
        | "justify_interval"
        | "pg_catalog.justify_interval" => {
            require_arg_count(name, args, 1)?;
            if matches!(args[0], SqlValue::Null) {
                return Ok(Some(SqlValue::Null));
            }
            let text = args[0].to_cell();
            let source_type = arg_types
                .and_then(|types| types.first())
                .and_then(Option::as_deref);
            let interval = match source_type {
                Some("interval") => PgInterval::from_rendered_postgres_text(&text),
                _ => PgInterval::from_postgres_text(&text),
            }
            .map_err(|error| postgres_interval_input_error(&text, error))?;
            let interval = match name.strip_prefix("pg_catalog.").unwrap_or(name) {
                "justify_hours" => interval.justify_hours(),
                "justify_days" => interval.justify_days(),
                _ => interval.justify_interval(),
            }
            .map_err(|error| postgres_interval_input_error(&text, error))?;
            Ok(Some(SqlValue::String(render_interval(interval))))
        }
        "date_trunc" | "pg_catalog.date_trunc" => {
            if args.len() != 2 && args.len() != 3 {
                require_arg_count("date_trunc", args, 2)?;
            }
            if args.iter().any(|value| matches!(value, SqlValue::Null)) {
                return Ok(Some(SqlValue::Null));
            }
            let field = args[0].to_cell().to_ascii_lowercase();
            let timestamp_text = args[1].to_cell();
            // date_trunc(field, timestamptz, zone) truncates in that zone.
            let explicit_zone = args.get(2).map(SqlValue::to_cell);
            if let Some(zone) = &explicit_zone {
                if !validate_timezone_name(zone) {
                    return Err(SqlError::invalid_parameter_value(format!(
                        "time zone \"{zone}\" not recognized"
                    )));
                }
            }
            // date_trunc(text, date) resolves to the timestamptz form, as
            // PostgreSQL casts the date to timestamptz.
            if explicit_zone.is_some()
                || matches!(
                    arg_types
                        .and_then(|types| types.get(1))
                        .and_then(Option::as_deref),
                    Some("timestamptz" | "date")
                )
            {
                let timestamp = parse_timestamptz(&timestamp_text)
                    .map_err(|error| postgres_timestamptz_input_error(&timestamp_text, error))?;
                let unit = timestamp_truncation_unit(&field, "timestamp with time zone")?;
                let Some(micros) = timestamp.finite_micros() else {
                    return Ok(Some(SqlValue::String(render_timestamptz(timestamp))));
                };
                let timezone = explicit_zone.unwrap_or_else(current_timezone_name);
                let offset =
                    timezone_offset_at_timestamp(&timezone, timestamp).ok_or_else(|| {
                        SqlError::invalid_parameter_value(format!(
                            "time zone \"{timezone}\" not recognized"
                        ))
                    })?;
                let local = PgTimestamp::Finite(
                    micros
                        .checked_add(i64::from(offset) * 1_000_000)
                        .ok_or_else(|| {
                            SqlError::data_exception("22008", "timestamptz out of range", None)
                        })?,
                );
                let truncated = local
                    .truncate(unit)
                    .map_err(|error| postgres_timestamptz_input_error(&timestamp_text, error))?;
                let instant = parse_timestamptz_in_zone(&truncated.to_iso_text(false), &timezone)
                    .map_err(|error| {
                    postgres_timestamptz_input_error(&timestamp_text, error)
                })?;
                return Ok(Some(SqlValue::String(render_timestamptz(instant))));
            }
            let timestamp = PgTimestamp::from_postgres_text(&timestamp_text, false)
                .map_err(|error| postgres_timestamp_input_error(&timestamp_text, error))?;
            let unit = timestamp_truncation_unit(&field, "timestamp without time zone")?;
            let truncated = timestamp
                .truncate(unit)
                .map_err(|error| postgres_timestamp_input_error(&timestamp_text, error))?;
            Ok(Some(SqlValue::String(truncated.to_iso_text(false))))
        }
        "date_part" | "pg_catalog.date_part" | "extract" | "pg_catalog.extract" => {
            require_arg_count("date_part", args, 2)?;
            let field = args[0].to_cell().to_ascii_lowercase();
            let value = args[1].to_cell();
            if arg_types
                .and_then(|types| types.get(1))
                .and_then(Option::as_deref)
                == Some("interval")
            {
                let interval = PgInterval::from_postgres_text(&value)
                    .map_err(|error| postgres_interval_input_error(&value, error))?;
                let part = interval.extract_field(&field).ok_or_else(|| {
                    SqlError::Unsupported(format!("date_part field {field} is not supported"))
                })?;
                return part
                    .parse::<f64>()
                    .map(SqlValue::Float)
                    .map(Some)
                    .map_err(|_| {
                        SqlError::invalid_datetime_format(format!(
                            "cannot extract {field} from interval"
                        ))
                    });
            }
            if field == "epoch"
                && arg_types
                    .and_then(|types| types.get(1))
                    .and_then(Option::as_deref)
                    == Some("timestamptz")
            {
                let timestamp = parse_timestamptz(&value)
                    .map_err(|error| postgres_timestamptz_input_error(&value, error))?;
                let part = timestamp.extract_field(&field).ok_or_else(|| {
                    SqlError::Unsupported(format!("date_part field {field} is not supported"))
                })?;
                return Ok(Some(part.parse::<i64>().map(SqlValue::Int).unwrap_or_else(
                    |_| SqlValue::Float(part.parse().unwrap_or(f64::NAN)),
                )));
            }
            if let Ok(timestamp) = PgTimestamp::from_postgres_text(&value, false) {
                let part = timestamp.extract_field(&field).ok_or_else(|| {
                    SqlError::Unsupported(format!("date_part field {field} is not supported"))
                })?;
                let value = part.parse::<i64>().map(SqlValue::Int).unwrap_or_else(|_| {
                    part.parse::<f64>()
                        .map(SqlValue::Float)
                        .unwrap_or_else(|_| SqlValue::String(part))
                });
                return Ok(Some(value));
            }
            let part = match field.as_str() {
                "year" => parse_date_prefix(&value).map(|(year, _, _)| year as i64),
                "month" => parse_date_prefix(&value).map(|(_, month, _)| month as i64),
                "day" => parse_date_prefix(&value)
                    .map(|(_, _, day)| day as i64)
                    .or_else(|| parse_interval_seconds(&value).map(|seconds| seconds / 86_400)),
                "hour" => parse_time_prefix(&value)
                    .map(|(hour, _, _)| hour as i64)
                    .or_else(|| {
                        parse_interval_seconds(&value).map(|seconds| (seconds % 86_400) / 3_600)
                    }),
                "minute" => parse_time_prefix(&value)
                    .map(|(_, minute, _)| minute as i64)
                    .or_else(|| {
                        parse_interval_seconds(&value).map(|seconds| (seconds % 3_600) / 60)
                    }),
                "second" => parse_time_prefix(&value)
                    .map(|(_, _, second)| second as i64)
                    .or_else(|| parse_interval_seconds(&value).map(|seconds| seconds % 60)),
                _ => {
                    return Err(SqlError::Unsupported(format!(
                        "date_part field {field} is not supported"
                    )));
                }
            };
            Ok(Some(part.map(SqlValue::Int).unwrap_or(SqlValue::Null)))
        }
        _ => Ok(None),
    }
}

fn timestamp_truncation_unit(field: &str, data_type: &str) -> Result<&'static str> {
    // PostgreSQL compares date/time unit tokens using their first ten bytes.
    let token = field.get(..10).unwrap_or(field);
    let unit = match token {
        "microsecon" | "us" | "usec" | "usecs" | "useconds" => "microsecond",
        "millisecon" | "ms" | "msec" | "msecs" | "mseconds" => "millisecond",
        "second" | "seconds" | "s" | "sec" | "secs" => "second",
        "minute" | "minutes" | "m" | "min" | "mins" => "minute",
        "hour" | "hours" | "h" | "hr" | "hrs" => "hour",
        "day" | "days" | "d" => "day",
        "week" | "weeks" | "w" => "week",
        "month" | "months" | "mon" | "mons" => "month",
        "quarter" | "qtr" => "quarter",
        "year" | "years" | "y" | "yr" | "yrs" => "year",
        "decade" | "decades" | "dec" | "decs" => "decade",
        "century" | "centuries" | "c" | "cent" => "century",
        "millennium" | "millennia" | "mil" | "mils" => "millennium",
        "timezone" | "timezone_h" | "timezone_m" => {
            return Err(SqlError::data_exception(
                "0A000",
                format!("unit \"{field}\" not supported for type {data_type}"),
                None,
            ));
        }
        _ => {
            return Err(SqlError::invalid_parameter_value(format!(
                "unit \"{field}\" not recognized for type {data_type}"
            )));
        }
    };
    Ok(unit)
}

pub(crate) fn eval_uuid_v7(args: &[SqlValue]) -> Result<SqlValue> {
    if args.len() > 1 {
        return Err(SqlError::InvalidSql(format!(
            "uuidv7 expects 0 or 1 arguments, got {}",
            args.len()
        )));
    }
    if args
        .first()
        .is_some_and(|value| matches!(value, SqlValue::Null))
    {
        return Ok(SqlValue::Null);
    }
    if args.is_empty() {
        return Ok(SqlValue::String(uuid::Uuid::now_v7().to_string()));
    }

    let interval_text = args[0].to_cell();
    let interval = PgInterval::from_postgres_text(&interval_text)
        .map_err(|error| postgres_interval_input_error(&interval_text, error))?;
    let duration = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_err(|_| SqlError::InvalidSql("UUIDv7 timestamp is too small".to_string()))?;
    let unix_micros = i64::try_from(duration.as_micros())
        .map_err(|_| SqlError::InvalidSql("UUIDv7 timestamp is too large".to_string()))?;
    let shifted = PgTimestamp::Finite(unix_micros - 946_684_800_000_000)
        .checked_add_interval(interval)
        .map_err(|_| SqlError::InvalidSql("UUIDv7 timestamp is out of range".to_string()))?;
    let shifted_unix_micros = shifted
        .finite_micros()
        .and_then(|micros| micros.checked_add(946_684_800_000_000))
        .filter(|micros| *micros >= 0)
        .ok_or_else(|| SqlError::InvalidSql("UUIDv7 timestamp is too small".to_string()))?;
    let seconds = u64::try_from(shifted_unix_micros / 1_000_000)
        .map_err(|_| SqlError::InvalidSql("UUIDv7 timestamp is out of range".to_string()))?;
    let nanos = u32::try_from(shifted_unix_micros % 1_000_000).unwrap_or_default() * 1_000;
    let id = SQL_UUID_V7_CONTEXT
        .with(|context| uuid::Uuid::new_v7(uuid::Timestamp::from_unix(context, seconds, nanos)));
    Ok(SqlValue::String(id.to_string()))
}

pub(crate) fn uuid_has_rfc_variant(bytes: &[u8; 16]) -> bool {
    bytes[8] & 0xc0 == 0x80
}

pub(crate) fn uuid_timestamp(bytes: &[u8; 16]) -> Option<PgTimestamp> {
    if !uuid_has_rfc_variant(bytes) {
        return None;
    }
    let unix_micros = match bytes[6] >> 4 {
        1 => {
            let time_low = u64::from(u32::from_be_bytes([bytes[0], bytes[1], bytes[2], bytes[3]]));
            let time_mid = u64::from(u16::from_be_bytes([bytes[4], bytes[5]]));
            let time_high = u64::from(u16::from_be_bytes([bytes[6], bytes[7]]) & 0x0fff);
            let ticks = time_low | (time_mid << 32) | (time_high << 48);
            let unix_ticks = i128::from(ticks) - 0x01b2_1dd2_1381_4000_i128;
            i64::try_from(unix_ticks.div_euclid(10)).ok()?
        }
        7 => {
            let milliseconds = u64::from_be_bytes([
                0, 0, bytes[0], bytes[1], bytes[2], bytes[3], bytes[4], bytes[5],
            ]);
            i64::try_from(milliseconds).ok()?.checked_mul(1_000)?
        }
        _ => return None,
    };
    Some(PgTimestamp::Finite(
        unix_micros.checked_sub(946_684_800_000_000)?,
    ))
}

pub(crate) fn eval_pg_format(args: &[SqlValue]) -> Result<SqlValue> {
    let Some(template) = args.first().and_then(sql_value_text) else {
        return Ok(SqlValue::Null);
    };
    let values = &args[1..];
    let mut next_argument = 0;
    let mut rendered = String::with_capacity(template.len());
    let mut chars = template.chars().peekable();
    while let Some(ch) = chars.next() {
        if ch != '%' {
            rendered.push(ch);
            continue;
        }
        if chars.next_if_eq(&'%').is_some() {
            rendered.push('%');
            continue;
        }

        let mut width = format_decimal(&mut chars)?;
        let position = if width.is_some() && chars.next_if_eq(&'$').is_some() {
            Some(format_argument_index(width.take().unwrap())?)
        } else {
            None
        };
        let mut left_aligned = false;
        let mut width_argument = None;
        if width.is_none() {
            while chars.next_if_eq(&'-').is_some() {
                left_aligned = true;
            }
            if chars.next_if_eq(&'*').is_some() {
                width_argument = Some(if let Some(number) = format_decimal(&mut chars)? {
                    if chars.peek().is_none() {
                        return Err(format_specifier_error(
                            "unterminated format() type specifier",
                        ));
                    }
                    if chars.next_if_eq(&'$').is_none() {
                        return Err(SqlError::invalid_parameter_value(
                            "width argument position must be ended by \"$\"",
                        ));
                    }
                    Some(format_argument_index(number)?)
                } else {
                    None
                });
            } else {
                width = format_decimal(&mut chars)?;
            }
        }
        let specifier = match chars.next() {
            Some(ch @ ('s' | 'I' | 'L')) => ch,
            Some(ch) => {
                return Err(format_specifier_error(format!(
                    "unrecognized format() type specifier \"{ch}\""
                )));
            }
            None => {
                return Err(format_specifier_error(
                    "unterminated format() type specifier",
                ))
            }
        };

        let width = match width_argument {
            Some(position) => match format_argument(values, &mut next_argument, position)? {
                SqlValue::Null => 0,
                value => pg_integer_input(&format_value_text(value), "int4")? as i32,
            },
            None => width.unwrap_or(0),
        };
        let value = format_argument(values, &mut next_argument, position)?;
        let converted = match (specifier, value) {
            ('I', SqlValue::Null) => {
                return Err(SqlError::data_exception_public(
                    "22004",
                    "null values cannot be formatted as an SQL identifier",
                    None,
                ));
            }
            ('I', _) => pg_quote_ident(&format_value_text(value)),
            ('L', SqlValue::Null) => "NULL".into(),
            ('L', _) => pg_quote_literal(&format_value_text(value)),
            (_, SqlValue::Null) => String::new(),
            _ => format_value_text(value),
        };
        let absolute_width = width
            .checked_abs()
            .ok_or_else(|| SqlError::numeric_value_out_of_range("number is out of range"))?;
        let padding = (absolute_width as usize).saturating_sub(converted.chars().count());
        // A formatted string must fit in a PostgreSQL text value.
        const MAX_TEXT_BYTES: usize = (1 << 30) - 5;
        let additional = converted.len() + padding;
        if additional > MAX_TEXT_BYTES.saturating_sub(rendered.len()) {
            return Err(SqlError::resource_limit(
                "54000",
                "formatted string is too long",
            ));
        }
        rendered.try_reserve(additional).map_err(|_| {
            SqlError::resource_limit("53200", "could not allocate formatted string")
        })?;
        if left_aligned || width < 0 {
            rendered.push_str(&converted);
            rendered.extend(std::iter::repeat_n(' ', padding));
        } else {
            rendered.extend(std::iter::repeat_n(' ', padding));
            rendered.push_str(&converted);
        }
    }
    Ok(SqlValue::String(rendered))
}

fn format_decimal(chars: &mut std::iter::Peekable<std::str::Chars<'_>>) -> Result<Option<i32>> {
    let mut number: Option<i32> = None;
    while let Some(digit) = chars.next_if(char::is_ascii_digit) {
        number = Some(
            number
                .unwrap_or(0)
                .checked_mul(10)
                .and_then(|n| n.checked_add(digit as i32 - '0' as i32))
                .ok_or_else(|| SqlError::numeric_value_out_of_range("number is out of range"))?,
        );
    }
    Ok(number)
}

fn format_argument_index(position: i32) -> Result<usize> {
    if position == 0 {
        return Err(SqlError::invalid_parameter_value(
            "format specifies argument 0, but arguments are numbered from 1",
        ));
    }
    Ok((position - 1) as usize)
}

fn format_argument<'a>(
    values: &'a [SqlValue],
    next: &mut usize,
    position: Option<usize>,
) -> Result<&'a SqlValue> {
    let index = position.unwrap_or(*next);
    let value = values
        .get(index)
        .ok_or_else(|| SqlError::invalid_parameter_value("too few arguments for format()"))?;
    *next = index + 1;
    Ok(value)
}

fn format_specifier_error(message: impl Into<String>) -> SqlError {
    SqlError::coded(
        "22023",
        message,
        None,
        Some("For a single \"%\" use \"%%\".".into()),
    )
}

fn format_value_text(value: &SqlValue) -> String {
    match value {
        SqlValue::Bool(true) => "t".into(),
        SqlValue::Bool(false) => "f".into(),
        value => value.to_cell(),
    }
}

pub(crate) fn extreme_value(args: &[SqlValue], greatest: bool) -> Result<SqlValue> {
    if args.is_empty() {
        return Err(SqlError::InvalidSql(format!(
            "{} expects at least one argument",
            if greatest { "greatest" } else { "least" }
        )));
    }
    let mut selected: Option<SqlValue> = None;
    for value in args.iter().filter(|value| !matches!(value, SqlValue::Null)) {
        let Some(current) = selected.as_ref() else {
            selected = Some(value.clone());
            continue;
        };
        let ordering = value_ordering(value, current).unwrap_or(Ordering::Equal);
        if (greatest && ordering == Ordering::Greater) || (!greatest && ordering == Ordering::Less)
        {
            selected = Some(value.clone());
        }
    }
    Ok(selected.unwrap_or(SqlValue::Null))
}

pub(crate) fn text_length_value(value: &SqlValue, octets: bool) -> SqlValue {
    if matches!(value, SqlValue::Null) {
        return SqlValue::Null;
    }
    if octets {
        let len = match value {
            SqlValue::Json(json) if json.is_array() => json.as_array().map_or(0, Vec::len),
            other => other.to_cell().len(),
        };
        SqlValue::Int(len as i64)
    } else {
        SqlValue::Int(value.to_cell().chars().count() as i64)
    }
}

pub(crate) fn eval_to_char(args: &[SqlValue]) -> Result<SqlValue> {
    require_arg_count("to_char", args, 2)?;
    if args.iter().any(|value| matches!(value, SqlValue::Null)) {
        return Ok(SqlValue::Null);
    }
    let format = sql_value_text(&args[1])
        .ok_or_else(|| SqlError::InvalidSql("to_char format must be text".to_string()))?;
    let input = args[0].to_cell();
    // An infinite date or timestamp formats as NULL.
    if matches!(input.as_str(), "infinity" | "-infinity") {
        return Ok(SqlValue::Null);
    }
    if parse_date_prefix(&input).is_some() {
        return format_timestamp_to_char(&input, &format).map(SqlValue::String);
    }
    if let Some(Ok(decimal)) = decimal_value(&args[0]) {
        let negative = decimal.mantissa.is_negative();
        return format_decimal_to_char(decimal, negative, &format).map(SqlValue::String);
    }
    let numeric = sql_value_f64(&args[0]).ok_or_else(|| {
        SqlError::Unsupported(format!("to_char does not support {}", args[0].to_cell()))
    })?;
    format_numeric_to_char(numeric, &format).map(SqlValue::String)
}

pub(crate) fn format_timestamp_to_char(value: &str, format: &str) -> Result<String> {
    let (year, month, day) = parse_date_prefix(value)
        .ok_or_else(|| SqlError::InvalidSql(format!("to_char cannot parse timestamp {}", value)))?;
    let (hour, minute, second) = parse_time_prefix(value).unwrap_or((0, 0, 0));
    let micros = to_char_fraction_micros(value);
    let bc = value.trim_end().ends_with(" BC");
    let offset = to_char_utc_offset(value);
    let days = days_from_civil(if bc { 1 - year } else { year }, month, day);
    let iso = chrono::NaiveDate::from_ymd_opt(if bc { 1 - year } else { year }, month, day)
        .map(|date| {
            use chrono::Datelike;
            let week = date.iso_week();
            let weekday = date.weekday().number_from_monday();
            (week.year(), week.week(), weekday)
        })
        .unwrap_or((year, 1, 1));
    // 0 = Sunday; 1970-01-01 was a Thursday.
    let weekday = (days + 4).rem_euclid(7) as usize;
    let day_of_year = (days - days_from_civil(year, 1, 1) + 1) as u32;
    let upper = format.to_ascii_uppercase();
    let mut output = String::new();
    let mut idx = 0;
    let mut fill_mode = false;
    while idx < format.len() {
        let rest = &format[idx..];
        let upper_rest = &upper[idx..];
        if rest.starts_with('"') {
            // Double-quoted text is copied verbatim; a backslash escapes a quote inside it.
            let mut chars = rest[1..].char_indices();
            idx += 1;
            loop {
                match chars.next() {
                    None => {
                        idx = format.len();
                        break;
                    }
                    Some((offset, '"')) => {
                        idx += offset + 1;
                        break;
                    }
                    Some((_, '\\')) => match chars.next() {
                        Some((_, ch)) => output.push(ch),
                        None => output.push('\\'),
                    },
                    Some((_, ch)) => output.push(ch),
                }
            }
            continue;
        }
        if rest.starts_with("\\\"") {
            output.push('"');
            idx += 2;
            continue;
        }
        if upper_rest.starts_with("FM") {
            fill_mode = true;
            idx += 2;
            continue;
        }
        let number = |value: i64, width: usize| {
            if fill_mode {
                value.to_string()
            } else {
                format!("{value:0width$}")
            }
        };
        let cased = |name: &str, pattern: &str, width: usize| {
            let text = if pattern.chars().all(|ch| ch.is_ascii_uppercase()) {
                name.to_ascii_uppercase()
            } else if pattern.chars().all(|ch| ch.is_ascii_lowercase()) {
                name.to_ascii_lowercase()
            } else {
                name.to_string()
            };
            if fill_mode {
                text
            } else {
                format!("{text:<width$}")
            }
        };
        let hour12 = if hour % 12 == 0 { 12 } else { hour % 12 };
        let (rendered, len, ordinal): (String, usize, Option<i64>) =
            if upper_rest.starts_with("HH24") {
                (number(hour.into(), 2), 4, Some(hour.into()))
            } else if upper_rest.starts_with("HH12") {
                (number(hour12.into(), 2), 4, Some(hour12.into()))
            } else if upper_rest.starts_with("HH") {
                (number(hour12.into(), 2), 2, Some(hour12.into()))
            } else if upper_rest.starts_with("MI") {
                (number(minute.into(), 2), 2, Some(minute.into()))
            } else if upper_rest.starts_with("SSSSS") || upper_rest.starts_with("SSSS") {
                let seconds = i64::from(hour) * 3_600 + i64::from(minute) * 60 + i64::from(second);
                let len = if upper_rest.starts_with("SSSSS") {
                    5
                } else {
                    4
                };
                (seconds.to_string(), len, Some(seconds))
            } else if upper_rest.starts_with("SS") {
                (number(second.into(), 2), 2, Some(second.into()))
            } else if upper_rest.starts_with("MS") {
                (number(micros / 1_000, 3), 2, None)
            } else if upper_rest.starts_with("US") {
                (number(micros, 6), 2, None)
            } else if upper_rest.starts_with("A.M.") || upper_rest.starts_with("P.M.") {
                let marker = if hour < 12 { "a.m." } else { "p.m." };
                (cased(marker, &rest[..4], 0), 4, None)
            } else if upper_rest.starts_with("AM") || upper_rest.starts_with("PM") {
                let marker = if hour < 12 { "am" } else { "pm" };
                (cased(marker, &rest[..2], 0), 2, None)
            } else if upper_rest.starts_with("Y,YYY") {
                (
                    format!("{},{:03}", year / 1_000, year.rem_euclid(1_000)),
                    5,
                    None,
                )
            } else if upper_rest.starts_with("YYYY") {
                (number(year.into(), 4), 4, Some(year.into()))
            } else if upper_rest.starts_with("YYY") {
                (number(year.rem_euclid(1_000).into(), 3), 3, None)
            } else if upper_rest.starts_with("YY") {
                (number(year.rem_euclid(100).into(), 2), 2, None)
            } else if upper_rest.starts_with('Y') {
                (year.rem_euclid(10).to_string(), 1, None)
            } else if upper_rest.starts_with("MONTH") {
                (
                    cased(TO_CHAR_MONTHS[month as usize - 1], &rest[..5], 9),
                    5,
                    None,
                )
            } else if upper_rest.starts_with("MON") {
                (
                    cased(&TO_CHAR_MONTHS[month as usize - 1][..3], &rest[..3], 0),
                    3,
                    None,
                )
            } else if upper_rest.starts_with("MM") {
                (number(month.into(), 2), 2, Some(month.into()))
            } else if upper_rest.starts_with("DAY") {
                (cased(TO_CHAR_DAYS[weekday], &rest[..3], 9), 3, None)
            } else if upper_rest.starts_with("DY") {
                (cased(&TO_CHAR_DAYS[weekday][..3], &rest[..2], 0), 2, None)
            } else if upper_rest.starts_with("DDD") {
                (number(day_of_year.into(), 3), 3, Some(day_of_year.into()))
            } else if upper_rest.starts_with("DD") {
                (number(day.into(), 2), 2, Some(day.into()))
            } else if upper_rest.starts_with('D') {
                let value = weekday as i64 + 1;
                (value.to_string(), 1, Some(value))
            } else if upper_rest.starts_with('Q') {
                let value = i64::from((month - 1) / 3 + 1);
                (value.to_string(), 1, Some(value))
            } else if upper_rest.starts_with("WW") {
                let value = i64::from((day_of_year - 1) / 7 + 1);
                (number(value, 2), 2, Some(value))
            } else if upper_rest.starts_with('W') {
                let value = i64::from((day - 1) / 7 + 1);
                (value.to_string(), 1, Some(value))
            } else if upper_rest.starts_with('J') {
                let value = days + 2_440_588;
                (value.to_string(), 1, Some(value))
            } else if upper_rest.starts_with("CC") {
                let century = (i64::from(year) + 99) / 100;
                let value = if bc { -century } else { century };
                (number(value, 2), 2, Some(value))
            } else if upper_rest.starts_with("A.D.") || upper_rest.starts_with("B.C.") {
                (
                    cased(if bc { "B.C." } else { "A.D." }, &rest[..4], 0),
                    4,
                    None,
                )
            } else if upper_rest.starts_with("AD") || upper_rest.starts_with("BC") {
                (cased(if bc { "BC" } else { "AD" }, &rest[..2], 0), 2, None)
            } else if let Some(digits) = ["FF1", "FF2", "FF3", "FF4", "FF5", "FF6"]
                .iter()
                .position(|pattern| upper_rest.starts_with(pattern))
            {
                let digits = digits + 1;
                let value = micros / 10_i64.pow(6 - digits as u32);
                (format!("{value:0digits$}"), 3, None)
            } else if upper_rest.starts_with("IDDD") {
                let value = i64::from((iso.1 - 1) * 7 + iso.2);
                (number(value, 3), 4, Some(value))
            } else if upper_rest.starts_with("IYYY") {
                (number(iso.0.into(), 4), 4, Some(iso.0.into()))
            } else if upper_rest.starts_with("IYY") {
                (number(iso.0.rem_euclid(1_000).into(), 3), 3, None)
            } else if upper_rest.starts_with("IY") {
                (number(iso.0.rem_euclid(100).into(), 2), 2, None)
            } else if upper_rest.starts_with("IW") {
                (number(iso.1.into(), 2), 2, Some(iso.1.into()))
            } else if upper_rest.starts_with("ID") {
                (iso.2.to_string(), 2, Some(iso.2.into()))
            } else if upper_rest.starts_with('I') {
                (iso.0.rem_euclid(10).to_string(), 1, None)
            } else if upper_rest.starts_with("RM") {
                const ROMAN: [&str; 12] = [
                    "I", "II", "III", "IV", "V", "VI", "VII", "VIII", "IX", "X", "XI", "XII",
                ];
                let numeral = ROMAN[month as usize - 1];
                let numeral = if rest.starts_with("rm") {
                    numeral.to_ascii_lowercase()
                } else {
                    numeral.to_string()
                };
                let text = if fill_mode {
                    numeral
                } else {
                    format!("{numeral:<4}")
                };
                (text, 2, None)
            } else if upper_rest.starts_with("TZH") {
                let offset = offset.unwrap_or(0);
                let sign = if offset < 0 { '-' } else { '+' };
                (
                    format!("{sign}{:02}", offset.unsigned_abs() / 3_600),
                    3,
                    None,
                )
            } else if upper_rest.starts_with("TZM") {
                let offset = offset.unwrap_or(0);
                (
                    format!("{:02}", offset.unsigned_abs() % 3_600 / 60),
                    3,
                    None,
                )
            } else if upper_rest.starts_with("TZ") {
                let text = match offset {
                    None => String::new(),
                    Some(offset) => to_char_zone_abbreviation(value, offset),
                };
                let text = if rest.starts_with("tz") {
                    text.to_ascii_lowercase()
                } else {
                    text
                };
                (text, 2, None)
            } else if upper_rest.starts_with("OF") {
                let text = match offset {
                    None => String::new(),
                    Some(offset) => {
                        let sign = if offset < 0 { '-' } else { '+' };
                        let magnitude = offset.unsigned_abs();
                        if magnitude % 3_600 == 0 {
                            format!("{sign}{:02}", magnitude / 3_600)
                        } else {
                            format!(
                                "{sign}{:02}:{:02}",
                                magnitude / 3_600,
                                magnitude % 3_600 / 60
                            )
                        }
                    }
                };
                (text, 2, None)
            } else if let Some(pattern) = TO_CHAR_UNSUPPORTED_PATTERNS
                .iter()
                .find(|pattern| upper_rest.starts_with(**pattern))
            {
                return Err(SqlError::Unsupported(format!(
                    "to_char timestamp format token {pattern} is not supported"
                )));
            } else {
                // Anything that is not a pattern is copied as is.
                let ch = rest.chars().next().unwrap();
                output.push(ch);
                idx += ch.len_utf8();
                continue;
            };
        output.push_str(&rendered);
        idx += len;
        fill_mode = false;
        if let Some(value) = ordinal {
            let suffix = &format[idx..];
            if suffix.starts_with("TH") || suffix.starts_with("th") {
                let ending = match (value % 100, value % 10) {
                    (11..=13, _) => "th",
                    (_, 1) => "st",
                    (_, 2) => "nd",
                    (_, 3) => "rd",
                    _ => "th",
                };
                if suffix.starts_with("TH") {
                    output.push_str(&ending.to_ascii_uppercase());
                } else {
                    output.push_str(ending);
                }
                idx += 2;
            }
        }
    }
    Ok(output)
}

const TO_CHAR_MONTHS: [&str; 12] = [
    "January",
    "February",
    "March",
    "April",
    "May",
    "June",
    "July",
    "August",
    "September",
    "October",
    "November",
    "December",
];

const TO_CHAR_DAYS: [&str; 7] = [
    "Sunday",
    "Monday",
    "Tuesday",
    "Wednesday",
    "Thursday",
    "Friday",
    "Saturday",
];

/// PostgreSQL template patterns this formatter does not render; they are refused rather than
/// copied through as literal text.
const TO_CHAR_UNSUPPORTED_PATTERNS: [&str; 22] = [
    "A.D.", "B.C.", "AD", "BC", "CC", "FF1", "FF2", "FF3", "FF4", "FF5", "FF6", "IDDD", "IYYY",
    "IYY", "IW", "ID", "IY", "OF", "RM", "TZH", "TZM", "TZ",
];

/// The UTC offset (seconds east) a timestamptz text carries after its clock.
fn to_char_utc_offset(value: &str) -> Option<i32> {
    let value = value.trim_end().trim_end_matches(" BC");
    let (_, time) = value.split_once(' ')?;
    let at = time.find(['+', '-'])?;
    let sign = if time.as_bytes()[at] == b'-' { -1 } else { 1 };
    let mut fields = time[at + 1..].split(':');
    let hours = fields.next()?.parse::<i32>().ok()?;
    let minutes = fields
        .next()
        .map_or(Some(0), |field| field.parse::<i32>().ok())?;
    let seconds = fields
        .next()
        .map_or(Some(0), |field| field.parse::<i32>().ok())?;
    Some(sign * (hours * 3_600 + minutes * 60 + seconds))
}

/// The session zone's abbreviation for the instant `value` names, or the
/// numeric offset when the zone has none.
fn to_char_zone_abbreviation(value: &str, offset: i32) -> String {
    use chrono::offset::{Offset, TimeZone};
    use chrono_tz::OffsetName;
    let numeric = || {
        let text = format_timezone_offset(offset);
        text
    };
    let Ok(zone) = current_timezone_name().parse::<chrono_tz::Tz>() else {
        return numeric();
    };
    let Ok(parsed) = crate::eval::parse_timestamptz(value) else {
        return numeric();
    };
    let Some(micros) = parsed.finite_micros() else {
        return numeric();
    };
    let Some(utc) =
        chrono::DateTime::<chrono::Utc>::from_timestamp_micros(micros + 946_684_800_000_000)
    else {
        return numeric();
    };
    let local = zone.offset_from_utc_datetime(&utc.naive_utc());
    if local.fix().local_minus_utc() != offset {
        return numeric();
    }
    let abbreviation = local.abbreviation().unwrap_or_default();
    if abbreviation.is_empty() || abbreviation.starts_with(['+', '-']) {
        numeric()
    } else {
        abbreviation.to_string()
    }
}

fn to_char_fraction_micros(value: &str) -> i64 {
    let Some((_, time)) = value.split_once(' ') else {
        return 0;
    };
    let Some((_, fraction)) = time.split_once('.') else {
        return 0;
    };
    let digits = fraction
        .chars()
        .take_while(|ch| ch.is_ascii_digit())
        .take(6)
        .collect::<String>();
    format!("{digits:0<6}").parse().unwrap_or(0)
}

/// float4_to_char/float8_to_char: the fraction is cut so integer and
/// fraction digits together stay within FLT_DIG (6) or DBL_DIG (15), and the
/// value is rounded there before the picture is applied.
fn eval_float_to_char(value: f64, float_type: &str, format: &SqlValue) -> Result<SqlValue> {
    let Some(format) = sql_value_text(format) else {
        return eval_to_char(&[SqlValue::Float(value), format.clone()]);
    };
    let upper = format.to_ascii_uppercase();
    let Some(point) = upper.find(['.', 'D']) else {
        return eval_to_char(&[SqlValue::Float(value), SqlValue::String(format)]);
    };
    let digits = if matches!(float_type, "float4" | "real") {
        6
    } else {
        15
    };
    let value = if digits == 6 {
        f64::from(value as f32)
    } else {
        value
    };
    let post = upper[point + 1..]
        .chars()
        .take_while(|c| matches!(c, '9' | '0'))
        .count();
    if post == 0
        || upper[point + 1 + post..]
            .chars()
            .any(|c| c.is_ascii_alphanumeric())
    {
        return eval_to_char(&[SqlValue::Float(value), SqlValue::String(format)]);
    }
    let pre = format!("{:.0}", value.abs()).len();
    let kept = if pre >= digits {
        0
    } else {
        post.min(digits - pre)
    };
    let rounded = format!("{value:.kept$}");
    let picture = format!(
        "{}{}",
        &format[..point + 1 + kept],
        &format[point + 1 + post..]
    );
    let picture = if kept == 0 {
        format!("{}{}", &format[..point], &format[point + 1 + post..])
    } else {
        picture
    };
    eval_to_char(&[SqlValue::String(rounded), SqlValue::String(picture)])
}

pub(crate) fn format_numeric_to_char(value: f64, format: &str) -> Result<String> {
    if !value.is_finite() {
        return Err(SqlError::InvalidSql(
            "to_char numeric value is not finite".into(),
        ));
    }
    format_decimal_to_char(
        parse_decimal(&canonical_float_decimal(value)?)?,
        value.is_sign_negative(),
        format,
    )
}

fn format_decimal_to_char(value: Decimal, negative: bool, format: &str) -> Result<String> {
    format_number_picture(value, negative, format, false, '.', ',')
}

/// Fixed decimal pictures. Oracle and PostgreSQL differ at rounded zero and overflow.
pub(crate) fn format_number_picture(
    value: Decimal,
    negative: bool,
    format: &str,
    oracle: bool,
    decimal: char,
    group: char,
) -> Result<String> {
    let upper = format.to_ascii_uppercase();
    let fill = upper.starts_with("FM");
    let model = if fill { &upper[2..] } else { &upper };
    let point = model.find(['.', 'D']);
    let (left, right) = point.map_or((model, ""), |i| (&model[..i], &model[i + 1..]));
    if model.is_empty()
        || !left.chars().all(|c| matches!(c, '9' | '0' | 'G' | ','))
        || !right.chars().all(|c| matches!(c, '9' | '0'))
        || !model.chars().any(|c| matches!(c, '9' | '0'))
        || left.starts_with(['G', ','])
        || left.ends_with(['G', ','])
        || left
            .as_bytes()
            .windows(2)
            .any(|w| w.iter().all(|c| matches!(c, b'G' | b',')))
    {
        return Err(SqlError::Unsupported(format!(
            "to_char numeric format {format} is not supported"
        )));
    }
    let left_width = left.chars().filter(|c| matches!(c, '9' | '0')).count();
    let right_width = right.len();
    let mut magnitude = value.mantissa.abs();
    let mut scale = value.scale;
    if scale as usize > right_width {
        let divisor = pow10_bigint(scale - u32::try_from(right_width).expect("smaller than scale"));
        let remainder = &magnitude % &divisor;
        magnitude /= &divisor;
        if remainder * 2_i32 >= divisor {
            magnitude += 1_i32;
        }
        scale = right_width as u32;
    }
    let rounded_zero = magnitude.is_zero();
    let negative = negative && (oracle || !rounded_zero);
    let rendered = Decimal {
        mantissa: magnitude,
        scale,
    }
    .format();
    let (integer, fraction) = rendered.split_once('.').unwrap_or((&rendered, ""));
    let integer_digits = if integer == "0" {
        usize::from(!oracle && rounded_zero)
    } else {
        integer.len()
    };
    let separator = point.map(|i| {
        if model.as_bytes()[i] == b'D' {
            decimal
        } else {
            '.'
        }
    });
    if integer_digits > left_width {
        if oracle {
            return Ok("#".repeat(model.len() + 1));
        }
        let mut output = if negative {
            "-"
        } else if fill {
            ""
        } else {
            " "
        }
        .to_string();
        for c in model.chars() {
            output.push(match c {
                '9' | '0' => '#',
                'G' => group,
                'D' => decimal,
                other => other,
            });
        }
        return Ok(output);
    }
    let mut fractional = fraction.to_string();
    fractional.extend(std::iter::repeat_n(
        '0',
        right_width.saturating_sub(fractional.len()),
    ));
    if fill {
        let required = right.rfind('0').map_or(0, |i| i + 1);
        while fractional.len() > required && fractional.ends_with('0') {
            fractional.pop();
        }
    }
    let omit_zero = integer == "0"
        && separator.is_some()
        && !left.contains('0')
        && !(fill && fractional.is_empty() && left_width > 0);
    let digits = if omit_zero { "" } else { integer };
    let required = left.find('0').map_or(0, |i| {
        left[i..].chars().filter(|c| matches!(c, '0' | '9')).count()
    });
    let width = digits.len().max(required);
    let padded = format!("{digits:0>width$}");
    let mut remaining = padded.chars().rev();
    let mut reversed = Vec::new();
    for c in left.chars().rev() {
        reversed.push(match c {
            '9' | '0' => remaining.next().unwrap_or(' '),
            'G' | ',' if remaining.clone().next().is_some() => {
                if c == 'G' {
                    group
                } else {
                    ','
                }
            }
            _ => ' ',
        });
    }
    let integer: String = reversed.into_iter().rev().collect();
    let signed = format!(
        "{}{}",
        if negative { "-" } else { "" },
        integer.trim_start()
    );
    let mut output = if fill {
        signed
    } else {
        format!("{signed:>width$}", width = left.len() + 1)
    };
    if let Some(separator) = separator {
        output.push(separator);
        output.push_str(&fractional);
    }
    Ok(output)
}
