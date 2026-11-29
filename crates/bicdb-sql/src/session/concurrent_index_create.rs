//! Authorization and identity reservation for the private managed CREATE
//! host driver. The ordinary synchronous SQL dispatcher does not run it.

use super::*;
use bicdb_core::{PagedConcurrentIndexReservation, PagedConcurrentSqlIndexIdentity};

fn unsupported_shape() -> SqlError {
    SqlError::Unsupported(
        "managed CREATE INDEX CONCURRENTLY requires a named, nonunique B-tree on ordinary columns"
            .into(),
    )
}

fn unsupported_relation() -> SqlError {
    SqlError::Unsupported(
        "managed CREATE INDEX CONCURRENTLY requires a durable standalone ServerPaged table with local namespace identity"
            .into(),
    )
}

fn managed_index_fields(
    db: &BicDb,
    schema: &TableSchema,
    create_index: &CreateIndex,
) -> Result<Vec<IndexField>> {
    super::domain_types::validate_index_columns(create_index, &schema.columns)?;
    create_index
        .columns
        .iter()
        .map(|key| {
            let Expr::Identifier(ident) = &key.column.expr else {
                return Err(unsupported_shape());
            };
            if key.column.options.asc == Some(false)
                || key.column.options.nulls_first == Some(true)
                || key.column.with_fill.is_some()
            {
                return Err(unsupported_shape());
            }
            let name = ident_value(ident);
            let column = schema
                .column(&name)
                .filter(|column| !column.hidden)
                .ok_or_else(|| unsupported_shape())?;
            if column.user_type.is_some()
                || !matches!(
                    column.pg_type.as_str(),
                    "bool" | "int2" | "int4" | "int8" | "text"
                )
                || schema.virtual_generated_columns.contains(&name)
                || !matches!(
                    index_expr_collation_oid(&schema.columns, &key.column.expr)?,
                    0 | 100
                )
            {
                return Err(unsupported_shape());
            }
            if let Some(class) = &key.operator_class {
                match object_name_parts(class).as_slice() {
                    [_] => {}
                    [namespace, _] if namespace == "pg_catalog" => {}
                    _ => return Err(unsupported_shape()),
                }
            }
            let spelling = key.operator_class.as_ref().map(ToString::to_string);
            let selected = super::domain_types::bind_index_operator_class(
                db,
                "btree",
                &column.pg_type,
                spelling.as_deref(),
            )?;
            let default =
                super::domain_types::bind_index_operator_class(db, "btree", &column.pg_type, None)?;
            if selected.oid != default.oid {
                return Err(unsupported_shape());
            }
            let field = index_field_from_expr_for_schema(schema, &key.column.expr)?;
            if !matches!(&field, IndexField::MetadataPath(path) if path.as_slice() == [name]) {
                return Err(unsupported_shape());
            }
            Ok(field)
        })
        .collect()
}

impl SqlSession<'_> {
    /// Bind, authorize, and reserve one exact run under the caller's exclusive
    /// database/catalog access. None reports an exact IF NOT EXISTS hit.
    #[doc(hidden)]
    pub fn prepare_managed_concurrent_create_index(
        &mut self,
        create_index: &CreateIndex,
    ) -> Result<Option<PagedConcurrentIndexReservation>> {
        if !create_index.concurrently {
            return Err(unsupported_shape());
        }
        if self.tx.is_some() {
            return Err(concurrent_index_creation_error(true));
        }
        self.require_transaction_write()?;
        self.require_no_index_event_triggers("CREATE INDEX")?;
        self.cancellation.check()?;
        let db = self.db_ref();
        db.check_recovery_state()?;
        if oracle::is_oracle_database(db)? || !db.is_server_paged() {
            return Err(unsupported_relation());
        }
        let temp_schema = self.temp_schema_name();
        let _temp_scope = crate::search_path::TempSchemaScope::enter(temp_schema.as_deref());
        let path = crate::search_path::binding_path_with_temp(
            db,
            &self.session_gucs,
            temp_schema.as_deref(),
        )?;
        let _path_scope = crate::search_path::PathScope::enter(path);
        let _catalog_scope = crate::search_path::CatalogScope::enter(&self.session_gucs);
        let mut table_name = create_index.table_name.clone();
        crate::search_path::bind_raw_relation(db, &mut table_name);
        let table = relation_name(&table_name)?;
        self.require_table_ownership(&table, "create an index on it")?;
        let Some(schema) = load_schema(db, &table)? else {
            if load_view(db, &table)?.is_some() || db.has_collection(&table) {
                return Err(unsupported_relation());
            }
            return Err(SqlError::InvalidCollection(table));
        };
        let namespace = if schema.schema_name.is_empty() {
            "public"
        } else {
            &schema.schema_name
        };
        if schema.partitioning.is_some()
            || schema.partition_of.is_some()
            || schema.unlogged
            || schema.of_type.is_some()
            || crate::search_path::is_temp_schema(namespace)
            || !db.has_collection(&table)
        {
            return Err(unsupported_relation());
        }
        crate::citext::reject_indexes(&schema)?;
        if create_index.unique
            || create_index.predicate.is_some()
            || create_index.columns.is_empty()
            || !matches!(
                create_index.using,
                None | Some(sqlparser::ast::IndexType::BTree)
            )
            || !create_index.include.is_empty()
            || create_index.nulls_distinct.is_some()
            || !create_index.with.is_empty()
            || !create_index.index_options.is_empty()
            || !create_index.alter_options.is_empty()
        {
            return Err(unsupported_shape());
        }
        let name = create_index.name.as_ref().ok_or_else(unsupported_shape)?;
        if !matches!(object_name_parts(name).as_slice(), [name] if !name.is_empty() && name.len() <= 63)
        {
            return Err(unsupported_shape());
        }
        let index_name = index_relation_name(name)?;
        if self.require_index_target_namespace(
            namespace,
            &index_name,
            create_index.if_not_exists,
        )? {
            return Ok(None);
        }
        let fields = managed_index_fields(db, &schema, create_index)?;
        let index_oid = secondary_index_oid(namespace, &index_name);
        let table_oid = table_relation_oid(&schema);
        let backing = db
            .local_namespace_identity(&table)?
            .ok_or_else(unsupported_relation)?;
        let identity = PagedConcurrentSqlIndexIdentity {
            schema_name: namespace.to_string(),
            index_name: index_name.clone(),
            index_oid: u32::try_from(index_oid).map_err(|_| unsupported_shape())?,
            table_oid: u32::try_from(table_oid).map_err(|_| unsupported_relation())?,
        };
        let definition = IndexDefinition {
            name: sql_index_storage_name(namespace, &index_name),
            collection: table.clone(),
            fields,
            unique: false,
            kind: IndexKind::BTree,
            predicate: None,
            exclusion: None,
            nulls_not_distinct: false,
        };

        self.cancellation.check()?;
        let current = load_schema(self.db_ref(), &table)?.ok_or_else(unsupported_relation)?;
        if table_relation_oid(&current) != table_oid
            || current.schema_name != schema.schema_name
            || current.owner != schema.owner
            || self.db_ref().local_namespace_identity(&table)? != Some(backing)
        {
            return Err(SqlError::InvalidSql(
                "relation identity changed before managed index reservation".into(),
            ));
        }
        require_unused_relation_oid(self.db_ref(), index_oid)?;
        // Core captures the same backing identity in its reservation. The
        // exclusive database borrow spans both observations and publication.
        self.db_mut()?
            .reserve_paged_concurrent_sql_index(definition, identity)
            .map(Some)
            .map_err(SqlError::from)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use bicdb_core::{DbConfig, StorageMode};

    fn parse_create_index(sql: &str) -> CreateIndex {
        let mut statements = Parser::parse_sql(&PostgreSqlDialect {}, sql).unwrap();
        assert_eq!(statements.len(), 1, "{sql}");
        let Statement::CreateIndex(index) = statements.pop().unwrap() else {
            panic!("expected CREATE INDEX: {sql}");
        };
        index
    }

    fn paged(root: &std::path::Path) -> BicDb {
        BicDb::open_with_config(
            root,
            DbConfig::default()
                .with_storage_mode(StorageMode::ServerPaged)
                .with_fsync(true),
        )
        .unwrap()
    }

    #[test]
    fn privately_reserves_exact_index_for_first_search_path_relation() {
        let root = tempfile::tempdir().unwrap();
        let mut db = paged(root.path());
        {
            let mut sql = SqlSession::new(&mut db);
            for statement in [
                "CREATE SCHEMA earlier",
                "CREATE TABLE items (k text, label text)",
                "CREATE TABLE earlier.items (k integer, label text)",
                "CREATE INDEX ordinary_before ON earlier.items (k, label)",
            ] {
                sql.execute(statement).unwrap();
            }
        }
        db.activate_local_namespace_identity_v1().unwrap();
        let table = relation_name_from_parts(&["earlier".into(), "items".into()]).unwrap();
        let expected_oid = table_relation_oid(&load_schema(&db, &table).unwrap().unwrap());
        let index_name = "Reserved Index";
        let sql_text = r#"CREATE INDEX CONCURRENTLY "Reserved Index" ON items USING btree (k int4_ops, label)"#;
        {
            let mut sql = SqlSession::new(&mut db);
            sql.execute("SET search_path = earlier, public").unwrap();
            assert!(
                sql.execute(sql_text).is_err(),
                "ordinary dispatch must stay off"
            );
            assert!(sql
                .prepare_managed_concurrent_create_index(&parse_create_index(sql_text))
                .unwrap()
                .is_some());
            let skip = parse_create_index(
                r#"CREATE INDEX CONCURRENTLY IF NOT EXISTS "Reserved Index" ON items (k)"#,
            );
            assert!(sql
                .prepare_managed_concurrent_create_index(&skip)
                .unwrap()
                .is_none());
        }
        let exact = crate::schema_meta::resolve_concurrent_sql_index(&db, "earlier", index_name)
            .unwrap()
            .unwrap();
        assert_eq!(exact.identity.index_name, index_name);
        assert_eq!(i64::from(exact.identity.table_oid), expected_oid);
        assert_eq!(
            i64::from(exact.identity.index_oid),
            secondary_index_oid("earlier", index_name)
        );
        assert_eq!(exact.definition.collection, table);
        assert_eq!(
            exact.definition.name,
            sql_index_storage_name("earlier", index_name)
        );
        let ordinary = db
            .index_definitions()
            .into_iter()
            .find(|index| index.name == "ordinary_before")
            .unwrap();
        assert_eq!(exact.definition.fields, ordinary.fields);
        assert!(exact.state.live && !exact.state.ready && !exact.state.valid);
        assert!(
            crate::schema_meta::resolve_concurrent_sql_index(&db, "public", index_name)
                .unwrap()
                .is_none()
        );
        assert!(load_schema(&db, &table)
            .unwrap()
            .unwrap()
            .indexes
            .iter()
            .all(|index| index.name == "ordinary_before"));
    }

    #[test]
    fn rejects_unauthorized_identityless_and_unrepresented_targets_before_reserving() {
        let root = tempfile::tempdir().unwrap();
        let mut db = paged(root.path());
        let candidate = parse_create_index("CREATE INDEX CONCURRENTLY held ON items (k)");
        {
            let mut sql = SqlSession::new(&mut db);
            for statement in [
                r#"CREATE TABLE items (k integer, label text, sorted text COLLATE "C")"#,
                "CREATE TABLE occupied (k integer)",
                "CREATE ROLE outsider",
            ] {
                sql.execute(statement).unwrap();
            }
            let error = sql
                .prepare_managed_concurrent_create_index(&candidate)
                .unwrap_err();
            assert_eq!(error.sqlstate(), "0A000", "{error}");
        }
        db.activate_local_namespace_identity_v1().unwrap();
        let mut sql = SqlSession::new(&mut db);
        sql.execute("SET ROLE outsider").unwrap();
        let error = sql
            .prepare_managed_concurrent_create_index(&candidate)
            .unwrap_err();
        assert_eq!(error.sqlstate(), "42501", "{error}");
        sql.execute("RESET ROLE").unwrap();
        sql.execute("BEGIN").unwrap();
        let error = sql
            .prepare_managed_concurrent_create_index(&candidate)
            .unwrap_err();
        assert_eq!(error.sqlstate(), "25001", "{error}");
        sql.execute("ROLLBACK").unwrap();
        for (statement, sqlstate) in [
            ("CREATE INDEX CONCURRENTLY occupied ON items (k)", "42P07"),
            ("CREATE INDEX CONCURRENTLY held ON items (missing)", "42703"),
            (
                "CREATE INDEX CONCURRENTLY held ON items (k text_ops)",
                "42804",
            ),
            (
                "CREATE INDEX CONCURRENTLY held ON items (k fake_ops)",
                "42704",
            ),
            ("CREATE INDEX CONCURRENTLY held ON items (k DESC)", "0A000"),
            ("CREATE INDEX CONCURRENTLY held ON items (sorted)", "0A000"),
            (
                "CREATE INDEX CONCURRENTLY held ON items (label text_pattern_ops)",
                "0A000",
            ),
            (
                "CREATE INDEX CONCURRENTLY held ON items (lower(label))",
                "0A000",
            ),
            (
                "CREATE INDEX CONCURRENTLY held ON items (k) INCLUDE (label)",
                "0A000",
            ),
            (
                "CREATE INDEX CONCURRENTLY held ON items (k) WHERE k > 0",
                "0A000",
            ),
            (
                "CREATE UNIQUE INDEX CONCURRENTLY held ON items (k)",
                "0A000",
            ),
        ] {
            let error = sql
                .prepare_managed_concurrent_create_index(&parse_create_index(statement))
                .unwrap_err();
            assert_eq!(error.sqlstate(), sqlstate, "{statement}: {error}");
            assert!(sql
                .db_ref()
                .paged_concurrent_sql_index_oids()
                .unwrap()
                .is_empty());
        }
    }
}
