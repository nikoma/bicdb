use bicdb_core::{BicDb, Record};
use bicdb_sql::{render_oid_alias_value, SqlSession, SqlValue};

#[test]
fn new_builtin_copies_use_token_mappings_without_rewriting_legacy_copies() {
    let root = tempfile::tempdir().unwrap();
    let mut db = BicDb::open(root.path()).unwrap();
    let configurations = "__bicdb_pg_ts_configurations";
    db.create_collection(configurations).unwrap();
    // Old BicDB stores persisted the BicDB built-in English configuration OID.
    db.insert(
        configurations,
        Record::new("9876543").with_metadata(serde_json::json!({
            "oid": 9876543,
            "schema": "public",
            "name": "legacy_copy",
            "owner": "bicdb",
            "source_oid": 810102
        })),
    )
    .unwrap();
    {
        let mut sql = SqlSession::new(&mut db);
        sql.execute("CREATE TEXT SEARCH CONFIGURATION mapped_copy (COPY = pg_catalog.english)")
            .unwrap();
        sql.execute("CREATE TEXT SEARCH CONFIGURATION legacy_clone (COPY = legacy_copy)")
            .unwrap();
    }
    drop(db);

    let mut db = BicDb::open(root.path()).unwrap();
    let rows = SqlSession::new(&mut db)
        .execute(
            "SELECT to_tsvector('mapped_copy', 'covid19s running dogs')::text,
                    to_tsvector('legacy_copy', 'covid19s running dogs')::text,
                    to_tsvector('legacy_clone', 'covid19s running dogs')::text,
                    to_tsvector('pg_catalog.english', 'covid19s running dogs')::text",
        )
        .unwrap()
        .rows;
    assert_eq!(rows[0][0].to_cell(), "'covid19s':1 'dog':3 'run':2");
    for legacy in &rows[0][1..] {
        assert_eq!(legacy.to_cell(), "'covid19':1 'dog':3 'run':2");
    }
}

#[test]
fn text_search_dictionary_ownership_is_visible_and_rolls_back() {
    let root = tempfile::tempdir().unwrap();
    let mut db = BicDb::open(root.path()).unwrap();
    let mut sql = SqlSession::new(&mut db);
    sql.execute("CREATE ROLE dictionary_owner").unwrap();
    sql.execute("CREATE TEXT SEARCH DICTIONARY owned_words (TEMPLATE = simple)")
        .unwrap();
    let catalog =
        "SELECT pg_get_userbyid(dictowner) FROM pg_ts_dict WHERE dictname = 'owned_words'";
    let previous = sql.execute(catalog).unwrap().rows;
    assert_eq!(
        sql.execute("ALTER TEXT SEARCH DICTIONARY owned_words OWNER TO missing_dictionary_owner")
            .unwrap_err()
            .sqlstate(),
        "42704"
    );
    sql.execute("BEGIN").unwrap();
    sql.execute("ALTER TEXT SEARCH DICTIONARY owned_words OWNER TO dictionary_owner")
        .unwrap();
    assert_eq!(
        sql.execute(catalog).unwrap().rows[0][0].to_cell(),
        "dictionary_owner"
    );
    sql.execute("ROLLBACK").unwrap();
    assert_eq!(sql.execute(catalog).unwrap().rows, previous);
}

#[test]
fn synonym_dictionary_catalog_resolves_its_template_and_internal_hooks() {
    let root = tempfile::tempdir().unwrap();
    let mut db = BicDb::open(root.path()).unwrap();
    let mut sql = SqlSession::new(&mut db);
    sql.execute("CREATE TEXT SEARCH DICTIONARY catalog_syn (TEMPLATE = pg_catalog.synonym, SYNONYMS = synonym_sample)")
        .unwrap();

    let rows = sql
        .execute("SELECT dicttemplate FROM pg_catalog.pg_ts_dict WHERE dictname = 'catalog_syn'")
        .unwrap()
        .rows;
    assert_eq!(rows, vec![vec![SqlValue::Int(3730)]]);

    let rows = sql
        .execute(
            "SELECT oid, tmplnamespace, tmplinit::oid, tmpllexize::oid,
                    tmplinit::text, tmpllexize::text
             FROM pg_catalog.pg_ts_template WHERE tmplname = 'synonym'",
        )
        .unwrap()
        .rows;
    assert_eq!(rows.len(), 1);
    assert_eq!(
        rows[0].iter().map(SqlValue::to_cell).collect::<Vec<_>>(),
        [
            "3730",
            "11",
            "3728",
            "3729",
            "dsynonym_init",
            "dsynonym_lexize"
        ],
    );

    let rows = sql
        .execute(
            "SELECT oid, pronamespace, prolang, pronargs, prorettype, proargtypes::text
             FROM pg_catalog.pg_proc WHERE oid IN (3728, 3729) ORDER BY oid",
        )
        .unwrap()
        .rows;
    assert_eq!(
        rows.iter()
            .map(|row| row.iter().map(SqlValue::to_cell).collect::<Vec<_>>())
            .collect::<Vec<_>>(),
        [
            ["3728", "11", "12", "1", "2281", "2281"],
            ["3729", "11", "12", "4", "2281", "2281 2281 2281 2281"],
        ],
    );

    let rows = sql
        .execute(
            "SELECT 'pg_catalog.dsynonym_init(internal)'::regprocedure::oid,
                    'pg_catalog.dsynonym_lexize(internal,internal,internal,internal)'::regprocedure::oid",
        )
        .unwrap()
        .rows;
    assert_eq!(rows, vec![vec![SqlValue::Int(3728), SqlValue::Int(3729)]]);
}

#[test]
fn synonym_dictionary_preserves_prefixes_in_queries_and_survives_reopen() {
    let root = tempfile::tempdir().unwrap();
    let mut db = BicDb::open(root.path()).unwrap();
    {
        let mut sql = SqlSession::new(&mut db);
        assert_eq!(
            sql.execute(
                "CREATE TEXT SEARCH DICTIONARY rejected (TEMPLATE = synonym, SYNONYMS = '../x')"
            )
            .unwrap_err()
            .sqlstate(),
            "22023"
        );
        sql.execute("CREATE TEXT SEARCH DICTIONARY syn_words (TEMPLATE = synonym, SYNONYMS = synonym_sample)")
            .unwrap();
        sql.execute("CREATE TEXT SEARCH CONFIGURATION syn_config (PARSER = pg_catalog.default)")
            .unwrap();
        sql.execute("ALTER TEXT SEARCH CONFIGURATION syn_config ADD MAPPING FOR asciiword WITH syn_words, simple")
            .unwrap();
    }
    db.require_sql_text_search_synonym_v1().unwrap();
    drop(db);

    let mut db = BicDb::open(root.path()).unwrap();
    let mut sql = SqlSession::new(&mut db);
    let result = sql.execute(
        "SELECT ts_lexize('syn_words', 'indices')::text, ts_lexize('syn_words', 'absent') IS NULL,
                to_tsvector('syn_config', 'indices PostgreSQL absent')::text,
                plainto_tsquery('syn_config', 'indices absent')::text,
                to_tsquery('syn_config', 'indices:A & absent')::text,
                phraseto_tsquery('syn_config', 'indices absent')::text,
                websearch_to_tsquery('syn_config', 'indices absent')::text",
    ).unwrap();
    assert_eq!(
        result.rows[0]
            .iter()
            .map(SqlValue::to_cell)
            .collect::<Vec<_>>(),
        [
            "{index}",
            "true",
            "'absent':3 'index':1 'pgsql':2",
            "'index':* & 'absent'",
            "'index':*A & 'absent'",
            "'index':* <-> 'absent'",
            "'index':* & 'absent'"
        ],
    );
    sql.execute("ALTER TEXT SEARCH DICTIONARY syn_words (CASESENSITIVE = true)")
        .unwrap();
    let result = sql
        .execute(
            "SELECT ts_lexize('syn_words', 'PostgreSQL') IS NULL,
                ts_lexize('syn_words', 'postgresql')::text",
        )
        .unwrap();
    assert_eq!(
        result.rows[0]
            .iter()
            .map(SqlValue::to_cell)
            .collect::<Vec<_>>(),
        ["true", "{pgsql}"],
    );
}

#[test]
fn legacy_ispell_direct_lexize_matches_postgres_compounds_after_reopen() {
    let root = tempfile::tempdir().unwrap();
    {
        let mut db = BicDb::open(root.path()).unwrap();
        let mut sql = SqlSession::new(&mut db);
        sql.execute(
            "CREATE TEXT SEARCH DICTIONARY ispell (
                Template=ispell, DictFile=ispell_sample, AffFile=ispell_sample
            )",
        )
        .unwrap();
        sql.execute("CREATE TEXT SEARCH CONFIGURATION ispell_tst (COPY=english)")
            .unwrap();
        for statement in [
            "ALTER TEXT SEARCH CONFIGURATION ispell_tst ALTER MAPPING FOR asciiword WITH ispell, english_stem",
            "ALTER TEXT SEARCH CONFIGURATION ispell_tst ALTER MAPPING REPLACE english_stem WITH ispell",
        ] {
            assert_eq!(sql.execute(statement).unwrap_err().sqlstate(), "0A000");
        }
        assert_eq!(
            sql.execute(
                "CREATE TEXT SEARCH DICTIONARY unavailable (
                    Template=ispell, DictFile=ispell_sample, AffFile=missing_ispell_affixes
                )"
            )
            .unwrap_err()
            .sqlstate(),
            "F0000"
        );
        db.require_sql_text_search_ispell_v1().unwrap();
        assert!(db.require_sql_text_search_hunspell_default_v1().is_err());
    }

    let mut db = BicDb::open(root.path()).unwrap();
    let mut sql = SqlSession::new(&mut db);
    // Original PostgreSQL REL_18_4 tsdicts.sql legacy dictionary block.
    for (word, expected) in [
        ("skies", Some("{sky}")),
        ("bookings", Some("{booking,book}")),
        ("booking", Some("{booking,book}")),
        ("foot", Some("{foot}")),
        ("foots", Some("{foot}")),
        ("rebookings", Some("{booking,book}")),
        ("rebooking", Some("{booking,book}")),
        ("rebook", None),
        ("unbookings", Some("{book}")),
        ("unbooking", Some("{book}")),
        ("unbook", Some("{book}")),
        ("footklubber", Some("{foot,klubber}")),
        (
            "footballklubber",
            Some("{footballklubber,foot,ball,klubber,football,klubber}"),
        ),
        ("ballyklubber", Some("{ball,klubber}")),
        ("footballyklubber", Some("{foot,ball,klubber}")),
        ("SKIES", Some("{sky}")),
        ("bally", None),
        ("", None),
    ] {
        let rows = sql
            .execute(&format!("SELECT ts_lexize('ispell', '{word}')::text"))
            .unwrap()
            .rows;
        if let Some(expected) = expected {
            assert_eq!(rows[0][0].to_cell(), expected, "{word}");
        } else {
            assert_eq!(rows[0][0], SqlValue::Null, "{word}");
        }
    }
    let rows = sql
        .execute(
            "SELECT oid, tmplinit::oid, tmpllexize::oid
             FROM pg_catalog.pg_ts_template WHERE tmplname = 'ispell'",
        )
        .unwrap()
        .rows;
    assert_eq!(
        rows,
        vec![vec![
            SqlValue::Int(3733),
            SqlValue::Int(3731),
            SqlValue::Int(3732),
        ]]
    );
    let rows = sql
        .execute("SELECT ts_lexize('ispell', NULL::text), ts_lexize(NULL::regdictionary, 'book')")
        .unwrap()
        .rows;
    assert_eq!(rows, vec![vec![SqlValue::Null, SqlValue::Null]]);
}

#[test]
fn default_hunspell_direct_lexize_matches_postgres_after_reopen() {
    let root = tempfile::tempdir().unwrap();
    {
        let mut db = BicDb::open(root.path()).unwrap();
        let mut sql = SqlSession::new(&mut db);
        sql.execute(
            "CREATE TEXT SEARCH DICTIONARY hunspell (
                Template=ispell, DictFile=ispell_sample, AffFile=hunspell_sample
            )",
        )
        .unwrap();
        sql.execute("CREATE TEXT SEARCH CONFIGURATION hunspell_tst (COPY=english)")
            .unwrap();
        assert_eq!(
            sql.execute(
                "ALTER TEXT SEARCH CONFIGURATION hunspell_tst ALTER MAPPING
                 FOR asciiword WITH hunspell, english_stem",
            )
            .unwrap_err()
            .sqlstate(),
            "0A000"
        );
        db.require_sql_text_search_ispell_v1().unwrap();
        db.require_sql_text_search_hunspell_default_v1().unwrap();
    }

    let mut db = BicDb::open(root.path()).unwrap();
    let mut sql = SqlSession::new(&mut db);
    // PostgreSQL 18.4 tsdicts.sql's original default-flag Hunspell block.
    for (word, expected) in [
        ("skies", Some("{sky}")),
        ("bookings", Some("{booking,book}")),
        ("booking", Some("{booking,book}")),
        ("foot", Some("{foot}")),
        ("foots", Some("{foot}")),
        ("rebookings", Some("{booking,book}")),
        ("rebooking", Some("{booking,book}")),
        ("rebook", None),
        ("unbookings", Some("{book}")),
        ("unbooking", Some("{book}")),
        ("unbook", Some("{book}")),
        ("footklubber", Some("{foot,klubber}")),
        (
            "footballklubber",
            Some("{footballklubber,foot,ball,klubber,football,klubber}"),
        ),
        ("ballyklubber", Some("{ball,klubber}")),
        ("footballyklubber", Some("{foot,ball,klubber}")),
    ] {
        let rows = sql
            .execute(&format!("SELECT ts_lexize('hunspell', '{word}')::text"))
            .unwrap()
            .rows;
        if let Some(expected) = expected {
            assert_eq!(rows[0][0].to_cell(), expected, "{word}");
        } else {
            assert_eq!(rows[0][0], SqlValue::Null, "{word}");
        }
    }
}

#[test]
fn copied_text_search_configurations_keep_their_oid_and_lexemes_after_reopen() {
    let root = tempfile::tempdir().unwrap();
    let values = {
        let mut db = BicDb::open(root.path()).unwrap();
        let mut session = SqlSession::new(&mut db);
        session
            .execute(
                "CREATE SCHEMA search_copy;
                 CREATE TEXT SEARCH CONFIGURATION search_copy.\"English Copy\" (COPY = pg_catalog.english);
                 CREATE TABLE stored_configuration (id int PRIMARY KEY, cfg regconfig);
                 INSERT INTO stored_configuration VALUES (1, 'search_copy.\"English Copy\"');
                 ALTER TEXT SEARCH CONFIGURATION search_copy.\"English Copy\" RENAME TO \"Renamed\";",
            )
            .unwrap();
        session
            .execute(
                "SELECT cfg, to_tsvector(cfg, 'running and foxes')::text FROM stored_configuration",
            )
            .unwrap()
            .rows
    };

    let mut db = BicDb::open(root.path()).unwrap();
    assert_eq!(
        render_oid_alias_value(&db, "regconfig", &values[0][0]).unwrap(),
        "search_copy.\"Renamed\""
    );
    let mut session = SqlSession::new(&mut db);
    assert_eq!(
        session
            .execute(
                "SELECT cfg, to_tsvector(cfg, 'running and foxes')::text FROM stored_configuration"
            )
            .unwrap()
            .rows,
        values
    );
    assert_eq!(values[0][1], SqlValue::String("'fox':3 'run':1".into()));
}

#[test]
fn authored_text_search_objects_follow_search_path_and_savepoints() {
    let root = tempfile::tempdir().unwrap();
    let mut db = BicDb::open(root.path()).unwrap();
    let mut session = SqlSession::new(&mut db);
    session
        .execute(
            "CREATE SCHEMA search_copy;
         CREATE TEXT SEARCH CONFIGURATION search_copy.english (COPY = pg_catalog.simple);
         SET search_path TO search_copy, pg_catalog, public;
         SET default_text_search_config TO 'english';",
        )
        .unwrap();

    let rows = session
        .execute(
            "SELECT to_tsvector('running and foxes')::text,
           to_tsvector('english'::regconfig, 'running and foxes')::text,
           to_tsvector('pg_catalog.english'::regconfig, 'running and foxes')::text",
        )
        .unwrap()
        .rows;
    assert_eq!(
        rows,
        vec![vec![
            SqlValue::String("'and':2 'foxes':3 'running':1".into()),
            SqlValue::String("'and':2 'foxes':3 'running':1".into()),
            SqlValue::String("'fox':3 'run':1".into()),
        ]]
    );
    assert_eq!(
        session
            .execute("SHOW default_text_search_config")
            .unwrap()
            .rows,
        vec![vec![SqlValue::String("search_copy.english".into())]]
    );

    session.execute("BEGIN").unwrap();
    session.execute("SAVEPOINT text_search_savepoint").unwrap();
    session
        .execute("ALTER TEXT SEARCH CONFIGURATION search_copy.english RENAME TO temporary_name")
        .unwrap();
    assert_eq!(
        session
            .execute("SELECT count(*) FROM pg_ts_config WHERE cfgname = 'temporary_name'")
            .unwrap()
            .rows,
        vec![vec![SqlValue::Int(1)]]
    );
    session
        .execute("ROLLBACK TO SAVEPOINT text_search_savepoint")
        .unwrap();
    assert_eq!(
        session
            .execute("SELECT count(*) FROM pg_ts_config WHERE cfgname = 'temporary_name'")
            .unwrap()
            .rows,
        vec![vec![SqlValue::Int(0)]]
    );
    session.execute("COMMIT").unwrap();

    let error = session.execute("DROP SCHEMA search_copy").unwrap_err();
    assert_eq!(error.sqlstate(), "2BP01");
    session.execute("DROP SCHEMA search_copy CASCADE").unwrap();
    assert_eq!(
        session
            .execute("SELECT count(*) FROM pg_ts_config WHERE cfgname = 'english'")
            .unwrap()
            .rows,
        vec![vec![SqlValue::Int(1)]]
    );
}

#[test]
fn authored_mappings_distinguish_unmapped_tokens_from_stop_words_and_copy_the_definition() {
    let root = tempfile::tempdir().unwrap();
    let mut db = BicDb::open(root.path()).unwrap();
    let mut sql = SqlSession::new(&mut db);
    sql.execute("CREATE TEXT SEARCH CONFIGURATION authored_terms (PARSER = pg_catalog.default)")
        .unwrap();
    assert_eq!(
        sql.execute("SELECT to_tsvector('authored_terms', 'running foxes')::text")
            .unwrap()
            .rows,
        vec![vec![SqlValue::String(String::new())]]
    );
    sql.execute(
        "ALTER TEXT SEARCH CONFIGURATION authored_terms ADD MAPPING FOR asciiword WITH english_stem;
         CREATE TEXT SEARCH CONFIGURATION copied_terms (COPY = authored_terms);
         ALTER TEXT SEARCH CONFIGURATION authored_terms ALTER MAPPING FOR word WITH pg_catalog.simple;
         ALTER TEXT SEARCH CONFIGURATION authored_terms ALTER MAPPING REPLACE english_stem WITH simple;",
    ).unwrap();
    let result = sql
        .execute(
            "SELECT to_tsvector('authored_terms', 'running 42 the foxes café')::text,
                to_tsvector('copied_terms', 'running 42 the foxes café')::text,
                phraseto_tsquery('copied_terms', 'running 42 the foxes café')::text",
        )
        .unwrap();
    assert_eq!(
        result.rows,
        vec![vec![
            SqlValue::String("'café':4 'foxes':3 'running':1 'the':2".into()),
            SqlValue::String("'fox':3 'run':1".into()),
            SqlValue::String("'run' <2> 'fox'".into()),
        ]]
    );

    sql.execute("BEGIN").unwrap();
    sql.execute("SAVEPOINT before_drop").unwrap();
    sql.execute("ALTER TEXT SEARCH CONFIGURATION authored_terms DROP MAPPING FOR word, asciiword")
        .unwrap();
    assert_eq!(
        sql.execute("SELECT to_tsvector('authored_terms', 'running café')::text")
            .unwrap()
            .rows,
        vec![vec![SqlValue::String(String::new())]]
    );
    sql.execute("ROLLBACK TO SAVEPOINT before_drop").unwrap();
    sql.execute("COMMIT").unwrap();
    assert_eq!(
        sql.execute("SELECT to_tsvector('authored_terms', 'running café')::text")
            .unwrap()
            .rows,
        vec![vec![SqlValue::String("'café':2 'running':1".into())]]
    );

    let error = sql.execute(
        "ALTER TEXT SEARCH CONFIGURATION authored_terms ADD MAPPING FOR asciiword WITH english_stem",
    ).unwrap_err();
    assert_eq!(error.sqlstate(), "23505");
}

#[test]
fn authored_configuration_names_obey_schema_usage() {
    let root = tempfile::tempdir().unwrap();
    let mut db = BicDb::open(root.path()).unwrap();
    let mut sql = SqlSession::new(&mut db);
    sql.execute(
        "CREATE ROLE config_reader;
         CREATE SCHEMA search_private;
         CREATE TEXT SEARCH CONFIGURATION search_private.secret (COPY = pg_catalog.english);
         SET ROLE config_reader;
         SET search_path TO search_private, public;",
    )
    .unwrap();

    for (query, state) in [
        ("SELECT 'search_private.secret'::regconfig", "42501"),
        (
            "SELECT to_tsvector('search_private.secret','running')",
            "42501",
        ),
    ] {
        assert_eq!(sql.execute(query).unwrap_err().sqlstate(), state, "{query}");
    }
    let missing = sql.execute("SELECT 'secret'::regconfig").unwrap_err();
    assert_eq!(missing.sqlstate(), "42704");
    assert!(missing.fields().is_empty());
    assert_eq!(
        sql.execute(
            "SELECT oid::regconfig::text, to_tsvector(oid::regconfig,'running')::text
             FROM pg_ts_config WHERE cfgname = 'secret'"
        )
        .unwrap()
        .rows,
        vec![vec![
            SqlValue::String("search_private.secret".into()),
            SqlValue::String("'run':1".into()),
        ]]
    );

    sql.execute(
        "RESET ROLE;
         GRANT USAGE ON SCHEMA search_private TO config_reader;
         SET ROLE config_reader;",
    )
    .unwrap();
    assert_eq!(
        sql.execute("SELECT 'secret'::regconfig::text")
            .unwrap()
            .rows,
        vec![vec![SqlValue::String("secret".into())]]
    );
}

#[test]
fn authored_dictionaries_run_in_mapping_order_and_track_dependencies() {
    let root = tempfile::tempdir().unwrap();
    let mut db = BicDb::open(root.path()).unwrap();
    let mut sql = SqlSession::new(&mut db);
    sql.execute(
        "CREATE TEXT SEARCH DICTIONARY leading_dictionary (
             TEMPLATE = pg_catalog.simple, STOPWORDS = english, ACCEPT = false);
         CREATE TEXT SEARCH CONFIGURATION dictionary_terms (PARSER = default);
         ALTER TEXT SEARCH CONFIGURATION dictionary_terms
             ADD MAPPING FOR asciiword WITH leading_dictionary, english_stem;",
    )
    .unwrap();
    let initial = sql
        .execute(
            "SELECT ts_lexize('leading_dictionary','the')::text,
                ts_lexize('leading_dictionary','running') IS NULL,
                to_tsvector('dictionary_terms','running and foxes')::text",
        )
        .unwrap();
    assert_eq!(
        initial.rows,
        vec![vec![
            SqlValue::String("{}".into()),
            SqlValue::Bool(true),
            SqlValue::String("'fox':3 'run':1".into()),
        ]]
    );
    let error = sql
        .execute("DROP TEXT SEARCH DICTIONARY leading_dictionary")
        .unwrap_err();
    assert_eq!(error.sqlstate(), "2BP01");
    let error = sql
        .execute("ALTER TEXT SEARCH DICTIONARY leading_dictionary (ACCEPT = yes)")
        .unwrap_err();
    assert_eq!(error.sqlstate(), "42601");

    sql.execute("ALTER TEXT SEARCH DICTIONARY leading_dictionary (ACCEPT = true)")
        .unwrap();
    assert_eq!(
        sql.execute("SELECT to_tsvector('dictionary_terms','running and foxes')::text")
            .unwrap()
            .rows,
        vec![vec![SqlValue::String("'foxes':3 'running':1".into())]]
    );
    sql.execute("BEGIN").unwrap();
    sql.execute("DROP TEXT SEARCH DICTIONARY leading_dictionary CASCADE")
        .unwrap();
    assert_eq!(
        sql.execute("SELECT count(*) FROM pg_ts_config WHERE cfgname = 'dictionary_terms'")
            .unwrap()
            .rows,
        vec![vec![SqlValue::Int(0)]]
    );
    sql.execute("ROLLBACK").unwrap();
    let restored = sql
        .execute(
            "SELECT 'leading_dictionary'::regdictionary::text,
                to_tsvector('dictionary_terms','running and foxes')::text",
        )
        .unwrap();
    assert_eq!(
        restored.rows,
        vec![vec![
            SqlValue::String("leading_dictionary".into()),
            SqlValue::String("'foxes':3 'running':1".into()),
        ]]
    );
}
