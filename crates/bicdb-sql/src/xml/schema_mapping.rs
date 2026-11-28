//! XML Schema annotations for PostgreSQL SQL/XML query results.
use std::collections::BTreeSet;
use std::fmt::Write as _;

use super::map_sql_identifier_to_xml_name as xml_name;
use crate::{PgTypeModifier, UserTypeColumnSchema, UserTypeKind};

pub(crate) enum XmlSchemaType {
    Builtin(String),
    Authored {
        schema: String,
        name: String,
        restriction: Option<(Box<XmlSchemaType>, Option<PgTypeModifier>)>,
    },
}

impl XmlSchemaType {
    pub(crate) fn from_catalog_name(schema: String, name: String) -> Self {
        if schema == "pg_catalog" {
            Self::Builtin(name)
        } else {
            Self::Authored {
                schema,
                name,
                restriction: None,
            }
        }
    }

    pub(crate) fn from_authored(column: &UserTypeColumnSchema) -> Self {
        let mut name = if matches!(
            column.kind,
            UserTypeKind::Composite {
                relation_oid: 0,
                ..
            }
        ) {
            crate::catalog_rows::catalog_display_name(&column.name)
        } else {
            column.name.clone()
        };
        let mut restriction = None;
        if column.array {
            name.insert(0, '_');
        } else if let UserTypeKind::Domain {
            base_type,
            base_user_type,
            type_modifier,
            ..
        } = &column.kind
        {
            let base = base_user_type
                .as_deref()
                .map_or_else(|| Self::Builtin(base_type.clone()), Self::from_authored);
            restriction = Some(match base {
                Self::Authored {
                    restriction: Some(restriction),
                    ..
                } => restriction,
                _ => (Box::new(base), type_modifier.clone()),
            });
        }

        Self::Authored {
            schema: column.schema_name.clone(),
            name,
            restriction,
        }
    }

    fn definition(&self, database: &str, binary_hex: bool) -> (String, String) {
        let (schema, name, restriction) = match self {
            Self::Builtin(pg_type) => return type_definition(pg_type, database, binary_hex),
            Self::Authored {
                schema,
                name,
                restriction,
            } => (schema, name, restriction),
        };
        let prefix = if restriction.is_some() {
            "Domain"
        } else {
            "UDT"
        };
        let name = format!(
            "{prefix}.{}.{}.{}",
            qualified_component(database),
            qualified_component(schema),
            qualified_component(name),
        );
        let body = restriction
            .as_ref()
            .map_or_else(String::new, |(base, modifier)| {
                let (mut base_name, _) = base.definition(database, binary_hex);
                match (base_name.as_str(), modifier) {
                    ("VARCHAR" | "CHAR", Some(PgTypeModifier::Character { length })) => {
                        write!(base_name, "_{length}").unwrap();
                    }
                    ("NUMERIC", Some(PgTypeModifier::Numeric { precision, scale })) => {
                        // PostgreSQL's XSD spelling reads the unsigned encoded scale.
                        let encoded_scale = i32::from(*scale) & 0x7ff;
                        write!(base_name, "_{precision}_{encoded_scale}").unwrap();
                    }
                    (
                        "TIME" | "TIME_WTZ" | "TIMESTAMP" | "TIMESTAMP_WTZ",
                        Some(PgTypeModifier::Temporal { precision }),
                    ) => {
                        write!(base_name, "_{precision}").unwrap();
                    }
                    _ => {}
                }
                format!("  <xsd:restriction base=\"{base_name}\"/>\n")
            });
        let definition = format!("<xsd:simpleType name=\"{name}\">\n{body}</xsd:simpleType>\n\n");
        (name, definition)
    }
}

pub(crate) fn query_schema(
    columns: &[(String, XmlSchemaType)],
    database: &str,
    relation: Option<(&str, &str)>,
    namespace: &str,
    nulls: bool,
    forest: bool,
    binary_hex: bool,
) -> String {
    let mut output = start_schema(namespace);
    let mut types = Vec::with_capacity(columns.len());
    add_column_types(
        &mut output,
        columns.iter().map(|(_, pg_type)| pg_type),
        database,
        binary_hex,
        |name| {
            types.push(name);
        },
    );

    let suffix = relation.map_or_else(String::new, |(schema, relation)| {
        format!(
            ".{}.{}.{}",
            qualified_component(database),
            qualified_component(schema),
            qualified_component(relation),
        )
    });
    let row_type = format!("RowType{suffix}");
    write!(
        output,
        "<xsd:complexType name=\"{row_type}\">\n  <xsd:sequence>\n"
    )
    .unwrap();
    let optional = if nulls {
        "nillable=\"true\""
    } else {
        "minOccurs=\"0\""
    };
    for ((column, _), kind) in columns.iter().zip(types) {
        let column = xml_name(column, true);
        writeln!(
            output,
            "    <xsd:element name=\"{column}\" type=\"{kind}\" {optional}></xsd:element>"
        )
        .unwrap();
    }
    output.push_str("  </xsd:sequence>\n</xsd:complexType>\n\n");

    let element = relation.map_or_else(
        || {
            if forest {
                "row".to_string()
            } else {
                "table".to_string()
            }
        },
        |(_, name)| xml_name(name, true),
    );
    let element_type = if forest {
        row_type
    } else {
        let table_type = format!("TableType{suffix}");
        write!(
            output,
            concat!(
                "<xsd:complexType name=\"{0}\">\n",
                "  <xsd:sequence>\n",
                "    <xsd:element name=\"row\" type=\"{1}\" minOccurs=\"0\" maxOccurs=\"unbounded\"/>\n",
                "  </xsd:sequence>\n",
                "</xsd:complexType>\n\n",
            ),
            table_type, row_type,
        ).unwrap();
        table_type
    };
    write!(
        output,
        "<xsd:element name=\"{element}\" type=\"{element_type}\"/>\n\n"
    )
    .unwrap();
    output.push_str("</xsd:schema>");
    output
}

pub(crate) fn namespace_schema<'a>(
    tables: impl Iterator<Item = &'a str>,
    columns: impl Iterator<Item = &'a XmlSchemaType>,
    database: &str,
    schema: &str,
    namespace: &str,
    forest: bool,
    binary_hex: bool,
) -> String {
    let mut output = start_schema(namespace);
    add_column_types(&mut output, columns, database, binary_hex, drop);
    let database = qualified_component(database);
    let qualified_schema = qualified_component(schema);
    let child_type = if forest { "RowType" } else { "TableType" };
    append_container(
        &mut output,
        schema,
        &format!("SchemaType.{database}.{qualified_schema}"),
        forest,
        tables.map(|table| {
            let kind = format!(
                "{child_type}.{database}.{qualified_schema}.{}",
                qualified_component(table)
            );
            (table, kind)
        }),
    );
    output.push_str("</xsd:schema>");
    output
}

pub(crate) fn database_schema<'a>(
    schemas: impl Iterator<Item = &'a str>,
    columns: impl Iterator<Item = &'a XmlSchemaType>,
    database: &str,
    namespace: &str,
    binary_hex: bool,
) -> String {
    let mut output = start_schema(namespace);
    add_column_types(&mut output, columns, database, binary_hex, drop);
    let qualified_database = qualified_component(database);
    append_container(
        &mut output,
        database,
        &format!("CatalogType.{qualified_database}"),
        false,
        schemas.map(|schema| {
            let kind = format!(
                "SchemaType.{qualified_database}.{}",
                qualified_component(schema)
            );
            (schema, kind)
        }),
    );
    output.push_str("</xsd:schema>");
    output
}

fn start_schema(namespace: &str) -> String {
    let mut output =
        String::from("<xsd:schema\n    xmlns:xsd=\"http://www.w3.org/2001/XMLSchema\"");
    if !namespace.is_empty() {
        write!(
            output,
            "\n    targetNamespace=\"{namespace}\"\n    elementFormDefault=\"qualified\""
        )
        .unwrap();
    }
    output.push_str(">\n\n");
    output
}

fn add_column_types<'a>(
    output: &mut String,
    columns: impl Iterator<Item = &'a XmlSchemaType>,
    database: &str,
    binary_hex: bool,
    mut record_column: impl FnMut(String),
) {
    let mut definitions = BTreeSet::new();
    let mut domain_bases = Vec::new();
    for pg_type in columns {
        let (name, definition) = pg_type.definition(database, binary_hex);
        if definitions.insert(name.clone()) {
            output.push_str(&definition);
            if let XmlSchemaType::Authored {
                restriction: Some((base, _)),
                ..
            } = pg_type
            {
                domain_bases.push(base);
            }
        }
        record_column(name);
    }
    // PostgreSQL writes domain base types after the directly used column types.
    for base in domain_bases {
        let (name, definition) = base.definition(database, binary_hex);
        if definitions.insert(name) {
            output.push_str(&definition);
        }
    }
}

fn qualified_component(name: &str) -> String {
    xml_name(name, true).replace('.', "_x002E_")
}

fn append_container<'a>(
    output: &mut String,
    name: &str,
    kind: &str,
    repeating: bool,
    children: impl Iterator<Item = (&'a str, String)>,
) {
    let (compositor, count) = if repeating {
        ("sequence", " minOccurs=\"0\" maxOccurs=\"unbounded\"")
    } else {
        ("all", "")
    };
    writeln!(
        output,
        "<xsd:complexType name=\"{kind}\">\n  <xsd:{compositor}>"
    )
    .unwrap();
    for (child, child_type) in children {
        let child = xml_name(child, true);
        writeln!(
            output,
            "    <xsd:element name=\"{child}\" type=\"{child_type}\"{count}/>"
        )
        .unwrap();
    }
    let name = xml_name(name, true);
    write!(
        output,
        "  </xsd:{compositor}>\n</xsd:complexType>\n\n<xsd:element name=\"{name}\" type=\"{kind}\"/>\n\n"
    )
    .unwrap();
}

fn type_definition(pg_type: &str, database: &str, binary_hex: bool) -> (String, String) {
    if pg_type == "xml" {
        return (
            "XML".to_string(),
            concat!(
                "<xsd:complexType mixed=\"true\">\n",
                "  <xsd:sequence>\n",
                "    <xsd:any name=\"element\" minOccurs=\"0\" maxOccurs=\"unbounded\" processContents=\"skip\"/>\n",
                "  </xsd:sequence>\n",
                "</xsd:complexType>\n\n"
            )
            .to_string(),
        );
    }
    let bounded = |base: &str, min: i64, max: i64| {
        format!(
            "  <xsd:restriction base=\"xsd:{base}\">\n    <xsd:maxInclusive value=\"{max}\"/>\n    <xsd:minInclusive value=\"{min}\"/>\n  </xsd:restriction>\n"
        )
    };
    let scalar =
        |base: &str| format!("  <xsd:restriction base=\"xsd:{base}\"></xsd:restriction>\n");
    let restrict =
        |base: &str| format!("  <xsd:restriction base=\"xsd:{base}\">\n  </xsd:restriction>\n");
    let pattern = |base: &str, value: &str| {
        format!(
            "  <xsd:restriction base=\"xsd:{base}\">\n    <xsd:pattern value=\"{value}\"/>\n  </xsd:restriction>\n"
        )
    };
    const DATE: &str = r"\p{Nd}{4}-\p{Nd}{2}-\p{Nd}{2}";
    const TIME: &str = r"\p{Nd}{2}:\p{Nd}{2}:\p{Nd}{2}(.\p{Nd}+)?";
    const ZONE: &str = r"(\+|-)\p{Nd}{2}:\p{Nd}{2}";

    let (name, body) = match pg_type {
        "int2" | "smallint" => (
            "SMALLINT".into(),
            bounded("short", i64::from(i16::MIN), i64::from(i16::MAX)),
        ),
        "int4" | "integer" => (
            "INTEGER".into(),
            bounded("int", i64::from(i32::MIN), i64::from(i32::MAX)),
        ),
        "int8" | "bigint" => ("BIGINT".into(), bounded("long", i64::MIN, i64::MAX)),
        "numeric" => ("NUMERIC".into(), String::new()),
        "float4" | "real" => ("REAL".into(), scalar("float")),
        "float8" | "double precision" => ("DOUBLE".into(), scalar("double")),
        "varchar" => ("VARCHAR".into(), restrict("string")),
        "bpchar" => ("CHAR".into(), restrict("string")),
        "bool" | "boolean" => ("BOOLEAN".into(), scalar("boolean")),
        "date" => ("DATE".into(), pattern("date", DATE)),
        "time" => ("TIME".into(), pattern("time", TIME)),
        "timetz" => ("TIME_WTZ".into(), pattern("time", &format!("{TIME}{ZONE}"))),
        "timestamp" => (
            "TIMESTAMP".into(),
            pattern("dateTime", &format!("{DATE}T{TIME}")),
        ),
        "timestamptz" => (
            "TIMESTAMP_WTZ".into(),
            pattern("dateTime", &format!("{DATE}T{TIME}{ZONE}")),
        ),
        pg_type => {
            let body = match pg_type {
                "text" => restrict("string"),
                "bytea" => restrict(if binary_hex {
                    "hexBinary"
                } else {
                    "base64Binary"
                }),
                _ => String::new(),
            };
            (catalog_type_name(pg_type, database), body)
        }
    };
    let definition = format!("<xsd:simpleType name=\"{name}\">\n{body}</xsd:simpleType>\n\n");
    (name, definition)
}

fn catalog_type_name(pg_type: &str, database: &str) -> String {
    let element_type = pg_type.trim_end_matches("[]");
    let parts = crate::sql_identifier_parts(element_type).unwrap_or_default();
    let (schema, name) = match parts.as_slice() {
        [schema, name] => (schema.as_str(), name.as_str()),
        [name] => ("pg_catalog", name.as_str()),
        _ => ("pg_catalog", element_type),
    };
    let array_prefix = if pg_type == element_type { "" } else { "_" };
    format!(
        "UDT.{}.{}.{}",
        qualified_component(database),
        qualified_component(schema),
        qualified_component(&format!("{array_prefix}{name}"))
    )
}
