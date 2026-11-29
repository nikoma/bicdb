use bicdb_sql::SqlValue;

pub trait GeometryDisplay {
    fn with_geometry_display(self) -> Self;
}

impl GeometryDisplay for Vec<Vec<SqlValue>> {
    fn with_geometry_display(mut self) -> Self {
        for value in self.iter_mut().flatten() {
            if let SqlValue::PgGeometric(geometry) = value {
                *value = SqlValue::String(geometry.to_postgres_text());
            }
        }
        self
    }
}
