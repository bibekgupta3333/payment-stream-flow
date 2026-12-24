-- Local only. The Trino JDBC catalog holds a pointer, never a copy of gold.
CREATE TABLE IF NOT EXISTS iceberg_tables (
    catalog_name varchar, table_namespace varchar, table_name varchar,
    metadata_location varchar, previous_metadata_location varchar, iceberg_type varchar,
    PRIMARY KEY (catalog_name, table_namespace, table_name)
);
CREATE TABLE IF NOT EXISTS iceberg_namespace_properties (
    catalog_name varchar, namespace varchar, property_key varchar, property_value varchar,
    PRIMARY KEY (catalog_name, namespace, property_key)
);
INSERT INTO iceberg_tables VALUES ('lake', 'payments', 'gold', :'metadata', NULL, 'TABLE')
ON CONFLICT (catalog_name, table_namespace, table_name)
DO UPDATE SET metadata_location = excluded.metadata_location;
