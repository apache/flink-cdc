/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *      http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.flink.cdc.connectors.postgres.utils;

import org.apache.flink.cdc.common.event.TableId;
import org.apache.flink.cdc.common.schema.Column;
import org.apache.flink.cdc.common.schema.Schema;
import org.apache.flink.cdc.connectors.postgres.source.PostgresDialect;
import org.apache.flink.cdc.connectors.postgres.source.config.PostgresSourceConfig;

import io.debezium.connector.postgresql.PostgresConnectorConfig;
import io.debezium.connector.postgresql.PostgresObjectUtils;
import io.debezium.connector.postgresql.PostgresSchema;
import io.debezium.connector.postgresql.PostgresTopicSelector;
import io.debezium.connector.postgresql.PostgresValueConverter;
import io.debezium.connector.postgresql.TypeRegistry;
import io.debezium.connector.postgresql.connection.PostgresConnection;
import io.debezium.connector.postgresql.connection.ServerInfo.ReplicaIdentity;
import io.debezium.jdbc.JdbcConnection;
import io.debezium.relational.Table;
import io.debezium.relational.Tables;
import io.debezium.schema.TopicSelector;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.annotation.Nullable;

import java.sql.SQLException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.stream.Collectors;

import static io.debezium.connector.postgresql.PostgresObjectUtils.newPostgresValueConverterBuilder;

/** Utilities for converting from debezium {@link Table} types to {@link Schema}. */
public class PostgresSchemaUtils {

    private static final Logger LOG = LoggerFactory.getLogger(PostgresSchemaUtils.class);

    /** Cache for PostgresDialect. */
    private static final Map<String, PostgresDialect> dialectCache = new ConcurrentHashMap<>();

    public static List<String> listSchemas(PostgresSourceConfig sourceConfig, String namespace) {
        try (JdbcConnection jdbc = getPostgresDialect(sourceConfig).openJdbcConnection()) {
            return listSchemas(jdbc, namespace);
        } catch (SQLException e) {
            throw new RuntimeException("Error to list schemas: " + e.getMessage(), e);
        }
    }

    public static List<String> listNamespaces(PostgresSourceConfig sourceConfig) {
        try (JdbcConnection jdbc = getPostgresDialect(sourceConfig).openJdbcConnection()) {
            return listNamespaces(jdbc);
        } catch (SQLException e) {
            throw new RuntimeException("Error to list namespaces: " + e.getMessage(), e);
        }
    }

    public static List<TableId> listTables(
            PostgresSourceConfig sourceConfig, @Nullable String dbName) {
        try (PostgresConnection jdbc = getPostgresDialect(sourceConfig).openJdbcConnection()) {

            List<String> databases =
                    dbName != null
                            ? Collections.singletonList(dbName)
                            : Collections.singletonList(sourceConfig.getDatabaseList().get(0));

            List<TableId> tableIds = new ArrayList<>();
            for (String database : databases) {
                List<TableId> tableIdList =
                        jdbc.getAllTableIds(database).stream()
                                .map(PostgresSchemaUtils::toCdcTableId)
                                .collect(Collectors.toList());
                tableIds.addAll(tableIdList);
            }
            return tableIds;
        } catch (SQLException e) {
            throw new RuntimeException("Error to list databases: " + e.getMessage(), e);
        }
    }

    public static Schema getTableSchema(PostgresSourceConfig sourceConfig, TableId tableId) {
        try (PostgresConnection jdbc = getPostgresDialect(sourceConfig).openJdbcConnection()) {
            return getTableSchema(tableId, sourceConfig, jdbc);
        }
    }

    public static PostgresDialect getPostgresDialect(PostgresSourceConfig sourceConfig) {
        String key = sourceConfig.getJdbcUrl();
        return dialectCache.computeIfAbsent(key, k -> new PostgresDialect(sourceConfig));
    }

    public static List<String> listSchemas(JdbcConnection jdbc, String namespace)
            throws SQLException {
        LOG.info("Read list of available schemas");
        final List<String> schemaNames = new ArrayList<>();

        String querySql =
                String.format(
                        "SELECT SCHEMA_NAME FROM INFORMATION_SCHEMA.SCHEMATA WHERE CATALOG_NAME = %s",
                        quote(namespace));

        jdbc.query(
                querySql,
                rs -> {
                    while (rs.next()) {
                        schemaNames.add(rs.getString(1));
                    }
                });
        LOG.info("\t list of available schemas are: {}", schemaNames);
        return schemaNames;
    }

    public static List<String> listNamespaces(JdbcConnection jdbc) throws SQLException {
        LOG.info("Read list of available namespaces");
        final List<String> namespaceNames = new ArrayList<>();
        jdbc.query(
                "SELECT DATNAME FROM PG_DATABASE",
                rs -> {
                    while (rs.next()) {
                        namespaceNames.add(rs.getString(1));
                    }
                });
        LOG.info("\t list of available namespaces are: {}", namespaceNames);
        return namespaceNames;
    }

    public static String quote(String dbOrTableName) {
        return "\"" + dbOrTableName.replace("\"", "\"\"") + "\"";
    }

    public static Schema getTableSchema(
            TableId tableId, PostgresSourceConfig sourceConfig, PostgresConnection jdbc) {
        return getTableSchema(toDbzTableId(tableId), sourceConfig, jdbc);
    }

    public static Schema getTableSchema(
            io.debezium.relational.TableId tableId,
            PostgresSourceConfig sourceConfig,
            PostgresConnection jdbc) {
        Table tableSchema = newPostgresSchema(sourceConfig, jdbc).tableFor(tableId);
        return toSchema(tableSchema, sourceConfig.getDbzConnectorConfig(), jdbc.getTypeRegistry());
    }

    /** Fetches the schemas of the given tables with a single schema refresh. */
    public static Map<TableId, Schema> getTableSchemas(
            List<TableId> tableIds, PostgresSourceConfig sourceConfig, PostgresConnection jdbc) {
        PostgresSchema postgresSchema = newPostgresSchema(sourceConfig, jdbc);
        Map<TableId, Schema> schemas = new HashMap<>();
        for (TableId tableId : tableIds) {
            Table tableSchema = postgresSchema.tableFor(toDbzTableId(tableId));
            schemas.put(
                    tableId,
                    toSchema(
                            tableSchema,
                            sourceConfig.getDbzConnectorConfig(),
                            jdbc.getTypeRegistry()));
        }
        return schemas;
    }

    private static PostgresSchema newPostgresSchema(
            PostgresSourceConfig sourceConfig, PostgresConnection jdbc) {
        try {
            // refreshes the schemas of all captured tables
            TopicSelector<io.debezium.relational.TableId> topicSelector =
                    PostgresTopicSelector.create(sourceConfig.getDbzConnectorConfig());
            PostgresConnection.PostgresValueConverterBuilder valueConverterBuilder =
                    newPostgresValueConverterBuilder(sourceConfig.getDbzConnectorConfig());
            return PostgresObjectUtils.newSchema(
                    jdbc,
                    sourceConfig.getDbzConnectorConfig(),
                    jdbc.getTypeRegistry(),
                    topicSelector,
                    valueConverterBuilder.build(jdbc.getTypeRegistry()));
        } catch (SQLException e) {
            throw new RuntimeException("Failed to initialize PostgresReplicationConnection", e);
        }
    }

    public static Schema toSchema(
            Table table, PostgresConnectorConfig dbzConfig, TypeRegistry typeRegistry) {
        List<io.debezium.relational.Column> emittedColumns =
                emittedColumns(table.id(), table.columns(), dbzConfig, typeRegistry);
        Set<String> emittedColumnNames =
                emittedColumns.stream()
                        .map(io.debezium.relational.Column::name)
                        .collect(Collectors.toSet());
        List<String> filteredPrimaryKeys =
                table.primaryKeyColumnNames().stream()
                        .filter(primaryKey -> !emittedColumnNames.contains(primaryKey))
                        .collect(Collectors.toList());
        if (!filteredPrimaryKeys.isEmpty()) {
            throw new IllegalArgumentException(
                    String.format(
                            "The primary key columns %s of PostgreSQL table '%s' are filtered out by 'debezium.column.include.list' or 'debezium.column.exclude.list'. Primary key columns must be captured.",
                            filteredPrimaryKeys, table.id()));
        }
        List<Column> columns =
                emittedColumns.stream()
                        .map(column -> toColumn(column, dbzConfig, typeRegistry))
                        .collect(Collectors.toList());

        return Schema.newBuilder()
                .setColumns(columns)
                .primaryKey(table.primaryKeyColumnNames())
                .comment(table.comment())
                .build();
    }

    /**
     * Returns the columns that Debezium puts into the value of a change record, in table order.
     *
     * <p>Rows are deserialized from the Debezium record and read by position downstream, so the
     * schema sent downstream must list exactly these columns. Debezium leaves out the columns
     * rejected by the column filter (column.include.list / column.exclude.list), which are skipped
     * here as well. It also leaves out the columns it has no converter for; such a column fails
     * here unless it is filtered out, because dropping it silently would lose data.
     */
    public static List<io.debezium.relational.Column> emittedColumns(
            io.debezium.relational.TableId tableId,
            List<io.debezium.relational.Column> columns,
            PostgresConnectorConfig dbzConfig,
            TypeRegistry typeRegistry) {
        Tables.ColumnNameFilter columnFilter = dbzConfig.getColumnFilter();
        PostgresValueConverter valueConverter =
                newPostgresValueConverterBuilder(dbzConfig).build(typeRegistry);
        List<io.debezium.relational.Column> emittedColumns = new ArrayList<>();
        for (io.debezium.relational.Column column : columns) {
            if (columnFilter != null
                    && !columnFilter.matches(
                            tableId.catalog(), tableId.schema(), tableId.table(), column.name())) {
                continue;
            }
            // Same precedence as Debezium's TableSchemaBuilder: a custom converter wins.
            boolean emitted =
                    dbzConfig
                                    .customConverterRegistry()
                                    .registerConverterFor(tableId, column, null)
                                    .isPresent()
                            || valueConverter.schemaBuilder(column) != null;
            if (!emitted) {
                throw new UnsupportedOperationException(
                        String.format(
                                "Column '%s' of PostgreSQL table '%s' has type '%s', which cannot be captured. %s",
                                column.name(),
                                tableId,
                                column.typeName(),
                                excludeColumnHint(tableId, column.name())));
            }
            emittedColumns.add(column);
        }
        return emittedColumns;
    }

    public static String excludeColumnHint(
            io.debezium.relational.TableId tableId, String columnName) {
        return String.format(
                "To capture the other columns of the table, exclude this column with 'debezium.column.exclude.list' (e.g. '%s\\.%s\\.%s').",
                tableId.schema() == null ? "public" : tableId.schema(),
                tableId.table(),
                columnName);
    }

    public static String replicaIdentityHint(io.debezium.relational.TableId tableId) {
        String qualifiedTable =
                quote(tableId.schema() == null ? "public" : tableId.schema())
                        + "."
                        + quote(tableId.table());
        return "Please check the replica identity and, if complete old values are needed, run ALTER TABLE "
                + qualifiedTable
                + " REPLICA IDENTITY FULL; "
                + "Alternatively, use changelog-mode='upsert' if the table has a primary key and the downstream pipeline supports upsert semantics.";
    }

    /**
     * Returns the columns whose old values a DELETE event carries under the given replica identity,
     * and fails when an identity index does not cover the primary key. Debezium detects a primary
     * key change by comparing the old and new key, so the old key must be part of the replica
     * identity.
     */
    public static Set<String> deleteBeforeColumns(
            io.debezium.relational.TableId tableId,
            ReplicaIdentity identity,
            List<String> primaryKeys,
            List<String> columns,
            Set<String> identityIndexColumns) {
        Set<String> beforeColumns = new HashSet<>();
        if (identity == ReplicaIdentity.FULL) {
            beforeColumns.addAll(columns);
        } else if (identity == ReplicaIdentity.DEFAULT) {
            beforeColumns.addAll(primaryKeys);
        } else if (identity == ReplicaIdentity.INDEX) {
            if (!identityIndexColumns.containsAll(primaryKeys)) {
                throw new IllegalStateException(
                        String.format(
                                "PostgreSQL table '%s' uses a replica identity index on %s that does not cover all primary key columns %s. changelog-mode='upsert' cannot detect primary key changes of this table. Use REPLICA IDENTITY DEFAULT or FULL, or a replica identity index that covers the primary key.",
                                tableId, identityIndexColumns, primaryKeys));
            }
            beforeColumns.addAll(identityIndexColumns);
        }
        return beforeColumns;
    }

    public static Set<String> replicaIdentityColumns(
            PostgresConnection jdbc, io.debezium.relational.TableId tableId) throws SQLException {
        Set<String> columns = new HashSet<>();
        jdbc.prepareQuery(
                "SELECT a.attname FROM pg_catalog.pg_index i "
                        + "JOIN pg_catalog.pg_class c ON c.oid = i.indrelid "
                        + "JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace "
                        + "CROSS JOIN LATERAL unnest(i.indkey) WITH ORDINALITY AS k(attnum, position) "
                        + "JOIN pg_catalog.pg_attribute a ON a.attrelid = c.oid AND a.attnum = k.attnum "
                        + "WHERE i.indisreplident AND n.nspname = ? AND c.relname = ? "
                        + "AND k.position <= COALESCE((to_jsonb(i)->>'indnkeyatts')::integer, i.indnatts)",
                statement -> {
                    statement.setString(1, tableId.schema() == null ? "public" : tableId.schema());
                    statement.setString(2, tableId.table());
                },
                result -> {
                    while (result.next()) {
                        columns.add(result.getString(1));
                    }
                });
        return columns;
    }

    public static Column toColumn(
            io.debezium.relational.Column column,
            PostgresConnectorConfig dbzConfig,
            TypeRegistry typeRegistry) {
        if (column.defaultValueExpression().isPresent()) {
            return Column.physicalColumn(
                    column.name(),
                    PostgresTypeUtils.fromDbzColumn(column, dbzConfig, typeRegistry),
                    column.comment(),
                    column.defaultValueExpression().get());
        } else {
            return Column.physicalColumn(
                    column.name(),
                    PostgresTypeUtils.fromDbzColumn(column, dbzConfig, typeRegistry),
                    column.comment());
        }
    }

    public static io.debezium.relational.TableId toDbzTableId(TableId tableId) {
        return new io.debezium.relational.TableId(
                tableId.getNamespace(), tableId.getSchemaName(), tableId.getTableName());
    }

    public static org.apache.flink.cdc.common.event.TableId toCdcTableId(
            io.debezium.relational.TableId dbzTableId) {
        return toCdcTableId(dbzTableId, null, false);
    }

    public static org.apache.flink.cdc.common.event.TableId toCdcTableId(
            io.debezium.relational.TableId dbzTableId,
            String databaseName,
            boolean includeDatabaseInTableId) {
        String schema = dbzTableId.schema();
        String table = dbzTableId.table();
        if (includeDatabaseInTableId && databaseName != null) {
            return org.apache.flink.cdc.common.event.TableId.tableId(databaseName, schema, table);
        } else if (schema != null) {
            return org.apache.flink.cdc.common.event.TableId.tableId(schema, table);
        } else {
            return org.apache.flink.cdc.common.event.TableId.tableId(table);
        }
    }
}
