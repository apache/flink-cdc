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
import org.apache.flink.cdc.debezium.table.DebeziumChangelogMode;

import io.debezium.connector.postgresql.PostgresConnectorConfig;
import io.debezium.connector.postgresql.PostgresObjectUtils;
import io.debezium.connector.postgresql.PostgresSchema;
import io.debezium.connector.postgresql.PostgresTopicSelector;
import io.debezium.connector.postgresql.TypeRegistry;
import io.debezium.connector.postgresql.connection.PostgresConnection;
import io.debezium.connector.postgresql.connection.ServerInfo.ReplicaIdentity;
import io.debezium.jdbc.JdbcConnection;
import io.debezium.relational.Table;
import io.debezium.schema.TopicSelector;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.annotation.Nullable;

import java.sql.SQLException;
import java.util.ArrayList;
import java.util.Collections;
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
        return getTableSchema(tableId, sourceConfig, jdbc, DebeziumChangelogMode.ALL);
    }

    public static Schema getTableSchema(
            io.debezium.relational.TableId tableId,
            PostgresSourceConfig sourceConfig,
            PostgresConnection jdbc,
            DebeziumChangelogMode changelogMode) {
        try {
            // fetch table schemas
            TopicSelector<io.debezium.relational.TableId> topicSelector =
                    PostgresTopicSelector.create(sourceConfig.getDbzConnectorConfig());
            PostgresConnection.PostgresValueConverterBuilder valueConverterBuilder =
                    newPostgresValueConverterBuilder(sourceConfig.getDbzConnectorConfig());
            PostgresSchema postgresSchema =
                    PostgresObjectUtils.newSchema(
                            jdbc,
                            sourceConfig.getDbzConnectorConfig(),
                            jdbc.getTypeRegistry(),
                            topicSelector,
                            valueConverterBuilder.build(jdbc.getTypeRegistry()));
            Table tableSchema = postgresSchema.tableFor(tableId);
            validateChangelogMode(
                    jdbc, tableId, tableSchema.primaryKeyColumnNames(), changelogMode);
            return toSchema(
                    tableSchema, sourceConfig.getDbzConnectorConfig(), jdbc.getTypeRegistry());
        } catch (SQLException e) {
            throw new RuntimeException("Failed to initialize PostgresReplicationConnection", e);
        }
    }

    public static Schema toSchema(
            Table table, PostgresConnectorConfig dbzConfig, TypeRegistry typeRegistry) {
        List<Column> columns =
                table.columns().stream()
                        .map(column -> toColumn(column, dbzConfig, typeRegistry))
                        .collect(Collectors.toList());

        return Schema.newBuilder()
                .setColumns(columns)
                .primaryKey(table.primaryKeyColumnNames())
                .comment(table.comment())
                .build();
    }

    public static ReplicaIdentity validateChangelogMode(
            PostgresConnection jdbc,
            io.debezium.relational.TableId tableId,
            List<String> primaryKeys,
            DebeziumChangelogMode changelogMode) {
        if (changelogMode == DebeziumChangelogMode.UPSERT && primaryKeys.isEmpty()) {
            throw new IllegalArgumentException(
                    "PostgreSQL table '"
                            + tableId
                            + "' requires a primary key when changelog-mode='upsert'.");
        }
        try {
            if (changelogMode == DebeziumChangelogMode.UPSERT) {
                List<String> databasePrimaryKeys =
                        jdbc.readPrimaryKeyNames(jdbc.connection().getMetaData(), tableId);
                if (databasePrimaryKeys.isEmpty()) {
                    throw new IllegalArgumentException(
                            "PostgreSQL table '"
                                    + tableId
                                    + "' requires a database primary key when changelog-mode='upsert'; a UNIQUE index inferred by Debezium is not sufficient.");
                }
                if (!new HashSet<>(databasePrimaryKeys).equals(new HashSet<>(primaryKeys))) {
                    throw new IllegalArgumentException(
                            String.format(
                                    "PostgreSQL table '%s' has database primary key %s, but the captured schema uses %s. A matching primary key is required when changelog-mode='upsert'.",
                                    tableId, databasePrimaryKeys, primaryKeys));
                }
            }
            ReplicaIdentity identity = jdbc.readReplicaIdentityInfo(tableId);
            if (changelogMode == DebeziumChangelogMode.ALL) {
                if (identity != ReplicaIdentity.FULL) {
                    throw new IllegalArgumentException(
                            String.format(
                                    "PostgreSQL table '%s' uses REPLICA IDENTITY %s, but changelog-mode='all' requires complete before images. %s",
                                    tableId, identity, replicaIdentityHint(tableId)));
                }
            } else if (identity != ReplicaIdentity.DEFAULT
                    && identity != ReplicaIdentity.FULL
                    && !(identity == ReplicaIdentity.INDEX
                            && replicaIdentityColumns(jdbc, tableId).containsAll(primaryKeys))) {
                throw new IllegalArgumentException(
                        String.format(
                                "PostgreSQL table '%s' uses REPLICA IDENTITY %s, which does not provide the complete primary key %s required by changelog-mode='upsert'. Set REPLICA IDENTITY DEFAULT or FULL, or use an identity index containing all primary key columns.",
                                tableId, identity, primaryKeys));
            }
            return identity;
        } catch (SQLException e) {
            throw new IllegalStateException(
                    "Failed to validate replica identity for PostgreSQL table '" + tableId + "'.",
                    e);
        }
    }

    public static String replicaIdentityHint(io.debezium.relational.TableId tableId) {
        String qualifiedTable =
                quote(tableId.schema() == null ? "public" : tableId.schema())
                        + "."
                        + quote(tableId.table());
        return "Run ALTER TABLE "
                + qualifiedTable
                + " REPLICA IDENTITY FULL; "
                + "Alternatively, use changelog-mode='upsert' if the table has a primary key and the downstream pipeline supports upsert semantics.";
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
