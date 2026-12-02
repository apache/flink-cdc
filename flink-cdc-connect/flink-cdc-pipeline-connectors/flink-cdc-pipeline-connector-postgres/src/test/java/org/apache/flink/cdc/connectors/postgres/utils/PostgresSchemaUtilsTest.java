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
import org.apache.flink.cdc.common.types.DataTypes;
import org.apache.flink.cdc.connectors.postgres.source.config.PostgresSourceConfigFactory;
import org.apache.flink.cdc.connectors.postgres.testutils.TestingPostgresConnection;
import org.apache.flink.cdc.debezium.table.DebeziumChangelogMode;

import io.debezium.connector.postgresql.connection.PostgresConnection;
import io.debezium.connector.postgresql.connection.ServerInfo.ReplicaIdentity;
import io.debezium.relational.Column;
import io.debezium.relational.Table;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.postgresql.core.Oid;

import java.util.Arrays;
import java.util.Collections;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Tests for {@link PostgresSchemaUtils}. */
class PostgresSchemaUtilsTest {

    @Test
    void testSchemaPreservesSourceNullability() {
        Table table =
                Table.editor()
                        .tableId(new io.debezium.relational.TableId(null, "public", "orders"))
                        .addColumn(
                                Column.editor()
                                        .name("id")
                                        .nativeType(Oid.INT4)
                                        .optional(false)
                                        .create())
                        .addColumn(
                                Column.editor()
                                        .name("tenant")
                                        .nativeType(Oid.INT4)
                                        .optional(false)
                                        .create())
                        .addColumn(
                                Column.editor()
                                        .name("amount")
                                        .nativeType(Oid.INT4)
                                        .optional(false)
                                        .create())
                        .addColumn(
                                Column.editor()
                                        .name("optional_amount")
                                        .nativeType(Oid.INT4)
                                        .optional(true)
                                        .create())
                        .setPrimaryKeyNames("id", "tenant")
                        .create();
        PostgresSourceConfigFactory config = new PostgresSourceConfigFactory();
        config.hostname("localhost");
        config.username("user");
        config.password("password");
        config.database("db");
        assertThat(
                        PostgresSchemaUtils.toSchema(
                                        table, config.create(0).getDbzConnectorConfig(), null)
                                .getColumnDataTypes())
                .containsExactly(
                        DataTypes.INT().notNull(),
                        DataTypes.INT().notNull(),
                        DataTypes.INT().notNull(),
                        DataTypes.INT());
        assertThat(table.columnWithName("amount").isOptional()).isFalse();
    }

    @ParameterizedTest
    @EnumSource(
            value = ReplicaIdentity.class,
            names = {"DEFAULT", "NOTHING", "INDEX", "UNKNOWN"})
    void testAllRejectsNonFullIdentity(ReplicaIdentity identity) throws Exception {
        PostgresConnection jdbc = new TestingPostgresConnection(identity);
        io.debezium.relational.TableId tableId =
                new io.debezium.relational.TableId(null, "public", "orders");
        assertThatThrownBy(
                        () ->
                                PostgresSchemaUtils.validateChangelogMode(
                                        jdbc,
                                        tableId,
                                        Collections.singletonList("id"),
                                        DebeziumChangelogMode.ALL))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContainingAll(
                        "public.orders",
                        "changelog-mode='all'",
                        identity.name(),
                        "ALTER TABLE \"public\".\"orders\" REPLICA IDENTITY FULL");
    }

    @ParameterizedTest
    @EnumSource(
            value = ReplicaIdentity.class,
            names = {"DEFAULT", "FULL"})
    void testUpsertAcceptsUsableIdentity(ReplicaIdentity identity) throws Exception {
        PostgresConnection jdbc =
                new TestingPostgresConnection(identity, Arrays.asList("id", "tenant"));
        io.debezium.relational.TableId tableId =
                new io.debezium.relational.TableId(null, "public", "orders");
        assertThatCode(
                        () ->
                                PostgresSchemaUtils.validateChangelogMode(
                                        jdbc,
                                        tableId,
                                        Arrays.asList("id", "tenant"),
                                        DebeziumChangelogMode.UPSERT))
                .doesNotThrowAnyException();
    }

    @Test
    void testUpsertRejectsMissingPrimaryKey() {
        assertThatThrownBy(
                        () ->
                                PostgresSchemaUtils.validateChangelogMode(
                                        new TestingPostgresConnection(ReplicaIdentity.DEFAULT),
                                        new io.debezium.relational.TableId(
                                                null, "public", "orders"),
                                        Collections.emptyList(),
                                        DebeziumChangelogMode.UPSERT))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContainingAll("primary key", "changelog-mode='upsert'", "public.orders");
    }

    @Test
    void testUpsertRejectsNothingIdentity() throws Exception {
        PostgresConnection jdbc = new TestingPostgresConnection(ReplicaIdentity.NOTHING);
        io.debezium.relational.TableId tableId =
                new io.debezium.relational.TableId(null, "public", "orders");
        assertThatThrownBy(
                        () ->
                                PostgresSchemaUtils.validateChangelogMode(
                                        jdbc,
                                        tableId,
                                        Collections.singletonList("id"),
                                        DebeziumChangelogMode.UPSERT))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContainingAll("primary key", "changelog-mode='upsert'", "NOTHING");
    }

    @Test
    void testUniqueIndexDoesNotSatisfyDatabasePrimaryKeyRequirement() {
        assertThatThrownBy(
                        () ->
                                PostgresSchemaUtils.validateChangelogMode(
                                        new TestingPostgresConnection(
                                                ReplicaIdentity.DEFAULT, Collections.emptyList()),
                                        new io.debezium.relational.TableId(
                                                null, "public", "orders"),
                                        Collections.singletonList("id"),
                                        DebeziumChangelogMode.UPSERT))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContainingAll("database primary key", "UNIQUE", "public.orders");
    }

    @Test
    void testCapturedPrimaryKeyMustMatchDatabase() {
        assertThatThrownBy(
                        () ->
                                PostgresSchemaUtils.validateChangelogMode(
                                        new TestingPostgresConnection(
                                                ReplicaIdentity.DEFAULT,
                                                Arrays.asList("id", "tenant")),
                                        new io.debezium.relational.TableId(
                                                null, "public", "orders"),
                                        Collections.singletonList("id"),
                                        DebeziumChangelogMode.UPSERT))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContainingAll("matching primary key", "tenant", "public.orders");
    }

    @Test
    void testQuoteEscapesEmbeddedQuotes() {
        assertThat(PostgresSchemaUtils.quote("my\"table")).isEqualTo("\"my\"\"table\"");
    }

    // --------------------------------------------------------------------------------------------
    // Tests for quote
    // --------------------------------------------------------------------------------------------

    @Test
    void testQuote() {
        assertThat(PostgresSchemaUtils.quote("my_table")).isEqualTo("\"my_table\"");
    }

    @Test
    void testQuoteWithSpecialCharacters() {
        assertThat(PostgresSchemaUtils.quote("my-table.name")).isEqualTo("\"my-table.name\"");
    }

    // --------------------------------------------------------------------------------------------
    // Tests for toDbzTableId
    // --------------------------------------------------------------------------------------------

    @Test
    void testToDbzTableIdWithNamespaceAndSchema() {
        TableId cdcTableId = TableId.tableId("my_namespace", "my_schema", "my_table");
        io.debezium.relational.TableId dbzTableId = PostgresSchemaUtils.toDbzTableId(cdcTableId);

        assertThat(dbzTableId.catalog()).isEqualTo("my_namespace");
        assertThat(dbzTableId.schema()).isEqualTo("my_schema");
        assertThat(dbzTableId.table()).isEqualTo("my_table");
    }

    @Test
    void testToDbzTableIdWithSchemaOnly() {
        TableId cdcTableId = TableId.tableId("my_schema", "my_table");
        io.debezium.relational.TableId dbzTableId = PostgresSchemaUtils.toDbzTableId(cdcTableId);

        assertThat(dbzTableId.schema()).isEqualTo("my_schema");
        assertThat(dbzTableId.table()).isEqualTo("my_table");
    }

    // --------------------------------------------------------------------------------------------
    // Tests for toCdcTableId
    // --------------------------------------------------------------------------------------------

    @Test
    void testToCdcTableIdSimple() {
        io.debezium.relational.TableId dbzTableId =
                new io.debezium.relational.TableId(null, "public", "users");
        TableId cdcTableId = PostgresSchemaUtils.toCdcTableId(dbzTableId);

        assertThat(cdcTableId.getSchemaName()).isEqualTo("public");
        assertThat(cdcTableId.getTableName()).isEqualTo("users");
    }

    @Test
    void testToCdcTableIdWithNullSchema() {
        io.debezium.relational.TableId dbzTableId =
                new io.debezium.relational.TableId(null, null, "users");
        TableId cdcTableId = PostgresSchemaUtils.toCdcTableId(dbzTableId);

        assertThat(cdcTableId.getTableName()).isEqualTo("users");
    }

    @Test
    void testToCdcTableIdWithDatabaseIncluded() {
        io.debezium.relational.TableId dbzTableId =
                new io.debezium.relational.TableId(null, "public", "users");
        TableId cdcTableId = PostgresSchemaUtils.toCdcTableId(dbzTableId, "my_db", true);

        assertThat(cdcTableId.getNamespace()).isEqualTo("my_db");
        assertThat(cdcTableId.getSchemaName()).isEqualTo("public");
        assertThat(cdcTableId.getTableName()).isEqualTo("users");
    }

    @Test
    void testToCdcTableIdWithDatabaseNotIncluded() {
        io.debezium.relational.TableId dbzTableId =
                new io.debezium.relational.TableId(null, "public", "users");
        TableId cdcTableId = PostgresSchemaUtils.toCdcTableId(dbzTableId, "my_db", false);

        // Database not included, should use schema and table only
        assertThat(cdcTableId.getSchemaName()).isEqualTo("public");
        assertThat(cdcTableId.getTableName()).isEqualTo("users");
    }

    @Test
    void testToCdcTableIdWithNullDatabaseName() {
        io.debezium.relational.TableId dbzTableId =
                new io.debezium.relational.TableId(null, "public", "users");
        TableId cdcTableId = PostgresSchemaUtils.toCdcTableId(dbzTableId, null, true);

        // Null database name, should fall back to schema + table
        assertThat(cdcTableId.getSchemaName()).isEqualTo("public");
        assertThat(cdcTableId.getTableName()).isEqualTo("users");
    }

    // --------------------------------------------------------------------------------------------
    // Tests for round-trip conversion
    // --------------------------------------------------------------------------------------------

    @Test
    void testRoundTripConversion() {
        TableId original = TableId.tableId("my_namespace", "my_schema", "my_table");
        io.debezium.relational.TableId dbzId = PostgresSchemaUtils.toDbzTableId(original);
        TableId roundTripped = PostgresSchemaUtils.toCdcTableId(dbzId, "my_namespace", true);

        assertThat(roundTripped).isEqualTo(original);
    }
}
