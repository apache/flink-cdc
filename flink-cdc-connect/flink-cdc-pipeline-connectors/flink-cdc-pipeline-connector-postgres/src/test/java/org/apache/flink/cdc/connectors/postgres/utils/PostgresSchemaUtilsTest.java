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

import io.debezium.connector.postgresql.connection.ReplicaIdentityInfo.ReplicaIdentity;
import org.junit.jupiter.api.Test;

import java.util.Arrays;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Tests for {@link PostgresSchemaUtils}. */
class PostgresSchemaUtilsTest {

    // --------------------------------------------------------------------------------------------
    // Tests for quote
    // --------------------------------------------------------------------------------------------

    @Test
    void testQuote() {
        assertThat(PostgresSchemaUtils.quote("my_table")).isEqualTo("\"my_table\"");
    }

    @Test
    void testQuoteEscapesDoubleQuotes() {
        assertThat(PostgresSchemaUtils.quote("my\"table")).isEqualTo("\"my\"\"table\"");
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

    // --------------------------------------------------------------------------------------------
    // Tests for deleteBeforeColumns
    // --------------------------------------------------------------------------------------------

    private static final io.debezium.relational.TableId ORDERS =
            new io.debezium.relational.TableId(null, "public", "orders");
    private static final List<String> PRIMARY_KEYS = Arrays.asList("id", "tenant");
    private static final List<String> COLUMNS = Arrays.asList("id", "tenant", "amount", "note");

    @Test
    void testDeleteBeforeColumnsWithFullIdentity() {
        assertThat(
                        PostgresSchemaUtils.deleteBeforeColumns(
                                ORDERS,
                                ReplicaIdentity.FULL,
                                PRIMARY_KEYS,
                                COLUMNS,
                                Collections.emptySet()))
                .containsExactlyInAnyOrderElementsOf(COLUMNS);
    }

    @Test
    void testDeleteBeforeColumnsWithDefaultIdentity() {
        assertThat(
                        PostgresSchemaUtils.deleteBeforeColumns(
                                ORDERS,
                                ReplicaIdentity.DEFAULT,
                                PRIMARY_KEYS,
                                COLUMNS,
                                Collections.emptySet()))
                .containsExactlyInAnyOrder("id", "tenant");
    }

    @Test
    void testDeleteBeforeColumnsWithIndexCoveringPrimaryKey() {
        Set<String> indexColumns = new HashSet<>(Arrays.asList("id", "tenant", "amount"));
        assertThat(
                        PostgresSchemaUtils.deleteBeforeColumns(
                                ORDERS, ReplicaIdentity.INDEX, PRIMARY_KEYS, COLUMNS, indexColumns))
                .containsExactlyInAnyOrder("id", "tenant", "amount");
    }

    @Test
    void testDeleteBeforeColumnsRejectsIndexNotCoveringPrimaryKey() {
        Set<String> indexColumns = new HashSet<>(Arrays.asList("tenant", "amount"));
        assertThatThrownBy(
                        () ->
                                PostgresSchemaUtils.deleteBeforeColumns(
                                        ORDERS,
                                        ReplicaIdentity.INDEX,
                                        PRIMARY_KEYS,
                                        COLUMNS,
                                        indexColumns))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContainingAll(
                        "public.orders", "does not cover all primary key columns", "id");
    }

    @Test
    void testDeleteBeforeColumnsWithNothingIdentity() {
        assertThat(
                        PostgresSchemaUtils.deleteBeforeColumns(
                                ORDERS,
                                ReplicaIdentity.NOTHING,
                                PRIMARY_KEYS,
                                COLUMNS,
                                Collections.emptySet()))
                .isEmpty();
    }
}
