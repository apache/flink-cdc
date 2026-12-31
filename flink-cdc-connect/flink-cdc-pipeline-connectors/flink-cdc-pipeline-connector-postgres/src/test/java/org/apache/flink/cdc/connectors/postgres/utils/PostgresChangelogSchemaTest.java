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

import org.apache.flink.cdc.common.event.AddColumnEvent;
import org.apache.flink.cdc.common.event.AlterColumnTypeEvent;
import org.apache.flink.cdc.common.event.CreateTableEvent;
import org.apache.flink.cdc.common.event.SchemaChangeEvent;
import org.apache.flink.cdc.common.types.DataTypes;
import org.apache.flink.cdc.connectors.postgres.source.config.PostgresSourceConfig;
import org.apache.flink.cdc.connectors.postgres.source.config.PostgresSourceConfigFactory;

import io.debezium.connector.postgresql.PostgresType;
import io.debezium.connector.postgresql.TypeRegistry;
import io.debezium.relational.Column;
import io.debezium.relational.Table;
import io.debezium.relational.TableId;
import org.junit.jupiter.api.Test;
import org.postgresql.core.Oid;

import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/** Tests for upsert schema evolution. */
class PostgresChangelogSchemaTest {
    private static final TableId TABLE_ID = new TableId(null, "public", "orders");

    @Test
    void testNewTableAndAddedColumnPreserveNotNull() {
        Table before = table();
        Table after =
                before.edit()
                        .addColumn(
                                Column.editor()
                                        .name("extra")
                                        .nativeType(Oid.INT4)
                                        .optional(false)
                                        .create())
                        .create();
        CreateTableEvent create = (CreateTableEvent) infer(null, after).get(0);
        assertThat(create.getSchema().getColumnDataTypes())
                .containsExactly(
                        DataTypes.INT().notNull(),
                        DataTypes.INT().notNull(),
                        DataTypes.INT().notNull());
        AddColumnEvent add = (AddColumnEvent) infer(before, after).get(0);
        assertThat(add.getAddedColumns().get(0).getAddColumn().getType())
                .isEqualTo(DataTypes.INT().notNull());
    }

    @Test
    void testAlterTypePreservesNotNull() {
        Table before = table();
        Table after =
                before.edit()
                        .addColumn(
                                before.columnWithName("amount")
                                        .edit()
                                        .nativeType(Oid.INT8)
                                        .create())
                        .create();
        AlterColumnTypeEvent alter = (AlterColumnTypeEvent) infer(before, after).get(0);
        assertThat(alter.getTypeMapping()).containsEntry("amount", DataTypes.BIGINT().notNull());
    }

    @Test
    void testNonKeyNullabilityChangeIsPropagated() {
        Table before = table();
        Table after =
                before.edit()
                        .addColumn(before.columnWithName("amount").edit().optional(true).create())
                        .create();
        AlterColumnTypeEvent alter = (AlterColumnTypeEvent) infer(before, after).get(0);
        assertThat(alter.getTypeMapping()).containsEntry("amount", DataTypes.INT());
    }

    private static List<SchemaChangeEvent> infer(Table before, Table after) {
        TypeRegistry typeRegistry = mock(TypeRegistry.class);
        when(typeRegistry.get(anyInt())).thenReturn(PostgresType.UNKNOWN);
        return SchemaChangeUtil.inferSchemaChangeEvent(
                TABLE_ID, before, after, config(), typeRegistry);
    }

    private static Table table() {
        return Table.editor()
                .tableId(TABLE_ID)
                .addColumn(Column.editor().name("id").nativeType(Oid.INT4).optional(false).create())
                .addColumn(
                        Column.editor()
                                .name("amount")
                                .nativeType(Oid.INT4)
                                .optional(false)
                                .create())
                .setPrimaryKeyNames("id")
                .create();
    }

    private static PostgresSourceConfig config() {
        PostgresSourceConfigFactory factory = new PostgresSourceConfigFactory();
        factory.hostname("localhost");
        factory.username("user");
        factory.password("password");
        factory.database("db");
        return factory.create(0);
    }
}
