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

package org.apache.flink.cdc.connectors.mysql.source;

import org.apache.flink.cdc.common.event.CreateTableEvent;
import org.apache.flink.cdc.common.event.DropTableEvent;
import org.apache.flink.cdc.common.event.TableId;
import org.apache.flink.cdc.common.schema.Schema;
import org.apache.flink.cdc.common.types.DataTypes;
import org.apache.flink.cdc.debezium.table.DebeziumChangelogMode;

import org.apache.kafka.connect.data.SchemaBuilder;
import org.apache.kafka.connect.data.Struct;
import org.apache.kafka.connect.source.SourceRecord;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import java.util.Collections;

import static org.assertj.core.api.Assertions.assertThat;

/** Tests for {@link MySqlEventDeserializer}. */
class MySqlEventDeserializerTest {

    @ParameterizedTest
    @CsvSource({"false, false", "false, true", "true, false", "true, true"})
    void testBinlogCreateTablePrimaryKeys(boolean appendOnly, boolean createLike) {
        MySqlEventDeserializer deserializer =
                new MySqlEventDeserializer(
                        DebeziumChangelogMode.ALL,
                        true,
                        Collections.emptyList(),
                        true,
                        true,
                        false,
                        appendOnly);
        String ddl =
                "CREATE TABLE inventory.orders (id INT NOT NULL COMMENT 'identifier', "
                        + "op VARCHAR(20), PRIMARY KEY (id)) COMMENT 'orders'";
        if (createLike) {
            deserializer.deserializeSchemaChangeRecord(schemaChangeRecord(ddl));
            ddl = "CREATE TABLE inventory.new_orders LIKE inventory.orders";
        }
        TableId tableId = TableId.tableId("inventory", createLike ? "new_orders" : "orders");
        Schema.Builder schemaBuilder =
                Schema.newBuilder()
                        .physicalColumn("id", DataTypes.INT().notNull(), "identifier")
                        .physicalColumn("op", DataTypes.VARCHAR(20))
                        .comment(createLike ? null : "orders");
        if (!appendOnly) {
            schemaBuilder.primaryKey("id");
        }
        CreateTableEvent expected = new CreateTableEvent(tableId, schemaBuilder.build());

        assertThat(deserializer.deserializeSchemaChangeRecord(schemaChangeRecord(ddl)))
                .containsExactly(expected);
        assertThat(deserializer.getCreateTableEventCache().values()).contains(expected);
    }

    @Test
    void testCreateTableCacheUsesDatabaseAsCatalog() {
        MySqlEventDeserializer deserializer =
                new MySqlEventDeserializer(DebeziumChangelogMode.ALL, true, true, false);
        TableId tableId = TableId.tableId("inventory", "orders");
        Schema schema = Schema.newBuilder().physicalColumn("id", DataTypes.INT()).build();
        deserializer.applyChangeEvent(new CreateTableEvent(tableId, schema));

        // Debezium considers catalog.table and schema.table equal, so check the fields directly.
        assertThat(deserializer.getCreateTableEventCache().keySet())
                .singleElement()
                .satisfies(
                        key -> {
                            assertThat(key.catalog()).isEqualTo("inventory");
                            assertThat(key.schema()).isNull();
                            assertThat(key.table()).isEqualTo("orders");
                        });

        deserializer.applyChangeEvent(new DropTableEvent(tableId));
        assertThat(deserializer.getCreateTableEventCache()).isEmpty();
    }

    private SourceRecord schemaChangeRecord(String ddl) {
        org.apache.kafka.connect.data.Schema keySchema =
                SchemaBuilder.struct()
                        .name(MySqlEventDeserializer.SCHEMA_CHANGE_EVENT_KEY_NAME)
                        .field("databaseName", org.apache.kafka.connect.data.Schema.STRING_SCHEMA)
                        .build();
        org.apache.kafka.connect.data.Schema valueSchema =
                SchemaBuilder.struct()
                        .name("mysql.SchemaChangeValue")
                        .field("historyRecord", org.apache.kafka.connect.data.Schema.STRING_SCHEMA)
                        .build();
        String history = "{\"databaseName\":\"inventory\",\"ddl\":\"" + ddl + "\"}";
        return new SourceRecord(
                Collections.emptyMap(),
                Collections.emptyMap(),
                "mysql",
                keySchema,
                new Struct(keySchema).put("databaseName", "inventory"),
                valueSchema,
                new Struct(valueSchema).put("historyRecord", history));
    }
}
