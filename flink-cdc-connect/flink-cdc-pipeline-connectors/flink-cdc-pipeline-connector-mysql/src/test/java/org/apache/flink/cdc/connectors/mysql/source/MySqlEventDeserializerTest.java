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

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

/** Tests for {@link MySqlEventDeserializer}. */
class MySqlEventDeserializerTest {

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
}
