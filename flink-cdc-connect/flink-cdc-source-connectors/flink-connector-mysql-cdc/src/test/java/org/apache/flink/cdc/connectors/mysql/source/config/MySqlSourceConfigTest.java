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

package org.apache.flink.cdc.connectors.mysql.source.config;

import org.apache.flink.cdc.connectors.mysql.debezium.DebeziumUtils;

import io.debezium.connector.mysql.MySqlDatabaseSchema;
import io.debezium.relational.CachedTableFilter;
import io.debezium.relational.Column;
import io.debezium.relational.Table;
import io.debezium.relational.TableId;
import org.apache.kafka.connect.data.Field;
import org.apache.kafka.connect.data.Schema;
import org.junit.jupiter.api.Test;

import java.sql.Types;
import java.util.Properties;
import java.util.function.Predicate;

import static org.assertj.core.api.Assertions.assertThat;

/** Tests for {@link MySqlSourceConfig}. */
class MySqlSourceConfigTest {

    @Test
    void testTableFilterWithExcludeTableList() {
        MySqlSourceConfig config =
                new MySqlSourceConfigFactory()
                        .hostname("localhost")
                        .username("user")
                        .password("password")
                        .databaseList("test_db")
                        .tableList("test_db\\.orders_.*")
                        .excludeTableList("test_db.orders_skip")
                        .createConfig(0);

        Predicate<TableId> tableFilter = config.getTableFilter();
        TableId includedTable = new TableId("test_db", null, "orders_1");
        TableId excludedTable = new TableId("test_db", null, "orders_skip");
        TableId unmatchedTable = new TableId("test_db", null, "customers");

        assertThat(config.getTableFilters().dataCollectionFilter())
                .isInstanceOf(CachedTableFilter.class);
        assertThat(tableFilter.test(includedTable)).isTrue();
        assertThat(tableFilter.test(excludedTable)).isFalse();
        assertThat(tableFilter.test(unmatchedTable)).isFalse();
    }

    @Test
    void testLegacyColumnBlacklistExcludesColumnFromValueSchema() {
        Properties dbzProperties = new Properties();
        dbzProperties.setProperty("column.blacklist", "inventory\\.orders\\.secret");
        MySqlSourceConfig config =
                new MySqlSourceConfigFactory()
                        .hostname("localhost")
                        .username("user")
                        .password("password")
                        .databaseList("inventory")
                        .tableList("inventory.orders")
                        .debeziumProperties(dbzProperties)
                        .createConfig(0);

        MySqlDatabaseSchema databaseSchema =
                DebeziumUtils.createMySqlDatabaseSchema(config.getMySqlConnectorConfig(), true);
        Table table =
                Table.editor()
                        .tableId(new TableId("inventory", null, "orders"))
                        .addColumn(
                                Column.editor()
                                        .name("id")
                                        .type("INT")
                                        .jdbcType(Types.INTEGER)
                                        .optional(false)
                                        .position(1)
                                        .create())
                        .addColumn(
                                Column.editor()
                                        .name("secret")
                                        .type("VARCHAR")
                                        .jdbcType(Types.VARCHAR)
                                        .optional(true)
                                        .position(2)
                                        .create())
                        .setPrimaryKeyNames("id")
                        .create();
        databaseSchema.refresh(table);

        Schema valueSchema = databaseSchema.schemaFor(table.id()).valueSchema();

        assertThat(valueSchema.fields()).extracting(Field::name).containsExactly("id");
    }
}
