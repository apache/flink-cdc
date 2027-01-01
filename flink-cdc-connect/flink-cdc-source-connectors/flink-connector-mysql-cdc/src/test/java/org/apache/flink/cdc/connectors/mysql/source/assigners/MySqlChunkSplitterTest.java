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

package org.apache.flink.cdc.connectors.mysql.source.assigners;

import org.apache.flink.cdc.connectors.mysql.schema.MySqlSchema;
import org.apache.flink.cdc.connectors.mysql.source.config.MySqlSourceConfig;
import org.apache.flink.cdc.connectors.mysql.source.config.MySqlSourceConfigFactory;
import org.apache.flink.cdc.connectors.mysql.table.StartupOptions;

import io.debezium.config.Configuration;
import io.debezium.jdbc.JdbcConfiguration;
import io.debezium.jdbc.JdbcConnection;
import io.debezium.relational.Column;
import io.debezium.relational.Table;
import io.debezium.relational.TableId;
import io.debezium.relational.history.TableChanges;
import org.assertj.core.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

import java.lang.reflect.Field;
import java.sql.SQLException;
import java.time.ZoneId;
import java.util.Collections;
import java.util.List;

/** Tests for {@link org.apache.flink.cdc.connectors.mysql.source.assigners.MySqlChunkSplitter}. */
class MySqlChunkSplitterTest {

    @Test
    void testSplitEvenlySizedChunksOverflow() {
        MySqlSourceConfig sourceConfig =
                new MySqlSourceConfigFactory()
                        .startupOptions(StartupOptions.initial())
                        .databaseList("")
                        .tableList("")
                        .hostname("")
                        .username("")
                        .password("")
                        .serverTimeZone(ZoneId.of("UTC").toString())
                        .assignUnboundedChunkFirst(false)
                        .createConfig(0);
        MySqlChunkSplitter splitter = new MySqlChunkSplitter(null, sourceConfig);
        List<ChunkRange> res =
                splitter.splitEvenlySizedChunks(
                        new TableId("catalog", "db", "tab"),
                        Integer.MAX_VALUE - 19,
                        Integer.MAX_VALUE,
                        20,
                        10,
                        10);
        Assertions.assertThat(res)
                .containsExactly(ChunkRange.of(null, 2147483638), ChunkRange.of(2147483638, null));
    }

    @Test
    void testSplitEvenlySizedChunksNormal() {
        MySqlSourceConfig sourceConfig =
                new MySqlSourceConfigFactory()
                        .startupOptions(StartupOptions.initial())
                        .databaseList("")
                        .tableList("")
                        .hostname("")
                        .username("")
                        .password("")
                        .serverTimeZone(ZoneId.of("UTC").toString())
                        .assignUnboundedChunkFirst(false)
                        .createConfig(0);
        MySqlChunkSplitter splitter = new MySqlChunkSplitter(null, sourceConfig);
        List<ChunkRange> res =
                splitter.splitEvenlySizedChunks(
                        new TableId("catalog", "db", "tab"),
                        Integer.MAX_VALUE - 20,
                        Integer.MAX_VALUE,
                        20,
                        10,
                        10);
        Assertions.assertThat(res)
                .containsExactly(
                        ChunkRange.of(null, 2147483637),
                        ChunkRange.of(2147483637, 2147483647),
                        ChunkRange.of(2147483647, null));
    }

    @Test
    void testNextChunkEndReturnsNullWhenMaxRowRemoved() throws Exception {
        // given a MySqlChunkSplitter instance
        MySqlSourceConfig sourceConfig =
                new MySqlSourceConfigFactory()
                        .startupOptions(StartupOptions.initial())
                        .databaseList("")
                        .tableList("")
                        .hostname("")
                        .username("")
                        .password("")
                        .serverTimeZone(ZoneId.of("UTC").toString())
                        .assignUnboundedChunkFirst(false)
                        .createConfig(0);
        MySqlChunkSplitter splitter = new MySqlChunkSplitter(null, sourceConfig);

        // and a JdbcConnection whose prepareQueryAndMap always returns null,
        // so that StatementUtils.queryNextChunkMax(... ) returns null
        JdbcConfiguration jdbcConfiguration =
                JdbcConfiguration.adapt(Configuration.from(Collections.emptyMap()));
        JdbcConnection jdbc =
                new JdbcConnection(
                        jdbcConfiguration,
                        config -> {
                            throw new SQLException("Connection not used in test");
                        },
                        "`",
                        "`") {
                    @Override
                    public <T> T prepareQueryAndMap(
                            String query,
                            StatementPreparer statementPreparer,
                            ResultSetMapper<T> mapper)
                            throws SQLException {
                        return null;
                    }
                };

        TableId tableId = new TableId("catalog", "db", "tab");
        Object previousChunkEnd = 10;
        Object max = 100;
        int chunkSize = 5;

        Object result =
                splitter.nextChunkEnd(jdbc, previousChunkEnd, tableId, "id", max, chunkSize, null);

        // when queryNextChunkMax returns null, nextChunkEnd should also return null
        // instead of propagating the null further and causing errors
        Assertions.assertThat(result).isNull();
    }

    @Test
    void testUnfilteredSplitPlanningUsesOnlyMinMaxAndTableStatus() throws Exception {
        MySqlSourceConfig config =
                new MySqlSourceConfigFactory()
                        .hostname("localhost")
                        .username("user")
                        .password("password")
                        .databaseList("db")
                        .tableList("db.orders")
                        .serverTimeZone("UTC")
                        .createConfig(0);
        TableId tableId = TableId.parse("db.orders");
        Table table =
                Table.editor()
                        .tableId(tableId)
                        .addColumn(Column.editor().name("id").type("INT").create())
                        .setPrimaryKeyNames("id")
                        .create();
        MySqlSchema schema = Mockito.mock(MySqlSchema.class);
        JdbcConnection jdbc = Mockito.mock(JdbcConnection.class);
        Mockito.when(schema.getTableSchema(null, jdbc, tableId))
                .thenReturn(
                        new TableChanges.TableChange(TableChanges.TableChangeType.CREATE, table));
        String minMax = "SELECT MIN(`id`), MAX(`id`) FROM `db`.`orders`";
        String status = "SHOW TABLE STATUS LIKE 'orders';";
        Mockito.when(jdbc.queryAndMap(Mockito.eq(minMax), Mockito.any()))
                .thenReturn(new Object[] {1, 10});
        Mockito.when(jdbc.queryAndMap(Mockito.eq(status), Mockito.any())).thenReturn(10L);

        MySqlChunkSplitter splitter = new MySqlChunkSplitter(schema, config);
        Field connection = MySqlChunkSplitter.class.getDeclaredField("jdbcConnection");
        connection.setAccessible(true);
        connection.set(splitter, jdbc);
        Assertions.assertThat(splitter.splitChunks(null, tableId)).hasSize(1);
        Mockito.verify(jdbc).queryAndMap(Mockito.eq(minMax), Mockito.any());
        Mockito.verify(jdbc).execute("USE `db`;");
        Mockito.verify(jdbc).queryAndMap(Mockito.eq(status), Mockito.any());
        Mockito.verifyNoMoreInteractions(jdbc);
    }
}
