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

import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.cdc.connectors.mysql.source.utils.RecordUtils;
import org.apache.flink.cdc.connectors.mysql.testutils.UniqueDatabase;
import org.apache.flink.cdc.debezium.DebeziumDeserializationSchema;
import org.apache.flink.runtime.minicluster.MiniCluster;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.util.CloseableIterator;
import org.apache.flink.util.Collector;

import io.debezium.data.Envelope;
import org.apache.kafka.connect.data.Struct;
import org.apache.kafka.connect.source.SourceRecord;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import java.sql.Connection;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.List;
import java.util.stream.Collectors;

import static org.assertj.core.api.Assertions.assertThat;

/** Tests for captured tables that are replaced by a table that the source does not know. */
@Timeout(300)
class MySqlReplacedTableITCase extends MySqlSourceTestBase {

    private static UniqueDatabase database;

    private StreamExecutionEnvironment env;
    private int restarts;

    @BeforeEach
    void setUp() {
        database = new UniqueDatabase(MYSQL_CONTAINER, "inventory", "mysqluser", "mysqlpw");
        database.createAndInitialize();
        execute(
                "CREATE TABLE users (id INT PRIMARY KEY, name VARCHAR(20), city VARCHAR(20))",
                "INSERT INTO users VALUES (1, 'Ann', 'Rome')",
                "CREATE TABLE visitors (id INT PRIMARY KEY)",
                // the copy has the same number of columns, so a wrong schema is not noticed
                "CREATE TABLE _users_gho LIKE users",
                "ALTER TABLE _users_gho DROP COLUMN name, ADD COLUMN phone VARCHAR(20)");
        env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.setParallelism(1);
        env.enableCheckpointing(500L);
    }

    @ParameterizedTest
    @CsvSource(
            delimiter = '|',
            value = {
                "RENAME /* gh-ost */ TABLE `users` TO `_users_del`, `_users_gho` TO `users` | false",
                "RENAME /* gh-ost */ TABLE `users` TO `_users_del`, `_users_gho` TO `users` | true",
                "ALTER TABLE users RENAME `_users_del`; ALTER TABLE _users_gho RENAME `users` | false",
                "ALTER TABLE users RENAME `_users_del`; ALTER TABLE _users_gho RENAME `users` | true",
                "DROP TABLE users; RENAME TABLE _users_gho TO users | false",
                "DROP TABLE users; RENAME TABLE _users_gho TO users | true",
                "DROP TABLE users; CREATE TABLE users LIKE _users_gho | false",
                "DROP TABLE users; CREATE TABLE users LIKE _users_gho | true"
            })
    void testTableIsReplaced(String statements, boolean restart) throws Exception {
        try (CloseableIterator<String> rows = read()) {
            assertThat(take(rows, 1)).containsExactly("users[id=1, name=Ann, city=Rome]");
            execute("INSERT INTO users VALUES (2, 'Bob', 'Oslo')");
            assertThat(take(rows, 1)).containsExactly("users[id=2, name=Bob, city=Oslo]");

            int visitor = 1;
            for (String statement : statements.split(";")) {
                execute(statement, "INSERT INTO visitors VALUES (" + visitor + ")");
                assertThat(take(rows, 1)).containsExactly("visitors[id=" + visitor++ + "]");
                if (restart) {
                    restart();
                }
            }
            execute("INSERT INTO users VALUES (3, 'Bern', '555')");
            assertThat(take(rows, 1)).containsExactly("users[id=3, city=Bern, phone=555]");
            if (restart) {
                restart();
            }
            execute(
                    "ALTER TABLE users ADD COLUMN age INT",
                    "INSERT INTO users VALUES (4, 'Kyiv', '666', 42)");
            assertThat(take(rows, 1)).containsExactly("users[id=4, city=Kyiv, phone=666, age=42]");
        }
    }

    @Test
    void testTableIsDroppedAndCreatedAgainAfterRestart() throws Exception {
        try (CloseableIterator<String> rows = read()) {
            assertThat(take(rows, 1)).hasSize(1);
            execute("DROP TABLE users", "INSERT INTO visitors VALUES (1)");
            assertThat(take(rows, 1)).containsExactly("visitors[id=1]");
            restart();
            execute(
                    "CREATE TABLE users (id INT PRIMARY KEY, phone VARCHAR(20))",
                    "INSERT INTO users VALUES (2, '555')");
            assertThat(take(rows, 1)).containsExactly("users[id=2, phone=555]");
        }
    }

    // ------------------------------------------------------------------------------------------

    private CloseableIterator<String> read() throws Exception {
        final MySqlSource<String> source =
                MySqlSource.<String>builder()
                        .hostname(MYSQL_CONTAINER.getHost())
                        .port(MYSQL_CONTAINER.getDatabasePort())
                        .databaseList(database.getDatabaseName())
                        .tableList(
                                database.getDatabaseName() + ".users",
                                database.getDatabaseName() + ".visitors")
                        .username(database.getUsername())
                        .password(database.getPassword())
                        .serverId("5400-5410")
                        .serverTimeZone("UTC")
                        .deserializer(new RowDeserializationSchema())
                        .build();
        return env.fromSource(source, WatermarkStrategy.noWatermarks(), "MySQL source")
                .executeAndCollect();
    }

    private void restart() throws Exception {
        final MiniCluster miniCluster = miniClusterResource.get().getMiniCluster();
        waitForCheckpoint(miniCluster);
        // a stopped task manager keeps its index
        miniCluster.terminateTaskManager(restarts++).get();
        miniCluster.startTaskManager();
    }

    private static List<String> take(CloseableIterator<String> iterator, int count) {
        final List<String> rows = new ArrayList<>();
        while (rows.size() < count) {
            rows.add(iterator.next());
        }
        return rows;
    }

    private static void execute(String... statements) {
        try (Connection connection = database.getJdbcConnection();
                Statement statement = connection.createStatement()) {
            for (String sql : statements) {
                statement.execute(sql);
            }
        } catch (SQLException e) {
            throw new RuntimeException(e);
        }
    }

    /** Writes a row as its table name with the names and values of its columns. */
    private static class RowDeserializationSchema implements DebeziumDeserializationSchema<String> {

        @Override
        public void deserialize(SourceRecord record, Collector<String> out) {
            final Struct after = ((Struct) record.value()).getStruct(Envelope.FieldName.AFTER);
            out.collect(
                    after.schema().fields().stream()
                            .map(field -> field.name() + "=" + after.get(field))
                            .collect(
                                    Collectors.joining(
                                            ", ",
                                            RecordUtils.getTableId(record).table() + "[",
                                            "]")));
        }

        @Override
        public TypeInformation<String> getProducedType() {
            return Types.STRING;
        }
    }
}
