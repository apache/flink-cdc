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
import org.apache.flink.cdc.common.data.RecordData;
import org.apache.flink.cdc.common.event.AddColumnEvent;
import org.apache.flink.cdc.common.event.CreateTableEvent;
import org.apache.flink.cdc.common.event.DataChangeEvent;
import org.apache.flink.cdc.common.event.DropColumnEvent;
import org.apache.flink.cdc.common.event.Event;
import org.apache.flink.cdc.common.source.FlinkSourceProvider;
import org.apache.flink.cdc.connectors.mysql.factory.MySqlDataSourceFactory;
import org.apache.flink.cdc.connectors.mysql.source.config.MySqlSourceConfigFactory;
import org.apache.flink.cdc.connectors.mysql.testutils.UniqueDatabase;
import org.apache.flink.cdc.runtime.typeutils.EventTypeInfo;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.util.RestartStrategyUtils;
import org.apache.flink.util.CloseableIterator;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.sql.Connection;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.List;

import static org.apache.flink.cdc.connectors.mysql.testutils.MySqSourceTestUtils.TEST_PASSWORD;
import static org.apache.flink.cdc.connectors.mysql.testutils.MySqSourceTestUtils.TEST_USER;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Tests the events of captured tables that are replaced by a table the source does not know. */
@Timeout(300)
class MySqlReplacedTablePipelineITCase extends MySqlSourceTestBase {

    private static final String REPLACE_TABLE =
            "RENAME TABLE users TO _users_del, _users_gho TO users";

    private StreamExecutionEnvironment env;

    private UniqueDatabase database;
    private boolean parseOnlineSchemaChanges;

    @BeforeEach
    void setUp() {
        database = new UniqueDatabase(MYSQL_CONTAINER, "inventory", TEST_USER, TEST_PASSWORD);
        database.createAndInitialize();
        execute(
                "CREATE TABLE users (id INT PRIMARY KEY, name VARCHAR(20), city VARCHAR(20))",
                "INSERT INTO users VALUES (1, 'Ann', 'Rome')",
                "CREATE TABLE _users_gho LIKE users");
        env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.setParallelism(1);
        env.enableCheckpointing(500L);
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void testColumnsAreChanged(boolean restart) throws Exception {
        execute("ALTER TABLE _users_gho DROP COLUMN name, ADD COLUMN phone VARCHAR(20)");
        try (CloseableIterator<Event> events = read()) {
            assertThat(take(events, 2)).containsExactly("create[id, name, city]", "[1, Ann, Rome]");
            execute("INSERT INTO users VALUES (2, 'Bob', 'Oslo')", REPLACE_TABLE);
            assertThat(take(events, 1)).containsExactly("[2, Bob, Oslo]");
            if (restart) {
                waitForCheckpoint(miniClusterResource.get().getMiniCluster());
                restartTaskManager(miniClusterResource.get().getMiniCluster(), () -> {});
            }
            execute("INSERT INTO users VALUES (3, 'Bern', '555')");
            if (restart) {
                assertThat(take(events, 1)).containsExactly("create[id, name, city]");
            }
            assertThat(take(events, 3))
                    .containsExactly("add[phone]", "drop[name]", "[3, Bern, 555]");
        }
    }

    /** The source knows the copy, but not after a restart. */
    @Test
    void testRestartWhileCopyExistsAndOnlineSchemaChangesAreParsed() throws Exception {
        parseOnlineSchemaChanges = true;
        execute("DROP TABLE _users_gho");
        try (CloseableIterator<Event> events = read()) {
            assertThat(take(events, 2)).containsExactly("create[id, name, city]", "[1, Ann, Rome]");
            execute(
                    "CREATE TABLE _users_gho LIKE users",
                    "ALTER TABLE _users_gho ADD COLUMN phone VARCHAR(20)",
                    "INSERT INTO users VALUES (2, 'Bob', 'Oslo')");
            assertThat(take(events, 1)).containsExactly("[2, Bob, Oslo]");
            waitForCheckpoint(miniClusterResource.get().getMiniCluster());
            restartTaskManager(miniClusterResource.get().getMiniCluster(), () -> {});
            execute(REPLACE_TABLE, "INSERT INTO users VALUES (3, 'Cat', 'Bern', '555')");
            assertThat(take(events, 3))
                    .containsExactly("create[id, name, city]", "add[phone]", "[3, Cat, Bern, 555]");
        }
    }

    @Test
    void testColumnsAreNotChanged() throws Exception {
        execute("ALTER TABLE _users_gho ADD INDEX (city)");
        try (CloseableIterator<Event> events = read()) {
            assertThat(take(events, 2)).containsExactly("create[id, name, city]", "[1, Ann, Rome]");
            execute(REPLACE_TABLE, "INSERT INTO users VALUES (2, 'Bob', 'Oslo')");
            assertThat(take(events, 1)).containsExactly("[2, Bob, Oslo]");
        }
    }

    @Test
    void testColumnsAreMoved() throws Exception {
        RestartStrategyUtils.configureNoRestartStrategy(env);
        execute(
                "ALTER TABLE _users_gho MODIFY COLUMN name VARCHAR(20) AFTER city,"
                        + " ADD COLUMN phone VARCHAR(20)");
        try (CloseableIterator<Event> events = read()) {
            assertThat(take(events, 2)).containsExactly("create[id, name, city]", "[1, Ann, Rome]");
            execute(REPLACE_TABLE, "INSERT INTO users VALUES (2, 'Oslo', 'Bob', '555')");
            // no change must be sent if not all of them are possible
            assertThatThrownBy(() -> take(events, 1))
                    .hasStackTraceContaining(
                            "was replaced by a table with the columns [id, city, name, phone]");
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void testTableIsDroppedFirst(boolean restart) throws Exception {
        execute("ALTER TABLE _users_gho DROP COLUMN name, ADD COLUMN phone VARCHAR(20)");
        try (CloseableIterator<Event> events = read()) {
            assertThat(take(events, 2)).containsExactly("create[id, name, city]", "[1, Ann, Rome]");
            execute("DROP TABLE users");
            assertThat(take(events, 1)).containsExactly("DropTableEvent");
            if (restart) {
                waitForCheckpoint(miniClusterResource.get().getMiniCluster());
                restartTaskManager(miniClusterResource.get().getMiniCluster(), () -> {});
                // the binlog is read again from before the last statement
                assertThat(take(events, 1)).containsExactly("DropTableEvent");
            }
            execute(
                    "RENAME TABLE _users_gho TO users",
                    "INSERT INTO users VALUES (2, 'Oslo', '555')",
                    "INSERT INTO users VALUES (3, 'Bern', '666')");
            assertThat(take(events, 3))
                    .containsExactly("create[id, city, phone]", "[2, Oslo, 555]", "[3, Bern, 666]");
        }
    }

    // ------------------------------------------------------------------------------------------

    private CloseableIterator<Event> read() throws Exception {
        final MySqlSourceConfigFactory configFactory =
                new MySqlSourceConfigFactory()
                        .hostname(MYSQL_CONTAINER.getHost())
                        .port(MYSQL_CONTAINER.getDatabasePort())
                        .username(TEST_USER)
                        .password(TEST_PASSWORD)
                        .databaseList(database.getDatabaseName())
                        .tableList(database.getDatabaseName() + "\\.users")
                        .serverId(getServerId(env.getParallelism()))
                        .serverTimeZone("UTC")
                        .includeSchemaChanges(true)
                        .parseOnLineSchemaChanges(parseOnlineSchemaChanges);
        return env.fromSource(
                        ((FlinkSourceProvider)
                                        new MySqlDataSource(configFactory).getEventSourceProvider())
                                .getSource(),
                        WatermarkStrategy.noWatermarks(),
                        MySqlDataSourceFactory.IDENTIFIER,
                        new EventTypeInfo())
                .executeAndCollect();
    }

    private static List<String> take(CloseableIterator<Event> events, int count) {
        final List<String> result = new ArrayList<>();
        while (result.size() < count) {
            result.add(asString(events.next()));
        }
        return result;
    }

    private static String asString(Event event) {
        if (event instanceof CreateTableEvent) {
            return "create" + ((CreateTableEvent) event).getSchema().getColumnNames();
        } else if (event instanceof AddColumnEvent) {
            return "add["
                    + ((AddColumnEvent) event).getAddedColumns().get(0).getAddColumn().getName()
                    + "]";
        } else if (event instanceof DropColumnEvent) {
            return "drop" + ((DropColumnEvent) event).getDroppedColumnNames();
        } else if (event instanceof DataChangeEvent) {
            final RecordData row = ((DataChangeEvent) event).after();
            final List<Object> values = new ArrayList<>();
            values.add(row.getInt(0));
            for (int i = 1; i < row.getArity(); i++) {
                values.add(row.getString(i));
            }
            return values.toString();
        }
        return event.getClass().getSimpleName();
    }

    private void execute(String... statements) {
        try (Connection connection = database.getJdbcConnection();
                Statement statement = connection.createStatement()) {
            for (String sql : statements) {
                statement.execute(sql);
            }
        } catch (SQLException e) {
            throw new RuntimeException(e);
        }
    }
}
