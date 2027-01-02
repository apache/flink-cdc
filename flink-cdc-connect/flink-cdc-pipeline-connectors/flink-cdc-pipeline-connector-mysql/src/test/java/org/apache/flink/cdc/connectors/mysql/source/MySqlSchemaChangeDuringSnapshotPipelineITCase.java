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
import org.apache.flink.cdc.common.schema.Schema;
import org.apache.flink.cdc.common.source.FlinkSourceProvider;
import org.apache.flink.cdc.common.types.DataTypes;
import org.apache.flink.cdc.connectors.mysql.factory.MySqlDataSourceFactory;
import org.apache.flink.cdc.connectors.mysql.source.config.MySqlSourceConfigFactory;
import org.apache.flink.cdc.connectors.mysql.source.utils.hooks.SnapshotPhaseHooks;
import org.apache.flink.cdc.connectors.mysql.table.StartupOptions;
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
import java.util.Properties;
import java.util.concurrent.atomic.AtomicInteger;

import static org.apache.flink.cdc.connectors.mysql.testutils.MySqSourceTestUtils.TEST_PASSWORD;
import static org.apache.flink.cdc.connectors.mysql.testutils.MySqSourceTestUtils.TEST_USER;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Tests for tables whose schema changes while the initial snapshot is being read. */
@Timeout(120)
class MySqlSchemaChangeDuringSnapshotPipelineITCase extends MySqlSourceTestBase {

    // static, because the hooks are serialized
    private static final AtomicInteger SPLITS = new AtomicInteger();

    private static UniqueDatabase database;
    private boolean skipSnapshotBackfill;
    private boolean includeSchemaChanges = true;
    private StartupOptions startupOptions = StartupOptions.initial();

    private final StreamExecutionEnvironment env =
            StreamExecutionEnvironment.getExecutionEnvironment();

    @BeforeEach
    void setUp() {
        SPLITS.set(0);
        database = new UniqueDatabase(MYSQL_CONTAINER, "inventory", TEST_USER, TEST_PASSWORD);
        database.createAndInitialize();
        execute(
                "CREATE TABLE users (id INT PRIMARY KEY, name VARCHAR(20), city VARCHAR(20))",
                "INSERT INTO users VALUES (1, 'Ann', 'Rome'), (2, 'Bob', 'Oslo'),"
                        + " (3, 'Cat', 'Bern'), (4, 'Dan', 'Kyiv')");
        env.setParallelism(1);
        env.enableCheckpointing(500L);
        RestartStrategyUtils.configureNoRestartStrategy(env);
    }

    @Test
    void testSchemaChangeAfterTableWasRead() throws Exception {
        final SnapshotPhaseHooks hooks = new SnapshotPhaseHooks();
        hooks.setPostHighWatermarkAction(
                (connection, split) ->
                        execute(
                                "INSERT INTO users VALUES (5, 'Eve', 'Lima')",
                                "ALTER TABLE users DROP COLUMN name",
                                "INSERT INTO users VALUES (6, 'Bonn')",
                                "ALTER TABLE users ADD COLUMN phone VARCHAR(20)",
                                "INSERT INTO users VALUES (7, 'Turin', '555')"));

        try (CloseableIterator<Event> events = read(hooks, 100)) {
            assertThat(take(events, 1)).containsExactly("create[id, name, city]");
            assertThat(take(events, 4))
                    .containsExactlyInAnyOrder(
                            "[1, Ann, Rome]", "[2, Bob, Oslo]", "[3, Cat, Bern]", "[4, Dan, Kyiv]");
            assertThat(take(events, 5))
                    .containsExactly(
                            "[5, Eve, Lima]",
                            "drop[name]",
                            "[6, Bonn]",
                            "add[phone]",
                            "[7, Turin, 555]");
        }
    }

    @ParameterizedTest
    @ValueSource(
            strings = {
                "DROP COLUMN name, ADD COLUMN phone VARCHAR(20)",
                "MODIFY COLUMN name VARCHAR(20) AFTER city",
                "CHANGE COLUMN name full_name VARCHAR(20)"
            })
    void testSchemaChangeBetweenSplitsFails(String change) throws Exception {
        final SnapshotPhaseHooks hooks = new SnapshotPhaseHooks();
        hooks.setPostHighWatermarkAction(
                (connection, split) -> {
                    if (SPLITS.incrementAndGet() == 1) {
                        execute("ALTER TABLE users " + change);
                    }
                });

        try (CloseableIterator<Event> events = read(hooks, 2)) {
            assertThatThrownBy(() -> take(events, 5))
                    .hasStackTraceContaining("The columns of table " + database.getDatabaseName())
                    .hasStackTraceContaining("were changed while its snapshot was being read");
        }
    }

    /** The copy was created before the job started, so the source does not know its schema. */
    @Test
    void testTableIsReplacedByUnknownCopyAfterItWasRead() throws Exception {
        execute(
                "CREATE TABLE _users_gho LIKE users",
                "ALTER TABLE _users_gho DROP COLUMN name, ADD COLUMN phone VARCHAR(20)");
        final SnapshotPhaseHooks hooks = new SnapshotPhaseHooks();
        hooks.setPostHighWatermarkAction(
                (connection, split) ->
                        execute(
                                "INSERT INTO users VALUES (5, 'Eve', 'Lima')",
                                "RENAME TABLE users TO _users_del, _users_gho TO users",
                                "INSERT INTO users VALUES (6, 'Bonn', '555')"));

        try (CloseableIterator<Event> events = read(hooks, 100)) {
            assertThat(take(events, 5)).startsWith("create[id, name, city]");
            assertThat(take(events, 4))
                    .containsExactly(
                            "[5, Eve, Lima]", "add[phone]", "drop[name]", "[6, Bonn, 555]");
        }
    }

    /** All splits are read with the types of the CreateTableEvent. */
    @Test
    void testTypeIsChangedBetweenSplits() throws Exception {
        final SnapshotPhaseHooks hooks = new SnapshotPhaseHooks();
        hooks.setPostHighWatermarkAction(
                (connection, split) -> {
                    if (SPLITS.incrementAndGet() == 1) {
                        execute("ALTER TABLE users MODIFY COLUMN id BIGINT");
                    }
                });

        try (CloseableIterator<Event> events = read(hooks, 2)) {
            assertThat(take(events, 1)).containsExactly("create[id, name, city]");
            assertThat(take(events, 4))
                    .containsExactlyInAnyOrder(
                            "[1, Ann, Rome]", "[2, Bob, Oslo]", "[3, Cat, Bern]", "[4, Dan, Kyiv]");
            assertThat(take(events, 1)).containsExactly("AlterColumnTypeEvent");
        }
    }

    /**
     * The changed type cannot be sent later, so the rows would not fit the types that were sent.
     */
    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void testTypeIsChangedWithoutLaterSchemaChangeEvents(boolean snapshotOnly) throws Exception {
        includeSchemaChanges = snapshotOnly;
        startupOptions = snapshotOnly ? StartupOptions.snapshot() : StartupOptions.initial();
        final SnapshotPhaseHooks hooks = new SnapshotPhaseHooks();
        hooks.setPreLowWatermarkAction(
                (connection, split) -> execute("ALTER TABLE users MODIFY COLUMN id BIGINT"));

        try (CloseableIterator<Event> events = read(hooks, 100)) {
            assertThatThrownBy(() -> take(events, 5))
                    .hasStackTraceContaining("were changed while its snapshot was being read");
        }
    }

    /** The table is altered after it was split, and before its first split is read. */
    @Test
    void testLongerColumnBeforeTableIsRead() throws Exception {
        final SnapshotPhaseHooks hooks = new SnapshotPhaseHooks();
        hooks.setPreLowWatermarkAction(
                (connection, split) -> {
                    if (SPLITS.incrementAndGet() == 1) {
                        execute(
                                "ALTER TABLE users MODIFY COLUMN city VARCHAR(100),"
                                        + " MODIFY COLUMN id BIGINT, COMMENT = 'people'");
                    }
                });

        try (CloseableIterator<Event> events = read(hooks, 100)) {
            final Schema schema = ((CreateTableEvent) events.next()).getSchema();
            assertThat(schema.getColumn("city").get().getType()).isEqualTo(DataTypes.VARCHAR(100));
            assertThat(schema.comment()).isEqualTo("people");
            // the splits are still read with this type
            assertThat(schema.getColumn("id").get().getType()).isEqualTo(DataTypes.INT().notNull());
            assertThat(take(events, 4)).hasSize(4);
            // the next rows have the current type
            execute("INSERT INTO users VALUES (5, 'Eve', 'Lima')");
            assertThat(take(events, 2)).containsExactly("AlterColumnTypeEvent", "[5, Eve, Lima]");
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"VARCHAR(100)", "TEXT"})
    void testLongerColumnBetweenSplits(String type) throws Exception {
        final SnapshotPhaseHooks hooks = new SnapshotPhaseHooks();
        hooks.setPostHighWatermarkAction(
                (connection, split) -> {
                    if (SPLITS.incrementAndGet() == 1) {
                        execute("ALTER TABLE users MODIFY COLUMN city " + type);
                    }
                });

        try (CloseableIterator<Event> events = read(hooks, 2)) {
            assertThat(take(events, 1)).containsExactly("create[id, name, city]");
            assertThat(take(events, 4))
                    .containsExactlyInAnyOrder(
                            "[1, Ann, Rome]", "[2, Bob, Oslo]", "[3, Cat, Bern]", "[4, Dan, Kyiv]");
            execute("INSERT INTO users VALUES (5, 'Eve', 'A name with more than 20 characters')");
            assertThat(take(events, 2))
                    .containsExactly(
                            "AlterColumnTypeEvent",
                            "[5, Eve, A name with more than 20 characters]");
        }
    }

    /** The change is made while the split is read, so its events belong to the split. */
    @Test
    void testAppendedEnumValueWhileSplitIsRead() throws Exception {
        execute("ALTER TABLE users MODIFY COLUMN city ENUM('Rome', 'Oslo', 'Bern', 'Kyiv')");
        final SnapshotPhaseHooks hooks = new SnapshotPhaseHooks();
        hooks.setPreLowWatermarkAction(
                (connection, split) -> {
                    if (SPLITS.incrementAndGet() == 1) {
                        execute(
                                "ALTER TABLE users MODIFY COLUMN city"
                                        + " ENUM('Rome', 'Oslo', 'Bern', 'Kyiv', 'Lima')");
                    }
                });
        hooks.setPreHighWatermarkAction(
                (connection, split) -> execute("UPDATE users SET city = 'Lima' WHERE id = 1"));

        try (CloseableIterator<Event> events = read(hooks, 100)) {
            assertThat(take(events, 1)).containsExactly("create[id, name, city]");
            assertThat(take(events, 4))
                    .containsExactlyInAnyOrder(
                            "[1, Ann, Lima]", "[2, Bob, Oslo]", "[3, Cat, Bern]", "[4, Dan, Kyiv]");
        }
    }

    @ParameterizedTest
    @ValueSource(
            strings = {
                "TRUNCATE TABLE users",
                "DROP TABLE users, others;"
                        + "CREATE TABLE users"
                        + " (id INT PRIMARY KEY, name VARCHAR(20), city VARCHAR(20))"
            })
    void testRowsAreRemovedBeforeTableIsRead(String statements) throws Exception {
        execute(
                "CREATE TABLE others (id INT PRIMARY KEY)",
                // the binlog reading starts at the end of this table, before the statements
                "CREATE TABLE accounts (id INT PRIMARY KEY)");
        final SnapshotPhaseHooks hooks = new SnapshotPhaseHooks();
        hooks.setPreLowWatermarkAction(
                (connection, split) -> {
                    if (split.splitId().contains("users")) {
                        execute(statements.split(";"));
                        execute("INSERT INTO users VALUES (8, 'Gus', 'Graz')");
                    }
                });

        try (CloseableIterator<Event> events = read(hooks, 100)) {
            assertThat(take(events, 3))
                    .containsExactly("create[id]", "create[id, name, city]", "[8, Gus, Graz]");
            execute("INSERT INTO users VALUES (9, 'Hal', 'Hull')", "TRUNCATE TABLE users");
            // the row with id 8 must not be removed downstream before that
            final List<String> later = new ArrayList<>();
            while (!later.contains("[9, Hal, Hull]")) {
                later.addAll(take(events, 1));
            }
            assertThat(later).isSubsetOf("create[id, name, city]", "[9, Hal, Hull]");
            assertThat(take(events, 1)).containsExactly("TruncateTableEvent");
        }
    }

    /** The rows already have the final columns, so the statements must not be sent after them. */
    @ParameterizedTest
    @ValueSource(
            strings = {
                "ALTER TABLE users DROP COLUMN name;"
                        + "ALTER TABLE users ADD COLUMN name VARCHAR(20) AFTER id",
                "ALTER TABLE users DROP COLUMN name;"
                        + "ALTER TABLE users ADD COLUMN name TEXT COMMENT 'first name' AFTER id",
                "DROP TABLE users;"
                        + "CREATE TABLE users (id INT PRIMARY KEY, city VARCHAR(20));"
                        + "ALTER TABLE users ADD COLUMN name VARCHAR(20) AFTER id",
                // the changed type must still be sent
                "ALTER TABLE users DROP COLUMN name, MODIFY COLUMN id BIGINT;"
                        + "ALTER TABLE users ADD COLUMN name VARCHAR(20) AFTER id",
                "DROP TABLE users;"
                        + "CREATE TABLE users"
                        + " (id BIGINT PRIMARY KEY, name VARCHAR(20), city VARCHAR(20))"
            })
    void testColumnIsRestoredBeforeTableIsRead(String statements) throws Exception {
        // the binlog reading starts at the end of this table, before the statements
        execute("CREATE TABLE accounts (id INT PRIMARY KEY)");
        final SnapshotPhaseHooks hooks = new SnapshotPhaseHooks();
        hooks.setPreLowWatermarkAction(
                (connection, split) -> {
                    if (split.splitId().contains("users")) {
                        execute(statements.split(";"));
                        execute(
                                "REPLACE INTO users VALUES (1, 'Gus', 'Graz')",
                                "DELETE FROM users WHERE id > 1");
                    }
                });

        try (CloseableIterator<Event> events = read(hooks, 100)) {
            assertThat(take(events, 3))
                    .containsExactly("create[id]", "create[id, name, city]", "[1, Gus, Graz]");
            execute("INSERT INTO users VALUES (9, 'Hal', 'Hull')");
            final List<String> later = new ArrayList<>();
            while (!later.contains("[9, Hal, Hull]")) {
                later.addAll(take(events, 1));
            }
            assertThat(later)
                    .isSubsetOf("create[id, name, city]", "AlterColumnTypeEvent", "[9, Hal, Hull]");
            assertThat(later.contains("AlterColumnTypeEvent"))
                    .isEqualTo(statements.contains("BIGINT"));
        }
    }

    @Test
    void testKeyAndNameAreChangedBeforeTableIsRead() throws Exception {
        final SnapshotPhaseHooks hooks = new SnapshotPhaseHooks();
        hooks.setPreLowWatermarkAction(
                (connection, split) -> {
                    if (SPLITS.incrementAndGet() == 1) {
                        execute(
                                "ALTER TABLE users CHANGE COLUMN name Name VARCHAR(20),"
                                        + " DROP PRIMARY KEY, ADD PRIMARY KEY (id, Name)");
                    }
                });

        try (CloseableIterator<Event> events = read(hooks, 100)) {
            final Schema schema = ((CreateTableEvent) events.next()).getSchema();
            assertThat(schema.getColumnNames()).containsExactly("id", "Name", "city");
            assertThat(schema.primaryKeys()).containsExactly("id", "Name");
        }
    }

    /** Neither the row nor the statement that removed it must be sent. */
    @Test
    void testRowIsRemovedBeforeTableIsReadWithoutBackfill() throws Exception {
        skipSnapshotBackfill = true;
        // the binlog reading starts at the end of this table, before the statements
        execute("CREATE TABLE accounts (id INT PRIMARY KEY)");
        final SnapshotPhaseHooks hooks = new SnapshotPhaseHooks();
        hooks.setPreLowWatermarkAction(
                (connection, split) -> {
                    if (split.splitId().contains("users")) {
                        execute(
                                "INSERT INTO users VALUES (7, 'Fay', 'Bonn')",
                                "TRUNCATE TABLE users",
                                "INSERT INTO users VALUES (8, 'Gus', 'Graz')");
                    }
                });

        try (CloseableIterator<Event> events = read(hooks, 100)) {
            assertThat(take(events, 3))
                    .containsExactly("create[id]", "create[id, name, city]", "[8, Gus, Graz]");
            execute("INSERT INTO users VALUES (9, 'Hal', 'Hull')");
            assertThat(take(events, 1)).containsExactly("[9, Hal, Hull]");
        }
    }

    // ------------------------------------------------------------------------------------------

    private CloseableIterator<Event> read(SnapshotPhaseHooks hooks, int splitSize)
            throws Exception {
        final Properties properties = new Properties();
        properties.setProperty("include.schema.comments", "true");
        final MySqlSourceConfigFactory configFactory =
                new MySqlSourceConfigFactory()
                        .hostname(MYSQL_CONTAINER.getHost())
                        .port(MYSQL_CONTAINER.getDatabasePort())
                        .username(TEST_USER)
                        .password(TEST_PASSWORD)
                        .databaseList(database.getDatabaseName())
                        .tableList(
                                database.getDatabaseName() + "\\.users",
                                database.getDatabaseName() + "\\.accounts")
                        .splitSize(splitSize)
                        .serverId(getServerId(env.getParallelism()))
                        .serverTimeZone("UTC")
                        .includeSchemaChanges(includeSchemaChanges)
                        .startupOptions(startupOptions)
                        .debeziumProperties(properties)
                        .skipSnapshotBackfill(skipSnapshotBackfill);
        final MySqlSource<Event> source =
                (MySqlSource<Event>)
                        ((FlinkSourceProvider)
                                        new MySqlDataSource(configFactory).getEventSourceProvider())
                                .getSource();
        source.setSnapshotHooks(hooks);
        return env.fromSource(
                        source,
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
            final Schema schema = ((CreateTableEvent) event).getSchema();
            return "create" + schema.getColumnNames();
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
}
