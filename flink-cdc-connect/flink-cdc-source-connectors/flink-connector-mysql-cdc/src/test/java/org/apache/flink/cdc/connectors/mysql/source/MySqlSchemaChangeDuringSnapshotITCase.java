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
import org.apache.flink.cdc.connectors.mysql.source.utils.hooks.SnapshotPhaseHooks;
import org.apache.flink.cdc.connectors.mysql.table.StartupOptions;
import org.apache.flink.cdc.connectors.mysql.testutils.UniqueDatabase;
import org.apache.flink.cdc.debezium.DebeziumDeserializationSchema;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.configuration.StateRecoveryOptions;
import org.apache.flink.core.execution.JobClient;
import org.apache.flink.core.execution.SavepointFormatType;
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
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.nio.file.Path;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Properties;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Collectors;

import static org.assertj.core.api.Assertions.assertThat;

/** Tests for tables whose schema changes while the initial snapshot is being read. */
@Timeout(300)
class MySqlSchemaChangeDuringSnapshotITCase extends MySqlSourceTestBase {

    // static, because the hooks are serialized
    private static final AtomicInteger SPLITS = new AtomicInteger();
    private static final AtomicInteger DESERIALIZED_ROWS = new AtomicInteger();

    private static UniqueDatabase database;

    private static volatile CompletableFuture<Void> concurrentDdl;
    private static volatile CompletableFuture<Void> secondSplit;
    private static volatile String secondTable;

    /** The binlog contains the index of an enum value, which is only right for this type. */
    private static final String NAMES = "ENUM('Ann', 'Bob', 'Cat', 'Dan', 'Eve', 'Fay')";

    /** The DDL statement and the columns of a row (id, "name", "city") before and after it. */
    private enum SchemaChange {
        ADD_COLUMN(
                "ADD COLUMN phone VARCHAR(20) DEFAULT 'none'",
                "'%2$s', '%3$s', '555'",
                "name=%2$s, city=%3$s, phone=%4$s"),
        REPLACE_COLUMN(
                "DROP COLUMN name, ADD COLUMN phone VARCHAR(20) DEFAULT 'none'",
                "'%3$s', '555'",
                "city=%3$s, phone=%4$s"),
        MOVE_COLUMN(
                "MODIFY COLUMN name " + NAMES + " AFTER city",
                "'%3$s', '%2$s'",
                "city=%3$s, name=%2$s"),
        CHANGE_TYPE("MODIFY COLUMN name VARCHAR(20)", "'%2$s', '%3$s'", "name=%2$s, city=%3$s");

        private final String ddl;
        private final String newValues;
        private final String newRow;

        SchemaChange(String ddl, String newValues, String newRow) {
            this.ddl = ddl;
            this.newValues = newValues;
            this.newRow = newRow;
        }

        String alter(String table) {
            return "ALTER TABLE " + table + " " + ddl;
        }

        String insert(String table, int id, String name, String city) {
            return String.format(
                    "INSERT INTO " + table + " VALUES (%1$d, " + newValues + ")", id, name, city);
        }

        String row(String table, int id, String name, String city, String phone) {
            return String.format(table + "[id=%1$d, " + newRow + "]", id, name, city, phone);
        }
    }

    @BeforeEach
    void setUp() throws Exception {
        SPLITS.set(0);
        concurrentDdl = null;
        database = new UniqueDatabase(MYSQL_CONTAINER, "inventory", "mysqluser", "mysqlpw");
        database.createAndInitialize();
        createTable("users");
        createTable("visitors");
    }

    @ParameterizedTest
    @EnumSource
    void testSchemaChangeAfterTableWasRead(SchemaChange change) throws Exception {
        final SnapshotPhaseHooks hooks = new SnapshotPhaseHooks();
        hooks.setPostHighWatermarkAction(
                (connection, split) -> {
                    if (SPLITS.incrementAndGet() == 1) {
                        execute(
                                "INSERT INTO users VALUES (5, 'Eve', 'Lima')",
                                "UPDATE users SET city = 'Nice' WHERE id = 1",
                                change.alter("users"),
                                change.insert("users", 6, "Fay", "Bonn"));
                    }
                });

        assertThat(readRows(createSource(hooks, 100, "users"), 1, 7))
                .containsExactlyInAnyOrder(
                        oldRow("users", 1, "Ann", "Rome"),
                        oldRow("users", 2, "Bob", "Oslo"),
                        oldRow("users", 3, "Cat", "Bern"),
                        oldRow("users", 4, "Dan", "Kyiv"),
                        oldRow("users", 5, "Eve", "Lima"),
                        oldRow("users", 1, "Ann", "Nice"),
                        change.row("users", 6, "Fay", "Bonn", "555"));
    }

    @ParameterizedTest
    @EnumSource
    void testSchemaChangeBetweenSplits(SchemaChange change) throws Exception {
        final SnapshotPhaseHooks hooks = new SnapshotPhaseHooks();
        hooks.setPostHighWatermarkAction(
                (connection, split) -> {
                    if (SPLITS.incrementAndGet() == 1) {
                        execute(
                                "UPDATE users SET city = 'Nice' WHERE id = 1",
                                "UPDATE users SET city = 'Paris' WHERE id = 4",
                                change.alter("users"),
                                "UPDATE users SET city = 'Bonn' WHERE id = 1");
                    }
                });

        assertThat(readRows(createSource(hooks, 2, "users"), 1, 6))
                .containsExactlyInAnyOrder(
                        oldRow("users", 1, "Ann", "Rome"),
                        oldRow("users", 2, "Bob", "Oslo"),
                        change.row("users", 3, "Cat", "Bern", "none"),
                        change.row("users", 4, "Dan", "Paris", "none"),
                        oldRow("users", 1, "Ann", "Nice"),
                        change.row("users", 1, "Ann", "Bonn", "none"));
    }

    /** The rows are still matched to the splits with the previous key. */
    @Test
    void testPrimaryKeyIsChangedBeforeTableIsRead() throws Exception {
        final SnapshotPhaseHooks hooks = new SnapshotPhaseHooks();
        hooks.setPreLowWatermarkAction(
                (connection, split) -> {
                    if (SPLITS.incrementAndGet() == 1) {
                        execute("ALTER TABLE users DROP PRIMARY KEY, ADD PRIMARY KEY (name)");
                    }
                });
        hooks.setPostHighWatermarkAction(
                (connection, split) -> {
                    if (SPLITS.get() == 1) {
                        execute("UPDATE users SET city = 'Nice' WHERE id = 1");
                    }
                });

        assertThat(readRows(createSource(hooks, 2, "users"), 1, 5))
                .containsExactlyInAnyOrder(
                        oldRow("users", 1, "Ann", "Rome"),
                        oldRow("users", 2, "Bob", "Oslo"),
                        oldRow("users", 3, "Cat", "Bern"),
                        oldRow("users", 4, "Dan", "Kyiv"),
                        oldRow("users", 1, "Ann", "Nice"));
    }

    @ParameterizedTest
    @EnumSource
    void testSchemaChangeOfTableThatIsReadLater(SchemaChange change) throws Exception {
        final SnapshotPhaseHooks hooks = new SnapshotPhaseHooks();
        hooks.setPostHighWatermarkAction(
                (connection, split) -> {
                    if (SPLITS.incrementAndGet() == 1) {
                        final String other =
                                split.splitId().contains("users") ? "visitors" : "users";
                        execute(
                                "INSERT INTO " + other + " VALUES (5, 'Eve', 'Lima')",
                                change.alter(other));
                    }
                });

        final List<String> rows = readRows(createSource(hooks, 100, "users", "visitors"), 1, 9);
        final String changed =
                rows.contains(oldRow("users", 1, "Ann", "Rome")) ? "visitors" : "users";
        final String unchanged = changed.equals("users") ? "visitors" : "users";
        assertThat(rows)
                .containsExactlyInAnyOrder(
                        oldRow(unchanged, 1, "Ann", "Rome"),
                        oldRow(unchanged, 2, "Bob", "Oslo"),
                        oldRow(unchanged, 3, "Cat", "Bern"),
                        oldRow(unchanged, 4, "Dan", "Kyiv"),
                        change.row(changed, 1, "Ann", "Rome", "none"),
                        change.row(changed, 2, "Bob", "Oslo", "none"),
                        change.row(changed, 3, "Cat", "Bern", "none"),
                        change.row(changed, 4, "Dan", "Kyiv", "none"),
                        change.row(changed, 5, "Eve", "Lima", "none"));
    }

    @ParameterizedTest
    @EnumSource
    void testSchemaChangeWaitsForTheSplitThatIsBeingRead(SchemaChange change) throws Exception {
        final SnapshotPhaseHooks hooks = new SnapshotPhaseHooks();
        hooks.setPostLowWatermarkAction(
                (connection, split) -> {
                    if (SPLITS.incrementAndGet() == 1) {
                        execute("UPDATE users SET city = 'Nice' WHERE id = 1");
                        concurrentDdl =
                                CompletableFuture.runAsync(() -> execute(change.alter("users")));
                        waitUntilDdlIsBlocked();
                    }
                });

        assertThat(readRows(createSource(hooks, 2, "users"), 1, 4))
                .containsExactlyInAnyOrder(
                        oldRow("users", 1, "Ann", "Nice"),
                        oldRow("users", 2, "Bob", "Oslo"),
                        change.row("users", 3, "Cat", "Bern", "none"),
                        change.row("users", 4, "Dan", "Kyiv", "none"));
        concurrentDdl.get();
    }

    /**
     * The binlog reading starts at the end of the first table, before the row with id 5. A restart
     * must not read this row with the schema from after the DDL statement.
     */
    @ParameterizedTest
    @EnumSource
    void testFailoverAfterSchemaChange(SchemaChange change) throws Exception {
        final SnapshotPhaseHooks hooks = new SnapshotPhaseHooks();
        hooks.setPreLowWatermarkAction(
                (connection, split) -> {
                    if (SPLITS.incrementAndGet() == 2) {
                        secondTable = split.splitId().contains("users") ? "users" : "visitors";
                        execute("INSERT INTO " + secondTable + " VALUES (5, 'Eve', 'Lima')");
                    }
                });

        try (CloseableIterator<String> iterator =
                read(createSource(hooks, 100, "users", "visitors"), 1)) {
            assertThat(take(iterator, 9)).contains(oldRow(secondTable, 5, "Eve", "Lima"));
            execute(change.alter(secondTable));
            // let the reader handle the DDL statement and complete a checkpoint
            Thread.sleep(2_000L);
            waitForCheckpoint(miniClusterResource.get().getMiniCluster());
            restartTaskManager(miniClusterResource.get().getMiniCluster(), () -> {});
            execute(change.insert(secondTable, 6, "Fay", "Bonn"));
            assertThat(take(iterator, 1))
                    .containsExactly(change.row(secondTable, 6, "Fay", "Bonn", "555"));
        }
    }

    /** See FLINK-35474. The first split is finished and the second one is not read yet. */
    @ParameterizedTest
    @EnumSource
    void testSchemaChangeWhileJobIsStopped(SchemaChange change) throws Exception {
        secondSplit = new CompletableFuture<>();
        final SnapshotPhaseHooks hooks = new SnapshotPhaseHooks();
        hooks.setPreLowWatermarkAction(
                (connection, split) -> {
                    if (SPLITS.incrementAndGet() == 2) {
                        secondSplit.join();
                    }
                });

        try (CloseableIterator<String> iterator = read(createSource(hooks, 2, "users"), 1)) {
            assertThat(take(iterator, 2))
                    .containsExactlyInAnyOrder(
                            oldRow("users", 1, "Ann", "Rome"), oldRow("users", 2, "Bob", "Oslo"));
            final MiniCluster miniCluster = miniClusterResource.get().getMiniCluster();
            final CompletableFuture<Void> stopped = miniCluster.terminateTaskManager(0);
            secondSplit.complete(null);
            stopped.get();
            execute(
                    "UPDATE users SET city = 'Nice' WHERE id = 1",
                    change.alter("users"),
                    change.insert("users", 5, "Eve", "Lima"));
            miniCluster.startTaskManager();

            assertThat(take(iterator, 4))
                    .containsExactlyInAnyOrder(
                            change.row("users", 3, "Cat", "Bern", "none"),
                            change.row("users", 4, "Dan", "Kyiv", "none"),
                            change.row("users", 5, "Eve", "Lima", "555"),
                            oldRow("users", 1, "Ann", "Nice"));
        }
    }

    /** The second DDL statement is the first event after the offset of the restored schema. */
    @Test
    void testSchemaChangeRightAfterFailover() throws Exception {
        try (CloseableIterator<String> iterator =
                read(createSource(new SnapshotPhaseHooks(), 100, "users"), 1)) {
            assertThat(take(iterator, 4)).hasSize(4);
            execute("ALTER TABLE users ADD COLUMN phone VARCHAR(20)");
            // let the reader handle the DDL statement and complete a checkpoint
            Thread.sleep(2_000L);
            waitForCheckpoint(miniClusterResource.get().getMiniCluster());
            restartTaskManager(miniClusterResource.get().getMiniCluster(), () -> {});
            execute(
                    "ALTER TABLE users DROP COLUMN name",
                    "INSERT INTO users VALUES (5, 'Lima', '555')");
            assertThat(take(iterator, 1)).containsExactly("users[id=5, city=Lima, phone=555]");
        }
    }

    /** The table can already be dropped when its earlier events are matched to the splits. */
    @Test
    void testTableIsDroppedAfterItWasRead() throws Exception {
        final SnapshotPhaseHooks hooks = new SnapshotPhaseHooks();
        hooks.setPostHighWatermarkAction(
                (connection, split) -> {
                    if (SPLITS.incrementAndGet() == 1) {
                        execute("UPDATE users SET city = 'Paris' WHERE id = 4");
                    }
                });
        hooks.setPreLowWatermarkAction(
                (connection, split) -> {
                    if (split.splitId().contains("visitors")) {
                        execute("DROP TABLE IF EXISTS users");
                    }
                });

        try (CloseableIterator<String> iterator =
                read(createSource(hooks, 2, "users", "visitors"), 1)) {
            assertThat(take(iterator, 8)).contains(oldRow("users", 4, "Dan", "Paris"));
            execute("INSERT INTO visitors VALUES (6, 'Fay', 'Bonn')");
            assertThat(take(iterator, 1)).containsExactly(oldRow("visitors", 6, "Fay", "Bonn"));
        }
    }

    /**
     * Online schema change tools create a copy of the table, alter it and rename it at the end.
     * After a restart, the copy is created before the offset from which the schema of the table is
     * valid.
     */
    @ParameterizedTest
    @EnumSource
    void testFailoverBeforeTableIsReplacedByItsCopy(SchemaChange change) throws Exception {
        // fail if a statement does not fit the schema that is known when it is read
        final Properties properties = new Properties();
        properties.setProperty("database.history.skip.unparseable.ddl", "false");
        execute("ALTER TABLE users ADD COLUMN previous INT");
        try (CloseableIterator<String> iterator =
                read(createSourceBuilder(100, "users").debeziumProperties(properties).build(), 1)) {
            assertThat(take(iterator, 4)).hasSize(4);
            execute(
                    // these columns are not in the schema that is used after the restart
                    "ALTER TABLE users CHANGE COLUMN previous prior INT",
                    "CREATE TABLE users_backup LIKE users",
                    "ALTER TABLE users CHANGE COLUMN prior previous INT",
                    "ALTER TABLE users DROP COLUMN previous",
                    "CREATE /* tool */ TABLE `_users_gho` LIKE `users`",
                    change.alter("_users_gho"),
                    "ALTER TABLE users COMMENT = 'altered'");
            // let the reader handle the DDL statements and complete a checkpoint
            Thread.sleep(2_000L);
            waitForCheckpoint(miniClusterResource.get().getMiniCluster());
            restartTaskManager(miniClusterResource.get().getMiniCluster(), () -> {});
            execute(
                    "INSERT INTO users VALUES (5, 'Eve', 'Lima')",
                    "RENAME TABLE users TO _users_del, _users_gho TO users",
                    change.insert("users", 6, "Fay", "Bonn"));
            assertThat(take(iterator, 2))
                    .containsExactly(
                            oldRow("users", 5, "Eve", "Lima"),
                            change.row("users", 6, "Fay", "Bonn", "555"));
        }
    }

    /** MySQL and Java compare these keys differently, so an event cannot be matched to a split. */
    @Test
    void testUpdateBetweenSplitsWithStringKeyWithoutBackfill() throws Exception {
        execute(
                "CREATE TABLE names (id VARCHAR(20) PRIMARY KEY, city VARCHAR(20))",
                "INSERT INTO names VALUES ('a', 'Rome'), ('B', 'Oslo'), ('c', 'Bern')");
        final SnapshotPhaseHooks hooks = new SnapshotPhaseHooks();
        hooks.setPostHighWatermarkAction(
                (connection, split) -> {
                    if (SPLITS.incrementAndGet() == 1) {
                        execute("UPDATE names SET city = 'Nice' WHERE id = 'a'");
                    }
                });
        final MySqlSource<String> source =
                createSourceBuilder(1, "names").skipSnapshotBackfill(true).build();
        source.setSnapshotHooks(hooks);

        assertThat(readRows(source, 1, 4))
                .containsExactlyInAnyOrder(
                        "names[id=a, city=Rome]",
                        "names[id=B, city=Oslo]",
                        "names[id=c, city=Bern]",
                        "names[id=a, city=Nice]");
    }

    /** The binlog contains all rows of such a table, also the ones from before the change. */
    @ParameterizedTest
    @EnumSource
    void testSchemaChangeOfTableThatIsCreatedDuringSnapshot(SchemaChange change) throws Exception {
        final SnapshotPhaseHooks hooks = new SnapshotPhaseHooks();
        hooks.setPostHighWatermarkAction(
                (connection, split) -> {
                    if (SPLITS.incrementAndGet() == 1) {
                        createTable("created");
                        execute(
                                change.alter("created"),
                                change.insert("created", 5, "Eve", "Lima"));
                    }
                });

        assertThat(readRows(createSource(hooks, 100, "users", "created"), 1, 9))
                .contains(
                        oldRow("created", 1, "Ann", "Rome"),
                        oldRow("created", 2, "Bob", "Oslo"),
                        oldRow("created", 3, "Cat", "Bern"),
                        oldRow("created", 4, "Dan", "Kyiv"),
                        change.row("created", 5, "Eve", "Lima", "555"));
    }

    /** The copy was created before the job started, so the source does not know its schema. */
    @ParameterizedTest
    @EnumSource
    void testTableIsReplacedByUnknownCopyAfterItWasRead(SchemaChange change) throws Exception {
        execute("CREATE TABLE _users_gho LIKE users", change.alter("_users_gho"));
        final SnapshotPhaseHooks hooks = new SnapshotPhaseHooks();
        hooks.setPostHighWatermarkAction(
                (connection, split) -> {
                    if (SPLITS.incrementAndGet() == 1) {
                        execute(
                                "INSERT INTO users VALUES (5, 'Eve', 'Lima')",
                                "RENAME TABLE users TO _users_del, _users_gho TO users",
                                change.insert("users", 6, "Fay", "Bonn"));
                    }
                });

        try (CloseableIterator<String> iterator = read(createSource(hooks, 100, "users"), 1)) {
            assertThat(take(iterator, 6))
                    .containsExactlyInAnyOrder(
                            oldRow("users", 1, "Ann", "Rome"),
                            oldRow("users", 2, "Bob", "Oslo"),
                            oldRow("users", 3, "Cat", "Bern"),
                            oldRow("users", 4, "Dan", "Kyiv"),
                            oldRow("users", 5, "Eve", "Lima"),
                            change.row("users", 6, "Fay", "Bonn", "555"));
            // the schema of the copy must also be used after a restart
            Thread.sleep(2_000L);
            waitForCheckpoint(miniClusterResource.get().getMiniCluster());
            restartTaskManager(miniClusterResource.get().getMiniCluster(), () -> {});
            execute(change.insert("users", 7, "Ann", "Graz"));
            assertThat(take(iterator, 1))
                    .containsExactly(change.row("users", 7, "Ann", "Graz", "555"));
        }
    }

    /** With GTIDs, nothing after the last statement tells that its transaction is finished. */
    @ParameterizedTest
    @ValueSource(
            strings = {
                "CREATE TABLE unrelated (id INT PRIMARY KEY)",
                "XA START 'xid'; INSERT INTO visitors VALUES (5, 'Eve', 'Lima'); XA END 'xid';"
                        + "XA PREPARE 'xid'; XA COMMIT 'xid'",
                "XA START 'xid'; INSERT INTO visitors VALUES (5, 'Eve', 'Lima'); XA END 'xid';"
                        + "XA PREPARE 'xid'"
            })
    void testBoundedReadingEndsAfterLastStatement(String statements) throws Exception {
        final String xid = database.getDatabaseName();
        final SnapshotPhaseHooks hooks = new SnapshotPhaseHooks();
        hooks.setPreHighWatermarkAction(
                (connection, split) -> {
                    if (SPLITS.incrementAndGet() == 1) {
                        execute("UPDATE users SET city = 'Nice' WHERE id = 1");
                        execute(statements.replace("xid", xid).split(";"));
                    }
                });
        final MySqlSource<String> source =
                createSourceBuilder(100, "users").startupOptions(StartupOptions.snapshot()).build();
        source.setSnapshotHooks(hooks);

        final List<String> rows = new ArrayList<>();
        try (CloseableIterator<String> iterator = read(source, 1)) {
            iterator.forEachRemaining(rows::add);
        }
        if (statements.endsWith("XA PREPARE 'xid'")) {
            execute("XA ROLLBACK '" + xid + "'");
        }
        assertThat(rows)
                .containsExactlyInAnyOrder(
                        oldRow("users", 1, "Ann", "Nice"),
                        oldRow("users", 2, "Bob", "Oslo"),
                        oldRow("users", 3, "Cat", "Bern"),
                        oldRow("users", 4, "Dan", "Kyiv"));
    }

    /** A savepoint is a statement in the binlog, but it does not end the transaction. */
    @Test
    void testBoundedReadingDoesNotEndAtSavepoint() throws Exception {
        final SnapshotPhaseHooks hooks = new SnapshotPhaseHooks();
        hooks.setPreHighWatermarkAction(
                (connection, split) -> {
                    if (SPLITS.incrementAndGet() == 1) {
                        execute(
                                "SET autocommit = 0",
                                "UPDATE users SET city = 'Nice' WHERE id = 1",
                                "SAVEPOINT first_update",
                                "UPDATE users SET city = 'Paris' WHERE id = 2",
                                "COMMIT");
                    }
                });

        assertThat(readRows(createSource(hooks, 100, "users"), 1, 4))
                .containsExactlyInAnyOrder(
                        oldRow("users", 1, "Ann", "Nice"),
                        oldRow("users", 2, "Bob", "Paris"),
                        oldRow("users", 3, "Cat", "Bern"),
                        oldRow("users", 4, "Dan", "Kyiv"));
    }

    /** The binlog reading continues before the statements that changed the table. */
    @ParameterizedTest
    @EnumSource
    void testSchemaChangeOfNewlyAddedTable(SchemaChange change, @TempDir Path savepointDir)
            throws Exception {
        DESERIALIZED_ROWS.set(0);
        StreamExecutionEnvironment env = createEnvironment(new Configuration(), 1);
        env.fromSource(
                        createSource(new SnapshotPhaseHooks(), 100, true, "users"),
                        WatermarkStrategy.noWatermarks(),
                        "MySQL source")
                .uid("source")
                .print();
        final JobClient job = env.executeAsync();
        waitUntilDeserialized(4);
        execute("UPDATE users SET city = 'Nice' WHERE id = 1");
        waitUntilDeserialized(5);
        final String savepoint =
                job.stopWithSavepoint(
                                false,
                                savepointDir.toUri().toString(),
                                SavepointFormatType.CANONICAL)
                        .get();
        // the binlog reading continues before this row, which has fewer columns than the table
        execute(
                "ALTER TABLE visitors DROP COLUMN city",
                "INSERT INTO visitors VALUES (9, 'Eve')",
                "DROP TABLE visitors");
        createTable("visitors");

        final SnapshotPhaseHooks hooks = new SnapshotPhaseHooks();
        hooks.setPreLowWatermarkAction(
                (connection, split) -> {
                    if (SPLITS.incrementAndGet() == 1) {
                        execute(
                                "INSERT INTO visitors VALUES (5, 'Eve', 'Lima')",
                                change.alter("visitors"));
                    }
                });
        final Configuration configuration = new Configuration();
        configuration.set(StateRecoveryOptions.SAVEPOINT_PATH, savepoint);
        configuration.set(StateRecoveryOptions.SAVEPOINT_IGNORE_UNCLAIMED_STATE, true);
        env = createEnvironment(configuration, 1);
        try (CloseableIterator<String> iterator =
                env.fromSource(
                                createSource(hooks, 2, true, "users", "visitors"),
                                WatermarkStrategy.noWatermarks(),
                                "MySQL source")
                        .uid("source")
                        .executeAndCollect()) {
            assertThat(take(iterator, 5))
                    .containsExactlyInAnyOrder(
                            change.row("visitors", 1, "Ann", "Rome", "none"),
                            change.row("visitors", 2, "Bob", "Oslo", "none"),
                            change.row("visitors", 3, "Cat", "Bern", "none"),
                            change.row("visitors", 4, "Dan", "Kyiv", "none"),
                            change.row("visitors", 5, "Eve", "Lima", "none"));
            execute(
                    change.insert("visitors", 6, "Fay", "Bonn"),
                    "INSERT INTO users VALUES (6, 'Fay', 'Bonn')");
            assertThat(take(iterator, 2))
                    .containsExactlyInAnyOrder(
                            change.row("visitors", 6, "Fay", "Bonn", "555"),
                            oldRow("users", 6, "Fay", "Bonn"));
        }
    }

    @Test
    void testManySchemaChangesWithParallelReaders() throws Exception {
        final int tables = 6;
        final List<String> names = new ArrayList<>();
        final List<String> expected = new ArrayList<>();
        for (int i = 0; i < tables; i++) {
            names.add("many" + i);
            createTable("many" + i);
        }
        final SnapshotPhaseHooks hooks = new SnapshotPhaseHooks();
        hooks.setPostHighWatermarkAction(
                (connection, split) -> {
                    if (SPLITS.incrementAndGet() == 2) {
                        for (int i = 0; i < tables; i++) {
                            execute(
                                    "INSERT INTO many" + i + " VALUES (5, 'Eve', 'Lima')",
                                    "ALTER TABLE many" + i + " DROP COLUMN name",
                                    "INSERT INTO many" + i + " VALUES (6, 'Bonn')",
                                    "ALTER TABLE many" + i + " ADD COLUMN phone VARCHAR(20)",
                                    "INSERT INTO many" + i + " VALUES (7, 'Turin', '555')");
                        }
                    }
                });
        for (int i = 0; i < tables; i++) {
            for (int id = 1; id <= 7; id++) {
                expected.add("many" + i + ":" + id);
            }
        }

        final List<String> rows =
                readRows(createSource(hooks, 2, names.toArray(new String[0])), 4, expected.size());
        assertThat(
                        rows.stream()
                                .map(row -> row.replaceAll("\\[id=(\\d+), .*", ":$1"))
                                .collect(Collectors.toList()))
                .containsExactlyInAnyOrderElementsOf(expected);
        // every value is in its own column
        assertThat(rows)
                .allMatch(
                        row ->
                                row.matches(
                                        "many\\d\\[id=\\d"
                                                + "(, name=(Ann|Bob|Cat|Dan|Eve))?"
                                                + ", city=(Rome|Oslo|Bern|Kyiv|Lima|Bonn|Turin)"
                                                + "(, phone=(null|555))?]"));
    }

    // ------------------------------------------------------------------------------------------

    private static void createTable(String table) {
        execute(
                "CREATE TABLE "
                        + table
                        + " (id INT PRIMARY KEY, name "
                        + NAMES
                        + ", city VARCHAR(20))",
                "INSERT INTO "
                        + table
                        + " VALUES (1, 'Ann', 'Rome'), (2, 'Bob', 'Oslo'),"
                        + " (3, 'Cat', 'Bern'), (4, 'Dan', 'Kyiv')");
    }

    private static String oldRow(String table, int id, String name, String city) {
        return String.format("%s[id=%d, name=%s, city=%s]", table, id, name, city);
    }

    private static MySqlSource<String> createSource(
            SnapshotPhaseHooks hooks, int splitSize, String... tables) {
        return createSource(hooks, splitSize, false, tables);
    }

    private static MySqlSource<String> createSource(
            SnapshotPhaseHooks hooks,
            int splitSize,
            boolean scanNewlyAddedTables,
            String... tables) {
        final MySqlSource<String> source =
                createSourceBuilder(splitSize, tables)
                        .scanNewlyAddedTableEnabled(scanNewlyAddedTables)
                        .build();
        source.setSnapshotHooks(hooks);
        return source;
    }

    private static MySqlSourceBuilder<String> createSourceBuilder(int splitSize, String... tables) {
        return MySqlSource.<String>builder()
                .hostname(MYSQL_CONTAINER.getHost())
                .port(MYSQL_CONTAINER.getDatabasePort())
                .databaseList(database.getDatabaseName())
                .tableList(
                        Arrays.stream(tables)
                                .map(table -> database.getDatabaseName() + "." + table)
                                .toArray(String[]::new))
                .username(database.getUsername())
                .password(database.getPassword())
                .serverId("5400-5410")
                .serverTimeZone("UTC")
                .splitSize(splitSize)
                .deserializer(new RowDeserializationSchema());
    }

    private static CloseableIterator<String> read(MySqlSource<String> source, int parallelism)
            throws Exception {
        return createEnvironment(new Configuration(), parallelism)
                .fromSource(source, WatermarkStrategy.noWatermarks(), "MySQL source")
                .executeAndCollect();
    }

    private static StreamExecutionEnvironment createEnvironment(
            Configuration configuration, int parallelism) {
        final StreamExecutionEnvironment env =
                StreamExecutionEnvironment.getExecutionEnvironment(configuration);
        env.setParallelism(parallelism);
        env.enableCheckpointing(500L);
        return env;
    }

    private static void waitUntilDeserialized(int rows) throws InterruptedException {
        while (DESERIALIZED_ROWS.get() < rows) {
            Thread.sleep(50L);
        }
    }

    private static List<String> readRows(MySqlSource<String> source, int parallelism, int count)
            throws Exception {
        try (CloseableIterator<String> iterator = read(source, parallelism)) {
            return take(iterator, count);
        }
    }

    private static List<String> take(CloseableIterator<String> iterator, int count) {
        final List<String> rows = new ArrayList<>();
        while (rows.size() < count) {
            rows.add(iterator.next());
        }
        return rows;
    }

    private static Connection connect() throws SQLException {
        return DriverManager.getConnection(
                MYSQL_CONTAINER.getJdbcUrl(database.getDatabaseName()),
                database.getUsername(),
                database.getPassword());
    }

    private static void execute(String... statements) {
        try (Connection connection = connect();
                Statement statement = connection.createStatement()) {
            for (String sql : statements) {
                statement.execute(sql);
            }
        } catch (SQLException e) {
            throw new RuntimeException(e);
        }
    }

    private static void waitUntilDdlIsBlocked() {
        try (Connection connection = connect();
                Statement statement = connection.createStatement()) {
            boolean blocked = false;
            while (!blocked) {
                assertThat(concurrentDdl).isNotDone();
                try (ResultSet processes = statement.executeQuery("SHOW PROCESSLIST")) {
                    while (processes.next()) {
                        blocked |=
                                "Waiting for table metadata lock"
                                        .equals(processes.getString("State"));
                    }
                }
                Thread.sleep(50L);
            }
        } catch (SQLException | InterruptedException e) {
            throw new RuntimeException(e);
        }
    }

    /** Writes a row as its table name with the names and values of its columns. */
    private static class RowDeserializationSchema implements DebeziumDeserializationSchema<String> {

        @Override
        public void deserialize(SourceRecord record, Collector<String> out) {
            DESERIALIZED_ROWS.incrementAndGet();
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
