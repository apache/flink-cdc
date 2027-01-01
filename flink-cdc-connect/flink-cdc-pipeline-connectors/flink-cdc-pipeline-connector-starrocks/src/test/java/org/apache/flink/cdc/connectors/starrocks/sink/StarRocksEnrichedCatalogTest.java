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

package org.apache.flink.cdc.connectors.starrocks.sink;

import com.starrocks.connector.flink.catalog.StarRocksCatalogException;
import com.starrocks.connector.flink.catalog.StarRocksColumn;
import org.assertj.core.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.lang.reflect.InvocationTargetException;
import java.sql.Connection;
import java.sql.SQLException;
import java.sql.SQLRecoverableException;
import java.sql.SQLTransientException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

/** Unit tests for {@link StarRocksEnrichedCatalog}. */
class StarRocksEnrichedCatalogTest {

    private static final long TIMEOUT_SECOND = 100L;
    private static final List<StarRocksColumn> TARGETS =
            Collections.singletonList(varcharColumn("name"));

    @Test
    void testLoadColumnAttributesWrapsSqlException() {
        StarRocksEnrichedCatalog catalog =
                new StarRocksEnrichedCatalog("jdbc:mysql://127.0.0.1:9030", "root", "") {
                    @Override
                    Connection getConnection() {
                        throw new RuntimeException(
                                new SQLException("simulated metadata lookup failure"));
                    }
                };

        Assertions.assertThatThrownBy(() -> catalog.loadColumnAttributes("db", "tbl"))
                .isInstanceOf(StarRocksCatalogException.class)
                .hasMessageContaining("Failed to get column attributes for `db`.`tbl`.")
                .rootCause()
                .isInstanceOf(SQLException.class)
                .hasMessageContaining("simulated metadata lookup failure");
    }

    @Test
    void testAlterColumnTypesThrowsWhenColumnMissing() {
        AtomicBoolean alterExecuted = new AtomicBoolean(false);
        StarRocksEnrichedCatalog catalog =
                new StarRocksEnrichedCatalog("jdbc:mysql://127.0.0.1:9030", "root", "") {
                    @Override
                    Map<String, StarRocksEnrichedCatalog.ExistingColumnAttributes>
                            loadColumnAttributes(String databaseName, String tableName) {
                        return Collections.emptyMap();
                    }

                    @Override
                    void executeUpdateStatement(String sql) {
                        alterExecuted.set(true);
                    }
                };

        Assertions.assertThatThrownBy(
                        () ->
                                catalog.alterColumnTypes(
                                        "db",
                                        "tbl",
                                        Collections.singletonList(varcharColumn("missing_col")),
                                        TIMEOUT_SECOND))
                .isInstanceOf(StarRocksCatalogException.class)
                .hasMessageContaining("Column `db`.`tbl`.`missing_col` does not exist.");
        Assertions.assertThat(alterExecuted).isFalse();
    }

    @Test
    void testAlterColumnTypesPropagatesLookupFailureWithoutExecutingAlter() {
        AtomicBoolean alterExecuted = new AtomicBoolean(false);
        StarRocksEnrichedCatalog catalog =
                new StarRocksEnrichedCatalog("jdbc:mysql://127.0.0.1:9030", "root", "") {
                    @Override
                    Map<String, StarRocksEnrichedCatalog.ExistingColumnAttributes>
                            loadColumnAttributes(String databaseName, String tableName) {
                        throw new StarRocksCatalogException(
                                "Failed to get column attributes for `db`.`tbl`.",
                                new SQLException("simulated metadata lookup failure"));
                    }

                    @Override
                    void executeUpdateStatement(String sql) {
                        alterExecuted.set(true);
                    }
                };

        Assertions.assertThatThrownBy(
                        () ->
                                catalog.alterColumnTypes(
                                        "db",
                                        "tbl",
                                        Collections.singletonList(varcharColumn("name")),
                                        TIMEOUT_SECOND))
                .isInstanceOf(StarRocksCatalogException.class)
                .hasMessageContaining("Failed to get column attributes for `db`.`tbl`.");
        Assertions.assertThat(alterExecuted).isFalse();
    }

    @Test
    void testAlterColumnTypesEscapesRetrievedDefaultAndComment() throws Exception {
        AtomicReference<String> executedSql = new AtomicReference<>();
        StarRocksEnrichedCatalog catalog =
                catalogForAlter(
                        Collections.singletonMap(
                                "name",
                                new StarRocksEnrichedCatalog.ExistingColumnAttributes(
                                        "VARCHAR(10)",
                                        true,
                                        Optional.of("a\"b\\c"),
                                        Optional.of("c\"d\\e"))),
                        executedSql);

        catalog.alterColumnTypes(
                "db", "tbl", Collections.singletonList(varcharColumn("name")), TIMEOUT_SECOND);

        Assertions.assertThat(executedSql.get())
                .isEqualTo(
                        "ALTER TABLE `db`.`tbl` MODIFY COLUMN `name` VARCHAR(20) NULL"
                                + " DEFAULT \"a\\\"b\\\\c\" COMMENT \"c\\\"d\\\\e\""
                                + " PROPERTIES (\"timeout\" = \"100\")");
    }

    @Test
    void testAlterColumnTypesDoesNotDoubleEscapePreEscapedAttributes() throws Exception {
        AtomicReference<String> executedSql = new AtomicReference<>();
        StarRocksEnrichedCatalog catalog =
                catalogForAlter(
                        Collections.singletonMap(
                                "name",
                                new StarRocksEnrichedCatalog.ExistingColumnAttributes(
                                        "VARCHAR(10)",
                                        true,
                                        Optional.of("raw-default"),
                                        Optional.of("raw-comment"))),
                        executedSql);

        StarRocksColumn preEscaped =
                new StarRocksColumn.Builder()
                        .setColumnName("name")
                        .setOrdinalPosition(0)
                        .setDataType("varchar")
                        .setColumnSize(20)
                        .setNullable(true)
                        .setDefaultValue("a\\\"b\\\\c")
                        .setColumnComment("c\\\"d\\\\e")
                        .build();

        catalog.alterColumnTypes(
                "db", "tbl", Collections.singletonList(preEscaped), TIMEOUT_SECOND);

        Assertions.assertThat(executedSql.get())
                .isEqualTo(
                        "ALTER TABLE `db`.`tbl` MODIFY COLUMN `name` VARCHAR(20) NULL"
                                + " DEFAULT \"a\\\"b\\\\c\" COMMENT \"c\\\"d\\\\e\""
                                + " PROPERTIES (\"timeout\" = \"100\")");
    }

    @Test
    void testAlterColumnTypesOmitsDefaultAndCommentWhenLookupReturnsNull() throws Exception {
        AtomicReference<String> executedSql = new AtomicReference<>();
        StarRocksEnrichedCatalog catalog =
                catalogForAlter(
                        Collections.singletonMap(
                                "name",
                                new StarRocksEnrichedCatalog.ExistingColumnAttributes(
                                        "VARCHAR(10)", true, Optional.empty(), Optional.empty())),
                        executedSql);

        catalog.alterColumnTypes(
                "db", "tbl", Collections.singletonList(varcharColumn("name")), TIMEOUT_SECOND);

        Assertions.assertThat(executedSql.get())
                .isEqualTo(
                        "ALTER TABLE `db`.`tbl` MODIFY COLUMN `name` VARCHAR(20) NULL"
                                + " PROPERTIES (\"timeout\" = \"100\")");
    }

    @Test
    void testAlterColumnTypesPreservesEmptyStringDefault() throws Exception {
        AtomicReference<String> executedSql = new AtomicReference<>();
        StarRocksEnrichedCatalog catalog =
                catalogForAlter(
                        Collections.singletonMap(
                                "name",
                                new StarRocksEnrichedCatalog.ExistingColumnAttributes(
                                        "VARCHAR(10)", true, Optional.of(""), Optional.empty())),
                        executedSql);

        catalog.alterColumnTypes(
                "db", "tbl", Collections.singletonList(varcharColumn("name")), TIMEOUT_SECOND);

        Assertions.assertThat(executedSql.get())
                .isEqualTo(
                        "ALTER TABLE `db`.`tbl` MODIFY COLUMN `name` VARCHAR(20) NULL DEFAULT \"\""
                                + " PROPERTIES (\"timeout\" = \"100\")");
    }

    @Test
    void testAlterColumnTypesMatchesExistingColumnCaseInsensitively() throws Exception {
        AtomicReference<String> executedSql = new AtomicReference<>();
        StarRocksEnrichedCatalog catalog =
                catalogForAlter(
                        Collections.singletonMap(
                                "b",
                                new StarRocksEnrichedCatalog.ExistingColumnAttributes(
                                        "VARCHAR(10)",
                                        true,
                                        Optional.of("xyz"),
                                        Optional.of("abc"))),
                        executedSql);

        catalog.alterColumnTypes(
                "db", "tbl", Collections.singletonList(varcharColumn("B")), TIMEOUT_SECOND);

        Assertions.assertThat(executedSql.get())
                .isEqualTo(
                        "ALTER TABLE `db`.`tbl` MODIFY COLUMN `B` VARCHAR(20) NULL"
                                + " DEFAULT \"xyz\" COMMENT \"abc\""
                                + " PROPERTIES (\"timeout\" = \"100\")");
    }

    @Test
    void testAlterColumnTypesLoadsMetadataOnceAndSubmitsSingleAlter() throws Exception {
        AtomicInteger loadCount = new AtomicInteger();
        AtomicInteger alterCount = new AtomicInteger();
        AtomicInteger waitCount = new AtomicInteger();
        List<String> executedSql = new ArrayList<>();

        Map<String, StarRocksEnrichedCatalog.ExistingColumnAttributes> attributes = new HashMap<>();
        attributes.put(
                "c1",
                new StarRocksEnrichedCatalog.ExistingColumnAttributes(
                        "VARCHAR(10)", true, Optional.of("d1"), Optional.of("m1")));
        attributes.put(
                "c2",
                new StarRocksEnrichedCatalog.ExistingColumnAttributes(
                        "VARCHAR(10)", true, Optional.of("d2"), Optional.of("m2")));

        StarRocksEnrichedCatalog catalog =
                new CatalogWithEmptyHistory() {
                    @Override
                    Map<String, StarRocksEnrichedCatalog.ExistingColumnAttributes>
                            loadColumnAttributes(String databaseName, String tableName) {
                        loadCount.incrementAndGet();
                        return attributes;
                    }

                    @Override
                    void executeUpdateStatement(String sql) {
                        alterCount.incrementAndGet();
                        executedSql.add(sql);
                    }

                    @Override
                    void waitUntilAlterFinished(
                            String databaseName,
                            String tableName,
                            long baselineJobId,
                            List<StarRocksColumn> targets,
                            long timeoutSecond) {
                        waitCount.incrementAndGet();
                    }
                };

        catalog.alterColumnTypes(
                "db",
                "tbl",
                Arrays.asList(varcharColumn("c1"), varcharColumn("C2")),
                TIMEOUT_SECOND);

        Assertions.assertThat(loadCount).hasValue(1);
        Assertions.assertThat(alterCount).hasValue(1);
        Assertions.assertThat(waitCount).hasValue(1);
        Assertions.assertThat(executedSql)
                .containsExactly(
                        "ALTER TABLE `db`.`tbl` MODIFY COLUMN `c1` VARCHAR(20) NULL"
                                + " DEFAULT \"d1\" COMMENT \"m1\","
                                + " MODIFY COLUMN `C2` VARCHAR(20) NULL"
                                + " DEFAULT \"d2\" COMMENT \"m2\""
                                + " PROPERTIES (\"timeout\" = \"100\")");
    }

    @Test
    void testAlterColumnTypesRejectsInvalidArguments() {
        StarRocksEnrichedCatalog catalog =
                new StarRocksEnrichedCatalog("jdbc:mysql://127.0.0.1:9030", "root", "");

        Assertions.assertThatThrownBy(
                        () -> catalog.alterColumnTypes("db", "tbl", null, TIMEOUT_SECOND))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("columns cannot be empty.");
        Assertions.assertThatThrownBy(
                        () ->
                                catalog.alterColumnTypes(
                                        "db", "tbl", Collections.emptyList(), TIMEOUT_SECOND))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("columns cannot be empty.");
        Assertions.assertThatThrownBy(
                        () ->
                                catalog.alterColumnTypes(
                                        "db",
                                        "tbl",
                                        Collections.singletonList(varcharColumn("name")),
                                        0L))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("Timeout must be positive");
        Assertions.assertThatThrownBy(
                        () ->
                                catalog.alterColumnTypes(
                                        "db",
                                        "tbl",
                                        Collections.singletonList(varcharColumn(" ")),
                                        TIMEOUT_SECOND))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("column name cannot be null or empty.");
    }

    @Test
    void testDoesNotRetryConnectionFailureDuringAlterSubmission() {
        AtomicInteger submits = new AtomicInteger();
        StarRocksEnrichedCatalog catalog =
                new CatalogWithEmptyHistory() {
                    @Override
                    Map<String, StarRocksEnrichedCatalog.ExistingColumnAttributes>
                            loadColumnAttributes(String databaseName, String tableName) {
                        return Collections.singletonMap(
                                "name",
                                new StarRocksEnrichedCatalog.ExistingColumnAttributes(
                                        "VARCHAR(10)", true, Optional.empty(), Optional.empty()));
                    }

                    @Override
                    void executeUpdateStatement(String sql) {
                        submits.incrementAndGet();
                        throw new RuntimeException(new SQLException("Connection lost", "08S01"));
                    }

                    @Override
                    void waitUntilAlterFinished(
                            String databaseName,
                            String tableName,
                            long baselineJobId,
                            List<StarRocksColumn> targets,
                            long timeoutSecond) {
                        throw new AssertionError(
                                "should not wait for an alter that was not submitted");
                    }
                };

        Assertions.assertThatThrownBy(
                        () ->
                                catalog.alterColumnTypes(
                                        "db",
                                        "tbl",
                                        Collections.singletonList(varcharColumn("name")),
                                        TIMEOUT_SECOND))
                .isInstanceOf(StarRocksCatalogException.class)
                .hasMessageContaining("Failed to alter table db.tbl modify column type")
                .rootCause()
                .isInstanceOf(SQLException.class)
                .hasMessage("Connection lost");
        Assertions.assertThat(submits).hasValue(1);
    }

    @Test
    void testAlterColumnTypesPropagatesWaitFailure() {
        StarRocksEnrichedCatalog catalog =
                new CatalogWithEmptyHistory() {
                    @Override
                    Map<String, StarRocksEnrichedCatalog.ExistingColumnAttributes>
                            loadColumnAttributes(String databaseName, String tableName) {
                        return Collections.singletonMap(
                                "name",
                                new StarRocksEnrichedCatalog.ExistingColumnAttributes(
                                        "VARCHAR(10)", true, Optional.empty(), Optional.empty()));
                    }

                    @Override
                    void executeUpdateStatement(String sql) {}

                    @Override
                    void waitUntilAlterFinished(
                            String databaseName,
                            String tableName,
                            long baselineJobId,
                            List<StarRocksColumn> targets,
                            long timeoutSecond) {
                        throw new StarRocksCatalogException(
                                "Alter job is cancelled for `db`.`tbl`, jobId=2");
                    }
                };

        Assertions.assertThatThrownBy(
                        () ->
                                catalog.alterColumnTypes(
                                        "db",
                                        "tbl",
                                        Collections.singletonList(varcharColumn("name")),
                                        TIMEOUT_SECOND))
                .isInstanceOf(StarRocksCatalogException.class)
                .hasMessage("Alter job is cancelled for `db`.`tbl`, jobId=2");
    }

    @Test
    void testWaitUntilAlterFinishedThrowsOnCancelled() {
        AtomicBoolean running = new AtomicBoolean(true);
        StarRocksEnrichedCatalog catalog =
                catalogForWait(
                        () -> Optional.of(running.getAndSet(false) ? "RUNNING" : "CANCELLED"));

        Assertions.assertThatThrownBy(
                        () ->
                                catalog.waitUntilAlterFinished(
                                        "db", "tbl", 1L, TARGETS, TIMEOUT_SECOND))
                .isInstanceOf(StarRocksCatalogException.class)
                .hasMessageContaining("Alter job is cancelled")
                .hasMessageContaining("jobId=2");
    }

    @Test
    void testWaitUntilAlterFinishedTimesOutWhileRunning() {
        StarRocksEnrichedCatalog catalog = catalogForWait(() -> Optional.of("RUNNING"));

        Assertions.assertThatThrownBy(
                        () -> catalog.waitUntilAlterFinished("db", "tbl", 1L, TARGETS, 1L))
                .isInstanceOf(StarRocksCatalogException.class)
                .hasMessageContaining("does not finish before timeout")
                .hasMessageContaining("RUNNING");
    }

    @Test
    void testWaitUntilAlterFinishedRetriesTransientQueryFailures() {
        AtomicInteger attempts = new AtomicInteger();
        StarRocksEnrichedCatalog catalog =
                catalogForWait(
                        () -> {
                            int attempt = attempts.incrementAndGet();
                            if (attempt <= 2) {
                                throw new SQLTransientException("transient SHOW ALTER failure");
                            }
                            return Optional.of("FINISHED");
                        });

        catalog.waitUntilAlterFinished("db", "tbl", 1L, TARGETS, TIMEOUT_SECOND);
        Assertions.assertThat(attempts).hasValue(3);
    }

    @Test
    void testWaitUntilAlterFinishedWaitsForRunningJobToFinish() {
        AtomicInteger attempts = new AtomicInteger();
        StarRocksEnrichedCatalog catalog =
                catalogForWait(
                        () -> {
                            int attempt = attempts.incrementAndGet();
                            return Optional.of(attempt < 3 ? "RUNNING" : "FINISHED");
                        });

        catalog.waitUntilAlterFinished("db", "tbl", 1L, TARGETS, TIMEOUT_SECOND);
        Assertions.assertThat(attempts).hasValue(3);
    }

    @Test
    void testWaitUntilAlterFinishedWaitsForJobToBecomeVisible() {
        AtomicInteger attempts = new AtomicInteger();
        StarRocksEnrichedCatalog catalog =
                catalogForWait(
                        () -> {
                            int attempt = attempts.incrementAndGet();
                            if (attempt == 1) {
                                return Optional.empty();
                            }
                            return Optional.of(attempt == 2 ? "PENDING" : "FINISHED");
                        });

        catalog.waitUntilAlterFinished("db", "tbl", 1L, TARGETS, TIMEOUT_SECOND);
        Assertions.assertThat(attempts).hasValue(3);
    }

    @Test
    void testWaitUntilAlterFinishedThrowsAfterConsecutiveQueryFailures() {
        AtomicInteger attempts = new AtomicInteger();
        StarRocksEnrichedCatalog catalog =
                catalogForWait(
                        () -> {
                            attempts.incrementAndGet();
                            throw new SQLTransientException("SHOW ALTER failure");
                        });

        Assertions.assertThatThrownBy(
                        () ->
                                catalog.waitUntilAlterFinished(
                                        "db", "tbl", 1L, TARGETS, TIMEOUT_SECOND))
                .isInstanceOf(StarRocksCatalogException.class)
                .hasMessageContaining("Failed to get alter job state for `db`.`tbl`")
                .rootCause()
                .isInstanceOf(SQLException.class)
                .hasMessageContaining("SHOW ALTER failure");
        Assertions.assertThat(attempts).hasValue(4);
    }

    @Test
    void testWaitUntilAlterFinishedResetsRetryCounterAfterSuccessfulQuery() {
        AtomicInteger attempts = new AtomicInteger();
        StarRocksEnrichedCatalog catalog =
                catalogForWait(
                        () -> {
                            int attempt = attempts.incrementAndGet();
                            if (attempt <= 3 || (attempt > 4 && attempt <= 7)) {
                                throw new SQLTransientException("transient SHOW ALTER failure");
                            }
                            return Optional.of(attempt == 4 ? "RUNNING" : "FINISHED");
                        });

        catalog.waitUntilAlterFinished("db", "tbl", 1L, TARGETS, TIMEOUT_SECOND);
        Assertions.assertThat(attempts).hasValue(8);
    }

    @Test
    void testWaitUntilAlterFinishedPropagatesInterruption() {
        StarRocksEnrichedCatalog catalog = catalogForWait(() -> Optional.of("RUNNING"));

        Thread.currentThread().interrupt();
        try {
            Assertions.assertThatThrownBy(
                            () ->
                                    catalog.waitUntilAlterFinished(
                                            "db", "tbl", 1L, TARGETS, TIMEOUT_SECOND))
                    .isInstanceOf(StarRocksCatalogException.class)
                    .hasMessageContaining("Interrupted while waiting for alter job");
            Assertions.assertThat(Thread.currentThread().isInterrupted()).isTrue();
        } finally {
            Thread.interrupted();
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void testReplaySkipsDdlAndJobLookup(boolean hasCancelledHistory) {
        List<String> sql = new ArrayList<>();
        Map<Long, StarRocksEnrichedCatalog.AlterJob> history =
                hasCancelledHistory ? job("CANCELLED") : Collections.emptyMap();
        ScriptedCatalog catalog =
                new ScriptedCatalog("VARCHAR(20)") {
                    @Override
                    AlterJobSnapshot getAlterJobs(String db, String table, Long baseline) {
                        pollTimes.add(now);
                        return new AlterJobSnapshot(history, false);
                    }

                    @Override
                    void executeUpdateStatement(String statement) {
                        sql.add(statement);
                    }
                };

        catalog.alterColumnTypes("db", "tbl", TARGETS, TIMEOUT_SECOND);

        Assertions.assertThat(sql).isEmpty();
        Assertions.assertThat(catalog.pollTimes).isEmpty();
    }

    @Test
    void testPreserveBareVarbinaryWithoutIgnoringExplicitLengths() {
        AtomicReference<String> sql = new AtomicReference<>();
        StarRocksEnrichedCatalog catalog =
                catalogForAlter(
                        Map.of(
                                "implicit", attributes("VARBINARY"),
                                "explicit", attributes("VARBINARY(17)")),
                        sql);

        catalog.alterColumnTypes(
                "db",
                "tbl",
                List.of(
                        new StarRocksColumn.Builder()
                                .setColumnName("implicit")
                                .setDataType("VARBINARY")
                                .setColumnSize(32)
                                .build(),
                        new StarRocksColumn.Builder()
                                .setColumnName("explicit")
                                .setDataType("VARBINARY")
                                .setColumnSize(32)
                                .build()),
                TIMEOUT_SECOND);

        Assertions.assertThat(sql.get())
                .isEqualTo(
                        "ALTER TABLE `db`.`tbl` MODIFY COLUMN `explicit` VARBINARY(32) NULL"
                                + " PROPERTIES (\"timeout\" = \"100\")");
    }

    @Test
    void testVarbinaryDefaultCapacityMatchesOnlyEquivalentPhysicalTypes() {
        StarRocksColumn bare =
                new StarRocksColumn.Builder()
                        .setColumnName("payload")
                        .setDataType("VARBINARY")
                        .build();
        StarRocksColumn max =
                new StarRocksColumn.Builder()
                        .setColumnName("payload")
                        .setDataType("VARBINARY")
                        .setColumnSize(StarRocksUtils.MAX_VARBINARY_SIZE)
                        .build();

        Assertions.assertThat(attributes("VARBINARY").differencesFrom(max)).isEmpty();
        Assertions.assertThat(attributes("VARBINARY(1048576)").differencesFrom(bare)).isEmpty();
        Assertions.assertThat(attributes("VARBINARY(32)").differencesFrom(bare)).isNotEmpty();
    }

    @Test
    void testPreserveBareVarbinaryWhenNullabilityChanges() {
        AtomicReference<String> sql = new AtomicReference<>();
        StarRocksEnrichedCatalog catalog =
                catalogForAlter(Map.of("payload", attributes("VARBINARY")), sql);
        StarRocksColumn target =
                new StarRocksColumn.Builder()
                        .setColumnName("payload")
                        .setDataType("VARBINARY")
                        .setColumnSize(32)
                        .setNullable(false)
                        .build();

        catalog.alterColumnTypes("db", "tbl", List.of(target), TIMEOUT_SECOND);

        Assertions.assertThat(sql.get()).contains("MODIFY COLUMN `payload` VARBINARY NOT NULL");
    }

    @Test
    void testPartialReplayOnlySubmitsUnsatisfiedColumns() {
        AtomicReference<String> sql = new AtomicReference<>();
        StarRocksEnrichedCatalog catalog =
                catalogForAlter(
                        Map.of(
                                "applied", attributes("VARCHAR(20)"),
                                "pending", attributes("VARCHAR(10)")),
                        sql);

        catalog.alterColumnTypes(
                "db", "tbl", List.of(varcharColumn("applied"), varcharColumn("pending")), 100L);

        Assertions.assertThat(sql.get())
                .isEqualTo(
                        "ALTER TABLE `db`.`tbl` MODIFY COLUMN `pending` VARCHAR(20) NULL"
                                + " PROPERTIES (\"timeout\" = \"100\")");
    }

    @ParameterizedTest
    @ValueSource(strings = {"nullability", "default", "comment"})
    void testSameTypeWithDifferentColumnDefinitionStillSubmitsAlter(String difference) {
        StarRocksColumn target =
                new StarRocksColumn.Builder()
                        .setColumnName("name")
                        .setDataType("VARCHAR")
                        .setColumnSize(20)
                        .setNullable(!"nullability".equals(difference))
                        .setDefaultValue("default".equals(difference) ? "" : null)
                        .setColumnComment("comment".equals(difference) ? "new" : null)
                        .build();
        AtomicReference<String> sql = new AtomicReference<>();
        StarRocksEnrichedCatalog catalog =
                catalogForAlter(Map.of("name", attributes("VARCHAR(20)")), sql);

        catalog.alterColumnTypes("db", "tbl", List.of(target), 100L);

        Assertions.assertThat(sql.get()).startsWith("ALTER TABLE `db`.`tbl` MODIFY COLUMN `name`");
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void testUnrelatedFinishedJobDoesNotHideCancelledModify(boolean observeRunningJobFirst) {
        ScriptedCatalog catalog =
                new ScriptedCatalog("VARCHAR(10)") {
                    @Override
                    Map<Long, AlterJob> pollJobs() {
                        if (observeRunningJobFirst && now == 0) {
                            return job("RUNNING");
                        }
                        return Map.of(
                                2L, new AlterJob(2L, "CANCELLED", "user cancelled MODIFY"),
                                3L, new AlterJob(3L, "FINISHED", ""));
                    }
                };

        Assertions.assertThatThrownBy(
                        () -> catalog.waitUntilAlterFinished("db", "tbl", 1L, TARGETS, 4L))
                .isInstanceOf(StarRocksCatalogException.class)
                .hasMessageContaining("user cancelled MODIFY")
                .hasMessageContaining("jobId=3, state=FINISHED")
                .hasMessageContaining("the cancellation could not be attributed to this ALTER")
                .hasMessageContaining("name: expected type VARCHAR(20), actual VARCHAR(10)");
    }

    @ParameterizedTest
    @CsvSource({
        "NONE,No newer alter job was visible",
        "CANCELLED,the cancellation could not be attributed to this ALTER",
        "FINISHED,A finished candidate was visible",
        "PENDING,Only non-terminal candidate jobs were visible"
    })
    void testTimeoutDescribesCandidateAndColumnDifferences(String state, String reason) {
        StarRocksColumn target =
                new StarRocksColumn.Builder()
                        .setColumnName("name")
                        .setDataType("VARCHAR")
                        .setColumnSize(20)
                        .setNullable(false)
                        .setDefaultValue("target default")
                        .setColumnComment("target comment")
                        .build();
        ScriptedCatalog catalog =
                new ScriptedCatalog("VARCHAR(10)") {
                    @Override
                    Map<Long, AlterJob> pollJobs() {
                        return "NONE".equals(state) ? Collections.emptyMap() : job(state);
                    }
                };

        Assertions.assertThatThrownBy(
                        () ->
                                catalog.waitUntilAlterFinished(
                                        "db",
                                        "tbl",
                                        1L,
                                        List.of(target, varcharColumn("missing")),
                                        1L))
                .isInstanceOf(StarRocksCatalogException.class)
                .hasMessageContaining("does not finish before timeout")
                .hasMessageContaining(reason)
                .hasMessageContaining(
                        "name: expected type VARCHAR(20), actual VARCHAR(10), "
                                + "expected nullable=false, actual=true, default differs, comment differs")
                .hasMessageContaining("missing: column not found")
                .hasMessageNotContaining("target default")
                .hasMessageNotContaining("target comment");
        Assertions.assertThat(catalog.pollTimes).containsExactly(0L, 1L);
    }

    @Test
    void testDoesNotSwitchJobsWhenTrackedJobDisappears() {
        ScriptedCatalog catalog =
                new ScriptedCatalog("VARCHAR(10)") {
                    @Override
                    Map<Long, AlterJob> pollJobs() {
                        if (now == 0) {
                            return job("RUNNING");
                        }
                        columnType = "VARCHAR(20)";
                        return Map.of(3L, new AlterJob(3L, "RUNNING", ""));
                    }
                };

        catalog.waitUntilAlterFinished("db", "tbl", 1L, TARGETS, 4L);

        Assertions.assertThat(catalog.pollTimes).containsExactly(0L, 3L);
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void testAmbiguityPersistsWhenOnlyOneJobRemains(boolean fullWindow) {
        ScriptedCatalog catalog =
                new ScriptedCatalog("VARCHAR(10)") {
                    @Override
                    AlterJobSnapshot getAlterJobs(String db, String table, Long baseline) {
                        long second = TimeUnit.NANOSECONDS.toSeconds(now);
                        pollTimes.add(second);
                        if (second == 0) {
                            return fullWindow
                                    ? new AlterJobSnapshot(job("RUNNING"), true)
                                    : new AlterJobSnapshot(
                                            Map.of(
                                                    1L, new AlterJob(1L, "FINISHED", ""),
                                                    2L, new AlterJob(2L, "RUNNING", "")),
                                            false);
                        }
                        if (second == 7) {
                            columnType = "VARCHAR(20)";
                        }
                        return new AlterJobSnapshot(
                                job(second == 3 ? "RUNNING" : "CANCELLED"), false);
                    }
                };

        catalog.waitUntilAlterFinished("db", "tbl", 0L, TARGETS, 7L);

        Assertions.assertThat(catalog.pollTimes).containsExactly(0L, 3L, 6L, 7L);
    }

    @Test
    void testCancellationFirstSeenAfterSubmitDoesNotPreventSchemaVerification() {
        ScriptedCatalog catalog =
                new ScriptedCatalog("VARCHAR(10)") {
                    @Override
                    Map<Long, AlterJob> pollJobs() {
                        if (now != 0) {
                            columnType = "VARCHAR(20)";
                        }
                        return job("CANCELLED");
                    }
                };

        catalog.waitUntilAlterFinished("db", "tbl", 1L, TARGETS, 4L);

        Assertions.assertThat(catalog.pollTimes).containsExactly(0L, 3L);
    }

    @ParameterizedTest
    @CsvSource({"1,FINISHED", "4,FINISHED", "4,RUNNING"})
    void testPollsAndVerifiesSchemaAtDeadlineWithoutOversleeping(
            long timeoutSeconds, String jobStateAtDeadline) {
        ScriptedCatalog catalog =
                new ScriptedCatalog("VARCHAR(10)") {
                    @Override
                    Map<Long, AlterJob> pollJobs() {
                        if (now == TimeUnit.SECONDS.toNanos(timeoutSeconds)) {
                            columnType = "VARCHAR(20)";
                            return job(jobStateAtDeadline);
                        }
                        return job("RUNNING");
                    }
                };

        catalog.waitUntilAlterFinished("db", "tbl", 1L, TARGETS, timeoutSeconds);

        Assertions.assertThat(catalog.pollTimes)
                .containsExactlyElementsOf(
                        timeoutSeconds == 1L ? List.of(0L, 1L) : List.of(0L, 3L, 4L));
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void testRetriesReadOnlyPreparationBeforeSubmittingOnce(boolean failReadingBaseline) {
        List<String> operations = new ArrayList<>();
        ScriptedCatalog catalog =
                new ScriptedCatalog("VARCHAR(10)") {
                    @Override
                    Map<String, ExistingColumnAttributes> loadColumnAttributes(
                            String db, String table) {
                        operations.add("schema");
                        if (!failReadingBaseline && operations.size() == 1) {
                            throw new StarRocksCatalogException(
                                    new SQLTransientException("Metadata temporarily unavailable"));
                        }
                        return super.loadColumnAttributes(db, table);
                    }

                    @Override
                    AlterJobSnapshot getAlterJobs(String db, String table, Long baseline) {
                        if (baseline == null) {
                            operations.add("baseline");
                            if (failReadingBaseline && operations.size() == 2) {
                                throw new RuntimeException(
                                        new InvocationTargetException(
                                                new SQLException("Connection refused", "08S01")));
                            }
                            return new AlterJobSnapshot(job("CANCELLED"), false);
                        }
                        Assertions.assertThat(baseline).isEqualTo(2L);
                        operations.add("poll");
                        return new AlterJobSnapshot(
                                Map.of(3L, new AlterJob(3L, "FINISHED", "")), false);
                    }

                    @Override
                    void executeUpdateStatement(String sql) {
                        operations.add("submit");
                        columnType = "VARCHAR(20)";
                    }
                };

        catalog.alterColumnTypes("db", "tbl", TARGETS, TIMEOUT_SECOND);

        Assertions.assertThat(operations)
                .containsExactlyElementsOf(
                        failReadingBaseline
                                ? List.of(
                                        "schema",
                                        "baseline",
                                        "schema",
                                        "baseline",
                                        "submit",
                                        "poll",
                                        "schema")
                                : List.of(
                                        "schema",
                                        "schema",
                                        "baseline",
                                        "submit",
                                        "poll",
                                        "schema"));
        Assertions.assertThat(catalog.now).isPositive();
    }

    @Test
    void testPreparationRechecksReplayAfterBaselineFailure() {
        AtomicInteger baselineReads = new AtomicInteger();
        ScriptedCatalog catalog =
                new ScriptedCatalog("VARCHAR(10)") {
                    @Override
                    AlterJobSnapshot getAlterJobs(String db, String table, Long baseline) {
                        baselineReads.incrementAndGet();
                        columnType = "VARCHAR(20)";
                        throw new RuntimeException(new SQLRecoverableException("Connection lost"));
                    }

                    @Override
                    void executeUpdateStatement(String sql) {
                        throw new AssertionError("Replayed alter should not be submitted");
                    }
                };

        catalog.alterColumnTypes("db", "tbl", TARGETS, TIMEOUT_SECOND);

        Assertions.assertThat(baselineReads).hasValue(1);
    }

    @ParameterizedTest
    @CsvSource({"08S01,3", "42000,1"})
    void testPreparationStopsAfterRetryLimitOrPermanentFailure(String sqlState, int attempts) {
        AtomicInteger baselineReads = new AtomicInteger();
        ScriptedCatalog catalog =
                new ScriptedCatalog("VARCHAR(10)") {
                    @Override
                    AlterJobSnapshot getAlterJobs(String db, String table, Long baseline) {
                        baselineReads.incrementAndGet();
                        throw new RuntimeException(
                                new SQLException("Baseline read failed", sqlState));
                    }

                    @Override
                    void executeUpdateStatement(String sql) {
                        throw new AssertionError(
                                "Alter without a baseline should not be submitted");
                    }
                };

        Assertions.assertThatThrownBy(
                        () -> catalog.alterColumnTypes("db", "tbl", TARGETS, TIMEOUT_SECOND))
                .hasMessageContaining("Failed to get alter job baseline for `db`.`tbl`.")
                .hasRootCauseMessage("Baseline read failed");
        Assertions.assertThat(baselineReads).hasValue(attempts);
    }

    @Test
    void testPreparationPreservesInterruptAndDoesNotSubmit() {
        StarRocksEnrichedCatalog catalog =
                new CatalogWithEmptyHistory() {
                    @Override
                    Map<String, ExistingColumnAttributes> loadColumnAttributes(
                            String db, String table) {
                        return Map.of("name", attributes("VARCHAR(10)"));
                    }

                    @Override
                    AlterJobSnapshot getAlterJobs(String db, String table, Long baseline) {
                        throw new RuntimeException(new SQLRecoverableException("Connection lost"));
                    }

                    @Override
                    void executeUpdateStatement(String sql) {
                        throw new AssertionError("Interrupted alter should not be submitted");
                    }
                };

        Thread.currentThread().interrupt();
        try {
            Assertions.assertThatThrownBy(
                            () -> catalog.alterColumnTypes("db", "tbl", TARGETS, TIMEOUT_SECOND))
                    .hasMessageContaining("Interrupted while preparing alter")
                    .hasCauseInstanceOf(InterruptedException.class);
            Assertions.assertThat(Thread.currentThread().isInterrupted()).isTrue();
        } finally {
            Thread.interrupted();
        }
    }

    @Test
    void testRetriesWrappedConnectionFailureWithoutResubmittingAlter() {
        AtomicInteger submits = new AtomicInteger();
        ScriptedCatalog catalog =
                new ScriptedCatalog("VARCHAR(10)") {
                    @Override
                    AlterJobSnapshot getAlterJobs(String db, String table, Long baseline) {
                        if (baseline == null) {
                            Assertions.assertThat(submits).hasValue(0);
                            return new AlterJobSnapshot(
                                    Map.of(1L, new AlterJob(1L, "CANCELLED", "before submit")),
                                    false);
                        }
                        Assertions.assertThat(baseline).isEqualTo(1L);
                        return super.getAlterJobs(db, table, baseline);
                    }

                    @Override
                    Map<Long, AlterJob> pollJobs() {
                        if (now == 0) {
                            throw new RuntimeException(
                                    new InvocationTargetException(
                                            new SQLRecoverableException(
                                                    "Connection refused", "08S01")));
                        }
                        columnType = "VARCHAR(20)";
                        return job("FINISHED");
                    }

                    @Override
                    void executeUpdateStatement(String sql) {
                        submits.incrementAndGet();
                    }
                };

        catalog.alterColumnTypes("db", "tbl", TARGETS, 25L);

        Assertions.assertThat(submits).hasValue(1);
        Assertions.assertThat(catalog.pollTimes).containsExactly(0L, 3L);
    }

    @Test
    void testPermanentSqlFailureIsNotRetried() {
        ScriptedCatalog catalog =
                new ScriptedCatalog("VARCHAR(10)") {
                    @Override
                    Map<Long, AlterJob> pollJobs() {
                        throw new StarRocksCatalogException(
                                new SQLException("Access denied", "42000"));
                    }
                };

        Assertions.assertThatThrownBy(
                        () -> catalog.waitUntilAlterFinished("db", "tbl", 1L, TARGETS, 25L))
                .hasRootCauseMessage("Access denied");
        Assertions.assertThat(catalog.pollTimes).containsExactly(0L);
    }

    private static StarRocksEnrichedCatalog.ExistingColumnAttributes attributes(String type) {
        return new StarRocksEnrichedCatalog.ExistingColumnAttributes(
                type, true, Optional.empty(), Optional.empty());
    }

    private static Map<Long, StarRocksEnrichedCatalog.AlterJob> job(String state) {
        return Map.of(2L, new StarRocksEnrichedCatalog.AlterJob(2L, state, ""));
    }

    private static class ScriptedCatalog extends StarRocksEnrichedCatalog {
        final List<Long> pollTimes = new ArrayList<>();
        String columnType;
        long now;

        ScriptedCatalog(String columnType) {
            super("jdbc:mysql://127.0.0.1:9030", "root", "");
            this.columnType = columnType;
        }

        @Override
        AlterJobSnapshot getAlterJobs(String db, String table, Long baseline) {
            pollTimes.add(TimeUnit.NANOSECONDS.toSeconds(now));
            return new AlterJobSnapshot(pollJobs(), false);
        }

        Map<Long, AlterJob> pollJobs() {
            return Collections.emptyMap();
        }

        @Override
        Map<String, ExistingColumnAttributes> loadColumnAttributes(String db, String table) {
            return Map.of("name", attributes(columnType));
        }

        @Override
        long nanoTime() {
            return now;
        }

        @Override
        void sleepNanos(long nanos) {
            now += nanos;
        }
    }

    private static class CatalogWithEmptyHistory extends StarRocksEnrichedCatalog {
        CatalogWithEmptyHistory() {
            super("jdbc:mysql://127.0.0.1:9030", "root", "");
        }

        @Override
        AlterJobSnapshot getAlterJobs(String databaseName, String tableName, Long baselineJobId) {
            return new AlterJobSnapshot(Collections.emptyMap(), false);
        }
    }

    private static StarRocksEnrichedCatalog catalogForAlter(
            Map<String, StarRocksEnrichedCatalog.ExistingColumnAttributes> attributes,
            AtomicReference<String> executedSql) {
        return new CatalogWithEmptyHistory() {
            @Override
            Map<String, StarRocksEnrichedCatalog.ExistingColumnAttributes> loadColumnAttributes(
                    String databaseName, String tableName) {
                return attributes;
            }

            @Override
            void executeUpdateStatement(String sql) {
                executedSql.set(sql);
            }

            @Override
            void waitUntilAlterFinished(
                    String databaseName,
                    String tableName,
                    long baselineJobId,
                    List<StarRocksColumn> targets,
                    long timeoutSecond) {}
        };
    }

    private static StarRocksEnrichedCatalog catalogForWait(
            SupplierWithException<Optional<String>> stateSupplier) {
        return new StarRocksEnrichedCatalog("jdbc:mysql://127.0.0.1:9030", "root", "") {
            private boolean finished;

            @Override
            AlterJobSnapshot getAlterJobs(String databaseName, String tableName, Long baselineJobId)
                    throws SQLException {
                Optional<String> state = stateSupplier.get();
                finished = state.filter("FINISHED"::equals).isPresent();
                return new AlterJobSnapshot(
                        state.map(StarRocksEnrichedCatalogTest::job)
                                .orElseGet(Collections::emptyMap),
                        false);
            }

            @Override
            Map<String, ExistingColumnAttributes> loadColumnAttributes(
                    String databaseName, String tableName) {
                return Collections.singletonMap(
                        "name",
                        new ExistingColumnAttributes(
                                finished ? "VARCHAR(20)" : "VARCHAR(10)",
                                true,
                                Optional.empty(),
                                Optional.empty()));
            }

            @Override
            long getAlterJobPollIntervalMs() {
                return 1L;
            }
        };
    }

    @FunctionalInterface
    private interface SupplierWithException<T> {
        T get() throws SQLException;
    }

    private static StarRocksColumn varcharColumn(String name) {
        return new StarRocksColumn.Builder()
                .setColumnName(name)
                .setOrdinalPosition(0)
                .setDataType("varchar")
                .setColumnSize(20)
                .setNullable(true)
                .build();
    }
}
