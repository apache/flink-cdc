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

import org.apache.flink.cdc.common.configuration.Configuration;
import org.apache.flink.cdc.common.event.DropTableEvent;
import org.apache.flink.cdc.common.event.TableId;
import org.apache.flink.cdc.common.pipeline.PipelineOptions;
import org.apache.flink.cdc.common.pipeline.SchemaChangeBehavior;
import org.apache.flink.cdc.composer.definition.PipelineDef;
import org.apache.flink.cdc.composer.definition.RouteDef;
import org.apache.flink.cdc.composer.definition.SinkDef;
import org.apache.flink.cdc.composer.definition.SourceDef;
import org.apache.flink.cdc.composer.flink.FlinkPipelineComposer;
import org.apache.flink.cdc.connectors.mysql.factory.MySqlDataSourceFactory;
import org.apache.flink.cdc.connectors.mysql.testutils.MySqlContainer;
import org.apache.flink.cdc.connectors.mysql.testutils.MySqlVersion;
import org.apache.flink.cdc.connectors.values.ValuesDatabase;
import org.apache.flink.cdc.connectors.values.factory.ValuesDataFactory;
import org.apache.flink.cdc.connectors.values.sink.ValuesDataSinkOptions;
import org.apache.flink.configuration.CoreOptions;
import org.apache.flink.core.execution.JobClient;
import org.apache.flink.core.execution.SavepointFormatType;
import org.apache.flink.runtime.testutils.MiniClusterResourceConfiguration;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.test.junit5.MiniClusterExtension;

import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.junit.jupiter.api.io.TempDir;
import org.testcontainers.lifecycle.Startables;

import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.Statement;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.stream.Stream;

import static org.apache.flink.cdc.connectors.mysql.source.MySqlDataSourceOptions.HOSTNAME;
import static org.apache.flink.cdc.connectors.mysql.source.MySqlDataSourceOptions.PASSWORD;
import static org.apache.flink.cdc.connectors.mysql.source.MySqlDataSourceOptions.PORT;
import static org.apache.flink.cdc.connectors.mysql.source.MySqlDataSourceOptions.SCAN_NEWLY_ADDED_TABLE_ENABLED;
import static org.apache.flink.cdc.connectors.mysql.source.MySqlDataSourceOptions.SERVER_ID;
import static org.apache.flink.cdc.connectors.mysql.source.MySqlDataSourceOptions.SERVER_TIME_ZONE;
import static org.apache.flink.cdc.connectors.mysql.source.MySqlDataSourceOptions.TABLES;
import static org.apache.flink.cdc.connectors.mysql.source.MySqlDataSourceOptions.USERNAME;
import static org.apache.flink.cdc.connectors.mysql.testutils.MySqSourceTestUtils.loopCheck;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * Tests that a table removed from a pipeline and added back later is handled as a newly added table
 * again: its snapshot is taken and its downstream table is re-created.
 */
class MySqlReaddedTablePipelineITCase {

    // ValuesDatabase keeps its data in a static field, which must be shared by the test and the
    // sink subtasks.
    private static final org.apache.flink.configuration.Configuration MINI_CLUSTER_CONFIG =
            new org.apache.flink.configuration.Configuration();

    static {
        MINI_CLUSTER_CONFIG.set(
                CoreOptions.ALWAYS_PARENT_FIRST_LOADER_PATTERNS_ADDITIONAL,
                Collections.singletonList("org.apache.flink.cdc"));
    }

    @RegisterExtension
    static final MiniClusterExtension MINI_CLUSTER =
            new MiniClusterExtension(
                    new MiniClusterResourceConfiguration.Builder()
                            .setNumberTaskManagers(1)
                            .setNumberSlotsPerTaskManager(2)
                            .setConfiguration(MINI_CLUSTER_CONFIG)
                            .build());

    private static final String USER = "mysqluser";
    private static final String PASSWORD_VALUE = "mysqlpw";
    private static final int PARALLELISM = 2;
    private static final Duration TIMEOUT = Duration.ofSeconds(120);
    private static final Duration CHECK_INTERVAL = Duration.ofSeconds(1);

    private static final MySqlContainer MYSQL_CONTAINER =
            (MySqlContainer)
                    new MySqlContainer(MySqlVersion.V8_0)
                            .withConfigurationOverride("docker/server-gtids/my.cnf")
                            .withSetupSQL("docker/setup.sql")
                            .withDatabaseName("flink-test")
                            .withUsername(USER)
                            .withPassword(PASSWORD_VALUE)
                            .withNetwork(org.testcontainers.containers.Network.newNetwork());

    @TempDir Path tempDir;

    private String databaseName;
    private TableId tableA;
    private TableId tableB;
    private String savepointDirectory;

    @BeforeAll
    static void startContainers() {
        Startables.deepStart(Stream.of(MYSQL_CONTAINER)).join();
    }

    @AfterAll
    static void stopContainers() {
        MYSQL_CONTAINER.stop();
    }

    @Test
    void testReaddedTableIsSnapshottedAgain() throws Exception {
        databaseName = "readded_table";
        tableA = TableId.parse(databaseName + ".t_a");
        tableB = TableId.parse(databaseName + ".t_b");
        savepointDirectory =
                Files.createDirectories(tempDir.resolve("savepoints")).toAbsolutePath().toString();
        ValuesDatabase.clear();
        initializeTables();

        // Both tables are captured and their snapshots arrive at the sink.
        JobClient job = startJob("capture-both", true, null, 6400);
        waitForRows(tableA, 3);
        waitForRows(tableB, 3);
        String firstSavepoint = triggerSavepoint(job);
        stopJob(job);

        // The table is removed from the pipeline and its downstream table is dropped.
        ValuesDatabase.applySchemaChangeEvent(new DropTableEvent(tableB));
        job = startJob("remove-table", false, firstSavepoint, 6500);
        // Give the job time to checkpoint the schema state without the removed table.
        Thread.sleep(5_000);
        String secondSavepoint = triggerSavepoint(job);
        stopJob(job);

        // The table is added back, which snapshots it again and re-creates the downstream table.
        job = startJob("add-table-back", true, secondSavepoint, 6600);
        waitForRows(tableB, 3);
        assertThat(rows(tableB))
                .containsExactlyInAnyOrder(
                        databaseName + ".t_b:id=1;name=v1",
                        databaseName + ".t_b:id=2;name=v2",
                        databaseName + ".t_b:id=3;name=v3");
        executeSql("INSERT INTO %s.t_b VALUES (4, 'v4')", databaseName);
        waitForRows(tableB, 4);
        assertThat(rows(tableB)).contains(databaseName + ".t_b:id=4;name=v4");
        stopJob(job);
    }

    private void initializeTables() throws Exception {
        executeSql("DROP DATABASE IF EXISTS %s", databaseName);
        executeSql("CREATE DATABASE %s", databaseName);
        for (String table : Arrays.asList("t_a", "t_b")) {
            executeSql(
                    "CREATE TABLE %s.%s (id BIGINT PRIMARY KEY, name VARCHAR(64))",
                    databaseName, table);
            executeSql("INSERT INTO %s.%s VALUES (1,'v1'),(2,'v2'),(3,'v3')", databaseName, table);
        }
    }

    private JobClient startJob(
            String name, boolean captureTableB, String savepointPath, int serverId)
            throws Exception {
        org.apache.flink.configuration.Configuration flinkConfig =
                new org.apache.flink.configuration.Configuration();
        if (savepointPath != null) {
            flinkConfig.setString("execution.savepoint.path", savepointPath);
        }
        FlinkPipelineComposer composer =
                FlinkPipelineComposer.ofMiniCluster(flinkConfig, Collections.emptyList());
        StreamExecutionEnvironment env = composer.getEnv();
        env.enableCheckpointing(2_000);
        composer.compose(pipelineDefinition(captureTableB, serverId));
        return env.executeAsync(name);
    }

    private PipelineDef pipelineDefinition(boolean captureTableB, int serverId) {
        Configuration sourceConfig = new Configuration();
        sourceConfig.set(HOSTNAME, MYSQL_CONTAINER.getHost());
        sourceConfig.set(PORT, MYSQL_CONTAINER.getDatabasePort());
        sourceConfig.set(USERNAME, USER);
        sourceConfig.set(PASSWORD, PASSWORD_VALUE);
        sourceConfig.set(SERVER_TIME_ZONE, "UTC");
        sourceConfig.set(SERVER_ID, serverId + "-" + (serverId + PARALLELISM + 1));
        sourceConfig.set(SCAN_NEWLY_ADDED_TABLE_ENABLED, true);
        sourceConfig.set(
                TABLES,
                captureTableB
                        ? databaseName + ".t_a," + databaseName + ".t_b"
                        : databaseName + ".t_a");

        Configuration sinkConfig = new Configuration();
        sinkConfig.set(ValuesDataSinkOptions.MATERIALIZED_IN_MEMORY, true);
        sinkConfig.set(ValuesDataSinkOptions.PRINT_ENABLED, false);

        List<RouteDef> routes = new ArrayList<>();
        routes.add(new RouteDef(databaseName + ".t_a", databaseName + ".t_a", null, null));
        if (captureTableB) {
            routes.add(new RouteDef(databaseName + ".t_b", databaseName + ".t_b", null, null));
        }

        Configuration pipelineConfig = new Configuration();
        pipelineConfig.set(PipelineOptions.PIPELINE_PARALLELISM, PARALLELISM);
        pipelineConfig.set(
                PipelineOptions.PIPELINE_SCHEMA_CHANGE_BEHAVIOR, SchemaChangeBehavior.EVOLVE);

        return new PipelineDef(
                new SourceDef(MySqlDataSourceFactory.IDENTIFIER, "MySQL Source", sourceConfig),
                new SinkDef(ValuesDataFactory.IDENTIFIER, "Values Sink", sinkConfig),
                routes,
                Collections.emptyList(),
                Collections.emptyList(),
                pipelineConfig);
    }

    private String triggerSavepoint(JobClient job) throws Exception {
        return job.triggerSavepoint(savepointDirectory, SavepointFormatType.CANONICAL)
                .get(60, TimeUnit.SECONDS);
    }

    private static void stopJob(JobClient job) throws Exception {
        job.cancel().get(30, TimeUnit.SECONDS);
        // The stopped job releases its JDBC connection pool asynchronously. Wait for that, as the
        // next job would otherwise start with a closed pool.
        Thread.sleep(3_000);
    }

    private static void waitForRows(TableId tableId, int expectedSize) throws Exception {
        loopCheck(
                () -> rows(tableId).size() >= expectedSize,
                String.format("table %s to have %d rows", tableId, expectedSize),
                TIMEOUT,
                CHECK_INTERVAL);
    }

    private static List<String> rows(TableId tableId) {
        try {
            return ValuesDatabase.getResults(tableId);
        } catch (NullPointerException e) {
            // ValuesDatabase reports a missing table with a NullPointerException.
            return Collections.emptyList();
        }
    }

    private void executeSql(String sqlTemplate, Object... args) throws Exception {
        try (Connection conn = DriverManager.getConnection(jdbcUrl(), USER, PASSWORD_VALUE);
                Statement statement = conn.createStatement()) {
            statement.execute(String.format(sqlTemplate, args));
        }
    }

    private static String jdbcUrl() {
        return String.format(
                "jdbc:mysql://%s:%s/?useSSL=false&allowPublicKeyRetrieval=true&serverTimezone=UTC",
                MYSQL_CONTAINER.getHost(), MYSQL_CONTAINER.getDatabasePort());
    }
}
