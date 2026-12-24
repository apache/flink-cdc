/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *      http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */

package org.apache.flink.cdc.connectors.starrocks.sink;

import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.api.connector.sink2.Sink;
import org.apache.flink.cdc.common.configuration.Configuration;
import org.apache.flink.cdc.common.data.LocalZonedTimestampData;
import org.apache.flink.cdc.common.data.binary.BinaryStringData;
import org.apache.flink.cdc.common.event.CreateTableEvent;
import org.apache.flink.cdc.common.event.DataChangeEvent;
import org.apache.flink.cdc.common.event.Event;
import org.apache.flink.cdc.common.event.SchemaChangeEventTypeFamily;
import org.apache.flink.cdc.common.event.TableId;
import org.apache.flink.cdc.common.factories.Factory;
import org.apache.flink.cdc.common.pipeline.SchemaChangeBehavior;
import org.apache.flink.cdc.common.schema.Column;
import org.apache.flink.cdc.common.schema.Schema;
import org.apache.flink.cdc.common.sink.DataSink;
import org.apache.flink.cdc.common.sink.FlinkSinkProvider;
import org.apache.flink.cdc.common.types.DataTypes;
import org.apache.flink.cdc.common.types.RowType;
import org.apache.flink.cdc.composer.definition.SinkDef;
import org.apache.flink.cdc.composer.flink.coordination.OperatorIDGenerator;
import org.apache.flink.cdc.composer.flink.translator.DataSinkTranslator;
import org.apache.flink.cdc.composer.flink.translator.OperatorUidGenerator;
import org.apache.flink.cdc.composer.flink.translator.SchemaOperatorTranslator;
import org.apache.flink.cdc.connectors.starrocks.sink.utils.RecoveryTestSource;
import org.apache.flink.cdc.connectors.starrocks.sink.utils.StarRocksContainer;
import org.apache.flink.cdc.connectors.utils.ExternalResourceProxy;
import org.apache.flink.cdc.runtime.typeutils.BinaryRecordDataGenerator;
import org.apache.flink.cdc.runtime.typeutils.EventTypeInfo;
import org.apache.flink.runtime.minicluster.RpcServiceSharing;
import org.apache.flink.runtime.testutils.MiniClusterResourceConfiguration;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.util.RestartStrategyUtils;
import org.apache.flink.test.util.MiniClusterWithClientResource;

import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.testcontainers.containers.Container;
import org.testcontainers.containers.wait.strategy.LogMessageWaitStrategy;
import org.testcontainers.lifecycle.Startables;

import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Duration;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import static org.apache.flink.cdc.common.pipeline.PipelineOptions.DEFAULT_SCHEMA_OPERATOR_RPC_TIMEOUT;
import static org.apache.flink.cdc.connectors.starrocks.sink.StarRocksDataSinkOptions.JDBC_URL;
import static org.apache.flink.cdc.connectors.starrocks.sink.StarRocksDataSinkOptions.LOAD_URL;
import static org.apache.flink.cdc.connectors.starrocks.sink.StarRocksDataSinkOptions.PASSWORD;
import static org.apache.flink.cdc.connectors.starrocks.sink.StarRocksDataSinkOptions.SINK_LABEL_PREFIX;
import static org.apache.flink.cdc.connectors.starrocks.sink.StarRocksDataSinkOptions.SINK_MULTI_TABLE_TRANSACTION_BUFFER_SIZE;
import static org.apache.flink.cdc.connectors.starrocks.sink.StarRocksDataSinkOptions.SINK_MULTI_TABLE_TRANSACTION_ENABLED;
import static org.apache.flink.cdc.connectors.starrocks.sink.StarRocksDataSinkOptions.USERNAME;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * IT tests for {@link StarRocksDataSink} with multi-table transaction stream load enabled. Requires
 * a StarRocks server that supports it (>= 4.0.17 for 4.0.x), hence a dedicated 4.x container.
 */
class StarRocksMultiTableTransactionITCase {

    private static final String STARROCKS_4X_IMAGE = "4.0.17";

    private static final int DEFAULT_PARALLELISM = 1;

    private static final int DEFAULT_STARTUP_TIMEOUT_SECONDS = 240;

    // The recovery tests run the source and the sink at the same time while waiting for a
    // checkpoint to complete.
    private static final int NUMBER_OF_SLOTS = 4;

    private static final String SECOND_DATABASE_NAME =
            StarRocksContainer.STARROCKS_DATABASE_NAME + "_2";

    private static final StreamExecutionEnvironment env =
            StreamExecutionEnvironment.getExecutionEnvironment();

    protected static final StarRocksContainer STARROCKS_CONTAINER =
            new StarRocksContainer(STARROCKS_4X_IMAGE);

    @RegisterExtension
    public final ExternalResourceProxy<MiniClusterWithClientResource> miniClusterResource =
            new ExternalResourceProxy<>(
                    new MiniClusterWithClientResource(
                            new MiniClusterResourceConfiguration.Builder()
                                    .setNumberTaskManagers(1)
                                    .setNumberSlotsPerTaskManager(NUMBER_OF_SLOTS)
                                    .setRpcServiceSharing(RpcServiceSharing.DEDICATED)
                                    .withHaLeadershipControl()
                                    .build()));

    @BeforeAll
    public static void startContainers() {
        env.setParallelism(DEFAULT_PARALLELISM);
        env.enableCheckpointing(3000);
        Startables.deepStart(Stream.of(STARROCKS_CONTAINER)).join();

        long startWaitingTimestamp = System.currentTimeMillis();
        new LogMessageWaitStrategy()
                .withRegEx(".*Enjoy the journey to StarRocks blazing-fast lake-house engine!.*\\s")
                .withTimes(1)
                .withStartupTimeout(
                        Duration.of(DEFAULT_STARTUP_TIMEOUT_SECONDS, ChronoUnit.SECONDS))
                .waitUntilReady(STARROCKS_CONTAINER);

        while (!checkBackendAvailability()) {
            if (System.currentTimeMillis() - startWaitingTimestamp
                    > DEFAULT_STARTUP_TIMEOUT_SECONDS * 1000) {
                throw new RuntimeException("StarRocks backend startup timed out.");
            }
            try {
                Thread.sleep(1000);
            } catch (InterruptedException ignored) {
                // ignore and check next round
            }
        }
    }

    @AfterAll
    public static void stopContainers() {
        STARROCKS_CONTAINER.stop();
    }

    @BeforeEach
    public void initializeDatabaseAndTables() {
        executeSql(
                String.format(
                        "CREATE DATABASE IF NOT EXISTS `%s`;",
                        StarRocksContainer.STARROCKS_DATABASE_NAME));
        executeSql(
                String.format(
                        "CREATE TABLE `%s`.`products` (id INT NOT NULL, name VARCHAR(51), "
                                + "updated_at DATETIME) PRIMARY KEY (`id`) DISTRIBUTED BY HASH(`id`) BUCKETS 1 "
                                + "PROPERTIES (\"replication_num\" = \"1\");",
                        StarRocksContainer.STARROCKS_DATABASE_NAME));
        executeSql(
                String.format(
                        "CREATE TABLE `%s`.`orders` (id INT NOT NULL, product_id INT, quantity INT) "
                                + "PRIMARY KEY (`id`) DISTRIBUTED BY HASH(`id`) BUCKETS 1 "
                                + "PROPERTIES (\"replication_num\" = \"1\");",
                        StarRocksContainer.STARROCKS_DATABASE_NAME));
    }

    @AfterEach
    public void destroyDatabaseAndTables() {
        executeSql(
                String.format(
                        "DROP TABLE IF EXISTS `%s`.`orders`;",
                        StarRocksContainer.STARROCKS_DATABASE_NAME));
        executeSql(
                String.format(
                        "DROP TABLE IF EXISTS `%s`.`products`;",
                        StarRocksContainer.STARROCKS_DATABASE_NAME));
        executeSql(
                String.format(
                        "DROP DATABASE IF EXISTS %s;", StarRocksContainer.STARROCKS_DATABASE_NAME));
        executeSql(String.format("DROP DATABASE IF EXISTS %s;", SECOND_DATABASE_NAME));
    }

    @Test
    void testMultiTableWriteWithSharedTransaction() throws Exception {
        TableId products = TableId.tableId(StarRocksContainer.STARROCKS_DATABASE_NAME, "products");
        TableId orders = TableId.tableId(StarRocksContainer.STARROCKS_DATABASE_NAME, "orders");

        // Checkpointing and restarts are disabled so that all rows are flushed by the single
        // flush at the end of the job. A checkpoint in the middle of the job would commit the rows
        // flushed so far in another transaction, and a restart would commit the replayed rows
        // again.
        StreamExecutionEnvironment singleFlushEnv =
                StreamExecutionEnvironment.getExecutionEnvironment();
        singleFlushEnv.setParallelism(DEFAULT_PARALLELISM);
        RestartStrategyUtils.configureNoRestartStrategy(singleFlushEnv);
        DataStream<Event> stream =
                singleFlushEnv.fromCollection(
                        generateEvents(products, orders), TypeInformation.of(Event.class));

        String labelPrefix = newLabelPrefix();
        Sink<Event> starRocksSink =
                ((FlinkSinkProvider)
                                createStarRocksDataSink(sinkConfig(labelPrefix))
                                        .getEventSinkProvider())
                        .getSink();
        stream.sinkTo(starRocksSink);

        singleFlushEnv.execute("Multi-table transaction to StarRocks Sink");

        List<String> productsRows = fetchTableContent("products", 3);
        assertThat(productsRows)
                .containsExactlyInAnyOrder(
                        "1 | keyboard | 2023-01-01 00:00:00.0",
                        "2 | monitor | 2023-01-01 00:00:00.0");

        List<String> ordersRows = fetchTableContent("orders", 3);
        assertThat(ordersRows).containsExactlyInAnyOrder("100 | 1 | 2", "101 | 2 | 1");

        // Rows of both tables are committed by one shared transaction. If each table were
        // committed independently, there would be two committed transactions under the prefix.
        assertThat(fetchCommittedTransactionLabels(labelPrefix)).hasSize(1);
    }

    @Test
    @Timeout(value = 120, unit = TimeUnit.SECONDS)
    void testWritesToBothTablesCommitAfterRecovery() throws Exception {
        TableId products = TableId.tableId(StarRocksContainer.STARROCKS_DATABASE_NAME, "products");
        TableId orders = TableId.tableId(StarRocksContainer.STARROCKS_DATABASE_NAME, "orders");
        int eventsBeforeRecovery = generateEvents(products, orders).size();
        RecoveryTestSource.EventProvider events =
                () -> {
                    List<Event> allEvents = new ArrayList<>(generateEvents(products, orders));
                    allEvents.add(productInsert(products, 3, "mouse"));
                    allEvents.add(orderInsert(orders, 102, 3, 4));
                    return allEvents;
                };
        String labelPrefix = newLabelPrefix();

        // The schema events are replayed after the recovery, so the data events of the tables
        // written before the failure can be converted again
        runPipelineWithRecovery(events, eventsBeforeRecovery, labelPrefix, true);

        assertThat(fetchTableContent("products", 3))
                .containsExactlyInAnyOrder(
                        "1 | keyboard | 2023-01-01 00:00:00.0",
                        "2 | monitor | 2023-01-01 00:00:00.0",
                        "3 | mouse | 2023-01-01 00:00:00.0");
        assertThat(fetchTableContent("orders", 3))
                .containsExactlyInAnyOrder("100 | 1 | 2", "101 | 2 | 1", "102 | 3 | 4");
        // One transaction was committed by the checkpoint before the failure, and the others
        // were committed after the recovery.
        assertThat(fetchCommittedTransactionLabels(labelPrefix)).hasSizeGreaterThanOrEqualTo(2);
    }

    @Test
    @Timeout(value = 120, unit = TimeUnit.SECONDS)
    void testCrossDatabaseIsRejectedAfterRecovery() throws Exception {
        TableId products = TableId.tableId(StarRocksContainer.STARROCKS_DATABASE_NAME, "products");
        RecoveryTestSource.EventProvider events =
                () -> {
                    List<Event> allEvents = new ArrayList<>();
                    allEvents.add(new CreateTableEvent(products, productsSchema()));
                    allEvents.add(productInsert(products, 1, "keyboard"));
                    // The first DDL after the recovery creates a table in another database
                    allEvents.add(
                            new CreateTableEvent(
                                    TableId.tableId(SECOND_DATABASE_NAME, "products"),
                                    productsSchema()));
                    return allEvents;
                };

        // No schema event is replayed, so the create-table event of the second database is the
        // first DDL the metadata applier receives after the recovery
        assertThatThrownBy(() -> runPipelineWithRecovery(events, 2, newLabelPrefix(), false))
                .hasStackTraceContaining("same database");
        assertThat(fetchTableNames(SECOND_DATABASE_NAME)).isEmpty();
        // The row written before the failure was committed by the completed checkpoint
        assertThat(fetchTableContent("products", 3))
                .containsExactly("1 | keyboard | 2023-01-01 00:00:00.0");
    }

    /**
     * Runs a pipeline made up of the source, the schema operator and the StarRocks sink. The job
     * fails once after the checkpoint covering the first {@code recoveryIndex} events has
     * completed, and is restarted from that checkpoint.
     */
    private void runPipelineWithRecovery(
            RecoveryTestSource.EventProvider events,
            int recoveryIndex,
            String labelPrefix,
            boolean replaySchemaChangeEvents)
            throws Exception {
        RestartStrategyUtils.configureFixedDelayRestartStrategy(env, 1, 0);
        try {
            DataStream<Event> stream =
                    env.addSource(
                                    new RecoveryTestSource(
                                            events, recoveryIndex, replaySchemaChangeEvents),
                                    new EventTypeInfo())
                            .setParallelism(DEFAULT_PARALLELISM);

            Configuration config = sinkConfig(labelPrefix);
            DataSink starRocksSink = createStarRocksDataSink(config);

            String schemaOperatorUid = "$$_schema_operator_$$";
            stream =
                    new SchemaOperatorTranslator(
                                    SchemaChangeBehavior.EVOLVE,
                                    schemaOperatorUid,
                                    DEFAULT_SCHEMA_OPERATOR_RPC_TIMEOUT,
                                    "UTC")
                            .translateRegular(
                                    stream,
                                    DEFAULT_PARALLELISM,
                                    starRocksSink
                                            .getMetadataApplier()
                                            .setAcceptedSchemaEvolutionTypes(
                                                    Arrays.stream(SchemaChangeEventTypeFamily.ALL)
                                                            .collect(Collectors.toSet())),
                                    new ArrayList<>());

            new DataSinkTranslator()
                    .translate(
                            new SinkDef("starrocks", "StarRocks Sink", config),
                            stream,
                            starRocksSink,
                            new OperatorIDGenerator(schemaOperatorUid).generate(),
                            new OperatorUidGenerator());

            env.execute("Multi-table transaction recovery test");
        } finally {
            RestartStrategyUtils.configureNoRestartStrategy(env);
        }
    }

    private static Configuration sinkConfig(String labelPrefix) {
        return new Configuration()
                .set(LOAD_URL, STARROCKS_CONTAINER.getLoadUrl())
                .set(JDBC_URL, STARROCKS_CONTAINER.getJdbcUrl())
                .set(USERNAME, StarRocksContainer.STARROCKS_USERNAME)
                .set(PASSWORD, StarRocksContainer.STARROCKS_PASSWORD)
                .set(SINK_LABEL_PREFIX, labelPrefix)
                .set(SINK_MULTI_TABLE_TRANSACTION_ENABLED, true)
                .set(SINK_MULTI_TABLE_TRANSACTION_BUFFER_SIZE, 1024 * 1024L);
    }

    private static String newLabelPrefix() {
        return "flink-cdc-multi-table-it-" + UUID.randomUUID() + "-";
    }

    private static DataSink createStarRocksDataSink(Configuration factoryConfiguration) {
        StarRocksDataSinkFactory factory = new StarRocksDataSinkFactory();
        Configuration pipelineConfiguration =
                Configuration.fromMap(Collections.singletonMap("local-time-zone", "UTC"));
        return factory.createDataSink(
                new FactoryContext(factoryConfiguration, pipelineConfiguration));
    }

    private static List<Event> generateEvents(TableId products, TableId orders) {
        List<Event> events = new ArrayList<>();
        events.add(new CreateTableEvent(products, productsSchema()));
        events.add(productInsert(products, 1, "keyboard"));
        events.add(productInsert(products, 2, "monitor"));
        events.add(new CreateTableEvent(orders, ordersSchema()));
        events.add(orderInsert(orders, 100, 1, 2));
        events.add(orderInsert(orders, 101, 2, 1));
        return events;
    }

    private static Schema productsSchema() {
        return Schema.newBuilder()
                .column(Column.physicalColumn("id", DataTypes.INT().notNull()))
                .column(Column.physicalColumn("name", DataTypes.VARCHAR(17)))
                .column(Column.physicalColumn("updated_at", DataTypes.TIMESTAMP_LTZ(6)))
                .primaryKey("id")
                .build();
    }

    private static Schema ordersSchema() {
        return Schema.newBuilder()
                .column(Column.physicalColumn("id", DataTypes.INT().notNull()))
                .column(Column.physicalColumn("product_id", DataTypes.INT()))
                .column(Column.physicalColumn("quantity", DataTypes.INT()))
                .primaryKey("id")
                .build();
    }

    private static Event productInsert(TableId products, int id, String name) {
        BinaryRecordDataGenerator generator =
                new BinaryRecordDataGenerator(
                        RowType.of(
                                DataTypes.INT().notNull(),
                                DataTypes.VARCHAR(17),
                                DataTypes.TIMESTAMP_LTZ(6)));
        return DataChangeEvent.insertEvent(
                products,
                generator.generate(
                        new Object[] {
                            id,
                            BinaryStringData.fromString(name),
                            LocalZonedTimestampData.fromInstant(
                                    Instant.parse("2023-01-01T00:00:00.000Z"))
                        }));
    }

    private static Event orderInsert(TableId orders, int id, int productId, int quantity) {
        BinaryRecordDataGenerator generator =
                new BinaryRecordDataGenerator(
                        RowType.of(DataTypes.INT().notNull(), DataTypes.INT(), DataTypes.INT()));
        return DataChangeEvent.insertEvent(
                orders, generator.generate(new Object[] {id, productId, quantity}));
    }

    private static void executeSql(String sql) {
        try {
            Container.ExecResult rs =
                    STARROCKS_CONTAINER.execInContainer(
                            "mysql",
                            "--protocol=TCP",
                            "-uroot",
                            "-P9030",
                            "-h127.0.0.1",
                            "-e " + sql);
            if (rs.getExitCode() != 0) {
                throw new RuntimeException("Failed to execute SQL." + rs.getStderr());
            }
        } catch (Exception e) {
            throw new RuntimeException("Failed to execute SQL.", e);
        }
    }

    private static boolean checkBackendAvailability() {
        try {
            Container.ExecResult rs =
                    STARROCKS_CONTAINER.execInContainer(
                            "mysql",
                            "--protocol=TCP",
                            "-uroot",
                            "-P9030",
                            "-h127.0.0.1",
                            "-e SHOW BACKENDS\\G");
            if (rs.getExitCode() != 0) {
                return false;
            }
            return rs.getStdout()
                    .contains("*************************** 1. row ***************************");
        } catch (Exception e) {
            return false;
        }
    }

    private List<String> fetchTableContent(String tableName, int columnCount) throws SQLException {
        List<String> results = new ArrayList<>();
        ResultSet rs =
                STARROCKS_CONTAINER
                        .createConnection("")
                        .createStatement()
                        .executeQuery(
                                String.format(
                                        "SELECT * FROM %s.%s",
                                        StarRocksContainer.STARROCKS_DATABASE_NAME, tableName));
        while (rs.next()) {
            List<String> columns = new ArrayList<>();
            for (int i = 1; i <= columnCount; i++) {
                columns.add(rs.getString(i));
            }
            results.add(String.join(" | ", columns));
        }
        return results;
    }

    private static List<String> fetchTableNames(String database) throws SQLException {
        List<String> tables = new ArrayList<>();
        try (Connection connection = STARROCKS_CONTAINER.createConnection("");
                Statement statement = connection.createStatement();
                ResultSet rs =
                        statement.executeQuery(
                                String.format(
                                        "SELECT table_name FROM information_schema.tables "
                                                + "WHERE table_schema = '%s'",
                                        database))) {
            while (rs.next()) {
                tables.add(rs.getString(1));
            }
        }
        return tables;
    }

    /**
     * Returns the labels of the transactions that were committed under the given label prefix. The
     * label is the second column and the transaction status is the fourth column in the result of
     * {@code SHOW PROC}.
     */
    private static List<String> fetchCommittedTransactionLabels(String labelPrefix)
            throws SQLException {
        List<String> labels = new ArrayList<>();
        try (Connection connection = STARROCKS_CONTAINER.createConnection("");
                Statement statement = connection.createStatement();
                ResultSet rs =
                        statement.executeQuery(
                                String.format(
                                        "SHOW PROC '/transactions/%s/finished'",
                                        StarRocksContainer.STARROCKS_DATABASE_NAME))) {
            while (rs.next()) {
                String label = rs.getString(2);
                String status = rs.getString(4);
                if (label != null
                        && label.startsWith(labelPrefix)
                        && ("COMMITTED".equalsIgnoreCase(status)
                                || "VISIBLE".equalsIgnoreCase(status))) {
                    labels.add(label);
                }
            }
        }
        return labels;
    }

    /** Minimal factory context used to create the data sink. */
    private static class FactoryContext implements Factory.Context {

        private final Configuration factoryConfiguration;
        private final Configuration pipelineConfiguration;

        private FactoryContext(
                Configuration factoryConfiguration, Configuration pipelineConfiguration) {
            this.factoryConfiguration = factoryConfiguration;
            this.pipelineConfiguration = pipelineConfiguration;
        }

        @Override
        public Configuration getFactoryConfiguration() {
            return factoryConfiguration;
        }

        @Override
        public Configuration getPipelineConfiguration() {
            return pipelineConfiguration;
        }

        @Override
        public ClassLoader getClassLoader() {
            return Thread.currentThread().getContextClassLoader();
        }
    }
}
