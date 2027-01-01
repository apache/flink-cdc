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

import org.apache.flink.api.common.JobID;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.api.common.typeutils.TypeSerializer;
import org.apache.flink.cdc.connectors.mysql.debezium.DebeziumUtils;
import org.apache.flink.cdc.connectors.mysql.source.metrics.MySqlSourceReaderMetrics;
import org.apache.flink.cdc.connectors.mysql.source.utils.StatementUtils;
import org.apache.flink.cdc.connectors.mysql.source.utils.hooks.SnapshotPhaseHook;
import org.apache.flink.cdc.connectors.mysql.source.utils.hooks.SnapshotPhaseHooks;
import org.apache.flink.cdc.connectors.mysql.table.MySqlDeserializationConverterFactory;
import org.apache.flink.cdc.connectors.mysql.table.StartupOptions;
import org.apache.flink.cdc.connectors.mysql.testutils.TestTable;
import org.apache.flink.cdc.connectors.mysql.testutils.TestTableSchemas;
import org.apache.flink.cdc.connectors.mysql.testutils.UniqueDatabase;
import org.apache.flink.cdc.debezium.DebeziumDeserializationSchema;
import org.apache.flink.cdc.debezium.StringDebeziumDeserializationSchema;
import org.apache.flink.cdc.debezium.table.MetadataConverter;
import org.apache.flink.cdc.debezium.table.RowDataDebeziumDeserializeSchema;
import org.apache.flink.core.execution.JobClient;
import org.apache.flink.metrics.Gauge;
import org.apache.flink.metrics.Metric;
import org.apache.flink.metrics.groups.OperatorMetricGroup;
import org.apache.flink.runtime.metrics.MetricNames;
import org.apache.flink.runtime.metrics.groups.InternalSourceReaderMetricGroup;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.datastream.DataStreamSource;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.operators.collect.CollectResultIterator;
import org.apache.flink.streaming.api.operators.collect.CollectResultIteratorAdapter;
import org.apache.flink.streaming.api.operators.collect.CollectSinkOperator;
import org.apache.flink.streaming.api.operators.collect.CollectSinkOperatorFactory;
import org.apache.flink.streaming.api.operators.collect.CollectStreamSink;
import org.apache.flink.streaming.util.RestartStrategyUtils;
import org.apache.flink.table.api.DataTypes;
import org.apache.flink.table.api.TableResult;
import org.apache.flink.table.api.bridge.java.StreamTableEnvironment;
import org.apache.flink.table.catalog.Column;
import org.apache.flink.table.catalog.ObjectPath;
import org.apache.flink.table.catalog.ResolvedSchema;
import org.apache.flink.table.catalog.UniqueConstraint;
import org.apache.flink.table.data.DecimalData;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.runtime.typeutils.InternalTypeInfo;
import org.apache.flink.table.types.DataType;
import org.apache.flink.table.types.logical.LogicalType;
import org.apache.flink.table.types.logical.RowType;
import org.apache.flink.table.types.utils.TypeConversions;
import org.apache.flink.types.Row;
import org.apache.flink.types.RowUtils;
import org.apache.flink.util.CloseableIterator;
import org.apache.flink.util.Collector;

import io.debezium.connector.mysql.MySqlConnection;
import io.debezium.jdbc.JdbcConnection;
import org.apache.commons.lang3.StringUtils;
import org.apache.kafka.connect.source.SourceRecord;
import org.assertj.core.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.sql.SQLException;
import java.time.Duration;
import java.time.ZoneId;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Random;
import java.util.UUID;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.FutureTask;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.function.Function;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import static java.lang.String.format;
import static org.apache.flink.api.common.JobStatus.RUNNING;
import static org.apache.flink.util.Preconditions.checkState;
import static org.assertj.core.api.Assertions.assertThat;

/** IT tests for {@link MySqlSource}. */
@Timeout(value = 300, unit = TimeUnit.SECONDS)
class MySqlSourceITCase extends MySqlSourceTestBase {

    public static final Duration TIMEOUT = Duration.ofSeconds(300);

    private static final String DEFAULT_SCAN_STARTUP_MODE = "initial";
    private final UniqueDatabase customDatabase =
            new UniqueDatabase(MYSQL_CONTAINER, "customer", "mysqluser", "mysqlpw");

    /** Initial changelogs in string of table "customers" in database "customer". */
    private final List<String> initialChanges =
            Arrays.asList(
                    "+I[101, user_1, Shanghai, 123567891234]",
                    "+I[102, user_2, Shanghai, 123567891234]",
                    "+I[103, user_3, Shanghai, 123567891234]",
                    "+I[109, user_4, Shanghai, 123567891234]",
                    "+I[110, user_5, Shanghai, 123567891234]",
                    "+I[111, user_6, Shanghai, 123567891234]",
                    "+I[118, user_7, Shanghai, 123567891234]",
                    "+I[121, user_8, Shanghai, 123567891234]",
                    "+I[123, user_9, Shanghai, 123567891234]",
                    "+I[1009, user_10, Shanghai, 123567891234]",
                    "+I[1010, user_11, Shanghai, 123567891234]",
                    "+I[1011, user_12, Shanghai, 123567891234]",
                    "+I[1012, user_13, Shanghai, 123567891234]",
                    "+I[1013, user_14, Shanghai, 123567891234]",
                    "+I[1014, user_15, Shanghai, 123567891234]",
                    "+I[1015, user_16, Shanghai, 123567891234]",
                    "+I[1016, user_17, Shanghai, 123567891234]",
                    "+I[1017, user_18, Shanghai, 123567891234]",
                    "+I[1018, user_19, Shanghai, 123567891234]",
                    "+I[1019, user_20, Shanghai, 123567891234]",
                    "+I[2000, user_21, Shanghai, 123567891234]");

    /** First part binlog events in string, which is made by {@link #makeFirstPartBinlogEvents}. */
    private final List<String> firstPartBinlogEvents =
            Arrays.asList(
                    "-U[103, user_3, Shanghai, 123567891234]",
                    "+U[103, user_3, Hangzhou, 123567891234]",
                    "-D[102, user_2, Shanghai, 123567891234]",
                    "+I[102, user_2, Shanghai, 123567891234]",
                    "-U[103, user_3, Hangzhou, 123567891234]",
                    "+U[103, user_3, Shanghai, 123567891234]");

    /**
     * Second part binlog events in string, which is made by {@link #makeSecondPartBinlogEvents}.
     */
    private final List<String> secondPartBinlogEvents =
            Arrays.asList(
                    "-U[1010, user_11, Shanghai, 123567891234]",
                    "+I[2001, user_22, Shanghai, 123567891234]",
                    "+I[2002, user_23, Shanghai, 123567891234]",
                    "+I[2003, user_24, Shanghai, 123567891234]",
                    "+U[1010, user_11, Hangzhou, 123567891234]");

    private static final int USE_POST_LOWWATERMARK_HOOK = 1;
    private static final int USE_PRE_HIGHWATERMARK_HOOK = 2;
    private static final int USE_POST_HIGHWATERMARK_HOOK = 3;

    public static Stream<Arguments> parameters() {
        return Stream.of(
                Arguments.of("customers", null, "false"),
                Arguments.of("customers", "id", "true"),
                Arguments.of("customers_no_pk", "id", "true"));
    }

    @ParameterizedTest
    @MethodSource("parameters")
    void testReadSingleTableWithSingleParallelism(
            String tableName, String chunkColumnName, String assignEndingFirst) throws Exception {
        testMySqlParallelSource(
                1,
                FailoverType.NONE,
                FailoverPhase.NEVER,
                new String[] {tableName},
                tableName,
                chunkColumnName,
                Collections.singletonMap(
                        "scan.incremental.snapshot.unbounded-chunk-first.enabled",
                        assignEndingFirst));
    }

    @ParameterizedTest
    @MethodSource("parameters")
    void testReadSingleTableWithSingleParallelismAndSkipBackFill(
            String tableName, String chunkColumnName, String assignEndingFirst) throws Exception {
        HashMap<String, String> option = new HashMap<>();
        option.put("scan.incremental.snapshot.backfill.skip", "true");
        option.put("scan.incremental.snapshot.chunk.size", "1");
        testMySqlParallelSource(
                1,
                DEFAULT_SCAN_STARTUP_MODE,
                FailoverType.NONE,
                FailoverPhase.NEVER,
                new String[] {tableName},
                1,
                0,
                tableName,
                chunkColumnName,
                Collections.singletonMap(
                        "scan.incremental.snapshot.unbounded-chunk-first.enabled",
                        assignEndingFirst));
    }

    @ParameterizedTest
    @MethodSource("parameters")
    void testReadSingleTableWithMultipleParallelism(
            String tableName, String chunkColumnName, String assignEndingFirst) throws Exception {
        testMySqlParallelSource(
                4,
                FailoverType.NONE,
                FailoverPhase.NEVER,
                new String[] {tableName},
                tableName,
                chunkColumnName,
                Collections.singletonMap(
                        "scan.incremental.snapshot.unbounded-chunk-first.enabled",
                        assignEndingFirst));
    }

    @ParameterizedTest
    @MethodSource("parameters")
    void testReadMultipleTableWithSingleParallelism(
            String tableName, String chunkColumnName, String assignEndingFirst) throws Exception {
        testMySqlParallelSource(
                1,
                FailoverType.NONE,
                FailoverPhase.NEVER,
                new String[] {tableName, "customers_1"},
                tableName,
                chunkColumnName,
                Collections.singletonMap(
                        "scan.incremental.snapshot.unbounded-chunk-first.enabled",
                        assignEndingFirst));
    }

    @ParameterizedTest
    @MethodSource("parameters")
    void testReadMultipleTableWithMultipleParallelism(
            String tableName, String chunkColumnName, String assignEndingFirst) throws Exception {
        testMySqlParallelSource(
                4,
                FailoverType.NONE,
                FailoverPhase.NEVER,
                new String[] {tableName, "customers_1"},
                tableName,
                chunkColumnName,
                Collections.singletonMap(
                        "scan.incremental.snapshot.unbounded-chunk-first.enabled",
                        assignEndingFirst));
    }

    // Failover tests
    @ParameterizedTest
    @MethodSource("parameters")
    void testTaskManagerFailoverInSnapshotPhase(
            String tableName, String chunkColumnName, String assignEndingFirst) throws Exception {
        testMySqlParallelSource(
                FailoverType.TM,
                FailoverPhase.SNAPSHOT,
                new String[] {tableName, "customers_1"},
                tableName,
                chunkColumnName,
                Collections.singletonMap(
                        "scan.incremental.snapshot.unbounded-chunk-first.enabled",
                        assignEndingFirst));
    }

    @ParameterizedTest
    @MethodSource("parameters")
    void testTaskManagerFailoverInBinlogPhase(
            String tableName, String chunkColumnName, String assignEndingFirst) throws Exception {
        testMySqlParallelSource(
                FailoverType.TM,
                FailoverPhase.BINLOG,
                new String[] {tableName, "customers_1"},
                tableName,
                chunkColumnName,
                Collections.singletonMap(
                        "scan.incremental.snapshot.unbounded-chunk-first.enabled",
                        assignEndingFirst));
    }

    @ParameterizedTest
    @MethodSource("parameters")
    void testTaskManagerFailoverInBinlogPhaseWithMetadataRelease(
            String tableName, String chunkColumnName, String assignEndingFirst) throws Exception {
        // Releasing the snapshot metadata after entering the binlog phase must not lose or
        // duplicate binlog data across a reader (TaskManager) failover. The released metadata is
        // checkpoint-covered, so the binlog split is recovered from the reader's own state rather
        // than re-created from the emptied assigner.
        Map<String, String> options = new HashMap<>();
        options.put("scan.incremental.snapshot.unbounded-chunk-first.enabled", assignEndingFirst);
        options.put("scan.incremental.snapshot.metadata.release.enabled", "true");
        testMySqlParallelSource(
                FailoverType.TM,
                FailoverPhase.BINLOG,
                new String[] {tableName, "customers_1"},
                tableName,
                chunkColumnName,
                options);
    }

    @ParameterizedTest
    @MethodSource("parameters")
    void testJobManagerFailoverInBinlogPhaseWithMetadataRelease(
            String tableName, String chunkColumnName, String assignEndingFirst) throws Exception {
        // Same as above but across a JobManager (coordinator) failover, which restores the
        // enumerator from a released "light" checkpoint and must not re-discover tables or rebuild
        // the binlog split from empty metadata.
        Map<String, String> options = new HashMap<>();
        options.put("scan.incremental.snapshot.unbounded-chunk-first.enabled", assignEndingFirst);
        options.put("scan.incremental.snapshot.metadata.release.enabled", "true");
        testMySqlParallelSource(
                FailoverType.JM,
                FailoverPhase.BINLOG,
                new String[] {tableName, "customers_1"},
                tableName,
                chunkColumnName,
                options);
    }

    @ParameterizedTest
    @MethodSource("parameters")
    void testTaskManagerFailoverFromLatestOffset(
            String tableName, String chunkColumnName, String assignEndingFirst) throws Exception {
        testMySqlParallelSource(
                DEFAULT_PARALLELISM,
                "latest-offset",
                FailoverType.TM,
                FailoverPhase.BINLOG,
                new String[] {tableName, "customers_1"},
                1,
                0,
                tableName,
                chunkColumnName,
                Collections.singletonMap(
                        "scan.incremental.snapshot.unbounded-chunk-first.enabled",
                        assignEndingFirst));
    }

    @ParameterizedTest
    @MethodSource("parameters")
    void testJobManagerFailoverInSnapshotPhase(
            String tableName, String chunkColumnName, String assignEndingFirst) throws Exception {
        testMySqlParallelSource(
                FailoverType.JM,
                FailoverPhase.SNAPSHOT,
                new String[] {tableName, "customers_1"},
                tableName,
                chunkColumnName,
                Collections.singletonMap(
                        "scan.incremental.snapshot.unbounded-chunk-first.enabled",
                        assignEndingFirst));
    }

    @ParameterizedTest
    @MethodSource("parameters")
    void testJobManagerFailoverInBinlogPhase(
            String tableName, String chunkColumnName, String assignEndingFirst) throws Exception {
        testMySqlParallelSource(
                FailoverType.JM,
                FailoverPhase.BINLOG,
                new String[] {tableName, "customers_1"},
                tableName,
                chunkColumnName,
                Collections.singletonMap(
                        "scan.incremental.snapshot.unbounded-chunk-first.enabled",
                        assignEndingFirst));
    }

    @ParameterizedTest
    @MethodSource("parameters")
    void testJobManagerFailoverFromLatestOffset(
            String tableName, String chunkColumnName, String assignEndingFirst) throws Exception {
        testMySqlParallelSource(
                DEFAULT_PARALLELISM,
                "latest-offset",
                FailoverType.JM,
                FailoverPhase.BINLOG,
                new String[] {tableName, "customers_1"},
                1,
                0,
                tableName,
                chunkColumnName,
                Collections.singletonMap(
                        "scan.incremental.snapshot.unbounded-chunk-first.enabled",
                        assignEndingFirst));
    }

    @ParameterizedTest
    @MethodSource("parameters")
    void testTaskManagerFailoverSingleParallelism(
            String tableName, String chunkColumnName, String assignEndingFirst) throws Exception {
        testMySqlParallelSource(
                1,
                FailoverType.TM,
                FailoverPhase.SNAPSHOT,
                new String[] {tableName},
                tableName,
                chunkColumnName,
                Collections.singletonMap(
                        "scan.incremental.snapshot.unbounded-chunk-first.enabled",
                        assignEndingFirst));
    }

    @ParameterizedTest
    @MethodSource("parameters")
    void testJobManagerFailoverSingleParallelism(
            String tableName, String chunkColumnName, String assignEndingFirst) throws Exception {
        testMySqlParallelSource(
                1,
                FailoverType.JM,
                FailoverPhase.SNAPSHOT,
                new String[] {tableName},
                tableName,
                chunkColumnName,
                Collections.singletonMap(
                        "scan.incremental.snapshot.unbounded-chunk-first.enabled",
                        assignEndingFirst));
    }

    @Test
    public void testReadSingleTableMutilpleFetch() throws Exception {
        Map<String, String> options = new HashMap<>();
        options.put("debezium.snapshot.fetch.size", "2");
        options.put("debezium.max.batch.size", "3");
        testMySqlParallelSource(
                1,
                DEFAULT_SCAN_STARTUP_MODE,
                FailoverType.NONE,
                FailoverPhase.NEVER,
                new String[] {"customers"},
                1,
                0,
                "customers",
                "id",
                options);
    }

    @ParameterizedTest
    @MethodSource("parameters")
    @SuppressWarnings({"rawtypes", "unchecked"})
    void testSnapshotSplitReadingFailCrossCheckpoints(String tableName, String chunkColumnName)
            throws Exception {
        customDatabase.createAndInitialize();
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.setParallelism(DEFAULT_PARALLELISM);
        env.enableCheckpointing(5000L);
        RestartStrategyUtils.configureFixedDelayRestartStrategy(env, 1, 0);

        // The sleeping source will sleep awhile after send per record
        MySqlSource<RowData> sleepingSource = buildSleepingSource(tableName, chunkColumnName, null);
        DataStreamSource<RowData> source =
                env.fromSource(sleepingSource, WatermarkStrategy.noWatermarks(), "selfSource");

        String[] expectedSnapshotData =
                new String[] {
                    "+I[101, user_1, Shanghai, 123567891234]",
                    "+I[102, user_2, Shanghai, 123567891234]",
                    "+I[103, user_3, Shanghai, 123567891234]",
                    "+I[109, user_4, Shanghai, 123567891234]",
                    "+I[110, user_5, Shanghai, 123567891234]",
                    "+I[111, user_6, Shanghai, 123567891234]",
                    "+I[118, user_7, Shanghai, 123567891234]",
                    "+I[121, user_8, Shanghai, 123567891234]",
                    "+I[123, user_9, Shanghai, 123567891234]",
                    "+I[1009, user_10, Shanghai, 123567891234]",
                    "+I[1010, user_11, Shanghai, 123567891234]",
                    "+I[1011, user_12, Shanghai, 123567891234]",
                    "+I[1012, user_13, Shanghai, 123567891234]",
                    "+I[1013, user_14, Shanghai, 123567891234]",
                    "+I[1014, user_15, Shanghai, 123567891234]",
                    "+I[1015, user_16, Shanghai, 123567891234]",
                    "+I[1016, user_17, Shanghai, 123567891234]",
                    "+I[1017, user_18, Shanghai, 123567891234]",
                    "+I[1018, user_19, Shanghai, 123567891234]",
                    "+I[1019, user_20, Shanghai, 123567891234]",
                    "+I[2000, user_21, Shanghai, 123567891234]"
                };
        TypeSerializer<RowData> serializer =
                source.getTransformation()
                        .getOutputType()
                        .createSerializer(env.getConfig().getSerializerConfig());
        String accumulatorName = "dataStreamCollect_" + UUID.randomUUID();
        CollectSinkOperatorFactory<RowData> factory =
                new CollectSinkOperatorFactory(serializer, accumulatorName);
        CollectStreamSink<RowData> sink = new CollectStreamSink(source, factory);
        // Set both name and uid to the same value. The uid is used by Flink to generate
        // OperatorID via StreamGraphHasherV2.generateUserSpecifiedHash(uid), and the same
        // uid string must be passed to CollectResultIteratorAdapter for coordinator lookup.
        String operatorUid = "Data stream collect sink";
        sink.name(operatorUid).uid(operatorUid);
        CollectSinkOperator<RowData> operator =
                (CollectSinkOperator<RowData>) factory.getOperator();
        CollectResultIterator<RowData> iterator =
                new CollectResultIteratorAdapter(
                        operatorUid,
                        operator,
                        serializer,
                        accumulatorName,
                        env.getCheckpointConfig(),
                        10000L);
        env.addOperator(sink.getTransformation());
        JobClient jobClient = env.executeAsync("snapshotSplitTest");
        iterator.setJobClient(jobClient);
        JobID jobId = jobClient.getJobID();

        // Trigger failover once some snapshot records has been sent by sleeping source
        if (iterator.hasNext()) {
            triggerFailover(
                    FailoverType.JM,
                    jobId,
                    miniClusterResource.get().getMiniCluster(),
                    () -> sleepMs(100));
        }

        // Check all snapshot records are sent with exactly-once semantics
        assertEqualsInAnyOrder(
                Arrays.asList(expectedSnapshotData),
                fetchRowData(iterator, expectedSnapshotData.length));
        Assertions.assertThat(hasNextData(iterator)).isFalse();
        jobClient.cancel().get();
    }

    @ParameterizedTest
    @MethodSource("parameters")
    @SuppressWarnings({"rawtypes", "unchecked"})
    void testSnapshotFilters(String tableName, String chunkColumnName) throws Exception {
        customDatabase.createAndInitialize();
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.setParallelism(1);
        env.enableCheckpointing(1000L);
        RestartStrategyUtils.configureFixedDelayRestartStrategy(env, 1, 0);

        // Filter user with `id > 200`
        // The sleeping source will sleep awhile after send per record
        MySqlSource<RowData> sleepingSource =
                buildSleepingSource(tableName, chunkColumnName, "id > 200");
        DataStreamSource<RowData> source =
                env.fromSource(sleepingSource, WatermarkStrategy.noWatermarks(), "selfSource");

        String[] expectedSnapshotData =
                new String[] {
                    "+I[1009, user_10, Shanghai, 123567891234]",
                    "+I[1010, user_11, Shanghai, 123567891234]",
                    "+I[1011, user_12, Shanghai, 123567891234]",
                    "+I[1012, user_13, Shanghai, 123567891234]",
                    "+I[1013, user_14, Shanghai, 123567891234]",
                    "+I[1014, user_15, Shanghai, 123567891234]",
                    "+I[1015, user_16, Shanghai, 123567891234]",
                    "+I[1016, user_17, Shanghai, 123567891234]",
                    "+I[1017, user_18, Shanghai, 123567891234]",
                    "+I[1018, user_19, Shanghai, 123567891234]",
                    "+I[1019, user_20, Shanghai, 123567891234]",
                    "+I[2000, user_21, Shanghai, 123567891234]"
                };
        CollectResultIterator<RowData> iterator = addCollector(env, source);
        JobClient jobClient = env.executeAsync("snapshotSplitTest");
        iterator.setJobClient(jobClient);
        JobID jobId = jobClient.getJobID();

        try {
            // With two rows per split, four checkpointed rows span multiple finished splits.
            List<String> rows = new ArrayList<>(fetchRowData(iterator, 4));
            triggerFailover(
                    FailoverType.JM,
                    jobId,
                    miniClusterResource.get().getMiniCluster(),
                    () -> sleepMs(100));
            rows.addAll(fetchRowData(iterator, expectedSnapshotData.length - rows.size()));
            assertThat(rows).containsExactlyInAnyOrder(expectedSnapshotData);
            assertThat(hasNextData(iterator)).isFalse();
        } finally {
            jobClient.cancel().get();
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void testChangesAfterSnapshot(boolean filtered) throws Exception {
        customDatabase.createAndInitialize();
        TestTable table = new TestTable(customDatabase, "customers", TestTableSchemas.CUSTOMERS);
        String tableId = table.getTableId();
        try (MySqlConnection connection = getConnection()) {
            connection.execute("DELETE FROM " + tableId + " WHERE id NOT IN (101, 102)");
            StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
            env.setParallelism(1);
            MySqlSourceBuilder<RowData> builder =
                    MySqlSource.<RowData>builder()
                            .hostname(customDatabase.getHost())
                            .port(customDatabase.getDatabasePort())
                            .username(customDatabase.getUsername())
                            .password(customDatabase.getPassword())
                            .serverTimeZone("UTC")
                            .databaseList(customDatabase.getDatabaseName())
                            .tableList(tableId)
                            .deserializer(table.getDeserializer())
                            .startupOptions(StartupOptions.initial());
            if (filtered) {
                builder.snapshotFilters(tableId, "id > 101");
            }
            try (CloseableIterator<RowData> iterator =
                    env.fromSource(builder.build(), WatermarkStrategy.noWatermarks(), "Customers")
                            .executeAndCollect()) {
                List<String> expected = new ArrayList<>();
                expected.add("+I[102, user_2, Shanghai, 123567891234]");
                if (!filtered) {
                    expected.add("+I[101, user_1, Shanghai, 123567891234]");
                }
                assertThat(fetchRowData(iterator, expected.size(), table::stringify))
                        .containsExactlyInAnyOrderElementsOf(expected);
                connection.execute(
                        "UPDATE " + tableId + " SET address = 'Paris' WHERE id = 101",
                        "DELETE FROM " + tableId + " WHERE id = 101");
                assertThat(fetchRowData(iterator, 3, table::stringify))
                        .containsExactly(
                                "-U[101, user_1, Shanghai, 123567891234]",
                                "+U[101, user_1, Paris, 123567891234]",
                                "-D[101, user_1, Paris, 123567891234]");
            }
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void testSnapshotFiltersWithDMLPreHighWatermark(boolean skipSnapshotBackfill) throws Exception {
        customDatabase.createAndInitialize();
        TestTable customerTable =
                new TestTable(customDatabase, "customers", TestTableSchemas.CUSTOMERS);
        String tableId = customerTable.getTableId();
        try (MySqlConnection connection = getConnection()) {
            connection.execute("DELETE FROM " + tableId + " WHERE id NOT IN (101, 102, 103, 109)");
        }

        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.setParallelism(1);
        MySqlSource<RowData> source =
                MySqlSource.<RowData>builder()
                        .hostname(customDatabase.getHost())
                        .port(customDatabase.getDatabasePort())
                        .username(customDatabase.getUsername())
                        .password(customDatabase.getPassword())
                        .serverTimeZone("UTC")
                        .databaseList(customDatabase.getDatabaseName())
                        .tableList(tableId)
                        .deserializer(customerTable.getDeserializer())
                        .snapshotFilters(tableId, "address = 'Shanghai'")
                        .skipSnapshotBackfill(skipSnapshotBackfill)
                        .startupOptions(StartupOptions.initial())
                        .build();

        SnapshotPhaseHooks hooks = new SnapshotPhaseHooks();
        hooks.setPreLowWatermarkAction(
                (connection, split) -> {
                    connection.execute(
                            "UPDATE "
                                    + tableId
                                    + " SET address = 'Pittsburgh' WHERE id IN (102, 109)");
                });
        hooks.setPreHighWatermarkAction(
                (connection, split) -> {
                    connection.setAutoCommit(false);
                    // Row 101 leaves the predicate; row 102 enters it. Row 109 remains excluded.
                    connection.execute(
                            "UPDATE " + tableId + " SET address = 'Pittsburgh' WHERE id = 101",
                            "UPDATE " + tableId + " SET address = 'Shanghai' WHERE id = 102");
                    connection.commit();
                });
        source.setSnapshotHooks(hooks);

        List<String> expected =
                skipSnapshotBackfill
                        ? Arrays.asList(
                                "+I[101, user_1, Shanghai, 123567891234]",
                                "+I[103, user_3, Shanghai, 123567891234]",
                                "-U[101, user_1, Shanghai, 123567891234]",
                                "+U[101, user_1, Pittsburgh, 123567891234]",
                                "-U[102, user_2, Pittsburgh, 123567891234]",
                                "+U[102, user_2, Shanghai, 123567891234]")
                        : Arrays.asList(
                                "+I[101, user_1, Pittsburgh, 123567891234]",
                                "+I[102, user_2, Shanghai, 123567891234]",
                                "+I[103, user_3, Shanghai, 123567891234]");
        try (CloseableIterator<RowData> iterator =
                env.fromSource(source, WatermarkStrategy.noWatermarks(), "Filtered snapshot source")
                        .executeAndCollect()) {
            assertThat(fetchRowData(iterator, expected.size(), customerTable::stringify))
                    .containsExactlyInAnyOrderElementsOf(expected);
            assertThat(hasNextData(iterator)).isFalse();
        }
    }

    @Test
    @SuppressWarnings({"rawtypes", "unchecked"})
    void testSnapshotFiltersMultipleTables() throws Exception {
        customDatabase.createAndInitialize();
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.setParallelism(DEFAULT_PARALLELISM);
        env.enableCheckpointing(5000L);
        RestartStrategyUtils.configureFixedDelayRestartStrategy(env, 1, 0);

        ResolvedSchema physicalSchema =
                new ResolvedSchema(
                        Arrays.asList(
                                Column.physical("id", DataTypes.BIGINT().notNull()),
                                Column.physical("name", DataTypes.STRING()),
                                Column.physical("address", DataTypes.STRING()),
                                Column.physical("phone_number", DataTypes.STRING())),
                        new ArrayList<>(),
                        UniqueConstraint.primaryKey("pk", Collections.singletonList("id")));
        RowType physicalDataType =
                (RowType) physicalSchema.toPhysicalRowDataType().getLogicalType();
        final TypeInformation<RowData> typeInfo = InternalTypeInfo.of(physicalDataType);
        RowDataDebeziumDeserializeSchema deserializer =
                RowDataDebeziumDeserializeSchema.newBuilder()
                        .setPhysicalRowType(physicalDataType)
                        .setMetadataConverters(new MetadataConverter[0])
                        .setResultTypeInfo(typeInfo)
                        .setServerTimeZone(ZoneId.of("UTC"))
                        .setUserDefinedConverterFactory(
                                MySqlDeserializationConverterFactory.instance())
                        .build();

        // Apply different filters to customers (id > 200) and customers_1 (id < 200)
        MySqlSource<RowData> source =
                MySqlSource.<RowData>builder()
                        .hostname(MYSQL_CONTAINER.getHost())
                        .port(MYSQL_CONTAINER.getDatabasePort())
                        .databaseList(customDatabase.getDatabaseName())
                        .tableList(
                                customDatabase.getDatabaseName() + ".customers",
                                customDatabase.getDatabaseName() + ".customers_1")
                        .username(customDatabase.getUsername())
                        .password(customDatabase.getPassword())
                        .serverTimeZone("UTC")
                        .serverId(getServerId())
                        .splitSize(8096)
                        .fetchSize(1024)
                        .connectTimeout(Duration.ofSeconds(30))
                        .debeziumProperties(new Properties())
                        .startupOptions(StartupOptions.initial())
                        .deserializer(deserializer)
                        .snapshotFilters(
                                customDatabase.getDatabaseName() + ".customers", "id > 200")
                        .snapshotFilters(
                                customDatabase.getDatabaseName() + ".customers_1", "id < 200")
                        .build();

        DataStreamSource<RowData> stream =
                env.fromSource(source, WatermarkStrategy.noWatermarks(), "multiTableSource");

        // customers with id > 200: 1009-1019, 2000 (12 rows)
        // customers_1 with id < 200: 101, 102, 103, 109, 110, 111, 118, 121, 123 (9 rows)
        int expectedCount = 12 + 9;

        CollectResultIterator<RowData> iterator = addCollector(env, stream);
        JobClient jobClient = env.executeAsync("snapshotFiltersMultiTableTest");
        iterator.setJobClient(jobClient);

        List<String> actual = fetchRowData(iterator, expectedCount);
        // customers: id > 200
        assertThat(actual)
                .containsAll(
                        Arrays.asList(
                                "+I[1009, user_10, Shanghai, 123567891234]",
                                "+I[1010, user_11, Shanghai, 123567891234]",
                                "+I[1011, user_12, Shanghai, 123567891234]",
                                "+I[1012, user_13, Shanghai, 123567891234]",
                                "+I[1013, user_14, Shanghai, 123567891234]",
                                "+I[1014, user_15, Shanghai, 123567891234]",
                                "+I[1015, user_16, Shanghai, 123567891234]",
                                "+I[1016, user_17, Shanghai, 123567891234]",
                                "+I[1017, user_18, Shanghai, 123567891234]",
                                "+I[1018, user_19, Shanghai, 123567891234]",
                                "+I[1019, user_20, Shanghai, 123567891234]",
                                "+I[2000, user_21, Shanghai, 123567891234]"));
        // customers_1: id < 200
        assertThat(actual)
                .containsAll(
                        Arrays.asList(
                                "+I[101, user_1, Shanghai, 123567891234]",
                                "+I[102, user_2, Shanghai, 123567891234]",
                                "+I[103, user_3, Shanghai, 123567891234]",
                                "+I[109, user_4, Shanghai, 123567891234]",
                                "+I[110, user_5, Shanghai, 123567891234]",
                                "+I[111, user_6, Shanghai, 123567891234]",
                                "+I[118, user_7, Shanghai, 123567891234]",
                                "+I[121, user_8, Shanghai, 123567891234]",
                                "+I[123, user_9, Shanghai, 123567891234]"));
        Assertions.assertThat(hasNextData(iterator)).isFalse();
        jobClient.cancel().get();
    }

    @ParameterizedTest
    @MethodSource("parameters")
    void testStartFromEarliestOffset(String tableName, String chunkColumnName) throws Exception {
        List<String> expected = new ArrayList<>();
        expected.addAll(initialChanges);
        expected.addAll(firstPartBinlogEvents);
        testStartingOffset(StartupOptions.earliest(), expected, tableName, chunkColumnName);
    }

    @ParameterizedTest
    @MethodSource("parameters")
    void testStartFromLatestOffset(String tableName, String chunkColumnName) throws Exception {
        testStartingOffset(
                StartupOptions.latest(), Collections.emptyList(), tableName, chunkColumnName);
    }

    @Test
    void testSnapshotOnlyModeWithDMLPostHighWaterMark() throws Exception {
        List<String> records =
                testBackfillWhenWritingEvents(
                        false, 21, USE_POST_HIGHWATERMARK_HOOK, StartupOptions.snapshot());
        List<String> expectedRecords =
                Arrays.asList(
                        "+I[101, user_1, Shanghai, 123567891234]",
                        "+I[102, user_2, Shanghai, 123567891234]",
                        "+I[103, user_3, Shanghai, 123567891234]",
                        "+I[109, user_4, Shanghai, 123567891234]",
                        "+I[110, user_5, Shanghai, 123567891234]",
                        "+I[111, user_6, Shanghai, 123567891234]",
                        "+I[118, user_7, Shanghai, 123567891234]",
                        "+I[121, user_8, Shanghai, 123567891234]",
                        "+I[123, user_9, Shanghai, 123567891234]",
                        "+I[1009, user_10, Shanghai, 123567891234]",
                        "+I[1010, user_11, Shanghai, 123567891234]",
                        "+I[1011, user_12, Shanghai, 123567891234]",
                        "+I[1012, user_13, Shanghai, 123567891234]",
                        "+I[1013, user_14, Shanghai, 123567891234]",
                        "+I[1014, user_15, Shanghai, 123567891234]",
                        "+I[1015, user_16, Shanghai, 123567891234]",
                        "+I[1016, user_17, Shanghai, 123567891234]",
                        "+I[1017, user_18, Shanghai, 123567891234]",
                        "+I[1018, user_19, Shanghai, 123567891234]",
                        "+I[1019, user_20, Shanghai, 123567891234]",
                        "+I[2000, user_21, Shanghai, 123567891234]");
        assertEqualsInAnyOrder(expectedRecords, records);
    }

    @Test
    void testSnapshotOnlyModeWithDMLPreHighWaterMark() throws Exception {
        List<String> records =
                testBackfillWhenWritingEvents(
                        false, 21, USE_PRE_HIGHWATERMARK_HOOK, StartupOptions.snapshot());
        List<String> expectedRecords =
                Arrays.asList(
                        "+I[101, user_1, Shanghai, 123567891234]",
                        "+I[102, user_2, Shanghai, 123567891234]",
                        "+I[103, user_3, Shanghai, 123567891234]",
                        "+I[109, user_4, Shanghai, 123567891234]",
                        "+I[110, user_5, Shanghai, 123567891234]",
                        "+I[111, user_6, Shanghai, 123567891234]",
                        "+I[118, user_7, Shanghai, 123567891234]",
                        "+I[121, user_8, Shanghai, 123567891234]",
                        "+I[123, user_9, Shanghai, 123567891234]",
                        "+I[1009, user_10, Shanghai, 123567891234]",
                        "+I[1010, user_11, Shanghai, 123567891234]",
                        "+I[1011, user_12, Shanghai, 123567891234]",
                        "+I[1012, user_13, Shanghai, 123567891234]",
                        "+I[1013, user_14, Shanghai, 123567891234]",
                        "+I[1014, user_15, Shanghai, 123567891234]",
                        "+I[1015, user_16, Shanghai, 123567891234]",
                        "+I[1016, user_17, Shanghai, 123567891234]",
                        "+I[1017, user_18, Shanghai, 123567891234]",
                        "+I[1018, user_19, Shanghai, 123567891234]",
                        "+I[2000, user_21, Pittsburgh, 123567891234]",
                        "+I[15213, user_15213, Shanghai, 123567891234]");
        // when enable backfill, the wal log between (snapshot, high_watermark) will be
        // applied as snapshot image
        assertEqualsInAnyOrder(expectedRecords, records);
    }

    @Test
    void testEnableBackfillWithDMLPreHighWaterMark() throws Exception {

        List<String> records =
                testBackfillWhenWritingEvents(
                        false, 21, USE_PRE_HIGHWATERMARK_HOOK, StartupOptions.initial());

        List<String> expectedRecords =
                Arrays.asList(
                        "+I[101, user_1, Shanghai, 123567891234]",
                        "+I[102, user_2, Shanghai, 123567891234]",
                        "+I[103, user_3, Shanghai, 123567891234]",
                        "+I[109, user_4, Shanghai, 123567891234]",
                        "+I[110, user_5, Shanghai, 123567891234]",
                        "+I[111, user_6, Shanghai, 123567891234]",
                        "+I[118, user_7, Shanghai, 123567891234]",
                        "+I[121, user_8, Shanghai, 123567891234]",
                        "+I[123, user_9, Shanghai, 123567891234]",
                        "+I[1009, user_10, Shanghai, 123567891234]",
                        "+I[1010, user_11, Shanghai, 123567891234]",
                        "+I[1011, user_12, Shanghai, 123567891234]",
                        "+I[1012, user_13, Shanghai, 123567891234]",
                        "+I[1013, user_14, Shanghai, 123567891234]",
                        "+I[1014, user_15, Shanghai, 123567891234]",
                        "+I[1015, user_16, Shanghai, 123567891234]",
                        "+I[1016, user_17, Shanghai, 123567891234]",
                        "+I[1017, user_18, Shanghai, 123567891234]",
                        "+I[1018, user_19, Shanghai, 123567891234]",
                        "+I[2000, user_21, Pittsburgh, 123567891234]",
                        "+I[15213, user_15213, Shanghai, 123567891234]");
        // when enable backfill, the wal log between (snapshot, high_watermark) will be
        // applied as snapshot image
        assertEqualsInAnyOrder(expectedRecords, records);
    }

    @Test
    void testEnableBackfillWithDMLPostLowWaterMark() throws Exception {

        List<String> records =
                testBackfillWhenWritingEvents(
                        false, 21, USE_POST_LOWWATERMARK_HOOK, StartupOptions.initial());

        List<String> expectedRecords =
                Arrays.asList(
                        "+I[101, user_1, Shanghai, 123567891234]",
                        "+I[102, user_2, Shanghai, 123567891234]",
                        "+I[103, user_3, Shanghai, 123567891234]",
                        "+I[109, user_4, Shanghai, 123567891234]",
                        "+I[110, user_5, Shanghai, 123567891234]",
                        "+I[111, user_6, Shanghai, 123567891234]",
                        "+I[118, user_7, Shanghai, 123567891234]",
                        "+I[121, user_8, Shanghai, 123567891234]",
                        "+I[123, user_9, Shanghai, 123567891234]",
                        "+I[1009, user_10, Shanghai, 123567891234]",
                        "+I[1010, user_11, Shanghai, 123567891234]",
                        "+I[1011, user_12, Shanghai, 123567891234]",
                        "+I[1012, user_13, Shanghai, 123567891234]",
                        "+I[1013, user_14, Shanghai, 123567891234]",
                        "+I[1014, user_15, Shanghai, 123567891234]",
                        "+I[1015, user_16, Shanghai, 123567891234]",
                        "+I[1016, user_17, Shanghai, 123567891234]",
                        "+I[1017, user_18, Shanghai, 123567891234]",
                        "+I[1018, user_19, Shanghai, 123567891234]",
                        "+I[2000, user_21, Pittsburgh, 123567891234]",
                        "+I[15213, user_15213, Shanghai, 123567891234]");
        // when enable backfill, the wal log between (low_watermark, snapshot) will be applied
        // as snapshot image
        assertEqualsInAnyOrder(expectedRecords, records);
    }

    @Test
    void testSkipBackfillWithDMLPreHighWaterMark() throws Exception {

        List<String> records =
                testBackfillWhenWritingEvents(
                        true, 25, USE_PRE_HIGHWATERMARK_HOOK, StartupOptions.initial());

        List<String> expectedRecords =
                Arrays.asList(
                        "+I[101, user_1, Shanghai, 123567891234]",
                        "+I[102, user_2, Shanghai, 123567891234]",
                        "+I[103, user_3, Shanghai, 123567891234]",
                        "+I[109, user_4, Shanghai, 123567891234]",
                        "+I[110, user_5, Shanghai, 123567891234]",
                        "+I[111, user_6, Shanghai, 123567891234]",
                        "+I[118, user_7, Shanghai, 123567891234]",
                        "+I[121, user_8, Shanghai, 123567891234]",
                        "+I[123, user_9, Shanghai, 123567891234]",
                        "+I[1009, user_10, Shanghai, 123567891234]",
                        "+I[1010, user_11, Shanghai, 123567891234]",
                        "+I[1011, user_12, Shanghai, 123567891234]",
                        "+I[1012, user_13, Shanghai, 123567891234]",
                        "+I[1013, user_14, Shanghai, 123567891234]",
                        "+I[1014, user_15, Shanghai, 123567891234]",
                        "+I[1015, user_16, Shanghai, 123567891234]",
                        "+I[1016, user_17, Shanghai, 123567891234]",
                        "+I[1017, user_18, Shanghai, 123567891234]",
                        "+I[1018, user_19, Shanghai, 123567891234]",
                        "+I[1019, user_20, Shanghai, 123567891234]",
                        "+I[2000, user_21, Shanghai, 123567891234]",
                        "+I[15213, user_15213, Shanghai, 123567891234]",
                        "-U[2000, user_21, Shanghai, 123567891234]",
                        "+U[2000, user_21, Pittsburgh, 123567891234]",
                        "-D[1019, user_20, Shanghai, 123567891234]");
        // when skip backfill, the wal log between (snapshot, high_watermark) will be seen as
        // stream event.
        assertEqualsInAnyOrder(expectedRecords, records);
    }

    @Test
    void testSkipBackfillWithDMLPostLowWaterMark() throws Exception {

        List<String> records =
                testBackfillWhenWritingEvents(
                        true, 25, USE_POST_LOWWATERMARK_HOOK, StartupOptions.initial());

        List<String> expectedRecords =
                Arrays.asList(
                        "+I[101, user_1, Shanghai, 123567891234]",
                        "+I[102, user_2, Shanghai, 123567891234]",
                        "+I[103, user_3, Shanghai, 123567891234]",
                        "+I[109, user_4, Shanghai, 123567891234]",
                        "+I[110, user_5, Shanghai, 123567891234]",
                        "+I[111, user_6, Shanghai, 123567891234]",
                        "+I[118, user_7, Shanghai, 123567891234]",
                        "+I[121, user_8, Shanghai, 123567891234]",
                        "+I[123, user_9, Shanghai, 123567891234]",
                        "+I[1009, user_10, Shanghai, 123567891234]",
                        "+I[1010, user_11, Shanghai, 123567891234]",
                        "+I[1011, user_12, Shanghai, 123567891234]",
                        "+I[1012, user_13, Shanghai, 123567891234]",
                        "+I[1013, user_14, Shanghai, 123567891234]",
                        "+I[1014, user_15, Shanghai, 123567891234]",
                        "+I[1015, user_16, Shanghai, 123567891234]",
                        "+I[1016, user_17, Shanghai, 123567891234]",
                        "+I[1017, user_18, Shanghai, 123567891234]",
                        "+I[1018, user_19, Shanghai, 123567891234]",
                        "+I[2000, user_21, Pittsburgh, 123567891234]",
                        "+I[15213, user_15213, Shanghai, 123567891234]",
                        "+I[15213, user_15213, Shanghai, 123567891234]",
                        "-U[2000, user_21, Shanghai, 123567891234]",
                        "+U[2000, user_21, Pittsburgh, 123567891234]",
                        "-D[1019, user_20, Shanghai, 123567891234]");
        // when skip backfill, the wal log between (snapshot, high_watermark) will still be
        // seen as stream event. This will occur data duplicate. For example, user_20 will be
        // deleted twice, and user_15213 will be inserted twice.
        assertEqualsInAnyOrder(expectedRecords, records);
    }

    private List<String> testBackfillWhenWritingEvents(
            boolean skipSnapshotBackfill,
            int fetchSize,
            int hookType,
            StartupOptions startupOptions)
            throws Exception {
        customDatabase.createAndInitialize();
        TestTable customerTable =
                new TestTable(customDatabase, "customers", TestTableSchemas.CUSTOMERS);
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.setParallelism(1);
        MySqlSource<RowData> source =
                MySqlSource.<RowData>builder()
                        .hostname(customDatabase.getHost())
                        .port(customDatabase.getDatabasePort())
                        .username(customDatabase.getUsername())
                        .password(customDatabase.getPassword())
                        .serverTimeZone("UTC")
                        .databaseList(customDatabase.getDatabaseName())
                        .tableList(customerTable.getTableId())
                        .deserializer(customerTable.getDeserializer())
                        .skipSnapshotBackfill(skipSnapshotBackfill)
                        .startupOptions(startupOptions)
                        .build();

        String[] statements =
                new String[] {
                    String.format(
                            "INSERT INTO %s VALUES (15213, 'user_15213', 'Shanghai', '123567891234')",
                            customerTable.getTableId()),
                    String.format(
                            "UPDATE %s SET address='Pittsburgh' WHERE id=2000",
                            customerTable.getTableId()),
                    String.format("DELETE FROM %s WHERE id=1019", customerTable.getTableId())
                };

        SnapshotPhaseHooks hooks = new SnapshotPhaseHooks();
        SnapshotPhaseHook snapshotPhaseHook =
                (connection, split) -> {
                    connection.setAutoCommit(false);
                    connection.execute(statements);
                    connection.commit();
                };

        switch (hookType) {
            case USE_POST_LOWWATERMARK_HOOK:
                hooks.setPostLowWatermarkAction(snapshotPhaseHook);
                break;
            case USE_PRE_HIGHWATERMARK_HOOK:
                hooks.setPreHighWatermarkAction(snapshotPhaseHook);
                break;
            case USE_POST_HIGHWATERMARK_HOOK:
                hooks.setPostHighWatermarkAction(snapshotPhaseHook);
                break;
        }

        source.setSnapshotHooks(hooks);
        try (CloseableIterator<RowData> iterator =
                env.fromSource(source, WatermarkStrategy.noWatermarks(), "Backfill Skipped Source")
                        .executeAndCollect()) {
            List<String> records = fetchRowData(iterator, fetchSize, customerTable::stringify);
            return records;
        }
    }

    private void testStartingOffset(
            StartupOptions startupOptions,
            List<String> expectedChangelogAfterStart,
            String tableName,
            String chunkColumnName)
            throws Exception {
        // Initialize customer database
        customDatabase.createAndInitialize();
        String tableId = getTableId(tableName);

        // Make some changes before starting the CDC job
        makeFirstPartBinlogEvents(getConnection(), tableId);

        // Create Flink execution environment
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();

        // Build deserializer
        DataType dataType =
                DataTypes.ROW(
                        DataTypes.FIELD("id", DataTypes.BIGINT()),
                        DataTypes.FIELD("name", DataTypes.STRING()),
                        DataTypes.FIELD("address", DataTypes.STRING()),
                        DataTypes.FIELD("phone_number", DataTypes.STRING()));
        LogicalType logicalType = TypeConversions.fromDataToLogicalType(dataType);
        InternalTypeInfo<RowData> typeInfo = InternalTypeInfo.of(logicalType);
        RowDataDebeziumDeserializeSchema deserializer =
                RowDataDebeziumDeserializeSchema.newBuilder()
                        .setPhysicalRowType((RowType) dataType.getLogicalType())
                        .setResultTypeInfo(typeInfo)
                        .build();

        // Build source
        MySqlSource<RowData> mySqlSource =
                MySqlSource.<RowData>builder()
                        .hostname(MYSQL_CONTAINER.getHost())
                        .port(MYSQL_CONTAINER.getDatabasePort())
                        .databaseList(customDatabase.getDatabaseName())
                        .serverTimeZone("UTC")
                        .tableList(tableId)
                        .username(customDatabase.getUsername())
                        .password(customDatabase.getPassword())
                        .serverId("5401-5404")
                        .deserializer(deserializer)
                        .startupOptions(startupOptions)
                        .chunkKeyColumn(
                                new ObjectPath(customDatabase.getDatabaseName(), tableName),
                                chunkColumnName)
                        .build();

        // Build and execute the job
        DataStreamSource<RowData> source =
                env.fromSource(mySqlSource, WatermarkStrategy.noWatermarks(), "MySQL CDC Source");
        try (CloseableIterator<RowData> iterator = source.executeAndCollect()) {
            List<String> rows = fetchRowData(iterator, expectedChangelogAfterStart.size());
            assertEqualsInAnyOrder(expectedChangelogAfterStart, rows);
        }
    }

    @SuppressWarnings("unchecked")
    @Test
    void testSourceMetrics() throws Exception {
        customDatabase.createAndInitialize();
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.setParallelism(1);
        MySqlSource<String> source =
                MySqlSource.<String>builder()
                        .hostname(MYSQL_CONTAINER.getHost())
                        .port(MYSQL_CONTAINER.getDatabasePort())
                        .databaseList(customDatabase.getDatabaseName())
                        .tableList(customDatabase.getDatabaseName() + ".customers")
                        .username(customDatabase.getUsername())
                        .password(customDatabase.getPassword())
                        .deserializer(new StringDebeziumDeserializationSchema())
                        .serverId(getServerId())
                        .serverTimeZone("UTC")
                        .build();
        DataStreamSource<String> stream =
                env.fromSource(source, WatermarkStrategy.noWatermarks(), "MySQL CDC Source");
        CollectResultIterator<String> iterator = addCollector(env, stream);
        JobClient jobClient = env.executeAsync();
        iterator.setJobClient(jobClient);

        // ---------------------------- Snapshot phase ------------------------------
        // Wait until we receive all 21 snapshot records
        int numSnapshotRecordsExpected = 21;
        int numSnapshotRecordsReceived = 0;
        while (numSnapshotRecordsReceived < numSnapshotRecordsExpected && iterator.hasNext()) {
            iterator.next();
            numSnapshotRecordsReceived++;
        }

        // Check metrics
        List<OperatorMetricGroup> metricGroups =
                metricReporter.findOperatorMetricGroups(jobClient.getJobID(), "MySQL CDC Source");
        // There should be only 1 parallelism of source, so it's safe to get the only group
        OperatorMetricGroup group = metricGroups.get(0);
        Map<String, Metric> metrics = metricReporter.getMetricsByGroup(group);

        // numRecordsOut
        assertThat(group.getIOMetricGroup().getNumRecordsOutCounter().getCount())
                .isEqualTo(numSnapshotRecordsExpected);

        // currentEmitEventTimeLag should be UNDEFINED during snapshot phase
        assertThat(metrics).containsKey(MetricNames.CURRENT_EMIT_EVENT_TIME_LAG);
        Gauge<Long> currentEmitEventTimeLag =
                (Gauge<Long>) metrics.get(MetricNames.CURRENT_EMIT_EVENT_TIME_LAG);
        assertThat(currentEmitEventTimeLag.getValue())
                .isEqualTo(InternalSourceReaderMetricGroup.UNDEFINED);

        // currentFetchEventTimeLag should be UNDEFINED during snapshot phase
        assertThat(metrics).containsKey(MetricNames.CURRENT_FETCH_EVENT_TIME_LAG);
        Gauge<Long> currentFetchEventTimeLag =
                (Gauge<Long>) metrics.get(MetricNames.CURRENT_FETCH_EVENT_TIME_LAG);
        assertThat(currentFetchEventTimeLag.getValue())
                .isEqualTo(MySqlSourceReaderMetrics.UNDEFINED);

        // sourceIdleTime should be positive (we can't know the exact value)
        assertThat(metrics).containsKey(MetricNames.SOURCE_IDLE_TIME);
        Gauge<Long> sourceIdleTime = (Gauge<Long>) metrics.get(MetricNames.SOURCE_IDLE_TIME);
        assertThat(sourceIdleTime.getValue()).isGreaterThan(0).isLessThan(TIMEOUT.toMillis());

        // --------------------------------- Binlog phase -----------------------------
        makeFirstPartBinlogEvents(getConnection(), customDatabase.qualifiedTableName("customers"));
        // Wait until we receive 4 changes made above
        int numBinlogRecordsExpected = 4;
        int numBinlogRecordsReceived = 0;
        while (numBinlogRecordsReceived < numBinlogRecordsExpected && iterator.hasNext()) {
            iterator.next();
            numBinlogRecordsReceived++;
        }

        // Check metrics
        // numRecordsOut
        assertThat(group.getIOMetricGroup().getNumRecordsOutCounter().getCount())
                .isEqualTo(numSnapshotRecordsExpected + numBinlogRecordsExpected);

        // currentEmitEventTimeLag should be reasonably positive (we can't know the exact value)
        assertThat(currentEmitEventTimeLag.getValue())
                .isGreaterThan(0)
                .isLessThan(TIMEOUT.toMillis());

        // currentEmitEventTimeLag should be reasonably positive (we can't know the exact value)
        assertThat(currentFetchEventTimeLag.getValue())
                .isGreaterThan(0)
                .isLessThan(TIMEOUT.toMillis());

        // currentEmitEventTimeLag should be reasonably positive (we can't know the exact value)
        assertThat(sourceIdleTime.getValue()).isGreaterThan(0).isLessThan(TIMEOUT.toMillis());

        jobClient.cancel().get();
        iterator.close();
    }

    @Test
    void testSqlInjection() throws Exception {
        customDatabase.createAndInitialize();
        String sqlInjectionTable = "sqlInjection`; DROP TABLE important_data; --";
        getConnection()
                .execute(
                        String.format(
                                "CREATE TABLE %s.%s (\n"
                                        + "    id INTEGER NOT NULL PRIMARY KEY,\n"
                                        + "    name VARCHAR(255) NOT NULL DEFAULT 'flink',\n"
                                        + "    address VARCHAR(1024),\n"
                                        + "    phone_number VARCHAR(512),\n"
                                        + "    email VARCHAR(255)\n"
                                        + ");\n",
                                StatementUtils.quote(customDatabase.getDatabaseName()),
                                StatementUtils.quote(sqlInjectionTable)));
        int numSnapshotRecordsExpected = 21;
        for (int i = 0; i < numSnapshotRecordsExpected; i++) {
            getConnection()
                    .execute(
                            String.format(
                                    "INSERT INTO %s.%s VALUES (%s, 'flink', 'Shanghai', '123567891234', 'flink@apache.org');",
                                    StatementUtils.quote(customDatabase.getDatabaseName()),
                                    StatementUtils.quote(sqlInjectionTable),
                                    i));
        }
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.setParallelism(1);
        MySqlSource<String> source =
                MySqlSource.<String>builder()
                        .hostname(MYSQL_CONTAINER.getHost())
                        .port(MYSQL_CONTAINER.getDatabasePort())
                        .databaseList(customDatabase.getDatabaseName())
                        .tableList(customDatabase.getDatabaseName() + "\\.sql.*")
                        .username(customDatabase.getUsername())
                        .password(customDatabase.getPassword())
                        .deserializer(new StringDebeziumDeserializationSchema())
                        .serverId(getServerId())
                        .serverTimeZone("UTC")
                        .build();
        DataStreamSource<String> stream =
                env.fromSource(source, WatermarkStrategy.noWatermarks(), "MySQL CDC Source");
        CollectResultIterator<String> iterator = addCollector(env, stream);
        JobClient jobClient = env.executeAsync();
        iterator.setJobClient(jobClient);

        int numSnapshotRecordsReceived = 0;
        while (numSnapshotRecordsReceived < numSnapshotRecordsExpected && iterator.hasNext()) {
            String record = iterator.next();
            assertThat(record).contains("sqlInjection`; DROP TABLE important_data; --");
            numSnapshotRecordsReceived++;
        }
        int numBinlogRecordsExpected = 21;
        for (int i = 0; i < numBinlogRecordsExpected; i++) {
            getConnection()
                    .execute(
                            String.format(
                                    "INSERT INTO %s.%s VALUES (%s, 'flink', 'Shanghai', '123567891234', 'flink@apache.org');",
                                    StatementUtils.quote(customDatabase.getDatabaseName()),
                                    StatementUtils.quote(sqlInjectionTable),
                                    numSnapshotRecordsReceived + i));
        }
        int numBinlogRecordsReceived = 0;
        while (numBinlogRecordsReceived < numBinlogRecordsExpected && iterator.hasNext()) {
            String record = iterator.next();
            assertThat(record).contains("table=sqlInjection`; DROP TABLE important_data; --");
            numBinlogRecordsReceived++;
        }
    }

    private <T> CollectResultIterator<T> addCollector(
            StreamExecutionEnvironment env, DataStream<T> stream) {
        TypeSerializer<T> serializer =
                stream.getTransformation()
                        .getOutputType()
                        .createSerializer(env.getConfig().getSerializerConfig());
        String accumulatorName = "dataStreamCollect_" + UUID.randomUUID();
        CollectSinkOperatorFactory<T> factory =
                new CollectSinkOperatorFactory<>(serializer, accumulatorName);
        CollectStreamSink<T> sink = new CollectStreamSink<>(stream, factory);
        // Set both name and uid to the same value. The uid is used by Flink to generate
        // OperatorID via StreamGraphHasherV2.generateUserSpecifiedHash(uid), and the same
        // uid string must be passed to CollectResultIteratorAdapter for coordinator lookup.
        String operatorUid = "Data stream collect sink";
        sink.name(operatorUid).uid(operatorUid);
        CollectSinkOperator<T> operator = (CollectSinkOperator<T>) factory.getOperator();
        env.addOperator(sink.getTransformation());
        CollectResultIterator<T> iterator =
                new CollectResultIteratorAdapter<>(
                        operatorUid,
                        operator,
                        serializer,
                        accumulatorName,
                        env.getCheckpointConfig(),
                        10000L);
        return iterator;
    }

    private MySqlSource<RowData> buildSleepingSource(
            String tableName, String chunkColumnName, String snapshotFilter) {
        ResolvedSchema physicalSchema =
                new ResolvedSchema(
                        Arrays.asList(
                                Column.physical("id", DataTypes.BIGINT().notNull()),
                                Column.physical("name", DataTypes.STRING()),
                                Column.physical("address", DataTypes.STRING()),
                                Column.physical("phone_number", DataTypes.STRING())),
                        new ArrayList<>(),
                        UniqueConstraint.primaryKey("pk", Collections.singletonList("id")));
        RowType physicalDataType =
                (RowType) physicalSchema.toPhysicalRowDataType().getLogicalType();
        MetadataConverter[] metadataConverters = new MetadataConverter[0];
        final TypeInformation<RowData> typeInfo = InternalTypeInfo.of(physicalDataType);

        SleepingRowDataDebeziumDeserializeSchema deserializer =
                new SleepingRowDataDebeziumDeserializeSchema(
                        RowDataDebeziumDeserializeSchema.newBuilder()
                                .setPhysicalRowType(physicalDataType)
                                .setMetadataConverters(metadataConverters)
                                .setResultTypeInfo(typeInfo)
                                .setServerTimeZone(ZoneId.of("UTC"))
                                .setUserDefinedConverterFactory(
                                        MySqlDeserializationConverterFactory.instance())
                                .build(),
                        1000L);
        MySqlSourceBuilder<RowData> builder =
                MySqlSource.<RowData>builder()
                        .hostname(MYSQL_CONTAINER.getHost())
                        .port(MYSQL_CONTAINER.getDatabasePort())
                        .databaseList(customDatabase.getDatabaseName())
                        .tableList(getTableId(tableName))
                        .username(customDatabase.getUsername())
                        .password(customDatabase.getPassword())
                        .serverTimeZone("UTC")
                        .serverId(getServerId())
                        .splitMetaGroupSize(1000)
                        .distributionFactorLower(0.05d)
                        .fetchSize(1024)
                        .connectTimeout(Duration.ofSeconds(30))
                        .connectMaxRetries(3)
                        .connectionPoolSize(20)
                        .debeziumProperties(new Properties())
                        .startupOptions(StartupOptions.initial())
                        .deserializer(deserializer)
                        .scanNewlyAddedTableEnabled(false)
                        .jdbcProperties(new Properties())
                        .heartbeatInterval(Duration.ofSeconds(30))
                        .chunkKeyColumn(
                                new ObjectPath(customDatabase.getDatabaseName(), tableName),
                                chunkColumnName);
        if (snapshotFilter == null) {
            builder.splitSize(8096).distributionFactorUpper(1000.0d);
        } else {
            builder.splitSize(2)
                    .distributionFactorUpper(1.0d)
                    .snapshotFilters(
                            customDatabase.getDatabaseName() + "." + tableName, snapshotFilter);
        }
        return builder.build();
    }

    private void testMySqlParallelSource(
            FailoverType failoverType,
            FailoverPhase failoverPhase,
            String[] captureCustomerTables,
            String tableName,
            String chunkColumnName,
            Map<String, String> options)
            throws Exception {
        testMySqlParallelSource(
                DEFAULT_PARALLELISM,
                failoverType,
                failoverPhase,
                captureCustomerTables,
                tableName,
                chunkColumnName,
                options);
    }

    private void testMySqlParallelSource(
            int parallelism,
            FailoverType failoverType,
            FailoverPhase failoverPhase,
            String[] captureCustomerTables,
            String tableName,
            String chunkColumnName,
            Map<String, String> options)
            throws Exception {
        testMySqlParallelSource(
                parallelism,
                DEFAULT_SCAN_STARTUP_MODE,
                failoverType,
                failoverPhase,
                captureCustomerTables,
                1,
                0,
                tableName,
                chunkColumnName,
                options);
    }

    private void testMySqlParallelSource(
            int parallelism,
            String scanStartupMode,
            FailoverType failoverType,
            FailoverPhase failoverPhase,
            String[] captureCustomerTables,
            int restartAttempts,
            long delayBetweenAttempts,
            String tableName,
            String chunkColumnName,
            Map<String, String> otherOptions)
            throws Exception {
        customDatabase.createAndInitialize();
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        StreamTableEnvironment tEnv = StreamTableEnvironment.create(env);

        env.setParallelism(parallelism);
        env.enableCheckpointing(200L);
        RestartStrategyUtils.configureFixedDelayRestartStrategy(
                env, restartAttempts, delayBetweenAttempts);
        String sourceDDL =
                format(
                        "CREATE TABLE customers ("
                                + " id BIGINT NOT NULL,"
                                + " name STRING,"
                                + " address STRING,"
                                + " phone_number STRING"
                                + ("customers_no_pk".equals(tableName)
                                        ? ""
                                        : ", primary key (id) not enforced")
                                + ") WITH ("
                                + " 'connector' = 'mysql-cdc',"
                                + " 'scan.incremental.snapshot.enabled' = 'true',"
                                + " 'hostname' = '%s',"
                                + " 'port' = '%s',"
                                + " 'username' = '%s',"
                                + " 'password' = '%s',"
                                + " 'database-name' = '%s',"
                                + " 'table-name' = '%s',"
                                + " 'scan.startup.mode' = '%s',"
                                + " 'scan.incremental.snapshot.chunk.size' = '100',"
                                + " 'server-time-zone' = 'UTC',"
                                + " 'server-id' = '%s'"
                                + " %s"
                                + ")",
                        MYSQL_CONTAINER.getHost(),
                        MYSQL_CONTAINER.getDatabasePort(),
                        customDatabase.getUsername(),
                        customDatabase.getPassword(),
                        customDatabase.getDatabaseName(),
                        getTableNameRegex(captureCustomerTables),
                        scanStartupMode,
                        getServerId(),
                        chunkColumnName == null
                                ? ""
                                : String.format(
                                        ", 'scan.incremental.snapshot.chunk.key-column' = '%s'",
                                        chunkColumnName),
                        otherOptions.isEmpty()
                                ? ""
                                : ","
                                        + otherOptions.entrySet().stream()
                                                .map(
                                                        e ->
                                                                String.format(
                                                                        "'%s'='%s'",
                                                                        e.getKey(), e.getValue()))
                                                .collect(Collectors.joining(",")));
        tEnv.executeSql(sourceDDL);
        TableResult tableResult = tEnv.executeSql("select * from customers");

        // first step: check the snapshot data
        if (DEFAULT_SCAN_STARTUP_MODE.equals(scanStartupMode)) {
            checkSnapshotData(tableResult, failoverType, failoverPhase, captureCustomerTables);
        }

        // second step: check the binlog data
        checkBinlogData(tableResult, failoverType, failoverPhase, captureCustomerTables);

        tableResult.getJobClient().get().cancel().get();
    }

    private void checkSnapshotData(
            TableResult tableResult,
            FailoverType failoverType,
            FailoverPhase failoverPhase,
            String[] captureCustomerTables)
            throws Exception {
        String[] snapshotForSingleTable =
                new String[] {
                    "+I[101, user_1, Shanghai, 123567891234]",
                    "+I[102, user_2, Shanghai, 123567891234]",
                    "+I[103, user_3, Shanghai, 123567891234]",
                    "+I[109, user_4, Shanghai, 123567891234]",
                    "+I[110, user_5, Shanghai, 123567891234]",
                    "+I[111, user_6, Shanghai, 123567891234]",
                    "+I[118, user_7, Shanghai, 123567891234]",
                    "+I[121, user_8, Shanghai, 123567891234]",
                    "+I[123, user_9, Shanghai, 123567891234]",
                    "+I[1009, user_10, Shanghai, 123567891234]",
                    "+I[1010, user_11, Shanghai, 123567891234]",
                    "+I[1011, user_12, Shanghai, 123567891234]",
                    "+I[1012, user_13, Shanghai, 123567891234]",
                    "+I[1013, user_14, Shanghai, 123567891234]",
                    "+I[1014, user_15, Shanghai, 123567891234]",
                    "+I[1015, user_16, Shanghai, 123567891234]",
                    "+I[1016, user_17, Shanghai, 123567891234]",
                    "+I[1017, user_18, Shanghai, 123567891234]",
                    "+I[1018, user_19, Shanghai, 123567891234]",
                    "+I[1019, user_20, Shanghai, 123567891234]",
                    "+I[2000, user_21, Shanghai, 123567891234]"
                };

        List<String> expectedSnapshotData = new ArrayList<>();
        for (int i = 0; i < captureCustomerTables.length; i++) {
            expectedSnapshotData.addAll(Arrays.asList(snapshotForSingleTable));
        }

        CloseableIterator<Row> iterator = tableResult.collect();
        JobID jobId = tableResult.getJobClient().get().getJobID();

        // trigger failover after some snapshot splits read finished
        if (failoverPhase == FailoverPhase.SNAPSHOT && iterator.hasNext()) {
            triggerFailover(
                    failoverType,
                    jobId,
                    miniClusterResource.get().getMiniCluster(),
                    () -> sleepMs(100));
        }

        assertEqualsInAnyOrder(
                expectedSnapshotData, fetchRows(iterator, expectedSnapshotData.size()));
    }

    private void checkBinlogData(
            TableResult tableResult,
            FailoverType failoverType,
            FailoverPhase failoverPhase,
            String[] captureCustomerTables)
            throws Exception {
        waitUntilJobRunning(tableResult);
        CloseableIterator<Row> iterator = tableResult.collect();
        JobID jobId = tableResult.getJobClient().get().getJobID();

        for (String tableId : captureCustomerTables) {
            makeFirstPartBinlogEvents(
                    getConnection(), customDatabase.getDatabaseName() + '.' + tableId);
        }

        // wait for the binlog reading
        Thread.sleep(2000L);

        if (failoverPhase == FailoverPhase.BINLOG) {
            triggerFailover(
                    failoverType,
                    jobId,
                    miniClusterResource.get().getMiniCluster(),
                    () -> sleepMs(200));
            waitUntilJobRunning(tableResult);
        }
        for (String tableId : captureCustomerTables) {
            makeSecondPartBinlogEvents(
                    getConnection(), customDatabase.getDatabaseName() + '.' + tableId);
        }

        List<String> expectedBinlogData = new ArrayList<>();
        for (int i = 0; i < captureCustomerTables.length; i++) {
            expectedBinlogData.addAll(firstPartBinlogEvents);
            expectedBinlogData.addAll(secondPartBinlogEvents);
        }

        assertEqualsInAnyOrder(expectedBinlogData, fetchRows(iterator, expectedBinlogData.size()));
        Assertions.assertThat(hasNextData(iterator)).isFalse();
    }

    private static List<String> convertRowDataToRowString(List<RowData> rows) {
        LinkedHashMap<String, Integer> map = new LinkedHashMap<>();
        map.put("id", 0);
        map.put("name", 1);
        map.put("address", 2);
        map.put("phone_number", 3);
        return rows.stream()
                .map(
                        row ->
                                RowUtils.createRowWithNamedPositions(
                                                row.getRowKind(),
                                                new Object[] {
                                                    row.getLong(0),
                                                    row.getString(1),
                                                    row.getString(2),
                                                    row.getString(3)
                                                },
                                                map)
                                        .toString())
                .collect(Collectors.toList());
    }

    private static List<String> fetchRows(Iterator<Row> iter, int size) {
        List<String> rows = new ArrayList<>(size);
        while (size > 0 && iter.hasNext()) {
            Row row = iter.next();
            rows.add(row.toString());
            size--;
        }
        return rows;
    }

    private List<String> fetchRowData(
            Iterator<RowData> iter, int size, Function<RowData, String> stringifier) {
        List<RowData> rows = new ArrayList<>(size);
        while (size > 0 && iter.hasNext()) {
            RowData row = iter.next();
            rows.add(row);
            size--;
        }
        return rows.stream().map(stringifier).collect(Collectors.toList());
    }

    private static List<String> fetchRowData(Iterator<RowData> iter, int size) {
        List<RowData> rows = new ArrayList<>(size);
        while (size > 0 && iter.hasNext()) {
            RowData row = iter.next();
            rows.add(row);
            size--;
        }
        return convertRowDataToRowString(rows);
    }

    private String getTableNameRegex(String[] captureCustomerTables) {
        checkState(captureCustomerTables.length > 0);
        if (captureCustomerTables.length == 1) {
            return captureCustomerTables[0];
        } else {
            // pattern that matches multiple tables
            return format("(%s)", StringUtils.join(captureCustomerTables, "|"));
        }
    }

    private String getServerId() {
        final Random random = new Random();
        int serverId = random.nextInt(100) + 5400;
        return serverId + "-" + (serverId + DEFAULT_PARALLELISM);
    }

    private void sleepMs(long millis) {
        try {
            Thread.sleep(millis);
        } catch (InterruptedException ignored) {
        }
    }

    /**
     * Make some changes on the specified customer table. Changelog in string could be accessed by
     * {@link #firstPartBinlogEvents}.
     */
    private void makeFirstPartBinlogEvents(JdbcConnection connection, String tableId)
            throws SQLException {
        try {
            connection.setAutoCommit(false);

            // make binlog events for the first split
            connection.execute(
                    "UPDATE " + tableId + " SET address = 'Hangzhou' where id = 103",
                    "DELETE FROM " + tableId + " where id = 102",
                    "INSERT INTO " + tableId + " VALUES(102, 'user_2','Shanghai','123567891234')",
                    "UPDATE " + tableId + " SET address = 'Shanghai' where id = 103");
            connection.commit();
        } finally {
            connection.close();
        }
    }

    /**
     * Make some other changes on the specified customer table. Changelog in string could be
     * accessed by {@link #secondPartBinlogEvents}.
     */
    private void makeSecondPartBinlogEvents(JdbcConnection connection, String tableId)
            throws SQLException {
        try {
            connection.setAutoCommit(false);

            // make binlog events for split-1
            connection.execute("UPDATE " + tableId + " SET address = 'Hangzhou' where id = 1010");
            connection.commit();

            // make binlog events for the last split
            connection.execute(
                    "INSERT INTO "
                            + tableId
                            + " VALUES(2001, 'user_22','Shanghai','123567891234'),"
                            + " (2002, 'user_23','Shanghai','123567891234'),"
                            + "(2003, 'user_24','Shanghai','123567891234')");
            connection.commit();
        } finally {
            connection.close();
        }
    }

    private MySqlConnection getConnection() {
        Map<String, String> properties = new HashMap<>();
        properties.put("database.hostname", MYSQL_CONTAINER.getHost());
        properties.put("database.port", String.valueOf(MYSQL_CONTAINER.getDatabasePort()));
        properties.put("database.user", customDatabase.getUsername());
        properties.put("database.password", customDatabase.getPassword());
        properties.put("database.serverTimezone", ZoneId.of("UTC").toString());
        io.debezium.config.Configuration configuration =
                io.debezium.config.Configuration.from(properties);
        return DebeziumUtils.createMySqlConnection(configuration, new Properties());
    }

    private String getTableId(String tableName) {
        return customDatabase.getDatabaseName() + "." + tableName;
    }

    private void waitUntilJobRunning(TableResult tableResult)
            throws InterruptedException, ExecutionException {
        do {
            Thread.sleep(5000L);
        } while (tableResult.getJobClient().get().getJobStatus().get() != RUNNING);
    }

    private boolean hasNextData(final CloseableIterator<?> iterator)
            throws InterruptedException, ExecutionException {
        ExecutorService executor = Executors.newSingleThreadExecutor();
        try {
            FutureTask<Boolean> future = new FutureTask(iterator::hasNext);
            executor.execute(future);
            return future.get(3, TimeUnit.SECONDS);
        } catch (TimeoutException e) {
            return false;
        } finally {
            executor.shutdown();
        }
    }

    @Test
    void testUnsignedBigintPrimaryKeyChunking() throws Exception {
        customDatabase.createAndInitialize();

        String db = customDatabase.getDatabaseName();
        String table = "unsigned_bigint_pk";
        try (MySqlConnection connection = getConnection()) {
            connection.setAutoCommit(false);
            String createSql =
                    String.format(
                            "CREATE TABLE %s.%s (\n"
                                    + "  `order_id` BIGINT UNSIGNED NOT NULL,\n"
                                    + "  `desc` VARCHAR(512) NOT NULL,\n"
                                    + "  PRIMARY KEY (`order_id`)\n"
                                    + ") ENGINE=InnoDB DEFAULT CHARSET=utf8;",
                            StatementUtils.quote(db), StatementUtils.quote(table));
            // Insert sample data including values near UNSIGNED BIGINT max
            String insertSql =
                    String.format(
                            "INSERT INTO %s.%s (`order_id`, `desc`) VALUES "
                                    + "(1, 'flink'),(2, 'flink'),(3, 'flink'),(4, 'flink'),(5, 'flink'),"
                                    + "(6, 'flink'),(7, 'flink'),(8, 'flink'),(9, 'flink'),(10, 'flink'),"
                                    + "(11, 'flink'),(12, 'flink'),"
                                    + "(18446744073709551604, 'flink'),(18446744073709551605, 'flink'),"
                                    + "(18446744073709551606, 'flink'),(18446744073709551607, 'flink'),"
                                    + "(18446744073709551608, 'flink'),(18446744073709551609, 'flink'),"
                                    + "(18446744073709551610, 'flink'),(18446744073709551611, 'flink'),"
                                    + "(18446744073709551612, 'flink'),(18446744073709551613, 'flink'),"
                                    + "(18446744073709551614, 'flink'),(18446744073709551615, 'flink');",
                            StatementUtils.quote(db), StatementUtils.quote(table));
            // Drop if exists to be idempotent across runs, then create and insert
            connection.execute(
                    String.format(
                            "DROP TABLE IF EXISTS %s.%s;",
                            StatementUtils.quote(db), StatementUtils.quote(table)),
                    createSql,
                    insertSql);
            connection.commit();
        }

        // Build a source reading only the unsigned_bigint_pk table
        DataType dataType =
                DataTypes.ROW(
                        DataTypes.FIELD("order_id", DataTypes.DECIMAL(20, 0)),
                        DataTypes.FIELD("desc", DataTypes.STRING()));
        LogicalType logicalType = TypeConversions.fromDataToLogicalType(dataType);
        InternalTypeInfo<RowData> typeInfo = InternalTypeInfo.of(logicalType);
        RowDataDebeziumDeserializeSchema deserializer =
                RowDataDebeziumDeserializeSchema.newBuilder()
                        .setPhysicalRowType((RowType) dataType.getLogicalType())
                        .setResultTypeInfo(typeInfo)
                        .build();

        MySqlSource<RowData> source =
                MySqlSource.<RowData>builder()
                        .hostname(MYSQL_CONTAINER.getHost())
                        .port(MYSQL_CONTAINER.getDatabasePort())
                        .username(customDatabase.getUsername())
                        .password(customDatabase.getPassword())
                        .serverTimeZone("UTC")
                        .databaseList(db)
                        .tableList(db + "." + table)
                        .deserializer(deserializer)
                        .startupOptions(StartupOptions.initial())
                        .chunkKeyColumn(new ObjectPath(db, table), "order_id")
                        .splitSize(2)
                        .build();

        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.setParallelism(1);
        try (CloseableIterator<RowData> it =
                env.fromSource(source, WatermarkStrategy.noWatermarks(), "MySQL CDC Source")
                        .executeAndCollect()) {
            // Expect 24 records as inserted above
            List<String> result = fetchRowData(it, 24, this::stringifyUnsignedPkRow);
            // Validate a couple of boundary values exist to ensure chunking across unsigned range
            // works
            assertThat(result)
                    .contains(
                            "+I[1, flink]",
                            "+I[12, flink]",
                            "+I[18446744073709551604, flink]",
                            "+I[18446744073709551615, flink]");
        }
    }

    private String stringifyUnsignedPkRow(RowData row) {
        DecimalData decimal = row.getDecimal(0, 20, 0);
        String orderId = decimal.toBigDecimal().toPlainString();
        String desc = row.getString(1).toString();
        return "+I[" + orderId + ", " + desc + "]";
    }

    /**
     * A {@link DebeziumDeserializationSchema} implementation which sleep given milliseconds after
     * deserialize per record, this class is designed for test.
     */
    static class SleepingRowDataDebeziumDeserializeSchema
            implements DebeziumDeserializationSchema<RowData> {

        private static final long serialVersionUID = 1L;

        private final RowDataDebeziumDeserializeSchema deserializeSchema;
        private final long sleepMs;

        public SleepingRowDataDebeziumDeserializeSchema(
                RowDataDebeziumDeserializeSchema deserializeSchema, long sleepMs) {
            this.deserializeSchema = deserializeSchema;
            this.sleepMs = sleepMs;
        }

        @Override
        public void deserialize(SourceRecord record, Collector<RowData> out) throws Exception {
            deserializeSchema.deserialize(record, out);
            Thread.sleep(sleepMs);
        }

        @Override
        public TypeInformation<RowData> getProducedType() {
            return deserializeSchema.getProducedType();
        }
    }
}
