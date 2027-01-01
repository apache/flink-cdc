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

package org.apache.flink.cdc.connectors.mysql.source.reader;

import org.apache.flink.cdc.common.event.CreateTableEvent;
import org.apache.flink.cdc.common.event.DropTableEvent;
import org.apache.flink.cdc.common.event.Event;
import org.apache.flink.cdc.common.event.TableId;
import org.apache.flink.cdc.common.schema.Schema;
import org.apache.flink.cdc.connectors.mysql.debezium.dispatcher.SignalEventDispatcher;
import org.apache.flink.cdc.connectors.mysql.source.config.MySqlSourceConfig;
import org.apache.flink.cdc.connectors.mysql.source.config.MySqlSourceConfigFactory;
import org.apache.flink.cdc.connectors.mysql.source.metrics.MySqlSourceReaderMetrics;
import org.apache.flink.cdc.connectors.mysql.source.offset.BinlogOffset;
import org.apache.flink.cdc.connectors.mysql.source.offset.BinlogOffsetKind;
import org.apache.flink.cdc.connectors.mysql.source.split.MySqlBinlogSplit;
import org.apache.flink.cdc.connectors.mysql.source.split.MySqlBinlogSplitState;
import org.apache.flink.cdc.connectors.mysql.source.split.MySqlSnapshotSplit;
import org.apache.flink.cdc.connectors.mysql.source.split.MySqlSnapshotSplitState;
import org.apache.flink.cdc.connectors.mysql.source.split.MySqlSplit;
import org.apache.flink.cdc.connectors.mysql.source.split.MySqlSplitSerializer;
import org.apache.flink.cdc.connectors.mysql.source.split.SourceRecords;
import org.apache.flink.cdc.connectors.mysql.source.utils.RecordUtils;
import org.apache.flink.cdc.connectors.mysql.table.StartupOptions;
import org.apache.flink.cdc.debezium.event.DebeziumEventDeserializationSchema;
import org.apache.flink.cdc.debezium.event.DebeziumSchemaDataTypeInference;
import org.apache.flink.cdc.debezium.table.DebeziumChangelogMode;
import org.apache.flink.connector.testutils.source.reader.TestingReaderOutput;
import org.apache.flink.runtime.metrics.groups.UnregisteredMetricGroups;
import org.apache.flink.table.api.DataTypes;
import org.apache.flink.table.types.logical.LogicalType;
import org.apache.flink.table.types.logical.RowType;
import org.apache.flink.util.Collector;

import io.debezium.relational.Column;
import io.debezium.relational.Table;
import io.debezium.relational.TableEditor;
import io.debezium.relational.history.TableChanges;
import io.debezium.relational.history.TableChanges.TableChangeType;
import org.apache.kafka.connect.data.SchemaBuilder;
import org.apache.kafka.connect.data.Struct;
import org.apache.kafka.connect.source.SourceRecord;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Collectors;

import static org.assertj.core.api.Assertions.assertThat;

/** Unit tests for {@link MySqlPipelineRecordEmitter}. */
class MySqlPipelineRecordEmitterTest {

    @Test
    void testBatchOptionEmitsAllCapturedTablesOnceBeforeFirstRecord() throws Exception {
        // Default startup.mode=initial with the batch option enabled.
        MySqlSourceConfig config = createSourceConfig(StartupOptions.initial(), true);
        Event dataMarker = new DropTableEvent(TableId.tableId("test_db", "data_marker"));
        EmitterFixture fixture =
                createFixture(
                        config, dataMarker, createGeneratedEvents("table1", "table2", "table3"));

        MySqlSnapshotSplit split1 = createSnapshotSplit("test_db", "table1", 0);
        MySqlSnapshotSplit split2 = createSnapshotSplit("test_db", "table2", 0);
        fixture.emitter.applySplit(split1);
        fixture.emitter.applySplit(split2);
        assertThat(fixture.generateCount).hasValue(1);
        assertThat(fixture.fetchCount).hasValue(0);

        // A low-watermark event as the first snapshot record emits the whole batch.
        TestingReaderOutput<Event> lowWatermarkOutput = new TestingReaderOutput<>();
        fixture.emitter.emitRecord(
                SourceRecords.fromSingleRecord(createLowWatermarkRecord(split1.splitId())),
                lowWatermarkOutput,
                new MySqlSnapshotSplitState(split1));
        assertThat(emittedCreateTableIds(lowWatermarkOutput))
                .containsExactlyInAnyOrder(
                        TableId.tableId("test_db", "table1"),
                        TableId.tableId("test_db", "table2"),
                        TableId.tableId("test_db", "table3"));

        // The first data record only emits the data record; the batch was already emitted.
        TestingReaderOutput<Event> dataOutput = new TestingReaderOutput<>();
        fixture.emitter.emitRecord(
                SourceRecords.fromSingleRecord(createDataChangeRecord("test_db", "table1")),
                dataOutput,
                new MySqlSnapshotSplitState(split1));
        assertThat(dataOutput.getEmittedRecords()).containsExactly(dataMarker);
        assertThat(fixture.generateCount).hasValue(1);
        assertThat(fixture.fetchCount).hasValue(0);

        // Low-watermark events of later snapshot splits must not emit the same tables again.
        for (MySqlSnapshotSplit split : Arrays.asList(split1, split2)) {
            TestingReaderOutput<Event> duplicateOutput = new TestingReaderOutput<>();
            fixture.emitter.emitRecord(
                    SourceRecords.fromSingleRecord(createLowWatermarkRecord(split.splitId())),
                    duplicateOutput,
                    new MySqlSnapshotSplitState(split));
            assertThat(duplicateOutput.getEmittedRecords()).isEmpty();
        }
        assertThat(fixture.generateCount).hasValue(1);
        assertThat(fixture.fetchCount).hasValue(0);

        // A snapshot split assigned after the initial batch (for example a newly added table)
        // uses its own metadata instead of falling back to JDBC.
        MySqlSnapshotSplit laterSplit = createSnapshotSplit("test_db", "table4", 0);
        fixture.emitter.applySplit(laterSplit);
        TestingReaderOutput<Event> laterOutput = new TestingReaderOutput<>();
        fixture.emitter.emitRecord(
                SourceRecords.fromSingleRecord(createLowWatermarkRecord(laterSplit.splitId())),
                laterOutput,
                new MySqlSnapshotSplitState(laterSplit));
        assertThat(emittedCreateTableIds(laterOutput))
                .containsExactly(TableId.tableId("test_db", "table4"));
        assertThat(fixture.generateCount).hasValue(1);
        assertThat(fixture.fetchCount).hasValue(0);
    }

    @Test
    void testBatchOptionEmitsAllCapturedTablesBeforeFirstSnapshotDataRecord() throws Exception {
        MySqlSourceConfig config = createSourceConfig(StartupOptions.initial(), true);
        Event dataMarker = new DropTableEvent(TableId.tableId("test_db", "data_marker"));
        EmitterFixture fixture =
                createFixture(config, dataMarker, createGeneratedEvents("table1", "table2"));

        MySqlSnapshotSplit split = createSnapshotSplit("test_db", "table1", 0);
        fixture.emitter.applySplit(split);
        assertThat(fixture.generateCount).hasValue(1);
        assertThat(fixture.fetchCount).hasValue(0);

        // The first snapshot record is a data record with no preceding low-watermark event.
        TestingReaderOutput<Event> output = new TestingReaderOutput<>();
        fixture.emitter.emitRecord(
                SourceRecords.fromSingleRecord(createDataChangeRecord("test_db", "table1")),
                output,
                new MySqlSnapshotSplitState(split));
        assertThat(output.getEmittedRecords()).hasSize(3);
        assertThat(emittedCreateTableIds(output))
                .containsExactly(
                        TableId.tableId("test_db", "table1"), TableId.tableId("test_db", "table2"));
        assertThat(output.getEmittedRecords().get(2)).isEqualTo(dataMarker);

        // Later low-watermark and data records of the same split must not re-emit the batch.
        TestingReaderOutput<Event> lowWatermarkOutput = new TestingReaderOutput<>();
        fixture.emitter.emitRecord(
                SourceRecords.fromSingleRecord(createLowWatermarkRecord(split.splitId())),
                lowWatermarkOutput,
                new MySqlSnapshotSplitState(split));
        assertThat(lowWatermarkOutput.getEmittedRecords()).isEmpty();

        TestingReaderOutput<Event> duplicateDataOutput = new TestingReaderOutput<>();
        fixture.emitter.emitRecord(
                SourceRecords.fromSingleRecord(createDataChangeRecord("test_db", "table1")),
                duplicateDataOutput,
                new MySqlSnapshotSplitState(split));
        assertThat(duplicateDataOutput.getEmittedRecords()).containsExactly(dataMarker);
        assertThat(fixture.generateCount).hasValue(1);
        assertThat(fixture.fetchCount).hasValue(0);
    }

    @Test
    void testDisabledOptionFetchesSchemaLazilyAtLowWatermark() throws Exception {
        MySqlSourceConfig config = createSourceConfig(StartupOptions.initial(), false);
        EmitterFixture fixture = createFixture(config, null, null);

        MySqlSnapshotSplit split = createSnapshotSplit("test_db", "table1", 0);
        fixture.emitter.applySplit(split);
        assertThat(fixture.generateCount).hasValue(0);
        assertThat(fixture.schema.getCreateTableEventCache())
                .containsKey(new io.debezium.relational.TableId("test_db", null, "table1"));

        MySqlSnapshotSplitState splitState = new MySqlSnapshotSplitState(split);
        TestingReaderOutput<Event> output = new TestingReaderOutput<>();
        fixture.emitter.emitRecord(
                SourceRecords.fromSingleRecord(createLowWatermarkRecord(split.splitId())),
                output,
                splitState);

        assertThat(fixture.fetchCount).hasValue(1);
        assertThat(emittedCreateTableIds(output))
                .containsExactlyInAnyOrder(TableId.tableId("test_db", "table1"));
        CreateTableEvent createTableEvent = (CreateTableEvent) output.getEmittedRecords().get(0);
        assertThat(createTableEvent.getSchema().comment()).isEqualTo("fetched-via-jdbc");

        TestingReaderOutput<Event> output2 = new TestingReaderOutput<>();
        fixture.emitter.emitRecord(
                SourceRecords.fromSingleRecord(createLowWatermarkRecord(split.splitId())),
                output2,
                splitState);
        assertThat(output2.getEmittedRecords()).isEmpty();
        assertThat(fixture.fetchCount).hasValue(1);
    }

    @Test
    void testSnapshotStartupModeEmitsAllCapturedTablesEvenWhenOptionDisabled() throws Exception {
        MySqlSourceConfig config = createSourceConfig(StartupOptions.snapshot(), false);
        EmitterFixture fixture =
                createFixture(config, null, createGeneratedEvents("table1", "table2"));

        MySqlSnapshotSplit split1 = createSnapshotSplit("test_db", "table1", 0);
        MySqlSnapshotSplit split2 = createSnapshotSplit("test_db", "table2", 0);
        fixture.emitter.applySplit(split1);
        fixture.emitter.applySplit(split2);
        assertThat(fixture.generateCount).hasValue(1);

        TestingReaderOutput<Event> output = new TestingReaderOutput<>();
        fixture.emitter.emitRecord(
                SourceRecords.fromSingleRecord(createLowWatermarkRecord(split1.splitId())),
                output,
                new MySqlSnapshotSplitState(split1));
        assertThat(emittedCreateTableIds(output))
                .containsExactlyInAnyOrder(
                        TableId.tableId("test_db", "table1"), TableId.tableId("test_db", "table2"));

        TestingReaderOutput<Event> nextOutput = new TestingReaderOutput<>();
        fixture.emitter.emitRecord(
                SourceRecords.fromSingleRecord(createLowWatermarkRecord(split2.splitId())),
                nextOutput,
                new MySqlSnapshotSplitState(split2));
        assertThat(nextOutput.getEmittedRecords()).isEmpty();
        assertThat(fixture.generateCount).hasValue(1);
        assertThat(fixture.fetchCount).hasValue(0);
    }

    @Test
    void testEmptyCapturedTablesDoNotRegenerateAndFallbackFetchesOnce() throws Exception {
        MySqlSourceConfig config = createSourceConfig(StartupOptions.initial(), true);
        EmitterFixture fixture = createFixture(config, null, Collections.emptyMap());

        MySqlSnapshotSplit split1 = createSnapshotSplit("test_db", "table1", 0);
        MySqlSnapshotSplit split2 = createSnapshotSplit("test_db", "table2", 0);
        fixture.emitter.applySplit(split1);
        fixture.emitter.applySplit(split2);
        fixture.emitter.applySplit(createSnapshotSplit("test_db", "table1", 1));
        assertThat(fixture.generateCount).hasValue(1);

        TestingReaderOutput<Event> output1 = new TestingReaderOutput<>();
        fixture.emitter.emitRecord(
                SourceRecords.fromSingleRecord(createLowWatermarkRecord(split1.splitId())),
                output1,
                new MySqlSnapshotSplitState(split1));
        assertThat(emittedCreateTableIds(output1))
                .containsExactly(TableId.tableId("test_db", "table1"));

        TestingReaderOutput<Event> duplicateOutput = new TestingReaderOutput<>();
        fixture.emitter.emitRecord(
                SourceRecords.fromSingleRecord(createLowWatermarkRecord(split1.splitId())),
                duplicateOutput,
                new MySqlSnapshotSplitState(split1));
        assertThat(duplicateOutput.getEmittedRecords()).isEmpty();

        TestingReaderOutput<Event> output2 = new TestingReaderOutput<>();
        fixture.emitter.emitRecord(
                SourceRecords.fromSingleRecord(createLowWatermarkRecord(split2.splitId())),
                output2,
                new MySqlSnapshotSplitState(split2));
        assertThat(emittedCreateTableIds(output2))
                .containsExactly(TableId.tableId("test_db", "table2"));

        assertThat(fixture.generateCount).hasValue(1);
        assertThat(fixture.fetchCount).hasValue(2);
    }

    @Test
    void testDataChangeFallbackFetchesMissingSchemaWhenCacheIsEmpty() throws Exception {
        MySqlSourceConfig config = createSourceConfig(StartupOptions.initial(), true);
        Event dataMarker = new DropTableEvent(TableId.tableId("test_db", "data_marker"));
        EmitterFixture fixture = createFixture(config, dataMarker, Collections.emptyMap());

        MySqlSnapshotSplit split = createSnapshotSplit("test_db", "table1", 0);
        fixture.emitter.applySplit(split);
        TestingReaderOutput<Event> output = new TestingReaderOutput<>();
        fixture.emitter.emitRecord(
                SourceRecords.fromSingleRecord(createDataChangeRecord("test_db", "table1")),
                output,
                new MySqlSnapshotSplitState(split));

        assertThat(output.getEmittedRecords()).hasSize(2);
        assertThat(output.getEmittedRecords().get(0)).isInstanceOf(CreateTableEvent.class);
        assertThat(((CreateTableEvent) output.getEmittedRecords().get(0)).tableId())
                .isEqualTo(TableId.tableId("test_db", "table1"));
        assertThat(output.getEmittedRecords().get(1)).isEqualTo(dataMarker);
        assertThat(fixture.fetchCount).hasValue(1);
        assertThat(fixture.generateCount).hasValue(1);
    }

    @Test
    void testRestoredSnapshotSplitRefetchesAndEmitsAllCapturedTables() throws Exception {
        MySqlSourceConfig config = createSourceConfig(StartupOptions.initial(), true);
        EmitterFixture fixture =
                createFixture(config, null, createGeneratedEvents("table1", "table2"));

        MySqlSnapshotSplit split = createSnapshotSplit("test_db", "table1", 0);
        MySqlSnapshotSplit restoredSplit = (MySqlSnapshotSplit) roundTripSplit(split);
        assertThat(restoredSplit.getTableSchemas()).isNotEmpty();

        fixture.emitter.applySplit(restoredSplit);
        TestingReaderOutput<Event> output = new TestingReaderOutput<>();
        fixture.emitter.emitRecord(
                SourceRecords.fromSingleRecord(createLowWatermarkRecord(restoredSplit.splitId())),
                output,
                new MySqlSnapshotSplitState(restoredSplit));

        assertThat(fixture.generateCount).hasValue(1);
        assertThat(fixture.fetchCount).hasValue(0);
        assertThat(emittedCreateTableIds(output))
                .containsExactlyInAnyOrder(
                        TableId.tableId("test_db", "table1"), TableId.tableId("test_db", "table2"));
    }

    @Test
    void testRestoredBinlogSplitEmitsLazilyWithoutFullBatchResend() throws Exception {
        MySqlSourceConfig config = createSourceConfig(StartupOptions.initial(), true);
        EmitterFixture fixture = createFixture(config, null, null);

        Map<io.debezium.relational.TableId, TableChanges.TableChange> tableSchemas =
                createTableSchemas("table1", "table2");
        MySqlBinlogSplit restoredSplit =
                (MySqlBinlogSplit) roundTripSplit(createBinlogSplit(tableSchemas));
        fixture.emitter.applySplit(restoredSplit);
        assertThat(fixture.generateCount).hasValue(0);
        MySqlBinlogSplitState splitState = new MySqlBinlogSplitState(restoredSplit);

        TestingReaderOutput<Event> output1 = new TestingReaderOutput<>();
        fixture.emitter.emitRecord(
                SourceRecords.fromSingleRecord(createDataChangeRecord("test_db", "table1")),
                output1,
                splitState);
        assertThat(emittedCreateTableIds(output1))
                .containsExactlyInAnyOrder(TableId.tableId("test_db", "table1"));

        TestingReaderOutput<Event> output2 = new TestingReaderOutput<>();
        fixture.emitter.emitRecord(
                SourceRecords.fromSingleRecord(createDataChangeRecord("test_db", "table1")),
                output2,
                splitState);
        assertThat(output2.getEmittedRecords()).isEmpty();

        TestingReaderOutput<Event> output3 = new TestingReaderOutput<>();
        fixture.emitter.emitRecord(
                SourceRecords.fromSingleRecord(createDataChangeRecord("test_db", "table2")),
                output3,
                splitState);
        assertThat(emittedCreateTableIds(output3))
                .containsExactlyInAnyOrder(TableId.tableId("test_db", "table2"));
        assertThat(fixture.fetchCount).hasValue(0);
        assertThat(fixture.generateCount).hasValue(0);
    }

    @Test
    void testRestoredBinlogSplitCacheIsNotEmittedByLaterNewTableSnapshotBatch() throws Exception {
        MySqlSourceConfig config = createSourceConfig(StartupOptions.initial(), true);
        EmitterFixture fixture = createFixture(config, null, createGeneratedEvents("table3"));

        Map<io.debezium.relational.TableId, TableChanges.TableChange> tableSchemas =
                createTableSchemas("table1", "table2");
        MySqlBinlogSplit restoredBinlogSplit =
                (MySqlBinlogSplit) roundTripSplit(createBinlogSplit(tableSchemas));
        fixture.emitter.applySplit(restoredBinlogSplit);
        assertThat(fixture.generateCount).hasValue(0);
        assertThat(fixture.schema.getCreateTableEventCache())
                .containsKeys(
                        new io.debezium.relational.TableId("test_db", null, "table1"),
                        new io.debezium.relational.TableId("test_db", null, "table2"));

        MySqlSnapshotSplit newTableSnapshotSplit = createSnapshotSplit("test_db", "table3", 0);
        fixture.emitter.applySplit(newTableSnapshotSplit);
        assertThat(fixture.generateCount).hasValue(1);

        TestingReaderOutput<Event> output = new TestingReaderOutput<>();
        fixture.emitter.emitRecord(
                SourceRecords.fromSingleRecord(createDataChangeRecord("test_db", "table3")),
                output,
                new MySqlSnapshotSplitState(newTableSnapshotSplit));

        // The restored binlog split's cached table1/table2 schemas must not leak into this batch.
        assertThat(emittedCreateTableIds(output))
                .containsExactly(TableId.tableId("test_db", "table3"));
        assertThat(fixture.fetchCount).hasValue(0);

        // Restored binlog tables remain lazy after the snapshot batch.
        TestingReaderOutput<Event> binlogOutput = new TestingReaderOutput<>();
        fixture.emitter.emitRecord(
                SourceRecords.fromSingleRecord(createDataChangeRecord("test_db", "table1")),
                binlogOutput,
                new MySqlBinlogSplitState(restoredBinlogSplit));
        assertThat(emittedCreateTableIds(binlogOutput))
                .containsExactly(TableId.tableId("test_db", "table1"));
        assertThat(fixture.fetchCount).hasValue(0);
    }

    @Test
    void testDisabledOptionKeepsLazyBinlogEmission() throws Exception {
        MySqlSourceConfig config = createSourceConfig(StartupOptions.latest(), false);
        EmitterFixture fixture = createFixture(config, null, null);

        Map<io.debezium.relational.TableId, TableChanges.TableChange> tableSchemas =
                createTableSchemas("table1", "table2");
        MySqlBinlogSplit binlogSplit = createBinlogSplit(tableSchemas);
        fixture.emitter.applySplit(binlogSplit);
        MySqlBinlogSplitState splitState = new MySqlBinlogSplitState(binlogSplit);

        TestingReaderOutput<Event> output = new TestingReaderOutput<>();
        fixture.emitter.emitRecord(
                SourceRecords.fromSingleRecord(createDataChangeRecord("test_db", "table1")),
                output,
                splitState);
        assertThat(emittedCreateTableIds(output))
                .containsExactlyInAnyOrder(TableId.tableId("test_db", "table1"));

        TestingReaderOutput<Event> output2 = new TestingReaderOutput<>();
        fixture.emitter.emitRecord(
                SourceRecords.fromSingleRecord(createDataChangeRecord("test_db", "table2")),
                output2,
                splitState);
        assertThat(emittedCreateTableIds(output2))
                .containsExactlyInAnyOrder(TableId.tableId("test_db", "table2"));
        assertThat(fixture.fetchCount).hasValue(0);
        assertThat(fixture.generateCount).hasValue(0);
    }

    @Test
    void testEnabledOptionKeepsLazyBinlogEmission() throws Exception {
        MySqlSourceConfig config = createSourceConfig(StartupOptions.latest(), true);
        Event dataMarker = new DropTableEvent(TableId.tableId("test_db", "data_marker"));
        EmitterFixture fixture = createFixture(config, dataMarker, null);

        MySqlBinlogSplit binlogSplit = createBinlogSplit(createTableSchemas("table1", "table2"));
        fixture.emitter.applySplit(binlogSplit);
        assertThat(fixture.generateCount).hasValue(0);
        assertThat(fixture.fetchCount).hasValue(0);
        MySqlBinlogSplitState splitState = new MySqlBinlogSplitState(binlogSplit);

        TestingReaderOutput<Event> output1 = new TestingReaderOutput<>();
        fixture.emitter.emitRecord(
                SourceRecords.fromSingleRecord(createDataChangeRecord("test_db", "table1")),
                output1,
                splitState);
        assertThat(output1.getEmittedRecords()).hasSize(2);
        assertThat(emittedCreateTableIds(output1))
                .containsExactly(TableId.tableId("test_db", "table1"));
        assertThat(output1.getEmittedRecords().get(1)).isEqualTo(dataMarker);

        TestingReaderOutput<Event> duplicateOutput = new TestingReaderOutput<>();
        fixture.emitter.emitRecord(
                SourceRecords.fromSingleRecord(createDataChangeRecord("test_db", "table1")),
                duplicateOutput,
                splitState);
        assertThat(duplicateOutput.getEmittedRecords()).containsExactly(dataMarker);

        TestingReaderOutput<Event> output2 = new TestingReaderOutput<>();
        fixture.emitter.emitRecord(
                SourceRecords.fromSingleRecord(createDataChangeRecord("test_db", "table2")),
                output2,
                splitState);
        assertThat(output2.getEmittedRecords()).hasSize(2);
        assertThat(emittedCreateTableIds(output2))
                .containsExactly(TableId.tableId("test_db", "table2"));
        assertThat(output2.getEmittedRecords().get(1)).isEqualTo(dataMarker);

        assertThat(fixture.generateCount).hasValue(0);
        assertThat(fixture.fetchCount).hasValue(0);
    }

    @Test
    void testConfigOptionDefaultFalseAndEnabledTrue() {
        assertThat(createDefaultSourceConfig().isEmitCreateTableEventsInBatchEnabled()).isFalse();
        assertThat(
                        createSourceConfig(StartupOptions.initial(), true)
                                .isEmitCreateTableEventsInBatchEnabled())
                .isTrue();
    }

    // ---- helpers ----

    private static MySqlSourceConfig createDefaultSourceConfig() {
        return createSourceConfigFactory().createConfig(0);
    }

    private static MySqlSourceConfig createSourceConfig(
            StartupOptions startupOptions, boolean emitCreateTableEventsInBatch) {
        return createSourceConfigFactory()
                .startupOptions(startupOptions)
                .emitCreateTableEventsInBatchEnabled(emitCreateTableEventsInBatch)
                .createConfig(0);
    }

    private static MySqlSourceConfigFactory createSourceConfigFactory() {
        return new MySqlSourceConfigFactory()
                .hostname("localhost")
                .port(3306)
                .username("test")
                .password("test")
                .databaseList("test_db")
                .tableList("test_db\\.table1");
    }

    private static Map<io.debezium.relational.TableId, CreateTableEvent> createGeneratedEvents(
            String... tableNames) {
        Map<io.debezium.relational.TableId, CreateTableEvent> generatedEvents =
                new LinkedHashMap<>();
        for (String tableName : tableNames) {
            io.debezium.relational.TableId debeziumTableId =
                    new io.debezium.relational.TableId("test_db", null, tableName);
            generatedEvents.put(
                    debeziumTableId,
                    new CreateTableEvent(
                            TableId.tableId("test_db", tableName),
                            Schema.newBuilder().comment("generated-" + tableName).build()));
        }
        return generatedEvents;
    }

    private static Map<io.debezium.relational.TableId, TableChanges.TableChange> createTableSchemas(
            String... tableNames) {
        Map<io.debezium.relational.TableId, TableChanges.TableChange> tableSchemas =
                new HashMap<>();
        for (String tableName : tableNames) {
            io.debezium.relational.TableId dbzTableId =
                    new io.debezium.relational.TableId("test_db", null, tableName);
            tableSchemas.put(dbzTableId, createTableChange(dbzTableId));
        }
        return tableSchemas;
    }

    private static EmitterFixture createFixture(
            MySqlSourceConfig config,
            Event dataMarker,
            Map<io.debezium.relational.TableId, CreateTableEvent> generatedEvents) {
        return new EmitterFixture(config, dataMarker, generatedEvents);
    }

    private static final class EmitterFixture {
        private final DebeziumEventDeserializationSchema schema;
        private final MySqlPipelineRecordEmitter emitter;
        private final AtomicInteger fetchCount = new AtomicInteger();
        private final AtomicInteger generateCount = new AtomicInteger();

        private EmitterFixture(
                MySqlSourceConfig config,
                Event dataMarker,
                Map<io.debezium.relational.TableId, CreateTableEvent> generatedEvents) {
            this.schema = createStubSchema(dataMarker);
            this.emitter =
                    new MySqlPipelineRecordEmitter(
                            schema,
                            new MySqlSourceReaderMetrics(
                                    UnregisteredMetricGroups
                                            .createUnregisteredOperatorMetricGroup()),
                            config,
                            false) {
                        @Override
                        CreateTableEvent fetchCreateTableEvent(
                                io.debezium.relational.TableId tableId) {
                            fetchCount.incrementAndGet();
                            return new CreateTableEvent(
                                    TableId.tableId(tableId.catalog(), tableId.table()),
                                    Schema.newBuilder().comment("fetched-via-jdbc").build());
                        }

                        @Override
                        Map<io.debezium.relational.TableId, CreateTableEvent>
                                generateCreateTableEvents() {
                            generateCount.incrementAndGet();
                            return generatedEvents == null
                                    ? Collections.emptyMap()
                                    : generatedEvents;
                        }
                    };
        }
    }

    private static DebeziumEventDeserializationSchema createStubSchema(Event dataMarker) {
        return new DebeziumEventDeserializationSchema(
                new DebeziumSchemaDataTypeInference(), DebeziumChangelogMode.ALL) {
            @Override
            public void deserialize(SourceRecord record, Collector<Event> out) throws Exception {
                if (dataMarker != null && RecordUtils.isDataChangeRecord(record)) {
                    out.collect(dataMarker);
                }
            }

            @Override
            protected boolean isDataChangeRecord(SourceRecord record) {
                return false;
            }

            @Override
            protected boolean isSchemaChangeRecord(SourceRecord record) {
                return false;
            }

            @Override
            public List<org.apache.flink.cdc.common.event.DataChangeEvent>
                    deserializeDataChangeRecord(SourceRecord record) {
                return Collections.emptyList();
            }

            @Override
            public List<org.apache.flink.cdc.common.event.SchemaChangeEvent>
                    deserializeSchemaChangeRecord(SourceRecord record) {
                return Collections.emptyList();
            }

            @Override
            protected TableId getTableId(SourceRecord record) {
                return null;
            }

            @Override
            protected Map<String, String> getMetadata(SourceRecord record) {
                return Collections.emptyMap();
            }
        };
    }

    private static MySqlSnapshotSplit createSnapshotSplit(String db, String table, int chunkId) {
        io.debezium.relational.TableId dbzTableId =
                new io.debezium.relational.TableId(db, null, table);
        Map<io.debezium.relational.TableId, TableChanges.TableChange> tableSchemas =
                new HashMap<>();
        tableSchemas.put(dbzTableId, createTableChange(dbzTableId));
        return createSnapshotSplit(db, table, chunkId, tableSchemas);
    }

    private static MySqlSnapshotSplit createSnapshotSplit(
            String db,
            String table,
            int chunkId,
            Map<io.debezium.relational.TableId, TableChanges.TableChange> tableSchemas) {
        io.debezium.relational.TableId dbzTableId =
                new io.debezium.relational.TableId(db, null, table);
        RowType splitKeyType =
                RowType.of(
                        new LogicalType[] {DataTypes.INT().getLogicalType()}, new String[] {"id"});
        return new MySqlSnapshotSplit(
                dbzTableId, chunkId, splitKeyType, null, null, null, tableSchemas);
    }

    private static MySqlBinlogSplit createBinlogSplit(
            Map<io.debezium.relational.TableId, TableChanges.TableChange> tableSchemas) {
        return new MySqlBinlogSplit(
                "binlog-split",
                BinlogOffset.ofEarliest(),
                BinlogOffset.ofNonStopping(),
                Collections.emptyList(),
                tableSchemas,
                0);
    }

    private static MySqlSplit roundTripSplit(MySqlSplit split) throws IOException {
        MySqlSplitSerializer serializer = new MySqlSplitSerializer();
        return serializer.deserialize(serializer.getVersion(), serializer.serialize(split));
    }

    private static TableChanges.TableChange createTableChange(
            io.debezium.relational.TableId tableId) {
        TableEditor editor = Table.editor().tableId(tableId);
        editor.addColumn(Column.editor().name("id").type("INT").optional(false).create());
        editor.setPrimaryKeyNames("id");
        return new TableChanges.TableChange(TableChangeType.CREATE, editor.create());
    }

    private static SourceRecord createLowWatermarkRecord(String splitId) {
        org.apache.kafka.connect.data.Schema valueSchema =
                SchemaBuilder.struct()
                        .name(SignalEventDispatcher.SIGNAL_EVENT_VALUE_SCHEMA_NAME)
                        .field(
                                SignalEventDispatcher.SPLIT_ID_KEY,
                                org.apache.kafka.connect.data.Schema.STRING_SCHEMA)
                        .field(
                                SignalEventDispatcher.WATERMARK_KIND,
                                org.apache.kafka.connect.data.Schema.STRING_SCHEMA)
                        .build();
        Struct value =
                new Struct(valueSchema)
                        .put(SignalEventDispatcher.SPLIT_ID_KEY, splitId)
                        .put(
                                SignalEventDispatcher.WATERMARK_KIND,
                                SignalEventDispatcher.WatermarkKind.LOW.name());
        return new SourceRecord(
                Collections.singletonMap("server", "mysql"),
                createSourceOffset(),
                "test_db.table1",
                null,
                null,
                valueSchema,
                value);
    }

    private static SourceRecord createDataChangeRecord(String db, String table) {
        org.apache.kafka.connect.data.Schema sourceSchema =
                SchemaBuilder.struct()
                        .field("db", org.apache.kafka.connect.data.Schema.STRING_SCHEMA)
                        .field("table", org.apache.kafka.connect.data.Schema.STRING_SCHEMA)
                        .build();
        org.apache.kafka.connect.data.Schema valueSchema =
                SchemaBuilder.struct()
                        .field("source", sourceSchema)
                        .field("op", org.apache.kafka.connect.data.Schema.STRING_SCHEMA)
                        .build();
        Struct source = new Struct(sourceSchema).put("db", db).put("table", table);
        Struct value = new Struct(valueSchema).put("source", source).put("op", "c");
        return new SourceRecord(
                Collections.singletonMap("server", "mysql"),
                createSourceOffset(),
                db + "." + table,
                null,
                null,
                valueSchema,
                value);
    }

    private static Map<String, String> createSourceOffset() {
        Map<String, String> offset = new HashMap<>();
        offset.put(BinlogOffset.OFFSET_KIND_KEY, BinlogOffsetKind.SPECIFIC.name());
        offset.put(BinlogOffset.BINLOG_FILENAME_OFFSET_KEY, "binlog.000001");
        offset.put(BinlogOffset.BINLOG_POSITION_OFFSET_KEY, "100");
        return offset;
    }

    private static List<TableId> emittedCreateTableIds(TestingReaderOutput<Event> output) {
        return output.getEmittedRecords().stream()
                .filter(CreateTableEvent.class::isInstance)
                .map(event -> ((CreateTableEvent) event).tableId())
                .collect(Collectors.toList());
    }
}
