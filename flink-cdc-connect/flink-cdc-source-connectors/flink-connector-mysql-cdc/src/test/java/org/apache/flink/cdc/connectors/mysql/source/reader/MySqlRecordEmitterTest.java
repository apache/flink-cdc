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

import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.cdc.connectors.mysql.debezium.dispatcher.EventDispatcherImpl;
import org.apache.flink.cdc.connectors.mysql.schema.PositionedTableChange;
import org.apache.flink.cdc.connectors.mysql.schema.PositionedTableChange.Removal;
import org.apache.flink.cdc.connectors.mysql.source.metrics.MySqlSourceReaderMetrics;
import org.apache.flink.cdc.connectors.mysql.source.offset.BinlogOffset;
import org.apache.flink.cdc.connectors.mysql.source.split.FinishedSnapshotSplitInfo;
import org.apache.flink.cdc.connectors.mysql.source.split.MySqlBinlogSplit;
import org.apache.flink.cdc.connectors.mysql.source.split.MySqlBinlogSplitState;
import org.apache.flink.cdc.connectors.mysql.source.split.SourceRecords;
import org.apache.flink.cdc.connectors.mysql.source.utils.RecordUtils;
import org.apache.flink.cdc.debezium.DebeziumDeserializationSchema;
import org.apache.flink.connector.testutils.source.reader.TestingReaderOutput;
import org.apache.flink.runtime.metrics.groups.UnregisteredMetricGroups;
import org.apache.flink.util.Collector;

import io.debezium.config.Configuration;
import io.debezium.connector.mysql.MySqlConnectorConfig;
import io.debezium.data.Envelope;
import io.debezium.document.DocumentWriter;
import io.debezium.heartbeat.Heartbeat;
import io.debezium.heartbeat.HeartbeatFactory;
import io.debezium.jdbc.JdbcConfiguration;
import io.debezium.relational.Column;
import io.debezium.relational.Table;
import io.debezium.relational.TableId;
import io.debezium.relational.history.HistoryRecord;
import io.debezium.relational.history.TableChanges;
import io.debezium.relational.history.TableChanges.TableChange;
import io.debezium.relational.history.TableChanges.TableChangeType;
import io.debezium.schema.TopicSelector;
import io.debezium.util.SchemaNameAdjuster;
import org.apache.kafka.connect.data.Schema;
import org.apache.kafka.connect.data.SchemaBuilder;
import org.apache.kafka.connect.data.Struct;
import org.apache.kafka.connect.source.SourceRecord;
import org.assertj.core.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import java.sql.Types;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;

import static io.debezium.config.CommonConnectorConfig.TRANSACTION_TOPIC;
import static io.debezium.connector.mysql.MySqlConnectorConfig.SERVER_NAME;

/** Unit test for {@link org.apache.flink.cdc.connectors.mysql.source.reader.MySqlRecordEmitter}. */
class MySqlRecordEmitterTest {

    @Test
    void testHeartbeatEventHandling() throws Exception {
        Configuration dezConf =
                JdbcConfiguration.create()
                        .with(Heartbeat.HEARTBEAT_INTERVAL, 100)
                        .with(TRANSACTION_TOPIC, "fake-topic")
                        .with(SERVER_NAME, "mysql_binlog_source")
                        .build();

        MySqlConnectorConfig mySqlConfig = new MySqlConnectorConfig(dezConf);
        HeartbeatFactory<TableId> heartbeatFactory =
                new HeartbeatFactory<>(
                        new MySqlConnectorConfig(dezConf),
                        TopicSelector.defaultSelector(
                                mySqlConfig, (id, prefix, delimiter) -> "fake-topic"),
                        SchemaNameAdjuster.create());
        Heartbeat heartbeat = heartbeatFactory.createHeartbeat();
        BinlogOffset fakeOffset = BinlogOffset.ofBinlogFilePosition("fake-file", 15213L);
        MySqlRecordEmitter<Void> recordEmitter = createRecordEmitter();
        MySqlBinlogSplitState splitState = createBinlogSplitState();
        heartbeat.forcedBeat(
                Collections.emptyMap(),
                fakeOffset.getOffset(),
                record -> {
                    try {
                        recordEmitter.emitRecord(
                                SourceRecords.fromSingleRecord(record),
                                new TestingReaderOutput<>(),
                                splitState);
                    } catch (Exception e) {
                        throw new RuntimeException("Failed to emit heartbeat record", e);
                    }
                });
        heartbeat.close();
        Assertions.assertThat(splitState.getStartingOffset())
                .isNotNull()
                .isEqualByComparingTo(fakeOffset);
    }

    private MySqlRecordEmitter<Void> createRecordEmitter() {
        return new MySqlRecordEmitter<>(
                new DebeziumDeserializationSchema<Void>() {
                    @Override
                    public void deserialize(SourceRecord record, Collector<Void> out) {
                        throw new UnsupportedOperationException();
                    }

                    @Override
                    public TypeInformation<Void> getProducedType() {
                        return TypeInformation.of(Void.class);
                    }
                },
                new MySqlSourceReaderMetrics(
                        UnregisteredMetricGroups.createUnregisteredOperatorMetricGroup()),
                false,
                false,
                false);
    }

    @Test
    void testTransactionMetadataEventsDisabledByDefault() throws Exception {
        SourceRecord transactionBeginEvent =
                createTransactionMetadataEvent("BEGIN", "tx-123", 100L);

        Assertions.assertThat(RecordUtils.isTransactionMetadataEvent(transactionBeginEvent))
                .isTrue();

        AtomicInteger emittedRecordsCount = new AtomicInteger(0);
        MySqlRecordEmitter<String> recordEmitter =
                createRecordEmitterWithTransactionConfig(emittedRecordsCount, false);
        MySqlBinlogSplitState splitState = createBinlogSplitState();

        BinlogOffset offsetBeforeEmit = splitState.getStartingOffset();

        TestingReaderOutput<String> readerOutput = new TestingReaderOutput<>();
        recordEmitter.emitRecord(
                SourceRecords.fromSingleRecord(transactionBeginEvent), readerOutput, splitState);

        // Verify the offset was updated (this should always happen)
        BinlogOffset expectedOffset = RecordUtils.getBinlogPosition(transactionBeginEvent);
        Assertions.assertThat(splitState.getStartingOffset())
                .isNotNull()
                .isNotEqualTo(offsetBeforeEmit)
                .isEqualByComparingTo(expectedOffset);

        // Verify the event was NOT emitted (because includeTransactionMetadataEvents=false)
        Assertions.assertThat(emittedRecordsCount.get()).isEqualTo(0);
        Assertions.assertThat(readerOutput.getEmittedRecords()).isEmpty();
    }

    @Test
    void testTransactionMetadataEventsEnabledExplicitly() throws Exception {
        SourceRecord transactionBeginEvent =
                createTransactionMetadataEvent("BEGIN", "tx-456", 150L);

        Assertions.assertThat(RecordUtils.isTransactionMetadataEvent(transactionBeginEvent))
                .isTrue();

        AtomicInteger emittedRecordsCount = new AtomicInteger(0);
        MySqlRecordEmitter<String> recordEmitter =
                createRecordEmitterWithTransactionConfig(emittedRecordsCount, true);
        MySqlBinlogSplitState splitState = createBinlogSplitState();

        BinlogOffset offsetBeforeEmit = splitState.getStartingOffset();

        TestingReaderOutput<String> readerOutput = new TestingReaderOutput<>();
        recordEmitter.emitRecord(
                SourceRecords.fromSingleRecord(transactionBeginEvent), readerOutput, splitState);

        // Verify the offset was updated
        BinlogOffset expectedOffset = RecordUtils.getBinlogPosition(transactionBeginEvent);
        Assertions.assertThat(splitState.getStartingOffset())
                .isNotNull()
                .isNotEqualTo(offsetBeforeEmit)
                .isEqualByComparingTo(expectedOffset);

        // Verify the event was emitted (because includeTransactionMetadataEvents=true)
        Assertions.assertThat(emittedRecordsCount.get()).isEqualTo(1);
        Assertions.assertThat(readerOutput.getEmittedRecords()).hasSize(1);
    }

    @Test
    void testTransactionBeginEventHandling() throws Exception {
        SourceRecord transactionBeginEvent =
                createTransactionMetadataEvent("BEGIN", "tx-123", 100L);

        Assertions.assertThat(RecordUtils.isTransactionMetadataEvent(transactionBeginEvent))
                .isTrue();

        AtomicInteger emittedRecordsCount = new AtomicInteger(0);
        MySqlRecordEmitter<String> recordEmitter =
                createRecordEmitterWithCounter(emittedRecordsCount);
        MySqlBinlogSplitState splitState = createBinlogSplitState();

        BinlogOffset offsetBeforeEmit = splitState.getStartingOffset();

        TestingReaderOutput<String> readerOutput = new TestingReaderOutput<>();
        recordEmitter.emitRecord(
                SourceRecords.fromSingleRecord(transactionBeginEvent), readerOutput, splitState);

        // Verify the offset was updated
        BinlogOffset expectedOffset = RecordUtils.getBinlogPosition(transactionBeginEvent);
        Assertions.assertThat(splitState.getStartingOffset())
                .isNotNull()
                .isNotEqualTo(offsetBeforeEmit)
                .isEqualByComparingTo(expectedOffset);

        // Verify the event was emitted
        Assertions.assertThat(emittedRecordsCount.get()).isEqualTo(1);
    }

    @Test
    void testTransactionEndEventHandling() throws Exception {
        SourceRecord transactionEndEvent = createTransactionMetadataEvent("END", "tx-123", 200L);

        Assertions.assertThat(RecordUtils.isTransactionMetadataEvent(transactionEndEvent)).isTrue();

        AtomicInteger emittedRecordsCount = new AtomicInteger(0);
        MySqlRecordEmitter<String> recordEmitter =
                createRecordEmitterWithCounter(emittedRecordsCount);
        MySqlBinlogSplitState splitState = createBinlogSplitState();

        TestingReaderOutput<String> readerOutput = new TestingReaderOutput<>();
        recordEmitter.emitRecord(
                SourceRecords.fromSingleRecord(transactionEndEvent), readerOutput, splitState);

        // Verify the offset was updated
        BinlogOffset expectedOffset = RecordUtils.getBinlogPosition(transactionEndEvent);
        Assertions.assertThat(splitState.getStartingOffset())
                .isNotNull()
                .isEqualByComparingTo(expectedOffset);

        // Verify the event was emitted
        Assertions.assertThat(emittedRecordsCount.get()).isEqualTo(1);
    }

    @Test
    void testNonTransactionEventNotDetected() {
        Schema keySchema = SchemaBuilder.struct().field("id", Schema.INT32_SCHEMA).build();
        Schema valueSchema = SchemaBuilder.struct().field("op", Schema.STRING_SCHEMA).build();

        Struct key = new Struct(keySchema).put("id", 1);
        Struct value = new Struct(valueSchema).put("op", "c");

        Map<String, Object> offset = new HashMap<>();
        offset.put("file", "mysql-bin.000001");
        offset.put("pos", 100L);

        SourceRecord dataRecord =
                new SourceRecord(
                        Collections.singletonMap("server", "mysql"),
                        offset,
                        "test.table",
                        keySchema,
                        key,
                        valueSchema,
                        value);

        // Verify it's NOT detected as a transaction metadata event
        Assertions.assertThat(RecordUtils.isTransactionMetadataEvent(dataRecord)).isFalse();
    }

    @Test
    void testTransactionEventWithoutKeySchemaNotDetected() {
        Schema valueSchema =
                SchemaBuilder.struct()
                        .name(RecordUtils.SCHEMA_TRANSACTION_METADATA_EVENT_KEY_NAME)
                        .field("status", Schema.STRING_SCHEMA)
                        .build();

        Struct value = new Struct(valueSchema).put("status", "BEGIN");

        Map<String, Object> offset = new HashMap<>();
        offset.put("file", "mysql-bin.000001");
        offset.put("pos", 100L);

        SourceRecord record =
                new SourceRecord(
                        Collections.singletonMap("server", "mysql"),
                        offset,
                        "transaction.topic",
                        null, // No key schema
                        null,
                        valueSchema,
                        value);

        // Verify it's NOT detected as a transaction metadata event
        Assertions.assertThat(RecordUtils.isTransactionMetadataEvent(record)).isFalse();
    }

    @Test
    void testMultipleTransactionEventsWithDisabledConfig() throws Exception {
        SourceRecord beginEvent = createTransactionMetadataEvent("BEGIN", "tx-789", 300L);
        SourceRecord endEvent = createTransactionMetadataEvent("END", "tx-789", 400L);

        AtomicInteger emittedRecordsCount = new AtomicInteger(0);
        MySqlRecordEmitter<String> recordEmitter =
                createRecordEmitterWithTransactionConfig(emittedRecordsCount, false);
        MySqlBinlogSplitState splitState = createBinlogSplitState();

        TestingReaderOutput<String> readerOutput = new TestingReaderOutput<>();

        recordEmitter.emitRecord(
                SourceRecords.fromSingleRecord(beginEvent), readerOutput, splitState);

        recordEmitter.emitRecord(
                SourceRecords.fromSingleRecord(endEvent), readerOutput, splitState);

        // Verify offsets were updated but no events were emitted
        BinlogOffset expectedOffset = RecordUtils.getBinlogPosition(endEvent);
        Assertions.assertThat(splitState.getStartingOffset())
                .isNotNull()
                .isEqualByComparingTo(expectedOffset);

        // Verify no events were emitted (because includeTransactionMetadataEvents=false)
        Assertions.assertThat(emittedRecordsCount.get()).isEqualTo(0);
        Assertions.assertThat(readerOutput.getEmittedRecords()).isEmpty();
    }

    @Test
    void testMixedEventsWithTransactionMetadataDisabled() throws Exception {
        SourceRecord transactionEvent = createTransactionMetadataEvent("BEGIN", "tx-mixed", 500L);
        SourceRecord dataEvent = createDataChangeEvent("test.table", 501L);

        AtomicInteger emittedRecordsCount = new AtomicInteger(0);
        MySqlRecordEmitter<String> recordEmitter =
                createRecordEmitterWithTransactionConfig(emittedRecordsCount, false);
        MySqlBinlogSplitState splitState = createBinlogSplitState();

        TestingReaderOutput<String> readerOutput = new TestingReaderOutput<>();

        recordEmitter.emitRecord(
                SourceRecords.fromSingleRecord(transactionEvent), readerOutput, splitState);

        recordEmitter.emitRecord(
                SourceRecords.fromSingleRecord(dataEvent), readerOutput, splitState);

        // Verify only data event was emitted (count=1, not 2)
        Assertions.assertThat(emittedRecordsCount.get()).isEqualTo(1);
        Assertions.assertThat(readerOutput.getEmittedRecords()).hasSize(1);
    }

    private MySqlBinlogSplitState createBinlogSplitState() {
        return new MySqlBinlogSplitState(
                new MySqlBinlogSplit(
                        "binlog-split",
                        BinlogOffset.ofEarliest(),
                        BinlogOffset.ofNonStopping(),
                        Collections.emptyList(),
                        Collections.emptyMap(),
                        0));
    }

    /** Helper method to create a MySqlRecordEmitter that counts emitted records. */
    private MySqlRecordEmitter<String> createRecordEmitterWithCounter(AtomicInteger counter) {
        return createRecordEmitterWithTransactionConfig(counter, true);
    }

    @Test
    void testSchemaIsValidFromAfterTheDdlStatement() throws Exception {
        final MySqlBinlogSplitState splitState =
                new MySqlBinlogSplitState(
                        new MySqlBinlogSplit(
                                "binlog-split",
                                gtidOffset("1-2"),
                                BinlogOffset.ofNonStopping(),
                                Collections.emptyList(),
                                new HashMap<>(),
                                0));
        final BinlogOffset startingOffset = splitState.getStartingOffset();
        final MySqlRecordEmitter<String> recordEmitter = createRecordEmitter(false, false);

        recordEmitter.emitRecord(
                SourceRecords.fromSingleRecord(createSchemaChangeEvent(100L, GTID + "1-5", 6)),
                new TestingReaderOutput<>(),
                splitState);
        BinlogOffset validFrom = getSchemaOffset(splitState);
        Assertions.assertThat(validFrom.getGtidSet()).isEqualTo(GTID + "1-6");
        Assertions.assertThat(validFrom)
                .isGreaterThan(gtidOffset("1-5"))
                .isLessThan(gtidOffset("1-7"));
        // a restart still begins at the old offset, which must be recognized as before the schema
        Assertions.assertThat(splitState.getStartingOffset()).isEqualTo(startingOffset);

        // CREATE TABLE ... SELECT, the rows follow in the same transaction
        final SourceRecord createTableSelect = createSchemaChangeEvent(150L, GTID + "1-6", 7);
        final Map<String, Object> offsetInTransaction =
                new HashMap<>(createTableSelect.sourceOffset());
        offsetInTransaction.put("event", 2L);
        validFrom =
                RecordUtils.getBinlogPositionAfterSchemaChange(
                        new SourceRecord(
                                createTableSelect.sourcePartition(),
                                offsetInTransaction,
                                createTableSelect.topic(),
                                createTableSelect.keySchema(),
                                createTableSelect.key(),
                                createTableSelect.valueSchema(),
                                createTableSelect.value()));
        Assertions.assertThat(validFrom.getGtidSet()).isEqualTo(GTID + "1-6");
        Assertions.assertThat(validFrom.getRestartSkipEvents()).isEqualTo(3L);

        // without GTIDs, the offset of the record is already the end of the statement
        recordEmitter.emitRecord(
                SourceRecords.fromSingleRecord(createSchemaChangeEvent(200L, null, 0)),
                new TestingReaderOutput<>(),
                splitState);
        validFrom = getSchemaOffset(splitState);
        Assertions.assertThat(validFrom)
                .isEqualTo(BinlogOffset.ofBinlogFilePosition("mysql-bin.000001", 200L));
    }

    @Test
    void testSchemaOfReplacedTableIsValidSinceTheTableWasRemoved() throws Exception {
        final MySqlBinlogSplitState splitState =
                new MySqlBinlogSplitState(
                        new MySqlBinlogSplit(
                                "binlog-split",
                                gtidOffset("1-2"),
                                BinlogOffset.ofNonStopping(),
                                Collections.emptyList(),
                                new HashMap<>(),
                                0));
        final MySqlRecordEmitter<String> recordEmitter = createRecordEmitter(true, false);
        final TestingReaderOutput<String> output = new TestingReaderOutput<>();
        final TestingReaderOutput<String> noOutput = new TestingReaderOutput<>();
        recordEmitter.emitRecord(
                SourceRecords.fromSingleRecord(createSchemaChangeEvent(100L, GTID + "1-5", 6)),
                output,
                splitState);
        final TableChange schema = splitState.getTableSchemas().values().iterator().next();
        final BinlogOffset startingOffset = splitState.getStartingOffset();

        recordEmitter.emitRecord(
                SourceRecords.fromSingleRecord(
                        createSchemaChangeEvent(
                                RecordUtils.toTableSchemaUpdate(Removal.RENAMED),
                                200L,
                                GTID + "1-7",
                                8)),
                noOutput,
                splitState);
        TableChange current = splitState.getTableSchemas().values().iterator().next();
        Assertions.assertThat(PositionedTableChange.removalOf(current)).isEqualTo(Removal.RENAMED);
        Assertions.assertThat(current.getTable()).isEqualTo(schema.getTable());
        Assertions.assertThat(getSchemaOffset(splitState).getGtidSet()).isEqualTo(GTID + "1-8");

        // the schema is read with the first row, which can be much later
        recordEmitter.emitRecord(
                SourceRecords.fromSingleRecord(
                        createSchemaChangeEvent(
                                RecordUtils.toTableSchemaUpdate(null), 900L, GTID + "1-20", 21)),
                noOutput,
                splitState);
        current = splitState.getTableSchemas().values().iterator().next();
        Assertions.assertThat(PositionedTableChange.removalOf(current)).isNull();
        Assertions.assertThat(getSchemaOffset(splitState).getGtidSet()).isEqualTo(GTID + "1-8");
        Assertions.assertThat(noOutput.getEmittedRecords()).isEmpty();
        Assertions.assertThat(splitState.getStartingOffset()).isEqualTo(startingOffset);
    }

    /** After a restart, the rows must still be matched to the splits with the previous key. */
    @Test
    void testTableOfTheSplitsIsKept() throws Exception {
        final MySqlBinlogSplitState splitState =
                new MySqlBinlogSplitState(
                        new MySqlBinlogSplit(
                                "binlog-split",
                                gtidOffset("1-2"),
                                BinlogOffset.ofNonStopping(),
                                Collections.emptyList(),
                                new HashMap<>(),
                                0));
        final Table table =
                Table.editor()
                        .tableId(TABLE_ID)
                        .addColumn(
                                Column.editor()
                                        .name("previous_id")
                                        .type("INT", "INT")
                                        .jdbcType(Types.INTEGER)
                                        .position(1)
                                        .create())
                        .setPrimaryKeyNames("previous_id")
                        .create();
        splitState.recordSchema(TABLE_ID, new TableChange(TableChangeType.CREATE, table));
        final MySqlRecordEmitter<String> recordEmitter = createRecordEmitter(false, false);

        // the first statement changes the primary key, the second one does not
        for (int transaction = 6; transaction < 8; transaction++) {
            recordEmitter.emitRecord(
                    SourceRecords.fromSingleRecord(
                            createSchemaChangeEvent(
                                    100L, GTID + "1-" + (transaction - 1), transaction)),
                    new TestingReaderOutput<>(),
                    splitState);
            Assertions.assertThat(
                            PositionedTableChange.splitTableOf(
                                    splitState.getTableSchemas().get(TABLE_ID)))
                    .isEqualTo(table);
        }
    }

    @ParameterizedTest
    @CsvSource({
        "TRUNCATE TABLE test_table, 6, false",
        "TRUNCATE TABLE test_table, 7, true",
        "/* comment */ truncate test_table, 6, false",
        "DROP TABLE `test_table` /* generated by server */, 6, false",
        "DROP /* comment */ TABLE test_table, 7, true",
        "ALTER TABLE test_table ADD COLUMN note VARCHAR(1024), 6, true",
        "ALTER TABLE test_table DROP COLUMN note, 6, true",
        "DROP INDEX i ON test_table, 6, true"
    })
    void testStatementThatRemovedRowsBeforeTheSnapshotIsNotEmitted(
            String ddl, int transaction, boolean emitted) throws Exception {
        // both splits were read after transaction 6, but only one after transaction 7
        final MySqlBinlogSplitState splitState =
                new MySqlBinlogSplitState(
                        new MySqlBinlogSplit(
                                "binlog-split",
                                gtidOffset("1-2"),
                                BinlogOffset.ofNonStopping(),
                                Arrays.asList(
                                        finishedSplit("test_db:0", gtidOffset("1-9")),
                                        finishedSplit("test_db:1", gtidOffset("1-6"))),
                                new HashMap<>(),
                                2));
        final TestingReaderOutput<String> output = new TestingReaderOutput<>();

        createRecordEmitter(true, false)
                .emitRecord(
                        SourceRecords.fromSingleRecord(
                                createSchemaChangeEvent(
                                        ddl, 100L, GTID + "1-" + (transaction - 1), transaction)),
                        output,
                        splitState);

        Assertions.assertThat(output.getEmittedRecords()).hasSize(emitted ? 1 : 0);
        Assertions.assertThat(getSchemaOffset(splitState).getGtidSet())
                .isEqualTo(GTID + "1-" + transaction);
    }

    @Test
    void testStatementCanContainTableNameInAnotherCase() {
        final MySqlBinlogSplitState splitState =
                new MySqlBinlogSplitState(
                        new MySqlBinlogSplit(
                                "binlog-split",
                                gtidOffset("1-2"),
                                BinlogOffset.ofNonStopping(),
                                Collections.singletonList(
                                        finishedSplit("test_db:0", gtidOffset("1-6"))),
                                new HashMap<>(),
                                1));
        final TableId tableId =
                new TableId(TABLE_ID.catalog().toUpperCase(), null, TABLE_ID.table().toUpperCase());

        Assertions.assertThat(splitState.isContainedInSnapshot(tableId, gtidOffset("1-6")))
                .isTrue();
        Assertions.assertThat(splitState.isContainedInSnapshot(tableId, gtidOffset("1-7")))
                .isFalse();

        // it is another table on a server with case-sensitive names
        splitState.recordSchema(tableId, null);
        Assertions.assertThat(splitState.isContainedInSnapshot(tableId, gtidOffset("1-6")))
                .isFalse();
    }

    /** Each table has a record with its own statement, without table changes. */
    @ParameterizedTest
    @CsvSource({"test_table, false", "other_table, true"})
    void testDropOfSeveralTablesBeforeTheSnapshot(String table, boolean emitted) throws Exception {
        final MySqlBinlogSplitState splitState =
                new MySqlBinlogSplitState(
                        new MySqlBinlogSplit(
                                "binlog-split",
                                gtidOffset("1-2"),
                                BinlogOffset.ofNonStopping(),
                                Collections.singletonList(
                                        finishedSplit("test_db:0", gtidOffset("1-6"))),
                                new HashMap<>(),
                                1));
        final TestingReaderOutput<String> output = new TestingReaderOutput<>();

        createRecordEmitter(true, false)
                .emitRecord(
                        SourceRecords.fromSingleRecord(
                                createSchemaChangeEvent(
                                        "DROP TABLE `test_db`.`" + table + "`",
                                        "other_table,test_table",
                                        new TableChanges(),
                                        100L,
                                        GTID + "1-5",
                                        6)),
                        output,
                        splitState);

        Assertions.assertThat(output.getEmittedRecords()).hasSize(emitted ? 1 : 0);
    }

    private static final String GTID = "24da2167-0c07-11ea-8d71-0242ac110002:";
    private static final TableId TABLE_ID = new TableId("test_db", null, "test_table");

    private static BinlogOffset gtidOffset(String transactions) {
        return BinlogOffset.builder()
                .setBinlogFilePosition("mysql-bin.000001", 4L)
                .setGtidSet(GTID + transactions)
                .build();
    }

    private static BinlogOffset getSchemaOffset(MySqlBinlogSplitState splitState) {
        return PositionedTableChange.validFromOf(splitState.getTableSchemas().get(TABLE_ID));
    }

    private static FinishedSnapshotSplitInfo finishedSplit(
            String splitId, BinlogOffset highWatermark) {
        return new FinishedSnapshotSplitInfo(TABLE_ID, splitId, null, null, highWatermark);
    }

    private static SourceRecord createSchemaChangeEvent(
            long position, String gtidSet, int transaction) throws Exception {
        return createSchemaChangeEvent(
                "ALTER TABLE test_table ADD COLUMN note VARCHAR(1024)",
                position,
                gtidSet,
                transaction);
    }

    private static SourceRecord createSchemaChangeEvent(
            String ddl, long position, String gtidSet, int transaction) throws Exception {
        final TableChanges tableChanges = new TableChanges();
        tableChanges.alter(
                Table.editor()
                        .tableId(TABLE_ID)
                        .addColumn(
                                Column.editor()
                                        .name("id")
                                        .type("INT", "INT")
                                        .jdbcType(Types.INTEGER)
                                        .position(1)
                                        .optional(false)
                                        .create())
                        .setPrimaryKeyNames("id")
                        .create());
        return createSchemaChangeEvent(
                ddl, TABLE_ID.table(), tableChanges, position, gtidSet, transaction);
    }

    private static SourceRecord createSchemaChangeEvent(
            String ddl,
            String tables,
            TableChanges tableChanges,
            long position,
            String gtidSet,
            int transaction)
            throws Exception {
        final Schema keySchema =
                SchemaBuilder.struct()
                        .name(RecordUtils.SCHEMA_CHANGE_EVENT_KEY_NAME)
                        .field("databaseName", Schema.STRING_SCHEMA)
                        .build();
        final Schema sourceSchema =
                SchemaBuilder.struct()
                        .field("db", Schema.STRING_SCHEMA)
                        .field("table", Schema.STRING_SCHEMA)
                        .field("gtid", Schema.OPTIONAL_STRING_SCHEMA)
                        .field("ts_ms", Schema.INT64_SCHEMA)
                        .build();
        final Schema valueSchema =
                SchemaBuilder.struct()
                        .field(Envelope.FieldName.SOURCE, sourceSchema)
                        .field(
                                EventDispatcherImpl.HISTORY_RECORD_FIELD,
                                Schema.OPTIONAL_STRING_SCHEMA)
                        .build();
        final Struct source =
                new Struct(sourceSchema)
                        .put("db", TABLE_ID.catalog())
                        .put("table", tables)
                        .put("ts_ms", 0L);
        final Map<String, Object> offset = new HashMap<>();
        offset.put("file", "mysql-bin.000001");
        offset.put("pos", position);
        offset.put("server_id", 1L);
        offset.put("ts_sec", 1L);
        if (gtidSet != null) {
            offset.put("gtids", gtidSet);
            source.put("gtid", GTID + transaction);
        }
        final HistoryRecord historyRecord =
                new HistoryRecord(
                        Collections.emptyMap(),
                        offset,
                        TABLE_ID.catalog(),
                        null,
                        ddl,
                        tableChanges);
        return new SourceRecord(
                Collections.emptyMap(),
                offset,
                "mysql_binlog_source",
                keySchema,
                new Struct(keySchema).put("databaseName", TABLE_ID.catalog()),
                valueSchema,
                new Struct(valueSchema)
                        .put(Envelope.FieldName.SOURCE, source)
                        .put(
                                EventDispatcherImpl.HISTORY_RECORD_FIELD,
                                DocumentWriter.defaultWriter().write(historyRecord.document())));
    }

    private MySqlRecordEmitter<String> createRecordEmitterWithTransactionConfig(
            AtomicInteger counter, boolean includeTransactionMetadataEvents) {
        return createRecordEmitter(counter, false, includeTransactionMetadataEvents);
    }

    private MySqlRecordEmitter<String> createRecordEmitter(
            boolean includeSchemaChanges, boolean includeTransactionMetadataEvents) {
        return createRecordEmitter(
                new AtomicInteger(), includeSchemaChanges, includeTransactionMetadataEvents);
    }

    private MySqlRecordEmitter<String> createRecordEmitter(
            AtomicInteger counter,
            boolean includeSchemaChanges,
            boolean includeTransactionMetadataEvents) {
        return new MySqlRecordEmitter<>(
                new DebeziumDeserializationSchema<String>() {
                    @Override
                    public void deserialize(SourceRecord record, Collector<String> out) {
                        counter.incrementAndGet();
                        out.collect("transaction-event");
                    }

                    @Override
                    public TypeInformation<String> getProducedType() {
                        return TypeInformation.of(String.class);
                    }
                },
                new MySqlSourceReaderMetrics(
                        UnregisteredMetricGroups.createUnregisteredOperatorMetricGroup()),
                includeSchemaChanges,
                false,
                includeTransactionMetadataEvents);
    }

    private SourceRecord createTransactionMetadataEvent(
            String status, String transactionId, long position) {
        Schema keySchema =
                SchemaBuilder.struct()
                        .name(RecordUtils.SCHEMA_TRANSACTION_METADATA_EVENT_KEY_NAME)
                        .field("id", Schema.STRING_SCHEMA)
                        .build();

        Schema valueSchema =
                SchemaBuilder.struct()
                        .name("io.debezium.connector.common.TransactionMetadataValue")
                        .field("status", Schema.STRING_SCHEMA)
                        .field("id", Schema.STRING_SCHEMA)
                        .field("event_count", Schema.OPTIONAL_INT64_SCHEMA)
                        .field("ts_ms", Schema.INT64_SCHEMA)
                        .build();

        Struct key = new Struct(keySchema).put("id", transactionId);

        Struct value =
                new Struct(valueSchema)
                        .put("status", status)
                        .put("id", transactionId)
                        .put("ts_ms", System.currentTimeMillis());

        if ("END".equals(status)) {
            value.put("event_count", 5L);
        }

        Map<String, Object> offset = new HashMap<>();
        offset.put("file", "mysql-bin.000001");
        offset.put("pos", position);
        offset.put("transaction_id", transactionId);

        return new SourceRecord(
                Collections.singletonMap("server", "mysql_binlog_source"),
                offset,
                "mysql_binlog_source.transaction",
                keySchema,
                key,
                valueSchema,
                value);
    }

    private SourceRecord createDataChangeEvent(String topicName, long position) {
        Schema keySchema = SchemaBuilder.struct().field("id", Schema.INT32_SCHEMA).build();
        Schema valueSchema =
                SchemaBuilder.struct()
                        .field("op", Schema.STRING_SCHEMA)
                        .field(
                                "after",
                                SchemaBuilder.struct()
                                        .field("id", Schema.INT32_SCHEMA)
                                        .field("name", Schema.STRING_SCHEMA)
                                        .optional())
                        .build();

        Struct key = new Struct(keySchema).put("id", 1);
        Struct after =
                new Struct(valueSchema.field("after").schema()).put("id", 1).put("name", "test");
        Struct value = new Struct(valueSchema).put("op", "c").put("after", after);

        Map<String, Object> offset = new HashMap<>();
        offset.put("file", "mysql-bin.000001");
        offset.put("pos", position);

        return new SourceRecord(
                Collections.singletonMap("server", "mysql"),
                offset,
                topicName,
                keySchema,
                key,
                valueSchema,
                value);
    }
}
