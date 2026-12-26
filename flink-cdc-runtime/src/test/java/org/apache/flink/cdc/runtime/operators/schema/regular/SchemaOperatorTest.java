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

package org.apache.flink.cdc.runtime.operators.schema.regular;

import org.apache.flink.api.common.operators.ProcessingTimeService.ProcessingTimeCallback;
import org.apache.flink.cdc.common.data.binary.BinaryStringData;
import org.apache.flink.cdc.common.event.AddColumnEvent;
import org.apache.flink.cdc.common.event.CreateTableEvent;
import org.apache.flink.cdc.common.event.DataChangeEvent;
import org.apache.flink.cdc.common.event.Event;
import org.apache.flink.cdc.common.event.FlushEvent;
import org.apache.flink.cdc.common.event.SchemaChangeEventType;
import org.apache.flink.cdc.common.event.TableId;
import org.apache.flink.cdc.common.pipeline.RouteMode;
import org.apache.flink.cdc.common.route.RouteRule;
import org.apache.flink.cdc.common.schema.Column;
import org.apache.flink.cdc.common.schema.Schema;
import org.apache.flink.cdc.common.types.DataTypes;
import org.apache.flink.cdc.common.types.RowType;
import org.apache.flink.cdc.runtime.serializer.event.EventSerializer;
import org.apache.flink.cdc.runtime.testutils.operators.RegularEventOperatorTestHarness;
import org.apache.flink.cdc.runtime.typeutils.BinaryRecordDataGenerator;
import org.apache.flink.runtime.jobgraph.OperatorID;
import org.apache.flink.streaming.api.operators.OneInputStreamOperator;
import org.apache.flink.streaming.runtime.streamrecord.StreamRecord;
import org.apache.flink.streaming.runtime.tasks.ProcessingTimeService;
import org.apache.flink.streaming.util.OneInputStreamOperatorTestHarness;
import org.apache.flink.util.clock.Clock;
import org.apache.flink.util.clock.ManualClock;

import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Delayed;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.stream.Collectors;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.AssertionsForClassTypes.assertThatCode;

/** Unit tests for the {@link SchemaOperator}. */
class SchemaOperatorTest {

    private static final TableId CUSTOMERS =
            TableId.tableId("my_company", "my_branch", "customers");
    private static final Schema CUSTOMERS_SCHEMA =
            Schema.newBuilder()
                    .physicalColumn("id", DataTypes.INT())
                    .physicalColumn("name", DataTypes.STRING())
                    .physicalColumn("phone", DataTypes.BIGINT())
                    .primaryKey("id")
                    .build();

    @Test
    void testProcessElement() throws Exception {
        final int maxParallelism = 4;
        final int parallelism = 2;
        final OperatorID opID = new OperatorID();
        final TableId tableId = TableId.tableId("testProcessElement");
        final RowType rowType = DataTypes.ROW(DataTypes.BIGINT(), DataTypes.STRING());
        final Schema schema =
                Schema.newBuilder()
                        .physicalColumn("id", DataTypes.BIGINT())
                        .physicalColumn("name", DataTypes.STRING())
                        .build();

        List<OneInputStreamOperatorTestHarness<Event, Event>> testHarnesses = new ArrayList<>();
        for (int subtaskIndex = 0; subtaskIndex < parallelism; subtaskIndex++) {
            SchemaOperator operator = new SchemaOperator(new ArrayList<>());
            OneInputStreamOperatorTestHarness<Event, Event> testHarness =
                    createTestHarness(maxParallelism, parallelism, subtaskIndex, opID, operator);
            testHarnesses.add(testHarness);
            testHarness.setup(EventSerializer.INSTANCE);
            testHarness.open();
            operator.registerInitialSchema(tableId, schema);

            Map<String, String> meta = new HashMap<>();
            meta.put("subtask", String.valueOf(subtaskIndex));

            BinaryRecordDataGenerator generator = new BinaryRecordDataGenerator(rowType);
            List<Event> testData =
                    Arrays.asList(
                            DataChangeEvent.updateEvent(
                                    tableId,
                                    generator.generate(
                                            new Object[] {1L, BinaryStringData.fromString("1")}),
                                    generator.generate(
                                            new Object[] {2L, BinaryStringData.fromString("2")}),
                                    meta),
                            DataChangeEvent.updateEvent(
                                    tableId,
                                    generator.generate(
                                            new Object[] {3L, BinaryStringData.fromString("3")}),
                                    generator.generate(
                                            new Object[] {4L, BinaryStringData.fromString("4")}),
                                    meta));
            for (Event event : testData) {
                testHarness.processElement(event, 0);
            }

            Collection<StreamRecord<Event>> result = testHarness.getRecordOutput();
            assertThat(result.stream().map(StreamRecord::getValue).collect(Collectors.toList()))
                    .isEqualTo(testData);
        }

        for (int subtaskIndex = 0; subtaskIndex < parallelism; subtaskIndex++) {
            testHarnesses.get(subtaskIndex).close();
        }
    }

    @Test
    void testProcessSchemaChangeEventWithTimeOut() throws Exception {
        SchemaOperator schemaOperator =
                new SchemaOperator(new ArrayList<>(), RouteMode.ALL_MATCH, Duration.ofMillis(300));
        RegularEventOperatorTestHarness<SchemaOperator, Event> harness =
                RegularEventOperatorTestHarness.withDuration(
                        schemaOperator, 1, Duration.ofSeconds(1));
        harness.open();
        // A single CreateTableEvent is buffered until a following event or a checkpoint flushes it.
        schemaOperator.processElement(
                new StreamRecord<>(new CreateTableEvent(CUSTOMERS, CUSTOMERS_SCHEMA)));
        assertThatThrownBy(() -> schemaOperator.prepareSnapshotPreBarrier(1L))
                .isExactlyInstanceOf(IllegalStateException.class)
                .cause()
                .isExactlyInstanceOf(TimeoutException.class);
        harness.close();
    }

    @Test
    void testProcessSchemaChangeEventWithOutTimeOut() throws Exception {
        SchemaOperator schemaOperator =
                new SchemaOperator(new ArrayList<>(), RouteMode.ALL_MATCH, Duration.ofSeconds(30));
        RegularEventOperatorTestHarness<SchemaOperator, Event> harness =
                RegularEventOperatorTestHarness.with(schemaOperator, 1);
        harness.open();
        CreateTableEvent createTableEvent = new CreateTableEvent(CUSTOMERS, CUSTOMERS_SCHEMA);
        schemaOperator.processElement(new StreamRecord<>(createTableEvent));
        assertThatCode(() -> schemaOperator.prepareSnapshotPreBarrier(1L))
                .doesNotThrowAnyException();
        assertThat(eventTypes(harness))
                .containsExactly(
                        new FlushEvent(
                                0, Arrays.asList(CUSTOMERS), SchemaChangeEventType.CREATE_TABLE),
                        createTableEvent);
        harness.close();
    }

    @Test
    void testConsecutiveCreateTableEventsAreCoordinatedInOneBatch() throws Exception {
        TableId tableA = TableId.tableId("test_db", "batch_a");
        TableId tableB = TableId.tableId("test_db", "batch_b");
        TableId tableC = TableId.tableId("test_db", "batch_c");
        CreateTableEvent cteA = createTableEvent(tableA);
        CreateTableEvent cteB = createTableEvent(tableB);
        CreateTableEvent cteC = createTableEvent(tableC);

        SchemaOperator schemaOperator = new SchemaOperator(new ArrayList<>());
        RegularEventOperatorTestHarness<SchemaOperator, Event> harness =
                RegularEventOperatorTestHarness.with(schemaOperator, 1);
        harness.open();

        schemaOperator.processElement(new StreamRecord<>(cteA));
        schemaOperator.processElement(new StreamRecord<>(cteB));
        schemaOperator.processElement(new StreamRecord<>(cteC));
        assertThat(harness.getOutputRecords()).isEmpty();

        DataChangeEvent dataChangeEvent = insertEvent(tableA);
        schemaOperator.processElement(new StreamRecord<>(dataChangeEvent));

        List<Event> events = eventTypes(harness);
        assertThat(events).hasSize(5);
        assertThat(events.get(0))
                .isEqualTo(
                        new FlushEvent(
                                0,
                                Arrays.asList(tableA, tableB, tableC),
                                SchemaChangeEventType.CREATE_TABLE));
        assertThat(events.subList(1, 4)).containsExactly(cteA, cteB, cteC);
        assertThat(events.get(4)).isInstanceOf(DataChangeEvent.class);
        assertThat(((DataChangeEvent) events.get(4)).tableId()).isEqualTo(tableA);
        harness.close();
    }

    @Test
    void testBatchCreateTableEventsInterleavedWithSingleSchemaChange() throws Exception {
        TableId tableA = TableId.tableId("test_db", "interleave_a");
        TableId tableB = TableId.tableId("test_db", "interleave_b");
        TableId tableC = TableId.tableId("test_db", "interleave_c");
        CreateTableEvent cteA = createTableEvent(tableA);
        CreateTableEvent cteB = createTableEvent(tableB);
        CreateTableEvent cteC = createTableEvent(tableC);
        AddColumnEvent addColumnA =
                new AddColumnEvent(
                        tableA,
                        Collections.singletonList(
                                new AddColumnEvent.ColumnWithPosition(
                                        Column.physicalColumn("extra", DataTypes.STRING()))));

        SchemaOperator schemaOperator = new SchemaOperator(new ArrayList<>());
        RegularEventOperatorTestHarness<SchemaOperator, Event> harness =
                RegularEventOperatorTestHarness.with(schemaOperator, 1);
        harness.open();

        schemaOperator.processElement(new StreamRecord<>(cteA));
        schemaOperator.processElement(new StreamRecord<>(cteB));
        schemaOperator.processElement(new StreamRecord<>(addColumnA));
        schemaOperator.processElement(new StreamRecord<>(cteC));
        schemaOperator.processElement(new StreamRecord<>(insertEvent(tableC)));

        List<Event> events = eventTypes(harness);
        assertThat(events).hasSize(8);
        assertThat(events.get(0))
                .isEqualTo(
                        new FlushEvent(
                                0,
                                Arrays.asList(tableA, tableB),
                                SchemaChangeEventType.CREATE_TABLE));
        assertThat(events.get(1)).isEqualTo(cteA);
        assertThat(events.get(2)).isEqualTo(cteB);
        assertThat(events.get(3))
                .isEqualTo(
                        new FlushEvent(
                                0,
                                Collections.singletonList(tableA),
                                SchemaChangeEventType.ADD_COLUMN));
        assertThat(events.get(4)).isEqualTo(addColumnA);
        assertThat(events.get(5))
                .isEqualTo(
                        new FlushEvent(
                                0,
                                Collections.singletonList(tableC),
                                SchemaChangeEventType.CREATE_TABLE));
        assertThat(events.get(6)).isEqualTo(cteC);
        assertThat(events.get(7)).isInstanceOf(DataChangeEvent.class);
        harness.close();
    }

    @Test
    void testDuplicateCreateTableEventsInBatchAreDeduplicated() throws Exception {
        TableId tableA = TableId.tableId("test_db", "dedup_a");
        TableId tableB = TableId.tableId("test_db", "dedup_b");
        CreateTableEvent cteA = createTableEvent(tableA);
        CreateTableEvent cteB = createTableEvent(tableB);

        SchemaOperator schemaOperator = new SchemaOperator(new ArrayList<>());
        RegularEventOperatorTestHarness<SchemaOperator, Event> harness =
                RegularEventOperatorTestHarness.with(schemaOperator, 1);
        harness.open();

        schemaOperator.processElement(new StreamRecord<>(cteA));
        schemaOperator.processElement(new StreamRecord<>(createTableEvent(tableA)));
        schemaOperator.processElement(new StreamRecord<>(cteB));
        schemaOperator.processElement(new StreamRecord<>(insertEvent(tableB)));

        List<Event> events = eventTypes(harness);
        assertThat(events).hasSize(4);
        assertThat(events.get(0))
                .isEqualTo(
                        new FlushEvent(
                                0,
                                Arrays.asList(tableA, tableB),
                                SchemaChangeEventType.CREATE_TABLE));
        assertThat(events.get(1)).isEqualTo(cteA);
        assertThat(events.get(2)).isEqualTo(cteB);
        assertThat(events.get(3)).isInstanceOf(DataChangeEvent.class);
        harness.close();
    }

    @Test
    void testPendingCreateTableEventsAreFlushedOnCheckpointAndEndOfInput() throws Exception {
        TableId tableA = TableId.tableId("test_db", "lifecycle_a");
        TableId tableB = TableId.tableId("test_db", "lifecycle_b");
        TableId tableC = TableId.tableId("test_db", "lifecycle_c");
        CreateTableEvent cteA = createTableEvent(tableA);
        CreateTableEvent cteB = createTableEvent(tableB);
        CreateTableEvent cteC = createTableEvent(tableC);

        SchemaOperator schemaOperator = new SchemaOperator(new ArrayList<>());
        RegularEventOperatorTestHarness<SchemaOperator, Event> harness =
                RegularEventOperatorTestHarness.with(schemaOperator, 1);
        harness.open();

        schemaOperator.processElement(new StreamRecord<>(cteA));
        assertThat(harness.getOutputRecords()).isEmpty();
        schemaOperator.prepareSnapshotPreBarrier(1L);
        assertThat(eventTypes(harness))
                .containsExactly(
                        new FlushEvent(
                                0,
                                Collections.singletonList(tableA),
                                SchemaChangeEventType.CREATE_TABLE),
                        cteA);
        harness.clearOutputRecords();

        schemaOperator.processElement(new StreamRecord<>(cteB));
        schemaOperator.endInput();
        assertThat(eventTypes(harness))
                .containsExactly(
                        new FlushEvent(
                                0,
                                Collections.singletonList(tableB),
                                SchemaChangeEventType.CREATE_TABLE),
                        cteB);
        harness.clearOutputRecords();

        schemaOperator.processElement(new StreamRecord<>(cteC));
        schemaOperator.finish();
        assertThat(eventTypes(harness))
                .containsExactly(
                        new FlushEvent(
                                0,
                                Collections.singletonList(tableC),
                                SchemaChangeEventType.CREATE_TABLE),
                        cteC);
        harness.close();
    }

    @Test
    void testBatchSchemaChangeUsesScaledRpcTimeout() throws Exception {
        TableId tableA = TableId.tableId("test_db", "timeout_a");
        TableId tableB = TableId.tableId("test_db", "timeout_b");
        SchemaOperator schemaOperator =
                new SchemaOperator(new ArrayList<>(), RouteMode.ALL_MATCH, Duration.ofMillis(500));
        RegularEventOperatorTestHarness<SchemaOperator, Event> harness =
                RegularEventOperatorTestHarness.withDuration(
                        schemaOperator, 1, Duration.ofMillis(300));
        harness.open();
        schemaOperator.processElement(new StreamRecord<>(createTableEvent(tableA)));
        schemaOperator.processElement(new StreamRecord<>(createTableEvent(tableB)));

        // Two events take ~600ms while the single-event timeout is 500ms; the batch gets 1s.
        assertThatCode(() -> schemaOperator.prepareSnapshotPreBarrier(1L))
                .doesNotThrowAnyException();
        assertThat(eventTypes(harness)).hasSize(3);
        harness.close();
    }

    @Test
    void testResolveBatchRpcTimeoutScalesAndSaturates() {
        assertThat(SchemaOperator.resolveBatchRpcTimeout(Duration.ofSeconds(3), 1))
                .isEqualTo(Duration.ofSeconds(3));
        assertThat(SchemaOperator.resolveBatchRpcTimeout(Duration.ofSeconds(3), 0))
                .isEqualTo(Duration.ofSeconds(3));
        assertThat(SchemaOperator.resolveBatchRpcTimeout(Duration.ofSeconds(3), 4))
                .isEqualTo(Duration.ofSeconds(12));
        assertThat(
                        SchemaOperator.resolveBatchRpcTimeout(
                                        Duration.ofMillis(Long.MAX_VALUE / 2), 3)
                                .toMillis())
                .isEqualTo(Long.MAX_VALUE);
    }

    @Test
    void testPendingCreateTableEventsAreFlushedByProcessingTimeTimer() throws Exception {
        TableId tableA = TableId.tableId("test_db", "timer_a");
        TableId tableB = TableId.tableId("test_db", "timer_b");
        TableId tableC = TableId.tableId("test_db", "timer_c");
        TableId tableD = TableId.tableId("test_db", "timer_d");
        CreateTableEvent cteA = createTableEvent(tableA);
        CreateTableEvent cteB = createTableEvent(tableB);

        SchemaOperator schemaOperator = new SchemaOperator(new ArrayList<>());
        RegularEventOperatorTestHarness<SchemaOperator, Event> harness =
                RegularEventOperatorTestHarness.with(schemaOperator, 1);
        harness.open();
        ManualProcessingTimeService processingTimeService = new ManualProcessingTimeService();
        schemaOperator.setProcessingTimeServiceForTesting(processingTimeService);

        schemaOperator.processElement(new StreamRecord<>(cteA));
        schemaOperator.processElement(new StreamRecord<>(cteB));
        assertThat(harness.getOutputRecords()).isEmpty();
        assertThat(processingTimeService.getActiveTimerCount()).isEqualTo(1);

        processingTimeService.advance(SchemaOperator.PENDING_CREATE_TABLE_FLUSH_DELAY_MS);
        assertThat(eventTypes(harness))
                .containsExactly(
                        new FlushEvent(
                                0,
                                Arrays.asList(tableA, tableB),
                                SchemaChangeEventType.CREATE_TABLE),
                        cteA,
                        cteB);
        assertThat(processingTimeService.getActiveTimerCount()).isZero();

        harness.clearOutputRecords();
        schemaOperator.processElement(new StreamRecord<>(createTableEvent(tableC)));
        assertThat(processingTimeService.getActiveTimerCount()).isEqualTo(1);
        schemaOperator.prepareSnapshotPreBarrier(1L);
        assertThat(processingTimeService.getActiveTimerCount()).isZero();
        assertThat(eventTypes(harness))
                .containsExactly(
                        new FlushEvent(
                                0,
                                Collections.singletonList(tableC),
                                SchemaChangeEventType.CREATE_TABLE),
                        createTableEvent(tableC));

        harness.clearOutputRecords();
        schemaOperator.processElement(new StreamRecord<>(createTableEvent(tableD)));
        assertThat(processingTimeService.getActiveTimerCount()).isEqualTo(1);

        // A cancelled timer callback already queued in the mailbox must not flush a newer batch
        // or clear the newer timer reference.
        processingTimeService.invokeRegisteredCallback(0, 0L);
        assertThat(harness.getOutputRecords()).isEmpty();
        assertThat(processingTimeService.getActiveTimerCount()).isEqualTo(1);
        processingTimeService.advance(SchemaOperator.PENDING_CREATE_TABLE_FLUSH_DELAY_MS);
        assertThat(eventTypes(harness))
                .containsExactly(
                        new FlushEvent(
                                0,
                                Collections.singletonList(tableD),
                                SchemaChangeEventType.CREATE_TABLE),
                        createTableEvent(tableD));
        assertThat(processingTimeService.getActiveTimerCount()).isZero();

        harness.close();
        assertThat(processingTimeService.getActiveTimerCount()).isZero();
    }

    @Test
    void testBatchCreateTableEventsWithManyToOneRouting() throws Exception {
        TableId tableA = TableId.tableId("test_db", "merge_a");
        TableId tableB = TableId.tableId("test_db", "merge_b");
        TableId merged = TableId.tableId("test_db", "merged");
        Schema schemaA =
                Schema.newBuilder()
                        .physicalColumn("id", DataTypes.INT())
                        .physicalColumn("name", DataTypes.STRING())
                        .primaryKey("id")
                        .build();
        Schema schemaB =
                Schema.newBuilder()
                        .physicalColumn("id", DataTypes.INT())
                        .physicalColumn("name", DataTypes.STRING())
                        .physicalColumn("extra", DataTypes.STRING())
                        .primaryKey("id")
                        .build();
        List<RouteRule> routingRules =
                Arrays.asList(
                        new RouteRule("test_db.merge_a", "test_db.merged"),
                        new RouteRule("test_db.merge_b", "test_db.merged"));
        SchemaOperator schemaOperator =
                new SchemaOperator(routingRules, RouteMode.ALL_MATCH, Duration.ofSeconds(30));
        RegularEventOperatorTestHarness<SchemaOperator, Event> harness =
                RegularEventOperatorTestHarness.withRoutingRules(
                        schemaOperator, 1, routingRules, RouteMode.ALL_MATCH);
        harness.open();

        schemaOperator.processElement(new StreamRecord<>(new CreateTableEvent(tableA, schemaA)));
        schemaOperator.processElement(new StreamRecord<>(new CreateTableEvent(tableB, schemaB)));
        BinaryRecordDataGenerator generator =
                new BinaryRecordDataGenerator(
                        RowType.of(DataTypes.INT(), DataTypes.STRING(), DataTypes.STRING()));
        DataChangeEvent dataB =
                DataChangeEvent.insertEvent(
                        tableB,
                        generator.generate(
                                new Object[] {
                                    1,
                                    BinaryStringData.fromString("a"),
                                    BinaryStringData.fromString("b")
                                }));
        schemaOperator.processElement(new StreamRecord<>(dataB));

        List<Event> events = eventTypes(harness);
        assertThat(events).hasSize(4);
        assertThat(events.get(0))
                .isEqualTo(
                        new FlushEvent(
                                0,
                                Collections.singletonList(merged),
                                SchemaChangeEventType.CREATE_TABLE));
        assertThat(events.get(1)).isEqualTo(new CreateTableEvent(merged, schemaA));
        assertThat(events.get(2))
                .isEqualTo(
                        new AddColumnEvent(
                                merged,
                                Collections.singletonList(
                                        new AddColumnEvent.ColumnWithPosition(
                                                Column.physicalColumn("extra", DataTypes.STRING()),
                                                AddColumnEvent.ColumnPosition.AFTER,
                                                "name"))));
        assertThat(events.get(3)).isInstanceOf(DataChangeEvent.class);
        assertThat(((DataChangeEvent) events.get(3)).tableId()).isEqualTo(merged);
        assertThat(harness.getLatestOriginalSchema(tableA)).isEqualTo(schemaA);
        assertThat(harness.getLatestEvolvedSchema(merged)).isEqualTo(schemaB);
        harness.close();
    }

    private static CreateTableEvent createTableEvent(TableId tableId) {
        return new CreateTableEvent(
                tableId, Schema.newBuilder().physicalColumn("id", DataTypes.INT()).build());
    }

    private static DataChangeEvent insertEvent(TableId tableId) {
        BinaryRecordDataGenerator generator =
                new BinaryRecordDataGenerator(RowType.of(DataTypes.INT()));
        return DataChangeEvent.insertEvent(tableId, generator.generate(new Object[] {1}));
    }

    private static List<Event> eventTypes(
            RegularEventOperatorTestHarness<SchemaOperator, Event> harness) {
        return harness.getOutputRecords().stream()
                .map(StreamRecord::getValue)
                .collect(Collectors.toList());
    }

    private static final class ManualProcessingTimeService implements ProcessingTimeService {
        private final ManualClock clock = new ManualClock();
        private final List<Timer> timers = new ArrayList<>();
        private final List<ProcessingTimeCallback> callbacks = new ArrayList<>();

        @Override
        public long getCurrentProcessingTime() {
            return clock.absoluteTimeMillis();
        }

        @Override
        public Clock getClock() {
            return clock;
        }

        @Override
        public ScheduledFuture<?> registerTimer(long timestamp, ProcessingTimeCallback callback) {
            callbacks.add(callback);
            Timer timer = new Timer(timestamp, callback);
            timers.add(timer);
            return timer;
        }

        void invokeRegisteredCallback(int index, long timestamp) throws Exception {
            callbacks.get(index).onProcessingTime(timestamp);
        }

        @Override
        public ScheduledFuture<?> scheduleAtFixedRate(
                ProcessingTimeCallback callback, long initialDelay, long period) {
            throw new UnsupportedOperationException();
        }

        @Override
        public ScheduledFuture<?> scheduleWithFixedDelay(
                ProcessingTimeCallback callback, long initialDelay, long delay) {
            throw new UnsupportedOperationException();
        }

        @Override
        public CompletableFuture<Void> quiesce() {
            return CompletableFuture.completedFuture(null);
        }

        void advance(long millis) throws Exception {
            clock.advanceTime(millis, TimeUnit.MILLISECONDS);
            long now = clock.absoluteTimeMillis();
            for (Timer timer : new ArrayList<>(timers)) {
                if (!timer.isCancelled() && !timer.isDone() && timer.timestamp <= now) {
                    timers.remove(timer);
                    timer.done = true;
                    timer.callback.onProcessingTime(now);
                }
            }
        }

        int getActiveTimerCount() {
            return (int)
                    timers.stream()
                            .filter(timer -> !timer.isCancelled() && !timer.isDone())
                            .count();
        }

        private static final class Timer implements ScheduledFuture<Object> {
            private final long timestamp;
            private final ProcessingTimeCallback callback;
            private boolean cancelled;
            private boolean done;

            private Timer(long timestamp, ProcessingTimeCallback callback) {
                this.timestamp = timestamp;
                this.callback = callback;
            }

            @Override
            public long getDelay(TimeUnit unit) {
                return unit.convert(timestamp, TimeUnit.MILLISECONDS);
            }

            @Override
            public int compareTo(Delayed other) {
                return Long.compare(timestamp, ((Timer) other).timestamp);
            }

            @Override
            public boolean cancel(boolean mayInterruptIfRunning) {
                if (isDone()) {
                    return false;
                }
                cancelled = true;
                return true;
            }

            @Override
            public boolean isCancelled() {
                return cancelled;
            }

            @Override
            public boolean isDone() {
                return done || cancelled;
            }

            @Override
            public Object get() {
                return null;
            }

            @Override
            public Object get(long timeout, TimeUnit unit) {
                return null;
            }
        }
    }

    private OneInputStreamOperatorTestHarness<Event, Event> createTestHarness(
            int maxParallelism,
            int parallelism,
            int subtaskIndex,
            OperatorID opID,
            OneInputStreamOperator<Event, Event> operator)
            throws Exception {
        return new OneInputStreamOperatorTestHarness<>(
                operator,
                maxParallelism,
                parallelism,
                subtaskIndex,
                EventSerializer.INSTANCE,
                opID);
    }
}
