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

import org.apache.flink.cdc.common.event.AddColumnEvent;
import org.apache.flink.cdc.common.event.CreateTableEvent;
import org.apache.flink.cdc.common.event.SchemaChangeEvent;
import org.apache.flink.cdc.common.event.TableId;
import org.apache.flink.cdc.common.exceptions.SchemaEvolveException;
import org.apache.flink.cdc.common.pipeline.ExistingTableSchemaExpansionMode;
import org.apache.flink.cdc.common.pipeline.RouteMode;
import org.apache.flink.cdc.common.pipeline.SchemaChangeBehavior;
import org.apache.flink.cdc.common.route.RouteRule;
import org.apache.flink.cdc.common.schema.Column;
import org.apache.flink.cdc.common.schema.Schema;
import org.apache.flink.cdc.common.sink.ExistingTableSchemaExpansionSupport;
import org.apache.flink.cdc.common.sink.MetadataApplier;
import org.apache.flink.cdc.common.types.DataType;
import org.apache.flink.cdc.common.types.DataTypes;
import org.apache.flink.cdc.runtime.operators.schema.common.event.FlushSuccessEvent;
import org.apache.flink.cdc.runtime.operators.schema.common.event.GetEvolvedSchemaRequest;
import org.apache.flink.cdc.runtime.operators.schema.common.event.GetEvolvedSchemaResponse;
import org.apache.flink.cdc.runtime.operators.schema.common.event.GetOriginalSchemaRequest;
import org.apache.flink.cdc.runtime.operators.schema.common.event.GetOriginalSchemaResponse;
import org.apache.flink.cdc.runtime.operators.schema.regular.event.SchemaChangeRequest;
import org.apache.flink.cdc.runtime.operators.schema.regular.event.SchemaChangeResponse;
import org.apache.flink.cdc.runtime.testutils.operators.MockedOperatorCoordinatorContext;
import org.apache.flink.runtime.jobgraph.OperatorID;
import org.apache.flink.runtime.operators.coordination.CoordinationResponse;
import org.apache.flink.util.FlinkRuntimeException;
import org.apache.flink.util.InstantiationUtil;

import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.apache.flink.cdc.runtime.operators.schema.common.CoordinationResponseUtils.unwrap;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Tests for the regular {@link SchemaCoordinator}. */
class SchemaCoordinatorTest {

    private static final TableId TABLE_ID = TableId.parse("db.regular_recovery");
    private static final Schema INITIAL_SCHEMA =
            Schema.newBuilder().physicalColumn("id", DataTypes.INT().notNull()).build();
    private static final AddColumnEvent ADD_EXTRA_V2 =
            new AddColumnEvent(
                    TABLE_ID,
                    Collections.singletonList(
                            new AddColumnEvent.ColumnWithPosition(
                                    Column.physicalColumn("extra_v2", DataTypes.STRING()),
                                    AddColumnEvent.ColumnPosition.LAST,
                                    null)));

    @Test
    void resetsFailedSchemaEvolutionBeforeReplay() throws Exception {
        FailOnceMetadataApplier metadataApplier = new FailOnceMetadataApplier();
        SchemaCoordinator coordinator =
                new SchemaCoordinator(
                        "regular-schema-coordinator",
                        new MockedOperatorCoordinatorContext(
                                new OperatorID(), Thread.currentThread().getContextClassLoader()),
                        Executors.newSingleThreadExecutor(),
                        metadataApplier,
                        Collections.emptyList(),
                        RouteMode.ALL_MATCH,
                        SchemaChangeBehavior.LENIENT,
                        Duration.ofSeconds(10));
        coordinator.start();

        try {
            requestSchemaChange(coordinator, new CreateTableEvent(TABLE_ID, INITIAL_SCHEMA));
            byte[] checkpoint = checkpoint(coordinator);

            CompletableFuture<CoordinationResponse> failedRequest =
                    submitSchemaChange(coordinator, ADD_EXTRA_V2);
            assertThat(metadataApplier.failedAdd.await(10, TimeUnit.SECONDS)).isTrue();
            assertThatThrownBy(() -> failedRequest.get(10, TimeUnit.SECONDS))
                    .isInstanceOf(ExecutionException.class);

            coordinator.resetToCheckpoint(1L, checkpoint);

            requestSchemaChange(coordinator, new CreateTableEvent(TABLE_ID, INITIAL_SCHEMA));
            SchemaChangeResponse response = requestSchemaChange(coordinator, ADD_EXTRA_V2);

            assertThat(response.getAppliedSchemaChangeEvents()).containsExactly(ADD_EXTRA_V2);
        } finally {
            coordinator.close();
        }
    }

    @Test
    void checkModeSkipsExternalCreateTableButRegistersSchema() throws Exception {
        ExpandingMetadataApplier metadataApplier =
                new ExpandingMetadataApplier(INITIAL_SCHEMA, true);
        SchemaCoordinator coordinator =
                new SchemaCoordinator(
                        "regular-schema-coordinator",
                        new MockedOperatorCoordinatorContext(
                                new OperatorID(), Thread.currentThread().getContextClassLoader()),
                        Executors.newSingleThreadExecutor(),
                        metadataApplier,
                        Collections.emptyList(),
                        RouteMode.ALL_MATCH,
                        SchemaChangeBehavior.TRY_EVOLVE,
                        ExistingTableSchemaExpansionMode.CHECK,
                        Duration.ofSeconds(10));
        coordinator.start();
        try {
            CreateTableEvent createTableEvent = new CreateTableEvent(TABLE_ID, INITIAL_SCHEMA);
            SchemaChangeResponse response = requestSchemaChange(coordinator, createTableEvent);
            // CHECK passes: the event is still registered and reported, but no external DDL runs.
            assertThat(response.getAppliedSchemaChangeEvents()).containsExactly(createTableEvent);
            assertThat(metadataApplier.appliedEvents).isEmpty();
        } finally {
            coordinator.close();
        }
    }

    @Test
    void expandModeFailureIsNotSwallowedUnderTryEvolve() throws Exception {
        // Target column type cannot safely contain the pipeline type.
        Schema incompatibleTarget =
                Schema.newBuilder().physicalColumn("id", DataTypes.STRING()).build();
        ExpandingMetadataApplier metadataApplier =
                new ExpandingMetadataApplier(incompatibleTarget, false);
        SchemaCoordinator coordinator =
                new SchemaCoordinator(
                        "regular-schema-coordinator",
                        new MockedOperatorCoordinatorContext(
                                new OperatorID(), Thread.currentThread().getContextClassLoader()),
                        Executors.newSingleThreadExecutor(),
                        metadataApplier,
                        Collections.emptyList(),
                        RouteMode.ALL_MATCH,
                        SchemaChangeBehavior.TRY_EVOLVE,
                        ExistingTableSchemaExpansionMode.EXPAND,
                        Duration.ofSeconds(10));
        coordinator.start();
        try {
            CompletableFuture<CoordinationResponse> response =
                    submitSchemaChange(coordinator, new CreateTableEvent(TABLE_ID, INITIAL_SCHEMA));
            assertThatThrownBy(() -> response.get(10, TimeUnit.SECONDS))
                    .isInstanceOf(ExecutionException.class);
        } finally {
            coordinator.close();
        }
    }

    @Test
    void tryExpandModeFailsWhenConnectorLacksExpansionSupport() {
        UnsupportedExpansionMetadataApplier metadataApplier =
                new UnsupportedExpansionMetadataApplier();

        SchemaCoordinator coordinator =
                new SchemaCoordinator(
                        "regular-schema-coordinator",
                        new MockedOperatorCoordinatorContext(
                                new OperatorID(), Thread.currentThread().getContextClassLoader()),
                        Executors.newSingleThreadExecutor(),
                        metadataApplier,
                        Collections.emptyList(),
                        RouteMode.ALL_MATCH,
                        SchemaChangeBehavior.LENIENT,
                        ExistingTableSchemaExpansionMode.TRY_EXPAND,
                        Duration.ofSeconds(10));

        assertThatThrownBy(coordinator::start)
                .isInstanceOf(FlinkRuntimeException.class)
                .hasCauseInstanceOf(FlinkRuntimeException.class)
                .hasRootCauseMessage(
                        "Existing target table schema expansion is enabled with mode TRY_EXPAND, but MetadataApplier "
                                + UnsupportedExpansionMetadataApplier.class.getName()
                                + " does not support it.");
    }

    @Test
    void batchSchemaChangeRequestSerializesWithFlinkSerializedValue() throws Exception {
        TableId tableA = TableId.parse("db.serial_a");
        TableId tableB = TableId.parse("db.serial_b");
        CreateTableEvent createA = new CreateTableEvent(tableA, INITIAL_SCHEMA);
        CreateTableEvent createB = new CreateTableEvent(tableB, INITIAL_SCHEMA);
        SchemaChangeRequest request = new SchemaChangeRequest(Arrays.asList(createA, createB), 2);

        assertThat(request.getSubTaskId()).isEqualTo(2);
        assertThat(request.getSchemaChangeEvents()).containsExactly(createA, createB);
        SchemaChangeRequest copy =
                InstantiationUtil.deserializeObject(
                        InstantiationUtil.serializeObject(request), getClass().getClassLoader());
        assertThat(copy).isEqualTo(request);
        assertThatThrownBy(
                        () ->
                                new SchemaChangeRequest(
                                        Collections.<SchemaChangeEvent>emptyList(), 0))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void batchSchemaChangeRequestAppliesNonRedundantEventsWithSingleFlushAck() throws Exception {
        TableId tableA = TableId.parse("db.batch_a");
        TableId tableB = TableId.parse("db.batch_b");
        CreateTableEvent createA = new CreateTableEvent(tableA, INITIAL_SCHEMA);
        CreateTableEvent createB = new CreateTableEvent(tableB, INITIAL_SCHEMA);
        RecordingMetadataApplier metadataApplier = new RecordingMetadataApplier();
        SchemaCoordinator coordinator =
                createCoordinator(metadataApplier, SchemaChangeBehavior.EVOLVE);
        coordinator.start();
        try {
            // Duplicate event in the same batch is redundant and must not be applied twice.
            SchemaChangeResponse response =
                    requestSchemaChange(coordinator, Arrays.asList(createA, createB, createA));

            assertThat(response.getAppliedSchemaChangeEvents()).containsExactly(createA, createB);
            assertThat(metadataApplier.appliedEvents).containsExactly(createA, createB);
            assertThat(latestOriginalSchema(coordinator, tableA)).isEqualTo(INITIAL_SCHEMA);
            assertThat(latestEvolvedSchema(coordinator, tableA)).isEqualTo(INITIAL_SCHEMA);
            assertThat(latestOriginalSchema(coordinator, tableB)).isEqualTo(INITIAL_SCHEMA);
            assertThat(latestEvolvedSchema(coordinator, tableB)).isEqualTo(INITIAL_SCHEMA);
            assertThat(response.getEvolvedSchemas())
                    .containsEntry(tableA, INITIAL_SCHEMA)
                    .containsEntry(tableB, INITIAL_SCHEMA);

            // Events already present in SchemaManager are treated as redundant in a later batch.
            CreateTableEvent createC =
                    new CreateTableEvent(TableId.parse("db.batch_c"), INITIAL_SCHEMA);
            SchemaChangeResponse secondResponse =
                    requestSchemaChange(coordinator, Arrays.asList(createA, createC));
            assertThat(secondResponse.getAppliedSchemaChangeEvents()).containsExactly(createC);
            assertThat(metadataApplier.appliedEvents).containsExactly(createA, createB, createC);
        } finally {
            coordinator.close();
        }
    }

    @Test
    void batchSchemaChangeRequestEvolvesEventsInOrder() throws Exception {
        TableId tableId = TableId.parse("db.batch_evolve");
        CreateTableEvent createTable = new CreateTableEvent(tableId, INITIAL_SCHEMA);
        AddColumnEvent addColumn =
                new AddColumnEvent(
                        tableId,
                        Collections.singletonList(
                                new AddColumnEvent.ColumnWithPosition(
                                        Column.physicalColumn("extra", DataTypes.STRING()))));
        RecordingMetadataApplier metadataApplier = new RecordingMetadataApplier();
        SchemaCoordinator coordinator =
                createCoordinator(metadataApplier, SchemaChangeBehavior.EVOLVE);
        coordinator.start();
        try {
            SchemaChangeResponse response =
                    requestSchemaChange(coordinator, Arrays.asList(createTable, addColumn));

            assertThat(response.getAppliedSchemaChangeEvents())
                    .containsExactly(createTable, addColumn);
            assertThat(metadataApplier.appliedEvents).containsExactly(createTable, addColumn);
            Schema expectedSchema =
                    Schema.newBuilder()
                            .physicalColumn("id", DataTypes.INT().notNull())
                            .physicalColumn("extra", DataTypes.STRING())
                            .build();
            assertThat(latestOriginalSchema(coordinator, tableId)).isEqualTo(expectedSchema);
            assertThat(latestEvolvedSchema(coordinator, tableId)).isEqualTo(expectedSchema);
        } finally {
            coordinator.close();
        }
    }

    @Test
    void batchSchemaChangeRequestInExceptionModeAllowsCreatesAndRejectsOthersInOrder()
            throws Exception {
        TableId tableA = TableId.parse("db.exception_a");
        TableId tableB = TableId.parse("db.exception_b");
        CreateTableEvent createA = new CreateTableEvent(tableA, INITIAL_SCHEMA);
        CreateTableEvent createB = new CreateTableEvent(tableB, INITIAL_SCHEMA);
        RecordingMetadataApplier metadataApplier = new RecordingMetadataApplier();
        SchemaCoordinator coordinator =
                createCoordinator(metadataApplier, SchemaChangeBehavior.EXCEPTION);
        coordinator.start();
        try {
            SchemaChangeResponse response =
                    requestSchemaChange(coordinator, Arrays.asList(createA, createB));
            assertThat(response.getAppliedSchemaChangeEvents()).containsExactly(createA, createB);
            assertThat(metadataApplier.appliedEvents).containsExactly(createA, createB);

            // Events are processed sequentially, matching the original per-request semantics:
            // an unacceptable event later in the batch fails after earlier events already applied.
            metadataApplier.appliedEvents.clear();
            TableId tableC = TableId.parse("db.exception_c");
            CreateTableEvent createC = new CreateTableEvent(tableC, INITIAL_SCHEMA);
            CompletableFuture<CoordinationResponse> failedResponse =
                    submitSchemaChange(
                            coordinator,
                            Arrays.asList(
                                    createC,
                                    new AddColumnEvent(
                                            tableC,
                                            Collections.singletonList(
                                                    new AddColumnEvent.ColumnWithPosition(
                                                            Column.physicalColumn(
                                                                    "extra",
                                                                    DataTypes.STRING()))))));
            assertThatThrownBy(() -> failedResponse.get(10, TimeUnit.SECONDS))
                    .isInstanceOf(ExecutionException.class)
                    .hasRootCauseInstanceOf(SchemaEvolveException.class);
            assertThat(metadataApplier.appliedEvents).containsExactly(createC);
            assertThat(latestEvolvedSchema(coordinator, tableC)).isEqualTo(INITIAL_SCHEMA);
        } finally {
            coordinator.close();
        }
    }

    @Test
    void batchSchemaChangeRequestWithManyToOneRoutingMergesSchemas() throws Exception {
        TableId tableA = TableId.parse("db.merge_a");
        TableId tableB = TableId.parse("db.merge_b");
        TableId merged = TableId.parse("db.merged");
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
                        new RouteRule("db.merge_a", "db.merged"),
                        new RouteRule("db.merge_b", "db.merged"));
        CreateTableEvent createA = new CreateTableEvent(tableA, schemaA);
        CreateTableEvent createB = new CreateTableEvent(tableB, schemaB);
        RecordingMetadataApplier metadataApplier = new RecordingMetadataApplier();
        SchemaCoordinator coordinator =
                createCoordinator(metadataApplier, SchemaChangeBehavior.EVOLVE, routingRules);
        coordinator.start();
        try {
            SchemaChangeResponse response =
                    requestSchemaChange(coordinator, Arrays.asList(createA, createB));

            CreateTableEvent expectedCreate = new CreateTableEvent(merged, schemaA);
            AddColumnEvent expectedAddColumn =
                    new AddColumnEvent(
                            merged,
                            Collections.singletonList(
                                    new AddColumnEvent.ColumnWithPosition(
                                            Column.physicalColumn("extra", DataTypes.STRING()),
                                            AddColumnEvent.ColumnPosition.AFTER,
                                            "name")));
            assertThat(response.getAppliedSchemaChangeEvents())
                    .containsExactly(expectedCreate, expectedAddColumn);
            assertThat(metadataApplier.appliedEvents)
                    .containsExactly(expectedCreate, expectedAddColumn);
            assertThat(response.getEvolvedSchemas()).containsEntry(merged, schemaB);
            assertThat(latestOriginalSchema(coordinator, tableA)).isEqualTo(schemaA);
            assertThat(latestOriginalSchema(coordinator, tableB)).isEqualTo(schemaB);
            assertThat(latestEvolvedSchema(coordinator, merged)).isEqualTo(schemaB);
        } finally {
            coordinator.close();
        }
    }

    private static SchemaCoordinator createCoordinator(
            MetadataApplier metadataApplier, SchemaChangeBehavior behavior) {
        return createCoordinator(metadataApplier, behavior, Collections.emptyList());
    }

    private static SchemaCoordinator createCoordinator(
            MetadataApplier metadataApplier,
            SchemaChangeBehavior behavior,
            List<RouteRule> routingRules) {
        return new SchemaCoordinator(
                "regular-schema-coordinator",
                new MockedOperatorCoordinatorContext(
                        new OperatorID(), Thread.currentThread().getContextClassLoader()),
                Executors.newSingleThreadExecutor(),
                metadataApplier,
                routingRules,
                RouteMode.ALL_MATCH,
                behavior,
                Duration.ofSeconds(10));
    }

    private static Schema latestOriginalSchema(SchemaCoordinator coordinator, TableId tableId)
            throws Exception {
        GetOriginalSchemaResponse response =
                (GetOriginalSchemaResponse)
                        unwrap(
                                coordinator
                                        .handleCoordinationRequest(
                                                new GetOriginalSchemaRequest(
                                                        tableId,
                                                        GetOriginalSchemaRequest
                                                                .LATEST_SCHEMA_VERSION))
                                        .get(10, TimeUnit.SECONDS));
        return response.getSchema().orElse(null);
    }

    private static Schema latestEvolvedSchema(SchemaCoordinator coordinator, TableId tableId)
            throws Exception {
        GetEvolvedSchemaResponse response =
                (GetEvolvedSchemaResponse)
                        unwrap(
                                coordinator
                                        .handleCoordinationRequest(
                                                new GetEvolvedSchemaRequest(
                                                        tableId,
                                                        GetEvolvedSchemaRequest
                                                                .LATEST_SCHEMA_VERSION))
                                        .get(10, TimeUnit.SECONDS));
        return response.getSchema().orElse(null);
    }

    private static final class RecordingMetadataApplier implements MetadataApplier {
        private final List<SchemaChangeEvent> appliedEvents = new ArrayList<>();

        @Override
        public void applySchemaChange(SchemaChangeEvent schemaChangeEvent) {
            appliedEvents.add(schemaChangeEvent);
        }
    }

    private static final class UnsupportedExpansionMetadataApplier implements MetadataApplier {
        @Override
        public void applySchemaChange(SchemaChangeEvent schemaChangeEvent) {}
    }

    private static final class ExpandingMetadataApplier
            implements MetadataApplier, ExistingTableSchemaExpansionSupport {
        private final Schema targetSchema;
        private final boolean recordAppliedEvents;
        private final java.util.List<SchemaChangeEvent> appliedEvents = new java.util.ArrayList<>();

        private ExpandingMetadataApplier(Schema targetSchema, boolean recordAppliedEvents) {
            this.targetSchema = targetSchema;
            this.recordAppliedEvents = recordAppliedEvents;
        }

        @Override
        public void applySchemaChange(SchemaChangeEvent schemaChangeEvent) {
            if (recordAppliedEvents) {
                appliedEvents.add(schemaChangeEvent);
            }
        }

        @Override
        public Optional<ExistingTableSchemaExpansionSupport>
                getExistingTableSchemaExpansionSupport() {
            return Optional.of(this);
        }

        @Override
        public Optional<Schema> getExistingTableSchema(TableId tableId) {
            return Optional.ofNullable(targetSchema);
        }

        @Override
        public DataType normalizeToTargetDataType(
                TableId tableId,
                String columnName,
                DataType pipelineDataType,
                Schema existingTargetSchema) {
            return pipelineDataType;
        }

        @Override
        public boolean isColumnNameCaseSensitive() {
            return true;
        }
    }

    private static byte[] checkpoint(SchemaCoordinator coordinator) throws Exception {
        CompletableFuture<byte[]> checkpoint = new CompletableFuture<>();
        coordinator.checkpointCoordinator(1L, checkpoint);
        return checkpoint.get(10, TimeUnit.SECONDS);
    }

    private static SchemaChangeResponse requestSchemaChange(
            SchemaCoordinator coordinator, SchemaChangeEvent event) throws Exception {
        return unwrap(submitSchemaChange(coordinator, event).get(10, TimeUnit.SECONDS));
    }

    private static SchemaChangeResponse requestSchemaChange(
            SchemaCoordinator coordinator, List<? extends SchemaChangeEvent> events)
            throws Exception {
        return unwrap(submitSchemaChange(coordinator, events).get(10, TimeUnit.SECONDS));
    }

    private static CompletableFuture<CoordinationResponse> submitSchemaChange(
            SchemaCoordinator coordinator, SchemaChangeEvent event) {
        CompletableFuture<CoordinationResponse> response =
                coordinator.handleCoordinationRequest(
                        new SchemaChangeRequest(Collections.singletonList(event), 0));
        coordinator.handleEventFromOperator(0, 0, new FlushSuccessEvent(0, 0));
        return response;
    }

    private static CompletableFuture<CoordinationResponse> submitSchemaChange(
            SchemaCoordinator coordinator, List<? extends SchemaChangeEvent> events) {
        CompletableFuture<CoordinationResponse> response =
                coordinator.handleCoordinationRequest(new SchemaChangeRequest(events, 0));
        coordinator.handleEventFromOperator(0, 0, new FlushSuccessEvent(0, 0));
        return response;
    }

    private static final class FailOnceMetadataApplier implements MetadataApplier {
        private final AtomicBoolean failNextAdd = new AtomicBoolean(true);
        private final CountDownLatch failedAdd = new CountDownLatch(1);

        @Override
        public void applySchemaChange(SchemaChangeEvent schemaChangeEvent) {
            if (schemaChangeEvent instanceof AddColumnEvent
                    && failNextAdd.compareAndSet(true, false)) {
                failedAdd.countDown();
                throw new SchemaEvolveException(schemaChangeEvent, "Injected metadata failure");
            }
        }
    }
}
