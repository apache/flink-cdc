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

import org.junit.jupiter.api.Test;

import javax.annotation.Nullable;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Optional;
import java.util.Set;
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
    private static final TableId REMOVED_TABLE_ID = TableId.parse("db.removed");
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
    void restoreDropsSchemaStateOfTablesNoLongerCaptured() throws Exception {
        RecordingMetadataApplier metadataApplier = new RecordingMetadataApplier();
        SchemaCoordinator original = newCoordinator(metadataApplier, Collections.emptyList(), null);
        original.start();
        byte[] checkpoint;
        try {
            requestSchemaChange(original, new CreateTableEvent(TABLE_ID, INITIAL_SCHEMA));
            requestSchemaChange(original, new CreateTableEvent(REMOVED_TABLE_ID, INITIAL_SCHEMA));
            checkpoint = checkpoint(original);
        } finally {
            original.close();
        }

        SchemaCoordinator restored =
                newCoordinator(
                        metadataApplier, Collections.emptyList(), Collections.singleton(TABLE_ID));
        try {
            restored.start();
            restored.resetToCheckpoint(1L, checkpoint);

            assertThat(getOriginalSchema(restored, TABLE_ID)).contains(INITIAL_SCHEMA);
            assertThat(getOriginalSchema(restored, REMOVED_TABLE_ID)).isEmpty();

            // The table is handled as a new one instead of a redundant snapshot duplicate.
            CreateTableEvent recreateRemovedTable =
                    new CreateTableEvent(REMOVED_TABLE_ID, INITIAL_SCHEMA);
            SchemaChangeResponse response = requestSchemaChange(restored, recreateRemovedTable);
            assertThat(response.getAppliedSchemaChangeEvents())
                    .containsExactly(recreateRemovedTable);
            assertThat(metadataApplier.appliedEvents).contains(recreateRemovedTable);
        } finally {
            restored.close();
        }
    }

    @Test
    void restoreKeepsSinkTableSharedByCapturedAndUncapturedTables() throws Exception {
        TableId tableA = TableId.parse("db.a");
        TableId tableB = TableId.parse("db.b");
        TableId sinkShared = TableId.parse("sink.shared");
        TableId sinkRemoved = TableId.parse("sink.removed");
        List<RouteRule> routes =
                Arrays.asList(
                        new RouteRule(tableA.identifier(), sinkShared.identifier(), null),
                        new RouteRule(tableB.identifier(), sinkShared.identifier(), null),
                        new RouteRule(
                                REMOVED_TABLE_ID.identifier(), sinkRemoved.identifier(), null));

        RecordingMetadataApplier metadataApplier = new RecordingMetadataApplier();
        SchemaCoordinator original = newCoordinator(metadataApplier, routes, null);
        original.start();
        byte[] checkpoint;
        try {
            requestSchemaChange(original, new CreateTableEvent(tableA, INITIAL_SCHEMA));
            requestSchemaChange(original, new CreateTableEvent(tableB, INITIAL_SCHEMA));
            requestSchemaChange(original, new CreateTableEvent(REMOVED_TABLE_ID, INITIAL_SCHEMA));
            checkpoint = checkpoint(original);
        } finally {
            original.close();
        }

        SchemaCoordinator restored =
                newCoordinator(metadataApplier, routes, Collections.singleton(tableA));
        try {
            restored.start();
            restored.resetToCheckpoint(1L, checkpoint);

            // Still fed by the captured table A, so its evolved schema must survive.
            assertThat(getEvolvedSchema(restored, sinkShared)).isPresent();
            assertThat(getOriginalSchema(restored, tableB)).isEmpty();
            assertThat(getEvolvedSchema(restored, sinkRemoved)).isEmpty();
        } finally {
            restored.close();
        }
    }

    @Test
    void restoreKeepsSchemaStateWithoutCapturedTables() throws Exception {
        RecordingMetadataApplier metadataApplier = new RecordingMetadataApplier();
        SchemaCoordinator original = newCoordinator(metadataApplier, Collections.emptyList(), null);
        original.start();
        byte[] checkpoint;
        try {
            requestSchemaChange(original, new CreateTableEvent(REMOVED_TABLE_ID, INITIAL_SCHEMA));
            checkpoint = checkpoint(original);
        } finally {
            original.close();
        }

        // A data source that cannot tell its captured tables leaves the state untouched.
        SchemaCoordinator restored = newCoordinator(metadataApplier, Collections.emptyList(), null);
        try {
            restored.start();
            restored.resetToCheckpoint(1L, checkpoint);
            assertThat(getOriginalSchema(restored, REMOVED_TABLE_ID)).contains(INITIAL_SCHEMA);
        } finally {
            restored.close();
        }

        // A data source that claims to capture nothing is unexpected, so keep the state as well.
        SchemaCoordinator restoredWithEmptySet =
                newCoordinator(metadataApplier, Collections.emptyList(), Collections.emptySet());
        try {
            restoredWithEmptySet.start();
            restoredWithEmptySet.resetToCheckpoint(1L, checkpoint);
            assertThat(getOriginalSchema(restoredWithEmptySet, REMOVED_TABLE_ID))
                    .contains(INITIAL_SCHEMA);
        } finally {
            restoredWithEmptySet.close();
        }
    }

    @Test
    void operatorFactoryHandsCapturedTablesToCoordinator() throws Exception {
        RecordingMetadataApplier metadataApplier = new RecordingMetadataApplier();
        SchemaCoordinator original = newCoordinator(metadataApplier, Collections.emptyList(), null);
        original.start();
        byte[] checkpoint;
        try {
            requestSchemaChange(original, new CreateTableEvent(TABLE_ID, INITIAL_SCHEMA));
            requestSchemaChange(original, new CreateTableEvent(REMOVED_TABLE_ID, INITIAL_SCHEMA));
            checkpoint = checkpoint(original);
        } finally {
            original.close();
        }

        SchemaOperatorFactory operatorFactory =
                new SchemaOperatorFactory(
                        metadataApplier,
                        Collections.emptyList(),
                        RouteMode.ALL_MATCH,
                        Duration.ofSeconds(10),
                        SchemaChangeBehavior.EVOLVE,
                        ExistingTableSchemaExpansionMode.DISABLED,
                        "UTC",
                        Collections.singleton(TABLE_ID));
        SchemaCoordinator coordinator =
                (SchemaCoordinator)
                        operatorFactory
                                .getCoordinatorProvider(
                                        "regular-schema-coordinator", new OperatorID())
                                .create(
                                        new MockedOperatorCoordinatorContext(
                                                new OperatorID(),
                                                Thread.currentThread().getContextClassLoader()));
        try {
            coordinator.start();
            coordinator.resetToCheckpoint(1L, checkpoint);
            assertThat(getOriginalSchema(coordinator, REMOVED_TABLE_ID)).isEmpty();
            assertThat(getOriginalSchema(coordinator, TABLE_ID)).contains(INITIAL_SCHEMA);
        } finally {
            coordinator.close();
        }
    }

    private static SchemaCoordinator newCoordinator(
            MetadataApplier metadataApplier,
            List<RouteRule> routes,
            @Nullable Set<TableId> capturedTables) {
        return new SchemaCoordinator(
                "regular-schema-coordinator",
                new MockedOperatorCoordinatorContext(
                        new OperatorID(), Thread.currentThread().getContextClassLoader()),
                Executors.newSingleThreadExecutor(),
                metadataApplier,
                routes,
                RouteMode.ALL_MATCH,
                SchemaChangeBehavior.EVOLVE,
                ExistingTableSchemaExpansionMode.DISABLED,
                Duration.ofSeconds(10),
                capturedTables);
    }

    private static Optional<Schema> getOriginalSchema(
            SchemaCoordinator coordinator, TableId tableId) throws Exception {
        GetOriginalSchemaResponse response =
                unwrap(
                        coordinator
                                .handleCoordinationRequest(
                                        GetOriginalSchemaRequest.ofLatestSchema(tableId))
                                .get(10, TimeUnit.SECONDS));
        return response.getSchema();
    }

    private static Optional<Schema> getEvolvedSchema(SchemaCoordinator coordinator, TableId tableId)
            throws Exception {
        GetEvolvedSchemaResponse response =
                unwrap(
                        coordinator
                                .handleCoordinationRequest(
                                        GetEvolvedSchemaRequest.ofLatestSchema(tableId))
                                .get(10, TimeUnit.SECONDS));
        return response.getSchema();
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

    private static CompletableFuture<CoordinationResponse> submitSchemaChange(
            SchemaCoordinator coordinator, SchemaChangeEvent event) {
        CompletableFuture<CoordinationResponse> response =
                coordinator.handleCoordinationRequest(new SchemaChangeRequest(TABLE_ID, event, 0));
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
