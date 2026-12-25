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

package org.apache.flink.cdc.connectors.base.source.enumerator;

import org.apache.flink.api.connector.source.Boundedness;
import org.apache.flink.api.connector.source.ReaderInfo;
import org.apache.flink.api.connector.source.SplitEnumeratorContext;
import org.apache.flink.cdc.connectors.base.config.SourceConfig;
import org.apache.flink.cdc.connectors.base.dialect.DataSourceDialect;
import org.apache.flink.cdc.connectors.base.options.StartupOptions;
import org.apache.flink.cdc.connectors.base.source.assigner.AssignerStatus;
import org.apache.flink.cdc.connectors.base.source.assigner.HybridSplitAssigner;
import org.apache.flink.cdc.connectors.base.source.assigner.splitter.ChunkSplitter;
import org.apache.flink.cdc.connectors.base.source.assigner.state.ChunkSplitterState;
import org.apache.flink.cdc.connectors.base.source.assigner.state.HybridPendingSplitsState;
import org.apache.flink.cdc.connectors.base.source.assigner.state.SnapshotPendingSplitsState;
import org.apache.flink.cdc.connectors.base.source.meta.events.FinishedSnapshotSplitsReportEvent;
import org.apache.flink.cdc.connectors.base.source.meta.events.StreamSplitAssignedEvent;
import org.apache.flink.cdc.connectors.base.source.meta.events.StreamSplitUpdateAckEvent;
import org.apache.flink.cdc.connectors.base.source.meta.events.StreamSplitUpdateRequestEvent;
import org.apache.flink.cdc.connectors.base.source.meta.offset.Offset;
import org.apache.flink.cdc.connectors.base.source.meta.offset.OffsetFactory;
import org.apache.flink.cdc.connectors.base.source.meta.split.SchemalessSnapshotSplit;
import org.apache.flink.cdc.connectors.base.source.meta.split.SnapshotSplit;
import org.apache.flink.cdc.connectors.base.source.meta.split.SourceSplitBase;
import org.apache.flink.metrics.groups.UnregisteredMetricsGroup;
import org.apache.flink.table.types.logical.IntType;
import org.apache.flink.table.types.logical.RowType;

import io.debezium.relational.TableId;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.ArgumentCaptor;

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashMap;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/** Tests for {@link IncrementalSourceEnumerator}. */
class IncrementalSourceEnumeratorTest {

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    @SuppressWarnings("unchecked")
    void testStreamSplitUpdateRequestedAgainAfterSnapshotRollback(boolean streamReaderKnown)
            throws Exception {
        TableId tableId = new TableId("catalog", "public", "new_table");
        SnapshotSplit split =
                new SnapshotSplit(
                        tableId, 0, RowType.of(new IntType()), null, null, null, new HashMap<>());
        SnapshotPendingSplitsState snapshotState =
                new SnapshotPendingSplitsState(
                        new ArrayList<>(),
                        new ArrayList<SchemalessSnapshotSplit>(
                                Collections.singletonList(split.toSchemalessSnapshotSplit())),
                        new LinkedHashMap<>(),
                        new HashMap<>(),
                        new HashMap<>(),
                        AssignerStatus.NEWLY_ADDED_ASSIGNING,
                        new ArrayList<>(),
                        false,
                        true,
                        new HashMap<>(),
                        ChunkSplitterState.NO_SPLITTING_TABLE_STATE);
        SourceConfig config = mock(SourceConfig.class);
        when(config.isScanNewlyAddedTableEnabled()).thenReturn(true);
        when(config.getStartupOptions()).thenReturn(StartupOptions.initial());
        DataSourceDialect<SourceConfig> dialect = mock(DataSourceDialect.class);
        when(dialect.createChunkSplitter(any(), any())).thenReturn(mock(ChunkSplitter.class));

        SplitEnumeratorContext<SourceSplitBase> context = mock(SplitEnumeratorContext.class);
        when(context.currentParallelism()).thenReturn(1);
        when(context.metricGroup())
                .thenReturn(UnregisteredMetricsGroup.createSplitEnumeratorMetricGroup());
        when(context.registeredReaders())
                .thenReturn(Collections.singletonMap(0, new ReaderInfo(0, "localhost")));

        // Restore a checkpoint with the stream split assigned and a new snapshot split pending.
        HybridSplitAssigner<SourceConfig> assigner =
                new HybridSplitAssigner<>(
                        config,
                        1,
                        new HybridPendingSplitsState(snapshotState, true),
                        dialect,
                        mock(OffsetFactory.class),
                        context);
        try (IncrementalSourceEnumerator enumerator =
                new IncrementalSourceEnumerator(
                        context, config, assigner, Boundedness.CONTINUOUS_UNBOUNDED)) {
            enumerator.start();
            enumerator.addReader(0);
            if (streamReaderKnown) {
                enumerator.handleSourceEvent(0, new StreamSplitAssignedEvent());
            }
            enumerator.handleSplitRequest(0, "localhost");

            ArgumentCaptor<SourceSplitBase> assigned =
                    ArgumentCaptor.forClass(SourceSplitBase.class);
            verify(context).assignSplit(assigned.capture(), eq(0));
            SourceSplitBase firstAssignment = assigned.getValue();
            assertThat(firstAssignment.splitId()).isEqualTo(split.splitId());

            enumerator.handleSourceEvent(
                    0,
                    new FinishedSnapshotSplitsReportEvent(
                            Collections.singletonMap(split.splitId(), mock(Offset.class))));
            assertThat(assigner.getAssignerStatus())
                    .isEqualTo(AssignerStatus.NEWLY_ADDED_ASSIGNING_SNAPSHOT_FINISHED);
            verify(context)
                    .sendEventToSourceReader(eq(0), any(StreamSplitUpdateRequestEvent.class));

            // Regular synchronization must not duplicate the outstanding request.
            enumerator.syncWithReaders(new int[] {0}, null);
            verify(context)
                    .sendEventToSourceReader(eq(0), any(StreamSplitUpdateRequestEvent.class));

            // Reset before the update ACK. The checkpoint-covered stream split is not returned.
            enumerator.addSplitsBack(Collections.singletonList(firstAssignment), 0);
            assertThat(assigner.getAssignerStatus())
                    .isEqualTo(AssignerStatus.NEWLY_ADDED_ASSIGNING);
            enumerator.addReader(0);
            enumerator.handleSourceEvent(0, new StreamSplitAssignedEvent());
            enumerator.handleSplitRequest(0, "localhost");
            verify(context, times(2)).assignSplit(assigned.capture(), eq(0));
            assertThat(assigned.getValue().splitId()).isEqualTo(split.splitId());
            verify(context)
                    .sendEventToSourceReader(eq(0), any(StreamSplitUpdateRequestEvent.class));

            enumerator.handleSourceEvent(
                    0,
                    new FinishedSnapshotSplitsReportEvent(
                            Collections.singletonMap(split.splitId(), mock(Offset.class))));
            verify(context, times(2))
                    .sendEventToSourceReader(eq(0), any(StreamSplitUpdateRequestEvent.class));
            enumerator.syncWithReaders(new int[] {0}, null);
            verify(context, times(2))
                    .sendEventToSourceReader(eq(0), any(StreamSplitUpdateRequestEvent.class));
            enumerator.handleSourceEvent(0, new StreamSplitUpdateAckEvent());
            assertThat(assigner.getAssignerStatus())
                    .isEqualTo(AssignerStatus.NEWLY_ADDED_ASSIGNING_FINISHED);
        }
    }
}
