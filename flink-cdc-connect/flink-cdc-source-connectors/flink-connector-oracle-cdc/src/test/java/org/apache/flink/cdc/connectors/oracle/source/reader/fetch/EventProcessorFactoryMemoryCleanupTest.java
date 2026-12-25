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

package org.apache.flink.cdc.connectors.oracle.source.reader.fetch;

import org.apache.flink.cdc.connectors.base.WatermarkDispatcher;
import org.apache.flink.cdc.connectors.base.source.meta.split.StreamSplit;
import org.apache.flink.cdc.connectors.oracle.source.meta.offset.RedoLogOffset;

import io.debezium.connector.oracle.CommitScn;
import io.debezium.connector.oracle.OracleConnection;
import io.debezium.connector.oracle.OracleConnectorConfig;
import io.debezium.connector.oracle.OracleDatabaseSchema;
import io.debezium.connector.oracle.OracleOffsetContext;
import io.debezium.connector.oracle.OraclePartition;
import io.debezium.connector.oracle.OracleStreamingChangeEventSourceMetrics;
import io.debezium.connector.oracle.Scn;
import io.debezium.connector.oracle.logminer.events.EventType;
import io.debezium.connector.oracle.logminer.events.LogMinerEventRow;
import io.debezium.connector.oracle.logminer.processor.memory.MemoryTransaction;
import io.debezium.pipeline.ErrorHandler;
import io.debezium.pipeline.EventDispatcher;
import io.debezium.relational.Column;
import io.debezium.relational.Table;
import io.debezium.relational.TableId;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.Answers;

import java.sql.ResultSet;
import java.sql.Timestamp;
import java.sql.Types;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.Calendar;
import java.util.Collections;
import java.util.HashMap;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

/**
 * Replays LogMiner rows through the CDC memory buffer, including parsing and commit deduplication.
 */
class EventProcessorFactoryMemoryCleanupTest {
    private static final String FULL = "43010d00afc81400";
    private static final String SHORT = "43010d00ffffffff";
    private static final String OTHER = "44010d00afc81400";
    private static final TableId TABLE = new TableId("DB", "S", "T");

    private final OracleConnectorConfig config = mock(OracleConnectorConfig.class);
    private final OracleConnection connection =
            mock(OracleConnection.class, Answers.RETURNS_DEEP_STUBS);
    private final OraclePartition partition = mock(OraclePartition.class);
    private final OracleOffsetContext offset = mock(OracleOffsetContext.class);
    private final OracleStreamingChangeEventSourceMetrics metrics =
            mock(OracleStreamingChangeEventSourceMetrics.class);
    private final OracleDatabaseSchema schema = mock(OracleDatabaseSchema.class);
    private final StreamSplit split = mock(StreamSplit.class);

    @SuppressWarnings("unchecked")
    private final EventDispatcher<OraclePartition, TableId> dispatcher =
            mock(EventDispatcher.class);

    private Processor processor;

    @BeforeEach
    void setUp() {
        when(config.getLogMiningUsernameExcludes()).thenReturn(Collections.emptySet());
        when(metrics.getDatabaseOffset()).thenReturn(ZoneOffset.UTC);
        when(offset.getSnapshotScn()).thenReturn(Scn.NULL);
        when(offset.getCommitScn()).thenReturn(CommitScn.valueOf(90L));
        when(split.getEndingOffset()).thenReturn(RedoLogOffset.NO_STOPPING_OFFSET);
        when(schema.tableFor(TABLE))
                .thenReturn(
                        Table.editor()
                                .tableId(TABLE)
                                .addColumn(
                                        Column.editor()
                                                .name("ID")
                                                .jdbcType(Types.INTEGER)
                                                .position(1)
                                                .create())
                                .create());
        processor = new Processor();
    }

    @Test
    void undoAloneDoesNotEndATransactionOrRemoveOtherStarts() throws Exception {
        process(EventType.START, 95, OTHER);
        startAndUndo();

        assertThat(processor.transactions()).containsOnlyKeys(FULL, OTHER);
        MemoryTransaction transaction = processor.transactions().get(FULL);
        assertThat(transaction.getStartScn()).isEqualTo(Scn.valueOf(100));
        assertThat(transaction.getEvents()).isEmpty();
        verifyNoInteractions(connection);
    }

    @Test
    void delayedReplayDispatchesShortenedDmlAfterPartialRollback() throws Exception {
        startAndUndo();
        process(EventType.INSERT, 130, SHORT, "2");
        process(EventType.COMMIT, 140, FULL);

        verify(dispatcher).dispatchDataChangeEvent(eq(partition), eq(TABLE), any());
        verify(offset).setTransactionId(FULL);
        verify(offset).setEventScn(Scn.valueOf(130));
        assertThat(processor.transactions()).isEmpty();
        assertThat(offset.getCommitScn().getMaxCommittedScn()).isEqualTo(Scn.valueOf(140));
    }

    @Test
    void shortenedCommitRecordsTheFullIdAndReplayDoesNotDuplicateIt() throws Exception {
        process(EventType.START, 100, FULL);
        process(EventType.INSERT, 110, FULL, "1");
        process(EventType.COMMIT, 120, SHORT);
        assertThat(offset.getCommitScn().getRedoThreadCommitScn(1).getTxIds())
                .containsExactly(FULL);

        restore();
        process(EventType.START, 100, FULL);
        process(EventType.INSERT, 110, FULL, "1");
        process(EventType.COMMIT, 120, FULL);

        verify(dispatcher).dispatchDataChangeEvent(eq(partition), eq(TABLE), any());
        assertThat(processor.transactions()).isEmpty();
    }

    @Test
    void missingCommitMustNotSuppressTheFirstDispatchAfterRecovery() throws Exception {
        process(EventType.START, 95, OTHER);
        process(EventType.INSERT, 110, SHORT, "1");
        process(EventType.COMMIT, 120, FULL);
        verify(dispatcher, never()).dispatchDataChangeEvent(any(), any(), any());

        restore();
        process(EventType.START, 95, OTHER);
        process(EventType.START, 100, FULL);
        process(EventType.INSERT, 110, FULL, "1");
        process(EventType.COMMIT, 120, FULL);

        verify(dispatcher).dispatchDataChangeEvent(eq(partition), eq(TABLE), any());
        assertThat(processor.transactions()).containsOnlyKeys(OTHER);
    }

    @Test
    void shortenedRollbackFinalizesAnEmptiedTransactionInLobMode() throws Exception {
        when(config.isLobEnabled()).thenReturn(true);
        startAndUndo();
        process(EventType.ROLLBACK, 130, SHORT);

        assertThat(processor.transactions()).isEmpty();
        verify(metrics).incrementRolledBackTransactions();
        verify(metrics).addRolledBackTransactionId(FULL);
        process(EventType.START, 100, FULL);
        assertThat(processor.transactions()).isEmpty();
        verifyNoInteractions(dispatcher);
    }

    @Test
    void earlierUndoMustNotRemoveARowFromALaterTransactionInTheSameSlot() throws Exception {
        process(EventType.START, 120, FULL);
        process(EventType.INSERT, 130, FULL, "1");
        process(EventType.DELETE, 110, SHORT, "1");
        process(EventType.COMMIT, 140, FULL);

        verify(dispatcher).dispatchDataChangeEvent(eq(partition), eq(TABLE), any());
    }

    @Test
    void undoStillWorksWhenOnlyTheShortKeyIsKnown() throws Exception {
        process(EventType.INSERT, 110, SHORT, "1");
        process(EventType.DELETE, 120, SHORT, "1");

        assertThat(processor.transactions().get(SHORT).getEvents()).isEmpty();
        process(EventType.ROLLBACK, 130, SHORT);
        assertThat(processor.transactions()).isEmpty();
    }

    @Test
    void undoKeepsOtherRowsForCommit() throws Exception {
        process(EventType.START, 100, FULL);
        process(EventType.INSERT, 110, FULL, "1");
        process(EventType.INSERT, 115, FULL, "2");
        process(EventType.DELETE, 120, SHORT, "2");
        process(EventType.COMMIT, 130, SHORT);

        verify(offset).setEventScn(Scn.valueOf(110));
        verify(dispatcher).dispatchDataChangeEvent(eq(partition), eq(TABLE), any());
    }

    private void startAndUndo() throws Exception {
        process(EventType.START, 100, FULL);
        process(EventType.INSERT, 110, FULL, "1");
        process(EventType.DELETE, 120, SHORT, "1");
    }

    private void restore() {
        Map<String, Object> saved = offset.getCommitScn().store(new HashMap<>());
        when(offset.getCommitScn()).thenReturn(CommitScn.load(saved));
        processor = new Processor();
    }

    private void process(EventType type, long scn, String xid) throws Exception {
        process(type, scn, xid, null);
    }

    private void process(EventType type, long scn, String xid, String rowId) throws Exception {
        ResultSet rs = mock(ResultSet.class);
        when(rs.getString(1)).thenReturn(Long.toString(scn));
        when(rs.getInt(3)).thenReturn(type.getValue());
        when(rs.getTimestamp(eq(4), any(Calendar.class))).thenReturn(Timestamp.from(Instant.EPOCH));
        when(rs.getString(5)).thenReturn(xid);
        when(rs.getString(10)).thenReturn("USER1");
        when(rs.getInt(17)).thenReturn(1);
        if (rowId != null) {
            boolean undo = type == EventType.DELETE;
            when(rs.getString(2))
                    .thenReturn(
                            undo
                                    ? "delete from \"S\".\"T\" where \"ID\" = " + rowId + ";"
                                    : "insert into \"S\".\"T\"(\"ID\") values (" + rowId + ");");
            when(rs.getString(7)).thenReturn(TABLE.table());
            when(rs.getString(8)).thenReturn(TABLE.schema());
            when(rs.getString(11)).thenReturn(rowId);
            when(rs.getInt(12)).thenReturn(undo ? 1 : 0);
        }
        processor.processRow(partition, LogMinerEventRow.fromResultSet(rs, TABLE.catalog(), false));
    }

    private class Processor extends EventProcessorFactory.CDCMemoryLogMinerEventProcessor {
        Processor() {
            super(
                    () -> true,
                    config,
                    connection,
                    dispatcher,
                    mock(WatermarkDispatcher.class),
                    partition,
                    offset,
                    schema,
                    metrics,
                    mock(ErrorHandler.class),
                    split);
        }

        Map<String, MemoryTransaction> transactions() {
            return getTransactionCache();
        }
    }
}
