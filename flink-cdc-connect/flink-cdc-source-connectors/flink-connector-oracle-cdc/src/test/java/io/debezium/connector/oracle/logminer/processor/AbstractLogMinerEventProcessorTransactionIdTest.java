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

package io.debezium.connector.oracle.logminer.processor;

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
import io.debezium.connector.oracle.logminer.processor.memory.MemoryLogMinerEventProcessor;
import io.debezium.connector.oracle.logminer.processor.memory.MemoryTransaction;
import io.debezium.pipeline.EventDispatcher;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.sql.ResultSet;
import java.util.Collections;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/** Tests XID resolution before snapshot filtering and LogMiner row dispatch. */
class AbstractLogMinerEventProcessorTransactionIdTest {
    private static final String FULL = "43010d00afc81400";
    private static final String SHORT = "43010d00ffffffff";
    private static final String NEXT = "43010d00bfc81400";
    private static final String OTHER = "44010d00afc81400";

    private final OraclePartition partition = mock(OraclePartition.class);
    private final OracleOffsetContext offset = mock(OracleOffsetContext.class);
    private final OracleStreamingChangeEventSourceMetrics metrics =
            mock(OracleStreamingChangeEventSourceMetrics.class);
    private AbstractLogMinerEventProcessor<MemoryTransaction> processor;
    private Map<String, MemoryTransaction> cache;

    @BeforeEach
    @SuppressWarnings("unchecked")
    void setUp() {
        when(offset.getSnapshotScn()).thenReturn(Scn.NULL);
        when(offset.getCommitScn()).thenReturn(CommitScn.valueOf(90L));
        processor =
                new MemoryLogMinerEventProcessor(
                        () -> true,
                        mock(OracleConnectorConfig.class),
                        mock(OracleConnection.class),
                        mock(EventDispatcher.class),
                        partition,
                        offset,
                        mock(OracleDatabaseSchema.class),
                        metrics);
        cache = processor.getTransactionCache();
    }

    @Test
    void shortenedRollbackFinalizesFullTransaction() throws Exception {
        process(EventType.START, 100, FULL);
        process(EventType.ROLLBACK, 110, SHORT);

        assertThat(cache).isEmpty();
        verify(metrics).addRolledBackTransactionId(FULL);
        verify(metrics).setActiveTransactions(0L);
    }

    @Test
    void fullRollbackDoesNotMatchAnotherSequence() throws Exception {
        process(EventType.START, 100, FULL);
        process(EventType.START, 110, NEXT);
        process(EventType.ROLLBACK, 120, FULL);

        assertThat(cache).containsOnlyKeys(NEXT);
    }

    @Test
    void selectsMostRecentEligibleStartIncludingTheRowScn() throws Exception {
        process(EventType.START, 100, FULL);
        process(EventType.START, 110, NEXT);
        process(EventType.START, 110, OTHER);
        process(EventType.ROLLBACK, 110, SHORT);

        assertThat(cache).containsOnlyKeys(FULL, OTHER);
        verify(metrics).addRolledBackTransactionId(NEXT);
    }

    @Test
    void ignoresTransactionStartingAfterTheRow() throws Exception {
        process(EventType.START, 120, FULL);
        process(EventType.ROLLBACK, 110, SHORT);

        assertThat(cache).containsOnlyKeys(FULL);
    }

    @Test
    void olderShortKeyDoesNotMaskReusedSlot() throws Exception {
        process(EventType.START, 100, SHORT);
        process(EventType.START, 110, NEXT);
        process(EventType.ROLLBACK, 120, SHORT);

        assertThat(cache).containsOnlyKeys(SHORT);
        verify(metrics).addRolledBackTransactionId(NEXT);
    }

    @Test
    void shortenedStartReusesCachedTransaction() throws Exception {
        process(EventType.START, 100, FULL);
        MemoryTransaction original = cache.get(FULL);
        process(EventType.START, 100, SHORT);

        assertThat(cache).containsOnlyKeys(FULL);
        assertThat(cache.get(FULL)).isSameAs(original);
    }

    @Test
    void resolvesPendingTransactionBeforeSnapshotFilter() throws Exception {
        when(offset.getSnapshotScn()).thenReturn(Scn.valueOf(120));
        when(offset.getSnapshotPendingTransactions())
                .thenReturn(Collections.singletonMap(FULL, Scn.valueOf(100)));
        process(EventType.START, 100, FULL);
        process(EventType.ROLLBACK, 110, SHORT);

        assertThat(cache).isEmpty();
        verify(metrics).addRolledBackTransactionId(FULL);
    }

    @Test
    void missingTransactionDoesNotAdvanceCommitScn() throws Exception {
        process(EventType.COMMIT, 110, FULL);

        assertThat(offset.getCommitScn().getMaxCommittedScn()).isEqualTo(Scn.valueOf(90));
    }

    @Test
    void emptyTransactionIsFinalizedWithoutAdvancingCommitScn() throws Exception {
        process(EventType.START, 100, FULL);
        process(EventType.COMMIT, 110, SHORT);

        assertThat(cache).isEmpty();
        verify(metrics).incrementCommittedTransactions();
        assertThat(offset.getCommitScn().getMaxCommittedScn()).isEqualTo(Scn.valueOf(90));
    }

    private void process(EventType type, long scn, String xid) throws Exception {
        ResultSet rs = mock(ResultSet.class);
        when(rs.getString(1)).thenReturn(Long.toString(scn));
        when(rs.getInt(3)).thenReturn(type.getValue());
        when(rs.getString(5)).thenReturn(xid);
        when(rs.getInt(17)).thenReturn(1);
        processor.processRow(partition, LogMinerEventRow.fromResultSet(rs, "DB", false));
    }
}
