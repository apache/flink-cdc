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

package org.apache.flink.cdc.connectors.mysql.debezium.reader;

import org.apache.flink.cdc.connectors.mysql.source.split.MySqlSplit;
import org.apache.flink.cdc.connectors.mysql.source.split.SourceRecords;

import org.apache.kafka.connect.source.SourceRecord;
import org.junit.jupiter.api.Test;

import java.util.Arrays;
import java.util.Collections;
import java.util.Iterator;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/** Regression coverage for the gap between consuming BINLOG_END and worker cleanup. */
class SnapshotSplitReaderTestUtilsTest {

    @Test
    void submitsNextSplitAfterPreviousWorkerFinishes() throws Exception {
        SnapshotSplitReader reader = mock(SnapshotSplitReader.class);
        MySqlSplit first = mock(MySqlSplit.class);
        MySqlSplit second = mock(MySqlSplit.class);
        SourceRecord firstRecord = mock(SourceRecord.class);
        SourceRecord secondRecord = mock(SourceRecord.class);
        AtomicReference<Iterator<SourceRecords>> pending = new AtomicReference<>();

        when(reader.isFinished()).thenReturn(true, false, true);
        doAnswer(
                        invocation -> {
                            SourceRecord record =
                                    invocation.getArgument(0) == first ? firstRecord : secondRecord;
                            pending.set(
                                    Collections.singletonList(
                                                    SourceRecords.fromSingleRecord(record))
                                            .iterator());
                            return null;
                        })
                .when(reader)
                .submitSplit(any(MySqlSplit.class));
        when(reader.pollSplitRecords()).thenAnswer(ignored -> pending.getAndSet(null));

        assertThat(
                        SnapshotSplitReaderTestUtils.readSnapshotSplits(
                                reader, Arrays.asList(first, second), 2))
                .containsExactly(firstRecord, secondRecord);
        verify(reader).submitSplit(first);
        verify(reader).submitSplit(second);
    }
}
