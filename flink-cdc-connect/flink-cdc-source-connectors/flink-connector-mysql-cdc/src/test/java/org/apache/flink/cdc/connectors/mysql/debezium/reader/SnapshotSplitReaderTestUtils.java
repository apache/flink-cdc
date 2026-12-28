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

import java.time.Duration;
import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;

import static org.awaitility.Awaitility.await;

/** Helpers for consuming successive snapshot splits without skipping a busy reader. */
final class SnapshotSplitReaderTestUtils {
    private SnapshotSplitReaderTestUtils() {}

    static List<SourceRecord> readSnapshotSplits(
            SnapshotSplitReader reader, List<? extends MySqlSplit> splits, int splitCount)
            throws InterruptedException {
        List<SourceRecord> records = new ArrayList<>();
        for (int i = 0; i < splitCount; i++) {
            // BINLOG_END can be consumed before the worker finishes its cleanup.
            await("previous snapshot split reader finishes")
                    .atMost(Duration.ofSeconds(30))
                    .until(reader::isFinished);
            reader.submitSplit(splits.get(i));
            Iterator<SourceRecords> batch;
            while ((batch = reader.pollSplitRecords()) != null) {
                while (batch.hasNext()) {
                    records.addAll(batch.next().getSourceRecordList());
                }
            }
        }
        return records;
    }
}
