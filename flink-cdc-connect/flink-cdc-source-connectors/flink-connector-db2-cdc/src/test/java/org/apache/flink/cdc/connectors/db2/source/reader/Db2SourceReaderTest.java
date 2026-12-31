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

package org.apache.flink.cdc.connectors.db2.source.reader;

import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.api.connector.source.SourceOutput;
import org.apache.flink.cdc.connectors.base.config.JdbcSourceConfig;
import org.apache.flink.cdc.connectors.base.config.SourceConfig;
import org.apache.flink.cdc.connectors.base.source.meta.offset.Offset;
import org.apache.flink.cdc.connectors.base.source.meta.split.SourceRecords;
import org.apache.flink.cdc.connectors.base.source.meta.split.SourceSplitBase;
import org.apache.flink.cdc.connectors.base.source.meta.split.SourceSplitState;
import org.apache.flink.cdc.connectors.base.source.meta.split.StreamSplit;
import org.apache.flink.cdc.connectors.base.source.metrics.SourceReaderMetrics;
import org.apache.flink.cdc.connectors.base.source.reader.IncrementalSourceReader;
import org.apache.flink.cdc.connectors.base.source.reader.IncrementalSourceRecordEmitter;
import org.apache.flink.cdc.connectors.db2.Db2TestBase;
import org.apache.flink.cdc.connectors.db2.source.Db2SourceBuilder.Db2IncrementalSource;
import org.apache.flink.cdc.connectors.db2.source.config.Db2SourceConfig;
import org.apache.flink.cdc.connectors.db2.source.config.Db2SourceConfigFactory;
import org.apache.flink.cdc.connectors.db2.source.dialect.Db2Dialect;
import org.apache.flink.cdc.connectors.db2.source.offset.LsnFactory;
import org.apache.flink.cdc.debezium.DebeziumDeserializationSchema;
import org.apache.flink.connector.base.source.reader.RecordEmitter;
import org.apache.flink.connector.testutils.source.reader.TestingReaderContext;
import org.apache.flink.connector.testutils.source.reader.TestingReaderOutput;
import org.apache.flink.core.io.SimpleVersionedSerializer;
import org.apache.flink.util.Collector;

import io.debezium.connector.db2.SourceInfo;
import org.apache.kafka.connect.data.Struct;
import org.apache.kafka.connect.source.SourceRecord;
import org.junit.jupiter.api.Test;

import java.sql.Connection;
import java.sql.Statement;
import java.time.Duration;
import java.util.Collections;
import java.util.Iterator;
import java.util.List;

import static org.apache.flink.cdc.connectors.base.source.meta.split.StreamSplit.STREAM_SPLIT_ID;
import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;
import static org.testcontainers.containers.Db2Container.DB2_PORT;

/** Tests checkpoint recovery of the Db2 incremental source reader. */
class Db2SourceReaderTest extends Db2TestBase {

    @Test
    void testRestoreInMiddleOfTransaction() throws Exception {
        initializeDb2Table("customers", "CUSTOMERS");

        Db2SourceConfigFactory configFactory = new Db2SourceConfigFactory();
        configFactory
                .hostname(DB2_CONTAINER.getHost())
                .port(DB2_CONTAINER.getMappedPort(DB2_PORT))
                .username(DB2_CONTAINER.getUsername())
                .password(DB2_CONTAINER.getPassword())
                .databaseList(DB2_CONTAINER.getDatabaseName())
                .tableList("DB2INST1.CUSTOMERS");
        Db2SourceConfig config = configFactory.create(0);
        Db2Dialect dialect = new Db2Dialect(config);
        Offset startingOffset =
                await().atMost(Duration.ofSeconds(60))
                        .until(
                                () -> dialect.displayCurrentOffset(config),
                                offset -> !offset.getOffset().isEmpty());
        StreamSplit split =
                new StreamSplit(
                        STREAM_SPLIT_ID,
                        startingOffset,
                        new LsnFactory().createNoStoppingOffset(),
                        Collections.emptyList(),
                        dialect.discoverDataCollectionSchemas(config),
                        0,
                        false,
                        true);

        Db2IncrementalSource<SourceRecord> source = createSource(configFactory, 2);
        StreamSplit restoredSplit;
        String commitLsn;
        try (IncrementalSourceReader<SourceRecord, JdbcSourceConfig> reader =
                source.createReader(new TestingReaderContext())) {
            reader.start();
            reader.addSplits(Collections.singletonList(split));
            try (Connection connection = getJdbcConnection();
                    Statement statement = connection.createStatement()) {
                connection.setAutoCommit(false);
                for (int id = 2001; id <= 2006; id++) {
                    statement.execute("INSERT INTO DB2INST1.CUSTOMERS (ID) VALUES (" + id + ")");
                }
                connection.commit();
            }

            TestingReaderOutput<SourceRecord> output = new TestingReaderOutput<>();
            await().atMost(Duration.ofSeconds(90))
                    .untilAsserted(
                            () -> {
                                reader.pollNext(output);
                                assertThat(output.getEmittedRecords()).hasSize(2);
                            });
            List<SourceRecord> records = output.getEmittedRecords();
            assertThat(records)
                    .extracting(Db2SourceReaderTest::recordId)
                    .containsExactly(2001, 2002);
            commitLsn = records.get(1).sourceOffset().get(SourceInfo.COMMIT_LSN_KEY).toString();
            assertThat(records)
                    .allSatisfy(
                            record ->
                                    assertThat(record.sourceOffset().get(SourceInfo.COMMIT_LSN_KEY))
                                            .isEqualTo(commitLsn));

            List<SourceSplitBase> checkpoint = reader.snapshotState(1L);
            assertThat(checkpoint).hasSize(1);
            SimpleVersionedSerializer<SourceSplitBase> serializer = source.getSplitSerializer();
            restoredSplit =
                    serializer
                            .deserialize(
                                    serializer.getVersion(),
                                    serializer.serialize(checkpoint.get(0)))
                            .asStreamSplit();
            assertThat(restoredSplit.isSnapshotCompleted()).isFalse();
            assertThat(restoredSplit.getStartingOffset().getOffset())
                    .containsEntry(SourceInfo.COMMIT_LSN_KEY, commitLsn)
                    .containsEntry(
                            SourceInfo.CHANGE_LSN_KEY,
                            records.get(1).sourceOffset().get(SourceInfo.CHANGE_LSN_KEY).toString())
                    .containsEntry(
                            "event_serial_no",
                            records.get(1).sourceOffset().get("event_serial_no").toString());
        }

        Db2IncrementalSource<SourceRecord> restoredSource =
                createSource(configFactory, Integer.MAX_VALUE);
        try (IncrementalSourceReader<SourceRecord, JdbcSourceConfig> reader =
                restoredSource.createReader(new TestingReaderContext())) {
            reader.start();
            reader.addSplits(Collections.singletonList(restoredSplit));
            // A later transaction lets us detect a skipped transaction without waiting for a
            // timeout.
            executeSql("INSERT INTO DB2INST1.CUSTOMERS (ID) VALUES (2007)");
            TestingReaderOutput<SourceRecord> output = new TestingReaderOutput<>();
            await().atMost(Duration.ofSeconds(90))
                    .until(
                            () -> {
                                reader.pollNext(output);
                                return output.getEmittedRecords().stream()
                                        .anyMatch(record -> recordId(record) == 2007);
                            });

            List<SourceRecord> records = output.getEmittedRecords();
            assertThat(records)
                    .extracting(Db2SourceReaderTest::recordId)
                    .containsExactly(2003, 2004, 2005, 2006, 2007);
            assertThat(records.subList(0, 4))
                    .allSatisfy(
                            record ->
                                    assertThat(record.sourceOffset().get(SourceInfo.COMMIT_LSN_KEY))
                                            .isEqualTo(commitLsn));
            assertThat(records.get(4).sourceOffset().get(SourceInfo.COMMIT_LSN_KEY))
                    .isNotEqualTo(commitLsn);
        }
    }

    private static int recordId(SourceRecord record) {
        return ((Struct) record.value()).getStruct("after").getInt32("ID");
    }

    private static Db2IncrementalSource<SourceRecord> createSource(
            Db2SourceConfigFactory configFactory, int limit) {
        return new Db2IncrementalSource<SourceRecord>(
                configFactory,
                new ForwardDeserializer(),
                new LsnFactory(),
                new Db2Dialect(configFactory.create(0))) {
            @Override
            protected RecordEmitter<SourceRecords, SourceRecord, SourceSplitState>
                    createRecordEmitter(SourceConfig sourceConfig, SourceReaderMetrics metrics) {
                if (limit == Integer.MAX_VALUE) {
                    return super.createRecordEmitter(sourceConfig, metrics);
                }
                return new LimitedRecordEmitter(metrics, limit);
            }
        };
    }

    private static class ForwardDeserializer
            implements DebeziumDeserializationSchema<SourceRecord> {
        private static final long serialVersionUID = 1L;

        @Override
        public void deserialize(SourceRecord record, Collector<SourceRecord> out) {
            out.collect(record);
        }

        @Override
        public TypeInformation<SourceRecord> getProducedType() {
            return TypeInformation.of(SourceRecord.class);
        }
    }

    private static class LimitedRecordEmitter extends IncrementalSourceRecordEmitter<SourceRecord> {
        private final int limit;
        private int emittedRecords;

        private LimitedRecordEmitter(SourceReaderMetrics metrics, int limit) {
            super(new ForwardDeserializer(), metrics, false, new LsnFactory());
            this.limit = limit;
        }

        @Override
        public void emitRecord(
                SourceRecords records,
                SourceOutput<SourceRecord> output,
                SourceSplitState splitState)
                throws Exception {
            // Keep the checkpoint inside the transaction even if all six events arrive in one
            // batch.
            Iterator<SourceRecord> iterator = records.iterator();
            while (iterator.hasNext() && emittedRecords < limit) {
                SourceRecord record = iterator.next();
                processElement(record, output, splitState);
                if (isDataChangeRecord(record)) {
                    emittedRecords++;
                }
            }
        }
    }
}
