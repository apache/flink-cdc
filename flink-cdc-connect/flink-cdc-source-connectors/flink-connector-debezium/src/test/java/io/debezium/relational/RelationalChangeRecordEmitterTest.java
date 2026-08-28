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

package io.debezium.relational;

import io.debezium.connector.SnapshotRecord;
import io.debezium.data.Envelope;
import io.debezium.pipeline.spi.OffsetContext;
import io.debezium.pipeline.spi.Partition;
import io.debezium.pipeline.txmetadata.TransactionContext;
import io.debezium.spi.schema.DataCollectionId;
import io.debezium.util.Clock;
import org.apache.kafka.connect.data.Schema;
import org.apache.kafka.connect.data.SchemaBuilder;
import org.apache.kafka.connect.data.Struct;
import org.apache.kafka.connect.header.ConnectHeaders;
import org.junit.jupiter.api.Test;

import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Optional;

import static org.assertj.core.api.Assertions.assertThat;

class RelationalChangeRecordEmitterTest {

    private static final String ROW_ID_HEADER = "ROWID";

    @Test
    void testPrimaryKeyChangeRetainsHookHeadersOnBothRecords() throws Exception {
        Schema keySchema = SchemaBuilder.struct().field("id", Schema.INT32_SCHEMA).build();
        Schema valueSchema = SchemaBuilder.struct().field("id", Schema.INT32_SCHEMA).build();
        Schema sourceSchema = SchemaBuilder.struct().field("db", Schema.STRING_SCHEMA).build();
        Envelope envelope =
                Envelope.defineSchema()
                        .withName("test.Envelope")
                        .withRecord(valueSchema)
                        .withSource(sourceSchema)
                        .build();
        TableSchema tableSchema =
                new TableSchema(
                        new TableId("test", null, "orders"),
                        keySchema,
                        values -> new Struct(keySchema).put("id", values[0]),
                        envelope,
                        valueSchema,
                        values -> new Struct(valueSchema).put("id", values[0]));
        TestChangeRecordEmitter emitter =
                new TestChangeRecordEmitter(
                        new Object[] {1}, new Object[] {2}, new TestOffsetContext(sourceSchema));
        List<EmittedRecord> records = new ArrayList<>();

        emitter.emitChangeRecords(
                tableSchema,
                (partition, schema, operation, key, value, offset, headers) ->
                        records.add(new EmittedRecord(operation, headers)));

        assertThat(records).hasSize(2);
        assertThat(records.get(0).operation).isEqualTo(Envelope.Operation.DELETE);
        assertThat(headerKeys(records.get(0).headers))
                .containsExactly(
                        ROW_ID_HEADER, RelationalChangeRecordEmitter.PK_UPDATE_NEWKEY_FIELD);
        assertThat(records.get(1).operation).isEqualTo(Envelope.Operation.CREATE);
        assertThat(headerKeys(records.get(1).headers))
                .containsExactly(
                        ROW_ID_HEADER, RelationalChangeRecordEmitter.PK_UPDATE_OLDKEY_FIELD);
        assertThat(records.get(0).headers.lastWithName(ROW_ID_HEADER).value()).isEqualTo("rowid-1");
        assertThat(records.get(1).headers.lastWithName(ROW_ID_HEADER).value()).isEqualTo("rowid-1");
    }

    private static List<String> headerKeys(ConnectHeaders headers) {
        List<String> keys = new ArrayList<>();
        headers.forEach(header -> keys.add(header.key()));
        return keys;
    }

    private static class EmittedRecord {
        private final Envelope.Operation operation;
        private final ConnectHeaders headers;

        private EmittedRecord(Envelope.Operation operation, ConnectHeaders headers) {
            this.operation = operation;
            this.headers = headers;
        }
    }

    private static class TestChangeRecordEmitter extends RelationalChangeRecordEmitter<Partition> {
        private final Object[] oldValues;
        private final Object[] newValues;

        private TestChangeRecordEmitter(
                Object[] oldValues, Object[] newValues, OffsetContext offsetContext) {
            super(() -> Collections.emptyMap(), offsetContext, Clock.SYSTEM, null);
            this.oldValues = oldValues;
            this.newValues = newValues;
        }

        @Override
        public Envelope.Operation getOperation() {
            return Envelope.Operation.UPDATE;
        }

        @Override
        protected Object[] getOldColumnValues() {
            return oldValues;
        }

        @Override
        protected Object[] getNewColumnValues() {
            return newValues;
        }

        @Override
        public boolean skipMessagesWithoutChange() {
            return false;
        }

        @Override
        protected Optional<ConnectHeaders> getEmitConnectHeaders() {
            ConnectHeaders headers = new ConnectHeaders();
            headers.addString(ROW_ID_HEADER, "rowid-1");
            return Optional.of(headers);
        }
    }

    private static class TestOffsetContext implements OffsetContext {
        private final Schema sourceInfoSchema;

        private TestOffsetContext(Schema sourceInfoSchema) {
            this.sourceInfoSchema = sourceInfoSchema;
        }

        @Override
        public Map<String, ?> getOffset() {
            return Collections.emptyMap();
        }

        @Override
        public Schema getSourceInfoSchema() {
            return sourceInfoSchema;
        }

        @Override
        public Struct getSourceInfo() {
            return new Struct(sourceInfoSchema).put("db", "test");
        }

        @Override
        public boolean isSnapshotRunning() {
            return false;
        }

        @Override
        public void markSnapshotRecord(SnapshotRecord record) {}

        @Override
        public void preSnapshotStart() {}

        @Override
        public void preSnapshotCompletion() {}

        @Override
        public void postSnapshotCompletion() {}

        @Override
        public void event(DataCollectionId dataCollectionId, Instant timestamp) {}

        @Override
        public TransactionContext getTransactionContext() {
            return null;
        }
    }
}
