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

package org.apache.flink.cdc.connectors.postgres.source;

import org.apache.flink.cdc.common.data.ArrayData;
import org.apache.flink.cdc.common.event.DataChangeEvent;
import org.apache.flink.cdc.debezium.table.DebeziumChangelogMode;

import io.debezium.data.Envelope;
import org.apache.kafka.connect.data.Schema;
import org.apache.kafka.connect.data.SchemaBuilder;
import org.apache.kafka.connect.data.Struct;
import org.apache.kafka.connect.source.SourceRecord;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.util.Arrays;
import java.util.Collections;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Tests PostgreSQL array deserialization with explicit Connect schemas. */
class PostgresArrayDeserializerTest {

    @ParameterizedTest
    @EnumSource(DebeziumChangelogMode.class)
    void testRejectsMultidimensionalArraySchema(DebeziumChangelogMode mode) {
        Schema schema =
                SchemaBuilder.array(SchemaBuilder.array(Schema.INT32_SCHEMA).build()).build();
        SourceRecord record =
                record(schema, Arrays.asList(Arrays.asList(1, 2), Arrays.asList(3, 4)));

        assertThatThrownBy(
                        () ->
                                new PostgresEventDeserializer(mode)
                                        .deserializeDataChangeRecord(record))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage(
                        "Unable to convert multidimensional array value '[[1, 2], [3, 4]]' to a flat array.");
    }

    @Test
    void testAcceptsFlatArrayWithNullElements() throws Exception {
        SourceRecord record =
                record(
                        SchemaBuilder.array(Schema.OPTIONAL_INT32_SCHEMA).build(),
                        Arrays.asList(1, null, 3));

        DataChangeEvent event =
                new PostgresEventDeserializer(DebeziumChangelogMode.ALL)
                        .deserializeDataChangeRecord(record)
                        .get(0);
        ArrayData array = event.after().getArray(0);
        assertThat(array.size()).isEqualTo(3);
        assertThat(array.getInt(0)).isEqualTo(1);
        assertThat(array.isNullAt(1)).isTrue();
        assertThat(array.getInt(2)).isEqualTo(3);
    }

    private static SourceRecord record(Schema arraySchema, List<?> value) {
        Schema rowSchema = SchemaBuilder.struct().field("values", arraySchema).build();
        Schema envelopeSchema =
                SchemaBuilder.struct()
                        .field(Envelope.FieldName.OPERATION, Schema.STRING_SCHEMA)
                        .field(Envelope.FieldName.AFTER, rowSchema)
                        .build();
        return new SourceRecord(
                Collections.emptyMap(),
                Collections.emptyMap(),
                "server.inventory.array_types",
                envelopeSchema,
                new Struct(envelopeSchema)
                        .put(Envelope.FieldName.OPERATION, Envelope.Operation.READ.code())
                        .put(Envelope.FieldName.AFTER, new Struct(rowSchema).put("values", value)));
    }
}
