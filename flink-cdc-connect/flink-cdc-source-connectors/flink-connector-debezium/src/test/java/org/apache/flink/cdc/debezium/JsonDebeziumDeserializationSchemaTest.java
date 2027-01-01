/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.flink.cdc.debezium;

import org.apache.flink.util.Collector;

import org.apache.kafka.connect.data.Schema;
import org.apache.kafka.connect.data.SchemaBuilder;
import org.apache.kafka.connect.data.Struct;
import org.apache.kafka.connect.source.SourceRecord;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

class JsonDebeziumDeserializationSchemaTest {

    private static final Schema VALUE_SCHEMA =
            SchemaBuilder.struct()
                    .field("id", Schema.INT64_SCHEMA)
                    .field("cnt", SchemaBuilder.int32().optional().defaultValue(0).build())
                    .build();

    @Test
    void testNullIsReplacedWithDefaultByDefault() throws Exception {
        JsonDebeziumDeserializationSchema schema = new JsonDebeziumDeserializationSchema();

        assertThat(deserialize(schema)).isEqualTo("{\"id\":1,\"cnt\":0}");
    }

    @Test
    void testNullIsKeptWhenReplaceNullWithDefaultIsDisabled() throws Exception {
        Map<String, Object> converterConfigs =
                Collections.singletonMap("replace.null.with.default", false);
        JsonDebeziumDeserializationSchema schema =
                new JsonDebeziumDeserializationSchema(false, converterConfigs);

        assertThat(deserialize(schema)).isEqualTo("{\"id\":1,\"cnt\":null}");
    }

    private static String deserialize(JsonDebeziumDeserializationSchema schema) throws Exception {
        Struct value = new Struct(VALUE_SCHEMA).put("id", 1L).put("cnt", null);
        SourceRecord record =
                new SourceRecord(
                        Collections.emptyMap(),
                        Collections.emptyMap(),
                        "topic",
                        VALUE_SCHEMA,
                        value);

        List<String> results = new ArrayList<>();
        schema.deserialize(
                record,
                new Collector<String>() {
                    @Override
                    public void collect(String record) {
                        results.add(record);
                    }

                    @Override
                    public void close() {}
                });

        assertThat(results).hasSize(1);
        return results.get(0);
    }
}
