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

package org.apache.flink.cdc.connectors.mysql.source;

import org.apache.flink.cdc.common.data.ArrayData;
import org.apache.flink.cdc.common.data.RecordData;
import org.apache.flink.cdc.common.types.DataType;
import org.apache.flink.cdc.common.types.DataTypes;
import org.apache.flink.cdc.common.types.RowType;
import org.apache.flink.cdc.debezium.table.DebeziumChangelogMode;

import io.debezium.data.EnumSet;
import org.apache.kafka.connect.data.Schema;
import org.apache.kafka.connect.data.SchemaBuilder;
import org.apache.kafka.connect.data.Struct;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

/** Tests for converting MySQL SET columns with {@link MySqlEventDeserializer}. */
class MySqlEventDeserializerSetTypeTest {

    private static final Schema SET_SCHEMA = EnumSet.builder("a,b,c").optional().build();

    private static final Schema VALUE_SCHEMA =
            SchemaBuilder.struct()
                    .field("id", Schema.INT32_SCHEMA)
                    .field("tags", SET_SCHEMA)
                    .build();

    @Test
    void testSetColumnIsInferredAsStringArray() {
        DataType inferred = new MySqlSchemaDataTypeInference().infer("a,b", SET_SCHEMA);
        // Matches MySqlTypeUtils, which maps SET to ARRAY<STRING> in the table schema.
        assertThat(inferred).isEqualTo(DataTypes.ARRAY(DataTypes.STRING()));
    }

    @Test
    void testSetValuesAreConvertedToArrays() throws Exception {
        TestDeserializer deserializer = new TestDeserializer();

        assertThat(toList(convert(deserializer, "a,b"))).containsExactly("a", "b");
        assertThat(toList(convert(deserializer, "a"))).containsExactly("a");
        assertThat(toList(convert(deserializer, ""))).isEmpty();
        assertThat(convert(deserializer, null).isNullAt(1)).isTrue();
    }

    @Test
    void testEmptySetMembersAreKept() throws Exception {
        TestDeserializer deserializer = new TestDeserializer();

        assertThat(toList(convert(deserializer, "a,"))).containsExactly("a", "");
        assertThat(toList(convert(deserializer, ",a"))).containsExactly("", "a");
        assertThat(toList(convert(deserializer, "a,,b"))).containsExactly("a", "", "b");
    }

    private static List<String> toList(RecordData record) {
        ArrayData tags = record.getArray(1);
        List<String> elements = new ArrayList<>();
        for (int i = 0; i < tags.size(); i++) {
            elements.add(tags.getString(i).toString());
        }
        return elements;
    }

    private static RecordData convert(TestDeserializer deserializer, String tags) throws Exception {
        Struct value = new Struct(VALUE_SCHEMA).put("id", 1).put("tags", tags);
        return deserializer.toRecord(value);
    }

    /** Exposes the record conversion that is used for the before / after image of a change. */
    private static class TestDeserializer extends MySqlEventDeserializer {

        TestDeserializer() {
            super(DebeziumChangelogMode.ALL, false, false, false);
        }

        RecordData toRecord(Struct value) throws Exception {
            RowType rowType =
                    (RowType) new MySqlSchemaDataTypeInference().infer(value, VALUE_SCHEMA);
            return (RecordData) convertToRecord(rowType, value, VALUE_SCHEMA);
        }
    }
}
