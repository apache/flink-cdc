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

package org.apache.flink.cdc.connectors.kafka.json.canal;

import org.apache.flink.api.common.serialization.SerializationSchema;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.cdc.common.data.GenericArrayData;
import org.apache.flink.cdc.common.data.GenericMapData;
import org.apache.flink.cdc.common.data.RecordData;
import org.apache.flink.cdc.common.data.binary.BinaryStringData;
import org.apache.flink.cdc.common.event.AddColumnEvent;
import org.apache.flink.cdc.common.event.CreateTableEvent;
import org.apache.flink.cdc.common.event.DataChangeEvent;
import org.apache.flink.cdc.common.event.Event;
import org.apache.flink.cdc.common.event.TableId;
import org.apache.flink.cdc.common.schema.Column;
import org.apache.flink.cdc.common.schema.Schema;
import org.apache.flink.cdc.common.types.DataType;
import org.apache.flink.cdc.common.types.DataTypes;
import org.apache.flink.cdc.common.types.RowType;
import org.apache.flink.cdc.common.types.utils.DataTypeUtils;
import org.apache.flink.cdc.connectors.kafka.json.ChangeLogJsonFormatFactory;
import org.apache.flink.cdc.connectors.kafka.json.JsonSerializationType;
import org.apache.flink.cdc.connectors.kafka.json.MockInitializationContext;
import org.apache.flink.cdc.runtime.typeutils.BinaryRecordDataGenerator;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.formats.json.JsonFormatOptions;
import org.apache.flink.formats.json.canal.CanalJsonDeserializationSchema;
import org.apache.flink.table.data.RowData;
import org.apache.flink.types.RowKind;
import org.apache.flink.util.Collector;
import org.apache.flink.util.jackson.JacksonMapperFactory;

import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.core.JsonGenerator;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.databind.JsonNode;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.databind.node.ObjectNode;

import org.assertj.core.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.NullSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.time.ZoneId;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/** Tests for {@link CanalJsonSerializationSchema}. */
class CanalJsonSerializationSchemaTest {

    private static final String KEEP_CHANGED_FIELDS_ONLY =
            "serialize.update.keep-changed-fields-only";

    public static final TableId TABLE_1 =
            TableId.tableId("default_namespace", "default_schema", "table1");

    @Test
    void testSerialize() throws Exception {
        ObjectMapper mapper =
                JacksonMapperFactory.createObjectMapper()
                        .configure(JsonGenerator.Feature.WRITE_BIGDECIMAL_AS_PLAIN, false);
        SerializationSchema<Event> serializationSchema =
                ChangeLogJsonFormatFactory.createSerializationSchema(
                        new Configuration(),
                        JsonSerializationType.CANAL_JSON,
                        ZoneId.systemDefault());
        serializationSchema.open(new MockInitializationContext());

        // create table
        Schema schema =
                Schema.newBuilder()
                        .physicalColumn("col1", DataTypes.STRING())
                        .physicalColumn("col2", DataTypes.STRING())
                        .primaryKey("col1")
                        .build();
        CreateTableEvent createTableEvent = new CreateTableEvent(TABLE_1, schema);
        Assertions.assertThat(serializationSchema.serialize(createTableEvent)).isNull();

        // insert
        BinaryRecordDataGenerator generator =
                new BinaryRecordDataGenerator(RowType.of(DataTypes.STRING(), DataTypes.STRING()));
        DataChangeEvent insertEvent1 =
                DataChangeEvent.insertEvent(
                        TABLE_1,
                        generator.generate(
                                new Object[] {
                                    BinaryStringData.fromString("1"),
                                    BinaryStringData.fromString("1")
                                }));
        JsonNode expected =
                mapper.readTree(
                        "{\"old\":null,\"data\":[{\"col1\":\"1\",\"col2\":\"1\"}],\"type\":\"INSERT\",\"database\":\"default_schema\",\"table\":\"table1\",\"pkNames\":[\"col1\"]}");
        JsonNode actual = mapper.readTree(serializationSchema.serialize(insertEvent1));
        Assertions.assertThat(actual).isEqualTo(expected);

        DataChangeEvent insertEvent2 =
                DataChangeEvent.insertEvent(
                        TABLE_1,
                        generator.generate(
                                new Object[] {
                                    BinaryStringData.fromString("2"),
                                    BinaryStringData.fromString("2")
                                }));
        expected =
                mapper.readTree(
                        "{\"old\":null,\"data\":[{\"col1\":\"2\",\"col2\":\"2\"}],\"type\":\"INSERT\",\"database\":\"default_schema\",\"table\":\"table1\",\"pkNames\":[\"col1\"]}");
        actual = mapper.readTree(serializationSchema.serialize(insertEvent2));
        Assertions.assertThat(actual).isEqualTo(expected);

        DataChangeEvent deleteEvent =
                DataChangeEvent.deleteEvent(
                        TABLE_1,
                        generator.generate(
                                new Object[] {
                                    BinaryStringData.fromString("2"),
                                    BinaryStringData.fromString("2")
                                }));
        expected =
                mapper.readTree(
                        "{\"old\":null,\"data\":[{\"col1\":\"2\",\"col2\":\"2\"}],\"type\":\"DELETE\",\"database\":\"default_schema\",\"table\":\"table1\",\"pkNames\":[\"col1\"]}");
        actual = mapper.readTree(serializationSchema.serialize(deleteEvent));
        Assertions.assertThat(actual).isEqualTo(expected);

        DataChangeEvent updateEvent =
                DataChangeEvent.updateEvent(
                        TABLE_1,
                        generator.generate(
                                new Object[] {
                                    BinaryStringData.fromString("1"),
                                    BinaryStringData.fromString("1")
                                }),
                        generator.generate(
                                new Object[] {
                                    BinaryStringData.fromString("1"),
                                    BinaryStringData.fromString("x")
                                }));
        expected =
                mapper.readTree(
                        "{\"old\":[{\"col1\":\"1\",\"col2\":\"1\"}],\"data\":[{\"col1\":\"1\",\"col2\":\"x\"}],\"type\":\"UPDATE\",\"database\":\"default_schema\",\"table\":\"table1\",\"pkNames\":[\"col1\"]}");
        actual = mapper.readTree(serializationSchema.serialize(updateEvent));
        Assertions.assertThat(actual).isEqualTo(expected);

        DataChangeEvent replaceEvent =
                DataChangeEvent.replaceEvent(
                        TABLE_1,
                        generator.generate(
                                new Object[] {
                                    BinaryStringData.fromString("1"),
                                    BinaryStringData.fromString("y")
                                }));
        expected =
                mapper.readTree(
                        "{\"old\":null,\"data\":[{\"col1\":\"1\",\"col2\":\"y\"}],\"type\":\"UPDATE\",\"database\":\"default_schema\",\"table\":\"table1\",\"pkNames\":[\"col1\"]}");
        actual = mapper.readTree(serializationSchema.serialize(replaceEvent));
        Assertions.assertThat(actual).isEqualTo(expected);
    }

    @Test
    void testSerializeComplexTypes() throws Exception {
        ObjectMapper mapper =
                JacksonMapperFactory.createObjectMapper()
                        .configure(JsonGenerator.Feature.WRITE_BIGDECIMAL_AS_PLAIN, false);
        SerializationSchema<Event> serializationSchema =
                ChangeLogJsonFormatFactory.createSerializationSchema(
                        Configuration.fromMap(
                                Collections.singletonMap(KEEP_CHANGED_FIELDS_ONLY, "true")),
                        JsonSerializationType.CANAL_JSON,
                        ZoneId.systemDefault());
        serializationSchema.open(new MockInitializationContext());

        // create table with complex types
        Schema schema =
                Schema.newBuilder()
                        .physicalColumn("id", DataTypes.INT())
                        .physicalColumn("arr", DataTypes.ARRAY(DataTypes.STRING()))
                        .physicalColumn("map", DataTypes.MAP(DataTypes.STRING(), DataTypes.INT()))
                        .physicalColumn(
                                "row",
                                DataTypes.ROW(
                                        DataTypes.FIELD("f1", DataTypes.STRING()),
                                        DataTypes.FIELD("f2", DataTypes.INT())))
                        .primaryKey("id")
                        .build();

        RowType rowType =
                RowType.of(
                        DataTypes.INT(),
                        DataTypes.ARRAY(DataTypes.STRING()),
                        DataTypes.MAP(DataTypes.STRING(), DataTypes.INT()),
                        DataTypes.ROW(
                                DataTypes.FIELD("f1", DataTypes.STRING()),
                                DataTypes.FIELD("f2", DataTypes.INT())));

        CreateTableEvent createTableEvent = new CreateTableEvent(TABLE_1, schema);
        Assertions.assertThat(serializationSchema.serialize(createTableEvent)).isNull();

        BinaryRecordDataGenerator generator = new BinaryRecordDataGenerator(rowType);

        // Create test data with complex types
        GenericArrayData arrayData =
                new GenericArrayData(
                        new Object[] {
                            BinaryStringData.fromString("item1"),
                            BinaryStringData.fromString("item2")
                        });

        Map<Object, Object> mapValues = new HashMap<>();
        mapValues.put(BinaryStringData.fromString("key1"), 100);
        mapValues.put(BinaryStringData.fromString("key2"), 200);
        GenericMapData mapData = new GenericMapData(mapValues);

        BinaryRecordDataGenerator nestedRowGenerator =
                new BinaryRecordDataGenerator(RowType.of(DataTypes.STRING(), DataTypes.INT()));
        RecordData nestedRow =
                nestedRowGenerator.generate(
                        new Object[] {BinaryStringData.fromString("nested"), 42});

        // insert event with complex types
        DataChangeEvent insertEvent =
                DataChangeEvent.insertEvent(
                        TABLE_1,
                        generator.generate(new Object[] {1, arrayData, mapData, nestedRow}));

        byte[] serialized = serializationSchema.serialize(insertEvent);
        JsonNode actual = mapper.readTree(serialized);

        // Verify the structure contains complex types
        Assertions.assertThat(actual.has("old")).isTrue();
        Assertions.assertThat(actual.has("data")).isTrue();
        Assertions.assertThat(actual.get("data").isArray()).isTrue();
        Assertions.assertThat(actual.get("data").get(0).has("id")).isTrue();
        Assertions.assertThat(actual.get("data").get(0).has("arr")).isTrue();
        Assertions.assertThat(actual.get("data").get(0).has("map")).isTrue();
        Assertions.assertThat(actual.get("data").get(0).has("row")).isTrue();

        // Verify array content
        JsonNode arrNode = actual.get("data").get(0).get("arr");
        Assertions.assertThat(arrNode.isArray()).isTrue();
        Assertions.assertThat(arrNode.size()).isEqualTo(2);

        // Verify map content
        JsonNode mapNode = actual.get("data").get(0).get("map");
        Assertions.assertThat(mapNode.isObject()).isTrue();

        // Verify row content
        JsonNode rowNode = actual.get("data").get(0).get("row");
        Assertions.assertThat(rowNode.isObject()).isTrue();
        Assertions.assertThat(rowNode.has("f1")).isTrue();
        Assertions.assertThat(rowNode.has("f2")).isTrue();

        GenericArrayData equalArray =
                new GenericArrayData(
                        new Object[] {
                            BinaryStringData.fromString("item1"),
                            BinaryStringData.fromString("item2")
                        });
        Map<Object, Object> reversedMapValues = new LinkedHashMap<>();
        reversedMapValues.put(BinaryStringData.fromString("key2"), 200);
        reversedMapValues.put(BinaryStringData.fromString("key1"), 100);
        GenericMapData equalMap = new GenericMapData(reversedMapValues);
        RecordData equalRow =
                nestedRowGenerator.generate(
                        new Object[] {BinaryStringData.fromString("nested"), 42});
        JsonNode unchanged =
                mapper.readTree(
                        serializationSchema.serialize(
                                DataChangeEvent.updateEvent(
                                        TABLE_1,
                                        generator.generate(
                                                new Object[] {1, arrayData, mapData, nestedRow}),
                                        generator.generate(
                                                new Object[] {
                                                    1, equalArray, equalMap, equalRow
                                                }))));
        Assertions.assertThat(unchanged.get("old").get(0).size()).isZero();
        Assertions.assertThat(unchanged.get("data")).isEqualTo(actual.get("data"));

        GenericArrayData changedArray =
                new GenericArrayData(new Object[] {BinaryStringData.fromString("changed")});
        Map<Object, Object> changedMapValues = new HashMap<>(mapValues);
        changedMapValues.put(BinaryStringData.fromString("key1"), 101);
        GenericMapData changedMap = new GenericMapData(changedMapValues);
        RecordData changedRow =
                nestedRowGenerator.generate(
                        new Object[] {BinaryStringData.fromString("nested"), 43});
        JsonNode changed =
                mapper.readTree(
                        serializationSchema.serialize(
                                DataChangeEvent.updateEvent(
                                        TABLE_1,
                                        generator.generate(
                                                new Object[] {1, arrayData, mapData, nestedRow}),
                                        generator.generate(
                                                new Object[] {
                                                    1, changedArray, changedMap, changedRow
                                                }))));
        Assertions.assertThat(changed.get("old").get(0).size()).isEqualTo(3);
        Assertions.assertThat(changed.get("old").get(0).get("arr")).isEqualTo(arrNode);
        Assertions.assertThat(changed.get("old").get(0).get("map")).isEqualTo(mapNode);
        Assertions.assertThat(changed.get("old").get(0).get("row")).isEqualTo(rowNode);
        Assertions.assertThat(changed.get("data").get(0))
                .isEqualTo(
                        mapper.readTree(
                                "{\"id\":1,\"arr\":[\"changed\"],\"map\":{\"key1\":101,\"key2\":200},\"row\":{\"f1\":\"nested\",\"f2\":43}}"));
    }

    @Test
    void testUpdateNullsAndUnchangedFields() throws Exception {
        SerializationSchema<Event> serializer = createStringSerializer(false);
        BinaryRecordDataGenerator generator = stringGenerator(3);
        assertJson(
                serializer.serialize(
                        DataChangeEvent.updateEvent(
                                TABLE_1,
                                generator.generate(
                                        new Object[] {
                                            null, BinaryStringData.fromString("old"), null
                                        }),
                                generator.generate(
                                        new Object[] {
                                            BinaryStringData.fromString("new"), null, null
                                        }))),
                "{\"old\":[{\"col1\":null,\"col2\":\"old\"}],\"data\":[{\"col1\":\"new\",\"col2\":null,\"col3\":null}],\"type\":\"UPDATE\",\"database\":\"default_schema\",\"table\":\"table1\",\"pkNames\":[\"col1\"]}");
        assertJson(
                serializer.serialize(
                        DataChangeEvent.updateEvent(
                                TABLE_1,
                                generator.generate(
                                        new Object[] {
                                            BinaryStringData.fromString("new"), null, null
                                        }),
                                generator.generate(
                                        new Object[] {
                                            BinaryStringData.fromString("new"), null, null
                                        }))),
                "{\"old\":[{}],\"data\":[{\"col1\":\"new\",\"col2\":null,\"col3\":null}],\"type\":\"UPDATE\",\"database\":\"default_schema\",\"table\":\"table1\",\"pkNames\":[\"col1\"]}");
        JsonNode inserted =
                JacksonMapperFactory.createObjectMapper()
                        .readTree(
                                serializer.serialize(
                                        DataChangeEvent.insertEvent(
                                                TABLE_1,
                                                generator.generate(
                                                        new Object[] {
                                                            BinaryStringData.fromString("new"),
                                                            null,
                                                            null
                                                        }))));
        Assertions.assertThat(inserted.get("old").isNull()).isTrue();
        Assertions.assertThat(inserted.get("data").get(0).size()).isEqualTo(3);
        // A field removed from old must be available again in the next record.
        JsonNode next =
                JacksonMapperFactory.createObjectMapper()
                        .readTree(
                                serializer.serialize(
                                        DataChangeEvent.updateEvent(
                                                TABLE_1,
                                                generator.generate(
                                                        new Object[] {
                                                            BinaryStringData.fromString("new"),
                                                            null,
                                                            null
                                                        }),
                                                generator.generate(
                                                        new Object[] {
                                                            BinaryStringData.fromString("changed"),
                                                            null,
                                                            null
                                                        }))));
        Assertions.assertThat(next.get("old").get(0).toString()).isEqualTo("{\"col1\":\"new\"}");
    }

    @Test
    void testIgnoreNullFields() throws Exception {
        SerializationSchema<Event> serializer = createStringSerializer(true);
        BinaryRecordDataGenerator generator = stringGenerator(3);
        assertJson(
                serializer.serialize(
                        DataChangeEvent.updateEvent(
                                TABLE_1,
                                generator.generate(
                                        new Object[] {
                                            null,
                                            BinaryStringData.fromString("old"),
                                            BinaryStringData.fromString("same")
                                        }),
                                generator.generate(
                                        new Object[] {
                                            BinaryStringData.fromString("new"),
                                            null,
                                            BinaryStringData.fromString("same")
                                        }))),
                "{\"old\":[{\"col2\":\"old\"}],\"data\":[{\"col1\":\"new\",\"col3\":\"same\"}],\"type\":\"UPDATE\",\"database\":\"default_schema\",\"table\":\"table1\",\"pkNames\":[\"col1\"]}");
        ObjectMapper mapper = JacksonMapperFactory.createObjectMapper();
        JsonNode inserted =
                mapper.readTree(
                        serializer.serialize(
                                DataChangeEvent.insertEvent(
                                        TABLE_1,
                                        generator.generate(
                                                new Object[] {
                                                    BinaryStringData.fromString("new"), null, null
                                                }))));
        Assertions.assertThat(inserted.has("old")).isFalse();
        Assertions.assertThat(inserted.get("data").get(0).toString())
                .isEqualTo("{\"col1\":\"new\"}");
        JsonNode deleted =
                mapper.readTree(
                        serializer.serialize(
                                DataChangeEvent.deleteEvent(
                                        TABLE_1,
                                        generator.generate(
                                                new Object[] {
                                                    BinaryStringData.fromString("new"), null, null
                                                }))));
        Assertions.assertThat(deleted.has("old")).isFalse();
        Assertions.assertThat(deleted.get("data")).isEqualTo(inserted.get("data"));
    }

    @Test
    void testCompactUpdateAndReplaceAfterSchemaChange() throws Exception {
        SerializationSchema<Event> serializer = createStringSerializer(false);
        serializer.serialize(
                new AddColumnEvent(
                        TABLE_1,
                        Collections.singletonList(
                                AddColumnEvent.last(
                                        Column.physicalColumn("col4", DataTypes.STRING())))));
        BinaryRecordDataGenerator generator = stringGenerator(4);
        RecordData before =
                generator.generate(
                        new Object[] {
                            BinaryStringData.fromString("id"),
                            null,
                            null,
                            BinaryStringData.fromString("before")
                        });
        RecordData after =
                generator.generate(
                        new Object[] {
                            BinaryStringData.fromString("id"),
                            null,
                            null,
                            BinaryStringData.fromString("after")
                        });
        ObjectMapper mapper = JacksonMapperFactory.createObjectMapper();
        JsonNode update =
                mapper.readTree(
                        serializer.serialize(DataChangeEvent.updateEvent(TABLE_1, before, after)));
        JsonNode replace =
                mapper.readTree(
                        serializer.serialize(
                                DataChangeEvent.projectBefore(
                                        DataChangeEvent.replaceEvent(TABLE_1, after), before)));
        Assertions.assertThat(update.get("old").get(0))
                .isEqualTo(mapper.readTree("{\"col4\":\"before\"}"));
        Assertions.assertThat(update.get("data").get(0).size()).isEqualTo(4);
        Assertions.assertThat(replace.get("old").isNull()).isTrue();
        Assertions.assertThat(replace.get("type").asText()).isEqualTo("UPDATE");
        Assertions.assertThat(replace.get("data")).isEqualTo(update.get("data"));
    }

    @ParameterizedTest
    @NullSource
    @ValueSource(booleans = {false, true})
    void testUpdateRoundTripWithNestedFieldNameCollision(Boolean keepChangedFieldsOnly)
            throws Exception {
        Configuration configuration;
        if (keepChangedFieldsOnly == null) {
            configuration = new Configuration();
        } else {
            configuration =
                    Configuration.fromMap(
                            Collections.singletonMap(
                                    KEEP_CHANGED_FIELDS_ONLY, keepChangedFieldsOnly.toString()));
        }
        SerializationSchema<Event> serializer =
                ChangeLogJsonFormatFactory.createSerializationSchema(
                        configuration, JsonSerializationType.CANAL_JSON, ZoneId.systemDefault());
        serializer.open(new MockInitializationContext());

        DataType nestedType = DataTypes.ROW(DataTypes.FIELD("id", DataTypes.BIGINT()));
        Schema schema =
                Schema.newBuilder()
                        .physicalColumn("id", DataTypes.BIGINT())
                        .physicalColumn("r", nestedType)
                        .physicalColumn("stable", DataTypes.BIGINT())
                        .primaryKey("id")
                        .build();
        serializer.serialize(new CreateTableEvent(TABLE_1, schema));
        BinaryRecordDataGenerator nestedGenerator =
                new BinaryRecordDataGenerator(RowType.of(DataTypes.BIGINT()));
        BinaryRecordDataGenerator generator =
                new BinaryRecordDataGenerator(
                        RowType.of(DataTypes.BIGINT(), nestedType, DataTypes.BIGINT()));
        byte[] bytes =
                serializer.serialize(
                        DataChangeEvent.updateEvent(
                                TABLE_1,
                                generator.generate(
                                        new Object[] {
                                            1L, nestedGenerator.generate(new Object[] {7L}), 9L
                                        }),
                                generator.generate(
                                        new Object[] {
                                            1L, nestedGenerator.generate(new Object[] {8L}), 9L
                                        })));
        ObjectMapper mapper = JacksonMapperFactory.createObjectMapper();
        Assertions.assertThat(mapper.readTree(bytes).get("old").get(0))
                .isEqualTo(mapper.readTree("{\"id\":1,\"r\":{\"id\":7},\"stable\":9}"));

        CanalJsonDeserializationSchema deserializer =
                CanalJsonDeserializationSchema.builder(
                                DataTypeUtils.toFlinkDataType(schema.toRowDataType()),
                                Collections.emptyList(),
                                TypeInformation.of(RowData.class))
                        .build();
        deserializer.open(null);
        List<RowData> rows = new ArrayList<>();
        deserializer.deserialize(
                bytes,
                new Collector<RowData>() {
                    @Override
                    public void collect(RowData row) {
                        rows.add(row);
                    }

                    @Override
                    public void close() {}
                });

        Assertions.assertThat(rows).hasSize(2);
        Assertions.assertThat(rows.get(0).getRowKind()).isEqualTo(RowKind.UPDATE_BEFORE);
        Assertions.assertThat(rows.get(0).getLong(0)).isEqualTo(1L);
        Assertions.assertThat(rows.get(0).getRow(1, 1).getLong(0)).isEqualTo(7L);
        Assertions.assertThat(rows.get(0).getLong(2)).isEqualTo(9L);
        Assertions.assertThat(rows.get(1).getRowKind()).isEqualTo(RowKind.UPDATE_AFTER);
        Assertions.assertThat(rows.get(1).getLong(0)).isEqualTo(1L);
        Assertions.assertThat(rows.get(1).getRow(1, 1).getLong(0)).isEqualTo(8L);
        Assertions.assertThat(rows.get(1).getLong(2)).isEqualTo(9L);
    }

    @Test
    void testCompactBeforeImageWithNullNameCollisionInsideArray() throws Exception {
        ObjectMapper mapper = JacksonMapperFactory.createObjectMapper();
        ObjectNode before =
                (ObjectNode) mapper.readTree("{\"id\":1,\"items\":[[7,{\"id\":null}]]}");
        JsonNode after = mapper.readTree("{\"id\":1,\"items\":[[8,{\"id\":null}]]}");

        Assertions.assertThat(CanalRowDataSerializationSchema.compactBeforeImage(before, after))
                .isSameAs(before);
    }

    @Test
    void testCompactBeforeImageWithWideRowAndNoNameCollision() {
        ObjectMapper mapper = JacksonMapperFactory.createObjectMapper();
        ObjectNode before = mapper.createObjectNode();
        ObjectNode oldMap = before.putObject("attributes");
        for (int i = 0; i < 1024; i++) {
            before.put("col" + i, i);
            oldMap.put("key" + i, i);
        }
        ObjectNode after = before.deepCopy();
        ((ObjectNode) after.get("attributes")).put("key0", -1);

        ObjectNode expected = mapper.createObjectNode();
        expected.set("attributes", oldMap);
        Assertions.assertThat(CanalRowDataSerializationSchema.compactBeforeImage(before, after))
                .isEqualTo(expected);
    }

    private static SerializationSchema<Event> createStringSerializer(boolean ignoreNullFields)
            throws Exception {
        Configuration configuration =
                Configuration.fromMap(Collections.singletonMap(KEEP_CHANGED_FIELDS_ONLY, "true"));
        configuration.set(JsonFormatOptions.ENCODE_IGNORE_NULL_FIELDS, ignoreNullFields);
        SerializationSchema<Event> serializer =
                ChangeLogJsonFormatFactory.createSerializationSchema(
                        configuration, JsonSerializationType.CANAL_JSON, ZoneId.systemDefault());
        serializer.open(new MockInitializationContext());
        serializer.serialize(
                new CreateTableEvent(
                        TABLE_1,
                        Schema.newBuilder()
                                .physicalColumn("col1", DataTypes.STRING())
                                .physicalColumn("col2", DataTypes.STRING())
                                .physicalColumn("col3", DataTypes.STRING())
                                .primaryKey("col1")
                                .build()));
        return serializer;
    }

    private static BinaryRecordDataGenerator stringGenerator(int count) {
        DataType[] types = new DataType[count];
        Arrays.fill(types, DataTypes.STRING());
        return new BinaryRecordDataGenerator(RowType.of(types));
    }

    private static void assertJson(byte[] actual, String expected) throws Exception {
        ObjectMapper mapper = JacksonMapperFactory.createObjectMapper();
        Assertions.assertThat(mapper.readTree(actual)).isEqualTo(mapper.readTree(expected));
    }
}
