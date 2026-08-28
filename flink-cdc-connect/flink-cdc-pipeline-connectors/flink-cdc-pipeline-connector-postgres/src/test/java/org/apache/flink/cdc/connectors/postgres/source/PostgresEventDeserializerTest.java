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

import org.apache.flink.cdc.common.data.DateData;
import org.apache.flink.cdc.common.data.DecimalData;
import org.apache.flink.cdc.common.data.LocalZonedTimestampData;
import org.apache.flink.cdc.common.data.RecordData;
import org.apache.flink.cdc.common.data.TimeData;
import org.apache.flink.cdc.common.data.TimestampData;
import org.apache.flink.cdc.common.data.ZonedTimestampData;
import org.apache.flink.cdc.common.data.binary.BinaryStringData;
import org.apache.flink.cdc.common.event.CreateTableEvent;
import org.apache.flink.cdc.common.event.DataChangeEvent;
import org.apache.flink.cdc.common.event.OperationType;
import org.apache.flink.cdc.common.event.TableId;
import org.apache.flink.cdc.common.types.DataType;
import org.apache.flink.cdc.common.types.DataTypes;
import org.apache.flink.cdc.debezium.table.DebeziumChangelogMode;

import io.debezium.config.CommonConnectorConfig.FieldNameAdjustmentMode;
import io.debezium.data.Envelope;
import io.debezium.relational.RelationalDatabaseConnectorConfig;
import io.debezium.schema.FieldNameSelector;
import io.debezium.schema.SchemaNameAdjuster;
import org.apache.kafka.connect.data.Schema;
import org.apache.kafka.connect.data.SchemaBuilder;
import org.apache.kafka.connect.data.Struct;
import org.apache.kafka.connect.source.SourceRecord;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.math.BigDecimal;
import java.nio.ByteBuffer;
import java.sql.Types;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.UUID;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Tests for {@link PostgresEventDeserializer}. */
class PostgresEventDeserializerTest {

    private static final TableId TABLE_ID = TableId.tableId("public", "orders");
    private static final Schema KEY_SCHEMA =
            SchemaBuilder.struct().field("id", Schema.INT32_SCHEMA).build();
    private static final Schema ROW_SCHEMA =
            SchemaBuilder.struct()
                    .name("orders.Value")
                    .field("id", Schema.INT32_SCHEMA)
                    .field("amount", SchemaBuilder.int32().defaultValue(42).build())
                    .optional()
                    .build();
    private static final Schema ENVELOPE_SCHEMA =
            SchemaBuilder.struct()
                    .field(Envelope.FieldName.BEFORE, ROW_SCHEMA)
                    .field(Envelope.FieldName.AFTER, ROW_SCHEMA)
                    .field(Envelope.FieldName.OPERATION, Schema.STRING_SCHEMA)
                    .build();

    @ParameterizedTest
    @ValueSource(strings = {"u", "d"})
    void testAllMissingBeforeIncludesRuntimeHint(String operation) {
        PostgresEventDeserializer deserializer = deserializer(DebeziumChangelogMode.ALL);
        SourceRecord record = record(operation, null, row(1, 100), key(1));

        assertThatThrownBy(() -> deserializer.deserializeDataChangeRecord(record))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("public.orders")
                .hasMessageContaining(Envelope.Operation.forCode(operation).name())
                .hasMessageContaining("changelog-mode='all'")
                .hasMessageContaining("Maybe")
                .hasMessageContaining("Please")
                .hasMessageContaining("ALTER TABLE \"public\".\"orders\" REPLICA IDENTITY FULL")
                .hasCauseInstanceOf(NullPointerException.class)
                .hasStackTraceContaining("Before data is null");
    }

    @Test
    void testUpsertUpdateWithoutBefore() throws Exception {
        DataChangeEvent event =
                deserializer(DebeziumChangelogMode.UPSERT)
                        .deserializeDataChangeRecord(record("u", null, row(1, 100), key(1)))
                        .get(0);

        assertThat(event.op()).isEqualTo(OperationType.REPLACE);
        assertThat(event.before()).isNull();
        assertThat(event.after().getInt(1)).isEqualTo(100);
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void testUpsertDeletePreservesAvailableNonKeyValues(boolean fill) throws Exception {
        DataChangeEvent event =
                deserializer(DebeziumChangelogMode.UPSERT, fill, DataTypes.INT().notNull())
                        .deserializeDataChangeRecord(record("d", row(1, 100), null, key(1)))
                        .get(0);
        assertThat(event.before().getInt(1)).isEqualTo(100);
    }

    @Test
    void testUpsertDeleteRejectsMissingNotNullColumn() {
        PostgresEventDeserializer deserializer =
                deserializer(DebeziumChangelogMode.UPSERT, false, DataTypes.INT().notNull());
        assertThatThrownBy(
                        () ->
                                deserializer.deserializeDataChangeRecord(
                                        record(
                                                "d",
                                                new Struct(ROW_SCHEMA).put("id", 1),
                                                null,
                                                key(1))))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContainingAll(
                        "public.orders",
                        "DELETE",
                        "amount",
                        "NOT NULL",
                        "scan.delete.non-key-null-as-default.enabled");
    }

    @ParameterizedTest
    @MethodSource("placeholderTypes")
    void testDeletePlaceholdersMatchInternalTypes(DataType type, Object expected) throws Exception {
        DataChangeEvent event =
                deserializer(DebeziumChangelogMode.UPSERT, true, type.notNull())
                        .deserializeDataChangeRecord(record("d", null, null, key(1)))
                        .get(0);
        assertThat(event.before().isNullAt(1)).isFalse();
        assertThat(RecordData.createFieldGetter(type, 1).getFieldOrNull(event.before()))
                .isEqualTo(expected);
    }

    private static Stream<Arguments> placeholderTypes() {
        return Stream.of(
                Arguments.of(DataTypes.BOOLEAN(), false),
                Arguments.of(DataTypes.TINYINT(), (byte) 0),
                Arguments.of(DataTypes.SMALLINT(), (short) 0),
                Arguments.of(DataTypes.INT(), 0),
                Arguments.of(DataTypes.BIGINT(), 0L),
                Arguments.of(DataTypes.FLOAT(), 0.0f),
                Arguments.of(DataTypes.DOUBLE(), 0.0d),
                Arguments.of(
                        DataTypes.DECIMAL(10, 2),
                        DecimalData.fromBigDecimal(BigDecimal.ZERO, 10, 2)),
                Arguments.of(DataTypes.CHAR(3), BinaryStringData.fromString("")),
                Arguments.of(DataTypes.STRING(), BinaryStringData.fromString("")),
                Arguments.of(DataTypes.BINARY(3), new byte[0]),
                Arguments.of(DataTypes.BYTES(), new byte[0]),
                Arguments.of(DataTypes.DATE(), DateData.fromEpochDay(0)),
                Arguments.of(DataTypes.TIME(3), TimeData.fromMillisOfDay(0)),
                Arguments.of(DataTypes.TIMESTAMP(6), TimestampData.fromMillis(0)),
                Arguments.of(
                        DataTypes.TIMESTAMP_LTZ(6), LocalZonedTimestampData.fromEpochMillis(0)),
                Arguments.of(DataTypes.TIMESTAMP_TZ(6), ZonedTimestampData.of(0, 0, "UTC")));
    }

    @Test
    void testPlaceholderDoesNotUseSqlDefaultOrReplaceNullableNull() throws Exception {
        SourceRecord record = record("d", new Struct(ROW_SCHEMA).put("id", 1), null, key(1));
        DataChangeEvent required =
                deserializer(DebeziumChangelogMode.UPSERT, true, DataTypes.INT().notNull())
                        .deserializeDataChangeRecord(record)
                        .get(0);
        assertThat(required.before().getInt(1)).isZero();
        DataChangeEvent nullable =
                deserializer(DebeziumChangelogMode.UPSERT, true, DataTypes.INT())
                        .deserializeDataChangeRecord(record)
                        .get(0);
        assertThat(nullable.before().isNullAt(1)).isTrue();
    }

    @Test
    void testDefaultIdentityIgnoresDefaultsAlreadyMaterializedByDebezium() throws Exception {
        PostgresEventDeserializer deserializer =
                deserializer(DebeziumChangelogMode.UPSERT, true, DataTypes.INT().notNull());
        deserializer.setDeleteBeforeColumns(
                new io.debezium.relational.TableId(null, "public", "orders"),
                Collections.singleton("id"));
        DataChangeEvent delete =
                deserializer
                        .deserializeDataChangeRecord(record("d", row(1, 42), null, key(1)))
                        .get(0);
        assertThat(delete.before().getInt(1)).isZero();
    }

    @Test
    void testPlaceholderNeverFillsPrimaryKey() {
        assertThatThrownBy(
                        () ->
                                deserializer(
                                                DebeziumChangelogMode.UPSERT,
                                                true,
                                                DataTypes.INT().notNull())
                                        .deserializeDataChangeRecord(record("d", null, null, null)))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContainingAll("primary key column 'id'", "DELETE");
    }

    @Test
    void testPlaceholderDoesNotFillAllModeBeforeImage() {
        assertThatThrownBy(
                        () ->
                                deserializer(
                                                DebeziumChangelogMode.ALL,
                                                true,
                                                DataTypes.INT().notNull())
                                        .deserializeDataChangeRecord(
                                                record("d", null, null, key(1))))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContainingAll("changelog-mode='all'", "REPLICA IDENTITY FULL");
    }

    @Test
    void testUnsupportedPlaceholderTypeFailsWithColumnAndType() {
        assertThatThrownBy(
                        () ->
                                deserializer(
                                                DebeziumChangelogMode.UPSERT,
                                                true,
                                                DataTypes.ARRAY(DataTypes.INT()).notNull())
                                        .deserializeDataChangeRecord(
                                                record("d", null, null, key(1))))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContainingAll(
                        "public.orders",
                        "amount",
                        "ARRAY",
                        "no placeholder",
                        "REPLICA IDENTITY FULL");
    }

    @Test
    void testUpsertDeleteDoesNotMaterializeNonKeyDefaults() throws Exception {
        DataChangeEvent event =
                deserializer(DebeziumChangelogMode.UPSERT)
                        .deserializeDataChangeRecord(
                                record("d", new Struct(ROW_SCHEMA).put("id", 1), null, key(1)))
                        .get(0);

        assertThat(event.op()).isEqualTo(OperationType.DELETE);
        assertThat(event.before().getInt(0)).isEqualTo(1);
        assertThat(event.before().isNullAt(1)).isTrue();
        assertThat(event.after()).isNull();
    }

    @Test
    void testUpsertDeleteWithKeyAndNoBefore() throws Exception {
        DataChangeEvent event =
                deserializer(DebeziumChangelogMode.UPSERT)
                        .deserializeDataChangeRecord(record("d", null, null, key(1)))
                        .get(0);
        assertThat(event.before().getInt(0)).isEqualTo(1);
        assertThat(event.before().isNullAt(1)).isTrue();
    }

    @Test
    void testUpsertRejectsMissingDeleteKey() {
        assertThatThrownBy(
                        () ->
                                deserializer(DebeziumChangelogMode.UPSERT)
                                        .deserializeDataChangeRecord(record("d", null, null, null)))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("public.orders")
                .hasMessageContaining("DELETE")
                .hasMessageContaining("primary key")
                .hasMessageContaining("id")
                .hasMessageContaining("changelog-mode='upsert'");
    }

    @Test
    void testAllRetainsCompleteBeforeImage() throws Exception {
        DataChangeEvent event =
                deserializer(DebeziumChangelogMode.ALL)
                        .deserializeDataChangeRecord(record("u", row(1, 50), row(1, 100), key(1)))
                        .get(0);
        assertThat(event.op()).isEqualTo(OperationType.UPDATE);
        assertThat(event.before().getInt(1)).isEqualTo(50);
        assertThat(event.after().getInt(1)).isEqualTo(100);
    }

    @Test
    void testUpsertCompositeDeleteKey() throws Exception {
        PostgresEventDeserializer deserializer =
                new PostgresEventDeserializer(DebeziumChangelogMode.UPSERT);
        deserializer.setDeleteBeforeColumns(
                new io.debezium.relational.TableId(null, "public", "orders"),
                new HashSet<>(Arrays.asList("id", "amount", "payload")));
        deserializer
                .getCreateTableEventCache()
                .put(
                        new io.debezium.relational.TableId(null, "public", "orders"),
                        new CreateTableEvent(
                                TABLE_ID,
                                org.apache.flink.cdc.common.schema.Schema.newBuilder()
                                        .physicalColumn("id", DataTypes.INT().notNull())
                                        .physicalColumn("amount", DataTypes.INT().notNull())
                                        .physicalColumn("payload", DataTypes.STRING())
                                        .primaryKey("id", "amount")
                                        .build()));
        DataChangeEvent event =
                deserializer
                        .deserializeDataChangeRecord(record("d", row(1, 100), null, key(1)))
                        .get(0);
        assertThat(event.before().getInt(0)).isEqualTo(1);
        assertThat(event.before().getInt(1)).isEqualTo(100);
        assertThat(event.before().isNullAt(2)).isTrue();

        assertThatThrownBy(
                        () ->
                                deserializer.deserializeDataChangeRecord(
                                        record("d", null, null, key(1))))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("primary key column 'amount'");
    }

    @ParameterizedTest
    @ValueSource(strings = {"u", "c", "r"})
    void testUpsertRejectsUnavailableToastValue(String operation) {
        PostgresEventDeserializer deserializer = deserializer(DebeziumChangelogMode.UPSERT);
        assertThatThrownBy(
                        () ->
                                deserializer.deserializeDataChangeRecord(
                                        textRecord(
                                                operation,
                                                RelationalDatabaseConnectorConfig
                                                        .DEFAULT_UNAVAILABLE_VALUE_PLACEHOLDER)))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContainingAll("column 'note'", "REPLICA IDENTITY FULL");
    }

    @Test
    void testUpsertRejectsConfiguredUnavailableValuePlaceholder() {
        PostgresEventDeserializer deserializer =
                new PostgresEventDeserializer(
                        DebeziumChangelogMode.UPSERT,
                        Collections.emptyList(),
                        false,
                        null,
                        "__toast_missing".getBytes(),
                        FieldNameAdjustmentMode.NONE,
                        false);
        assertThatThrownBy(
                        () ->
                                deserializer.deserializeDataChangeRecord(
                                        textRecord("u", "__toast_missing")))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("column 'note'");
    }

    @Test
    void testAllDoesNotCheckUnavailableToastValue() throws Exception {
        List<DataChangeEvent> events =
                deserializer(DebeziumChangelogMode.ALL)
                        .deserializeDataChangeRecord(
                                textRecord(
                                        "c",
                                        RelationalDatabaseConnectorConfig
                                                .DEFAULT_UNAVAILABLE_VALUE_PLACEHOLDER));
        assertThat(events).hasSize(1);
        assertThat(events.get(0).op()).isEqualTo(OperationType.INSERT);
    }

    static Stream<Arguments> sanitizedColumnNames() {
        return Stream.of(
                Arguments.of("order-id", "total-amount", true),
                Arguments.of("order-id", "total-amount", false),
                Arguments.of("1st", "2nd.value", true),
                Arguments.of("order id", "$amount", true),
                Arguments.of("plain_id", "plain_amount", true));
    }

    @ParameterizedTest
    @MethodSource("sanitizedColumnNames")
    void testUpsertDeleteReadsSanitizedFieldNames(
            String keyColumn, String valueColumn, boolean fullIdentity) throws Exception {
        FieldNameSelector.FieldNamer<io.debezium.relational.Column> debeziumNamer =
                FieldNameSelector.defaultSelector(SchemaNameAdjuster.AVRO_FIELD_NAMER);
        String keyField = debeziumNamer.fieldNameFor(dbzColumn(keyColumn));
        String valueField = debeziumNamer.fieldNameFor(dbzColumn(valueColumn));
        Schema keySchema = SchemaBuilder.struct().field(keyField, Schema.INT32_SCHEMA).build();
        Schema rowSchema =
                SchemaBuilder.struct()
                        .field(keyField, Schema.INT32_SCHEMA)
                        .field(valueField, Schema.OPTIONAL_INT32_SCHEMA)
                        .optional()
                        .build();
        Schema envelopeSchema =
                SchemaBuilder.struct()
                        .field(Envelope.FieldName.BEFORE, rowSchema)
                        .field(Envelope.FieldName.AFTER, rowSchema)
                        .field(Envelope.FieldName.OPERATION, Schema.STRING_SCHEMA)
                        .build();
        PostgresEventDeserializer deserializer =
                new PostgresEventDeserializer(
                        DebeziumChangelogMode.UPSERT,
                        Collections.emptyList(),
                        false,
                        null,
                        RelationalDatabaseConnectorConfig.DEFAULT_UNAVAILABLE_VALUE_PLACEHOLDER
                                .getBytes(),
                        FieldNameAdjustmentMode.AVRO,
                        true);
        io.debezium.relational.TableId dbzTableId =
                new io.debezium.relational.TableId(null, "public", "orders");
        deserializer.setDeleteBeforeColumns(
                dbzTableId,
                fullIdentity
                        ? new HashSet<>(Arrays.asList(keyColumn, valueColumn))
                        : Collections.singleton(keyColumn));
        deserializer
                .getCreateTableEventCache()
                .put(
                        dbzTableId,
                        new CreateTableEvent(
                                TABLE_ID,
                                org.apache.flink.cdc.common.schema.Schema.newBuilder()
                                        .physicalColumn(keyColumn, DataTypes.INT().notNull())
                                        .physicalColumn(valueColumn, DataTypes.INT().notNull())
                                        .primaryKey(keyColumn)
                                        .build()));
        Struct before = new Struct(rowSchema).put(keyField, 1);
        if (fullIdentity) {
            before.put(valueField, 100);
        }

        DataChangeEvent event =
                deserializer
                        .deserializeDataChangeRecord(
                                new SourceRecord(
                                        Collections.emptyMap(),
                                        Collections.emptyMap(),
                                        "server.public.orders",
                                        keySchema,
                                        new Struct(keySchema).put(keyField, 1),
                                        envelopeSchema,
                                        new Struct(envelopeSchema)
                                                .put(Envelope.FieldName.OPERATION, "d")
                                                .put(Envelope.FieldName.BEFORE, before)))
                        .get(0);

        assertThat(event.op()).isEqualTo(OperationType.DELETE);
        assertThat(event.before().getInt(0)).isEqualTo(1);
        assertThat(event.before().getInt(1)).isEqualTo(fullIdentity ? 100 : 0);
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void testUpsertRejectsConfiguredBinaryPlaceholder(boolean byteBuffer) {
        byte[] placeholder = "__toast_missing".getBytes();
        PostgresEventDeserializer deserializer =
                new PostgresEventDeserializer(
                        DebeziumChangelogMode.UPSERT,
                        Collections.emptyList(),
                        false,
                        null,
                        placeholder,
                        FieldNameAdjustmentMode.NONE,
                        false);
        Object value = byteBuffer ? ByteBuffer.wrap(placeholder.clone()) : placeholder.clone();
        assertThatThrownBy(() -> deserializer.deserializeDataChangeRecord(bytesRecord("u", value)))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("column 'note'");
    }

    static Stream<Arguments> unavailablePlaceholderValues() {
        String placeholder =
                RelationalDatabaseConnectorConfig.DEFAULT_UNAVAILABLE_VALUE_PLACEHOLDER;
        byte[] placeholderBytes = placeholder.getBytes();
        List<Integer> intPlaceholder = new ArrayList<>();
        List<Long> longPlaceholder = new ArrayList<>();
        for (byte b : placeholderBytes) {
            intPlaceholder.add((int) b);
            longPlaceholder.add((long) b);
        }
        return Stream.of(
                Arguments.of(
                        SchemaBuilder.map(Schema.STRING_SCHEMA, Schema.STRING_SCHEMA).build(),
                        Collections.singletonMap(placeholder, placeholder)),
                Arguments.of(
                        Schema.STRING_SCHEMA, "{\"" + placeholder + "\":\"" + placeholder + "\"}"),
                Arguments.of(
                        SchemaBuilder.array(Schema.STRING_SCHEMA).build(),
                        Collections.singletonList(placeholder)),
                Arguments.of(
                        SchemaBuilder.array(Schema.BYTES_SCHEMA).build(),
                        Collections.singletonList(placeholderBytes)),
                Arguments.of(SchemaBuilder.array(Schema.INT32_SCHEMA).build(), intPlaceholder),
                Arguments.of(SchemaBuilder.array(Schema.INT64_SCHEMA).build(), longPlaceholder),
                Arguments.of(
                        SchemaBuilder.array(Schema.STRING_SCHEMA).build(),
                        Collections.singletonList(
                                UUID.nameUUIDFromBytes(placeholderBytes).toString())));
    }

    @ParameterizedTest
    @MethodSource("unavailablePlaceholderValues")
    void testUpsertRejectsUnavailableToastPlaceholder(Schema noteSchema, Object note) {
        PostgresEventDeserializer deserializer = deserializer(DebeziumChangelogMode.UPSERT);
        assertThatThrownBy(
                        () ->
                                deserializer.deserializeDataChangeRecord(
                                        noteRecord("u", noteSchema, note)))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContainingAll("column 'note'", "REPLICA IDENTITY FULL");
    }

    @Test
    void testUpsertAcceptsHstoreMapDifferentFromPlaceholder() throws Exception {
        PostgresEventDeserializer deserializer = deserializer(DebeziumChangelogMode.UPSERT);
        String placeholder =
                RelationalDatabaseConnectorConfig.DEFAULT_UNAVAILABLE_VALUE_PLACEHOLDER;
        List<DataChangeEvent> events =
                deserializer.deserializeDataChangeRecord(
                        noteRecord(
                                "u",
                                SchemaBuilder.map(Schema.STRING_SCHEMA, Schema.STRING_SCHEMA)
                                        .build(),
                                Collections.singletonMap(placeholder, "value")));
        assertThat(events).hasSize(1);
        assertThat(events.get(0).op()).isEqualTo(OperationType.REPLACE);
    }

    @Test
    void testUpsertAcceptsBinaryValueDifferentFromPlaceholder() throws Exception {
        PostgresEventDeserializer deserializer =
                new PostgresEventDeserializer(
                        DebeziumChangelogMode.UPSERT,
                        Collections.emptyList(),
                        false,
                        null,
                        "__toast_missing".getBytes(),
                        FieldNameAdjustmentMode.NONE,
                        false);
        List<DataChangeEvent> events =
                deserializer.deserializeDataChangeRecord(
                        bytesRecord("u", "__toast_missing_not".getBytes()));
        assertThat(events).hasSize(1);
        assertThat(events.get(0).op()).isEqualTo(OperationType.REPLACE);
    }

    private static io.debezium.relational.Column dbzColumn(String name) {
        return io.debezium.relational.Column.editor()
                .name(name)
                .type("int4")
                .jdbcType(Types.INTEGER)
                .position(1)
                .create();
    }

    private static SourceRecord noteRecord(String op, Schema noteSchema, Object note) {
        Schema rowSchema =
                SchemaBuilder.struct()
                        .field("id", Schema.INT32_SCHEMA)
                        .field("note", noteSchema)
                        .optional()
                        .build();
        Schema envelopeSchema =
                SchemaBuilder.struct()
                        .field(Envelope.FieldName.BEFORE, rowSchema)
                        .field(Envelope.FieldName.AFTER, rowSchema)
                        .field(Envelope.FieldName.OPERATION, Schema.STRING_SCHEMA)
                        .build();
        return new SourceRecord(
                Collections.emptyMap(),
                Collections.emptyMap(),
                "server.public.orders",
                KEY_SCHEMA,
                key(1),
                envelopeSchema,
                new Struct(envelopeSchema)
                        .put(Envelope.FieldName.OPERATION, op)
                        .put(
                                Envelope.FieldName.AFTER,
                                new Struct(rowSchema).put("id", 1).put("note", note)));
    }

    private static SourceRecord bytesRecord(String op, Object note) {
        Schema rowSchema =
                SchemaBuilder.struct()
                        .field("id", Schema.INT32_SCHEMA)
                        .field("note", Schema.OPTIONAL_BYTES_SCHEMA)
                        .optional()
                        .build();
        Schema envelopeSchema =
                SchemaBuilder.struct()
                        .field(Envelope.FieldName.BEFORE, rowSchema)
                        .field(Envelope.FieldName.AFTER, rowSchema)
                        .field(Envelope.FieldName.OPERATION, Schema.STRING_SCHEMA)
                        .build();
        return new SourceRecord(
                Collections.emptyMap(),
                Collections.emptyMap(),
                "server.public.orders",
                KEY_SCHEMA,
                key(1),
                envelopeSchema,
                new Struct(envelopeSchema)
                        .put(Envelope.FieldName.OPERATION, op)
                        .put(
                                Envelope.FieldName.AFTER,
                                new Struct(rowSchema).put("id", 1).put("note", note)));
    }

    private static SourceRecord textRecord(String op, String note) {
        Schema rowSchema =
                SchemaBuilder.struct()
                        .field("id", Schema.INT32_SCHEMA)
                        .field("note", Schema.OPTIONAL_STRING_SCHEMA)
                        .optional()
                        .build();
        Schema envelopeSchema =
                SchemaBuilder.struct()
                        .field(Envelope.FieldName.BEFORE, rowSchema)
                        .field(Envelope.FieldName.AFTER, rowSchema)
                        .field(Envelope.FieldName.OPERATION, Schema.STRING_SCHEMA)
                        .build();
        return new SourceRecord(
                Collections.emptyMap(),
                Collections.emptyMap(),
                "server.public.orders",
                KEY_SCHEMA,
                key(1),
                envelopeSchema,
                new Struct(envelopeSchema)
                        .put(Envelope.FieldName.OPERATION, op)
                        .put(
                                Envelope.FieldName.AFTER,
                                new Struct(rowSchema).put("id", 1).put("note", note)));
    }

    private static PostgresEventDeserializer deserializer(DebeziumChangelogMode mode) {
        return deserializer(mode, false, DataTypes.INT());
    }

    private static PostgresEventDeserializer deserializer(
            DebeziumChangelogMode mode, boolean fill, DataType amountType) {
        PostgresEventDeserializer deserializer =
                new PostgresEventDeserializer(mode, Collections.emptyList(), false, null, fill);
        deserializer.setDeleteBeforeColumns(
                new io.debezium.relational.TableId(null, "public", "orders"),
                new HashSet<>(Arrays.asList("id", "amount")));
        deserializer
                .getCreateTableEventCache()
                .put(
                        new io.debezium.relational.TableId(null, "public", "orders"),
                        new CreateTableEvent(
                                TABLE_ID,
                                org.apache.flink.cdc.common.schema.Schema.newBuilder()
                                        .physicalColumn("id", DataTypes.INT().notNull())
                                        .physicalColumn("amount", amountType)
                                        .primaryKey("id")
                                        .build()));
        return deserializer;
    }

    private static Struct row(int id, int amount) {
        return new Struct(ROW_SCHEMA).put("id", id).put("amount", amount);
    }

    private static Struct key(int id) {
        return new Struct(KEY_SCHEMA).put("id", id);
    }

    private static SourceRecord record(String op, Struct before, Struct after, Struct key) {
        return new SourceRecord(
                Collections.emptyMap(),
                Collections.emptyMap(),
                "server.public.orders",
                KEY_SCHEMA,
                key,
                ENVELOPE_SCHEMA,
                new Struct(ENVELOPE_SCHEMA)
                        .put(Envelope.FieldName.OPERATION, op)
                        .put(Envelope.FieldName.BEFORE, before)
                        .put(Envelope.FieldName.AFTER, after));
    }
}
