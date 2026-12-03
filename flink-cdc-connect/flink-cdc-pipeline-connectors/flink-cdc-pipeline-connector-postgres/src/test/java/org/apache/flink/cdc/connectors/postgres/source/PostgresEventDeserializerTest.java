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

import io.debezium.data.Envelope;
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
import java.util.Arrays;
import java.util.Collections;
import java.util.HashSet;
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

    @Test
    void testAllRejectsMissingBeforeWithActionableError() {
        PostgresEventDeserializer deserializer = deserializer(DebeziumChangelogMode.ALL);
        SourceRecord record = record("u", null, row(1, 100), key(1));

        assertThatThrownBy(() -> deserializer.deserializeDataChangeRecord(record))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("public.orders")
                .hasMessageContaining("UPDATE")
                .hasMessageContaining("changelog-mode='all'")
                .hasMessageContaining("REPLICA IDENTITY FULL");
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

    @Test
    void testAllRejectsIncompleteRequiredBeforeValues() {
        assertThatThrownBy(
                        () ->
                                deserializer(DebeziumChangelogMode.ALL)
                                        .deserializeDataChangeRecord(
                                                record(
                                                        "d",
                                                        new Struct(ROW_SCHEMA).put("id", 1),
                                                        null,
                                                        key(1))))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContainingAll("DELETE", "amount", "REPLICA IDENTITY FULL");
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
