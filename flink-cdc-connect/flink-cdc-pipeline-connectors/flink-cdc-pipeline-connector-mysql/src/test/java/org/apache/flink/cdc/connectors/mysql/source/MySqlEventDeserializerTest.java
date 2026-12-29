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

import org.apache.flink.cdc.common.data.RecordData;
import org.apache.flink.cdc.common.event.CreateTableEvent;
import org.apache.flink.cdc.common.event.DataChangeEvent;
import org.apache.flink.cdc.common.event.DropTableEvent;
import org.apache.flink.cdc.common.event.TableId;
import org.apache.flink.cdc.common.types.DataTypes;
import org.apache.flink.cdc.debezium.table.DebeziumChangelogMode;

import io.debezium.data.Envelope;
import io.debezium.data.geometry.Geometry;
import org.apache.kafka.connect.data.Schema;
import org.apache.kafka.connect.data.SchemaBuilder;
import org.apache.kafka.connect.data.Struct;
import org.apache.kafka.connect.source.SourceRecord;
import org.junit.jupiter.api.Test;

import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Base64;
import java.util.Collections;
import java.util.List;

import static io.debezium.connector.AbstractSourceInfo.DATABASE_NAME_KEY;
import static io.debezium.connector.AbstractSourceInfo.TABLE_NAME_KEY;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Tests for {@link MySqlEventDeserializer}. */
class MySqlEventDeserializerTest {

    private static final String DATABASE_NAME = "db1";
    private static final String TABLE_NAME = "geo_table";
    private static final String GEOMETRY_COLUMN = "shape";

    /**
     * Builds the raw WKB for a self-intersecting "bow-tie" polygon ring, which the esri geometry
     * library can parse but refuses to re-export (mirrors what MySQL returns for an invalid POLYGON
     * such as `ST_GeomFromText('POLYGON((0 0, 10 10, 10 0, 0 10, 0 0))')`).
     */
    private static byte[] corruptedPolygonWkb() {
        double[][] points = {{0, 0}, {10, 10}, {10, 0}, {0, 10}, {0, 0}};
        ByteBuffer buffer =
                ByteBuffer.allocate(1 + 4 + 4 + 4 + points.length * 16)
                        .order(ByteOrder.LITTLE_ENDIAN);
        buffer.put((byte) 1); // little endian
        buffer.putInt(3); // wkbPolygon
        buffer.putInt(1); // numRings
        buffer.putInt(points.length); // numPoints
        for (double[] point : points) {
            buffer.putDouble(point[0]);
            buffer.putDouble(point[1]);
        }
        return buffer.array();
    }

    private static SourceRecord createRecordWithPolygon(byte[] wkb) {
        Schema geometrySchema = Geometry.builder().optional().build();
        Schema sourceSchema =
                SchemaBuilder.struct()
                        .name("source")
                        .field(DATABASE_NAME_KEY, Schema.STRING_SCHEMA)
                        .field(TABLE_NAME_KEY, Schema.STRING_SCHEMA)
                        .build();
        Schema rowSchema =
                SchemaBuilder.struct()
                        .name("row")
                        .field("id", Schema.INT32_SCHEMA)
                        .field(GEOMETRY_COLUMN, geometrySchema)
                        .build();
        Envelope envelope =
                Envelope.defineSchema()
                        .withName("test.Envelope")
                        .withRecord(rowSchema)
                        .withSource(sourceSchema)
                        .build();

        Struct source =
                new Struct(sourceSchema)
                        .put(DATABASE_NAME_KEY, DATABASE_NAME)
                        .put(TABLE_NAME_KEY, TABLE_NAME);
        Struct after =
                new Struct(rowSchema)
                        .put("id", 1)
                        .put(GEOMETRY_COLUMN, Geometry.createValue(geometrySchema, wkb, null));
        Struct envelopeStruct = envelope.create(after, source, Instant.now());

        return new SourceRecord(
                Collections.emptyMap(),
                Collections.emptyMap(),
                "test-topic",
                null,
                envelope.schema(),
                envelopeStruct);
    }

    /** Caches the table schema, as the record emitter does before deserializing a record. */
    private static void applyTableSchema(
            MySqlEventDeserializer deserializer, boolean nullableGeometry) {
        deserializer.applyChangeEvent(
                new CreateTableEvent(
                        TableId.tableId(DATABASE_NAME, TABLE_NAME),
                        org.apache.flink.cdc.common.schema.Schema.newBuilder()
                                .physicalColumn("id", DataTypes.INT().notNull())
                                .physicalColumn(
                                        GEOMETRY_COLUMN,
                                        nullableGeometry
                                                ? DataTypes.STRING()
                                                : DataTypes.STRING().notNull())
                                .primaryKey("id")
                                .build()));
    }

    private static MySqlEventDeserializer createDeserializer(
            MySqlEventDeserializer.GeometryCorruptedHandlingMode mode) {
        return new MySqlEventDeserializer(
                DebeziumChangelogMode.ALL, false, new ArrayList<>(), false, true, false, mode);
    }

    @Test
    void testCreateTableCacheUsesDatabaseAsCatalog() {
        MySqlEventDeserializer deserializer =
                new MySqlEventDeserializer(DebeziumChangelogMode.ALL, true, true, false);
        TableId tableId = TableId.tableId("inventory", "orders");
        org.apache.flink.cdc.common.schema.Schema schema =
                org.apache.flink.cdc.common.schema.Schema.newBuilder()
                        .physicalColumn("id", DataTypes.INT())
                        .build();
        deserializer.applyChangeEvent(new CreateTableEvent(tableId, schema));

        // Debezium considers catalog.table and schema.table equal, so check the fields directly.
        assertThat(deserializer.getCreateTableEventCache().keySet())
                .singleElement()
                .satisfies(
                        key -> {
                            assertThat(key.catalog()).isEqualTo("inventory");
                            assertThat(key.schema()).isNull();
                            assertThat(key.table()).isEqualTo("orders");
                        });

        deserializer.applyChangeEvent(new DropTableEvent(tableId));
        assertThat(deserializer.getCreateTableEventCache()).isEmpty();
    }

    @Test
    void testCorruptedGeometryFailsJobByDefault() {
        SourceRecord record = createRecordWithPolygon(corruptedPolygonWkb());
        MySqlEventDeserializer deserializer =
                createDeserializer(MySqlEventDeserializer.GeometryCorruptedHandlingMode.FAIL);

        assertThatThrownBy(() -> deserializer.deserializeDataChangeRecord(record))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining(TABLE_NAME)
                .hasMessageContaining(GEOMETRY_COLUMN);
    }

    @Test
    void testCorruptedGeometryEmitsNullWhenModeIsNull() throws Exception {
        SourceRecord record = createRecordWithPolygon(corruptedPolygonWkb());
        MySqlEventDeserializer deserializer =
                createDeserializer(MySqlEventDeserializer.GeometryCorruptedHandlingMode.NULL);
        applyTableSchema(deserializer, true);

        List<DataChangeEvent> events = deserializer.deserializeDataChangeRecord(record);

        assertThat(events).hasSize(1);
        RecordData after = events.get(0).after();
        assertThat(after.isNullAt(1)).isTrue();
    }

    @Test
    void testCorruptedGeometryFailsInNullModeForNotNullColumn() {
        SourceRecord record = createRecordWithPolygon(corruptedPolygonWkb());
        MySqlEventDeserializer deserializer =
                createDeserializer(MySqlEventDeserializer.GeometryCorruptedHandlingMode.NULL);
        applyTableSchema(deserializer, false);

        assertThatThrownBy(() -> deserializer.deserializeDataChangeRecord(record))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining(TABLE_NAME)
                .hasMessageContaining(GEOMETRY_COLUMN)
                .hasMessageContaining("NOT NULL");
    }

    @Test
    void testCorruptedGeometryEmitsRawWkbWhenModeIsRaw() throws Exception {
        byte[] wkb = corruptedPolygonWkb();
        SourceRecord record = createRecordWithPolygon(wkb);
        MySqlEventDeserializer deserializer =
                createDeserializer(MySqlEventDeserializer.GeometryCorruptedHandlingMode.RAW);

        List<DataChangeEvent> events = deserializer.deserializeDataChangeRecord(record);

        assertThat(events).hasSize(1);
        RecordData after = events.get(0).after();
        assertThat(after.isNullAt(1)).isFalse();
        String rawValue = after.getString(1).toString();
        assertThat(rawValue).contains("\"wkb\":").contains("\"srid\":0");

        // the embedded base64 must decode back to the exact original WKB bytes
        int wkbStart = rawValue.indexOf("\"wkb\":\"") + 7;
        int wkbEnd = rawValue.indexOf('"', wkbStart);
        byte[] decoded = Base64.getDecoder().decode(rawValue.substring(wkbStart, wkbEnd));
        assertThat(decoded).isEqualTo(wkb);
    }

    @Test
    void testValidGeometryIsConvertedNormally() throws Exception {
        // a simple, non-self-intersecting triangle
        double[][] points = {{0, 0}, {10, 0}, {5, 10}, {0, 0}};
        ByteBuffer buffer =
                ByteBuffer.allocate(1 + 4 + 4 + 4 + points.length * 16)
                        .order(ByteOrder.LITTLE_ENDIAN);
        buffer.put((byte) 1);
        buffer.putInt(3);
        buffer.putInt(1);
        buffer.putInt(points.length);
        for (double[] point : points) {
            buffer.putDouble(point[0]);
            buffer.putDouble(point[1]);
        }

        SourceRecord record = createRecordWithPolygon(buffer.array());
        MySqlEventDeserializer deserializer =
                createDeserializer(MySqlEventDeserializer.GeometryCorruptedHandlingMode.FAIL);

        List<DataChangeEvent> events = deserializer.deserializeDataChangeRecord(record);

        assertThat(events).hasSize(1);
        RecordData after = events.get(0).after();
        assertThat(after.isNullAt(1)).isFalse();
        assertThat(after.getString(1).toString()).contains("\"type\":\"Polygon\"");
    }
}
