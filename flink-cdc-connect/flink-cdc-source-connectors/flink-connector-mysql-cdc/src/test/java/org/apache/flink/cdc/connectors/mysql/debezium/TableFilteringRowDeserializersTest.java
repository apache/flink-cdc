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

package org.apache.flink.cdc.connectors.mysql.debezium;

import com.github.shyiko.mysql.binlog.event.DeleteRowsEventData;
import com.github.shyiko.mysql.binlog.event.Event;
import com.github.shyiko.mysql.binlog.event.EventType;
import com.github.shyiko.mysql.binlog.event.TableMapEventData;
import com.github.shyiko.mysql.binlog.event.UpdateRowsEventData;
import com.github.shyiko.mysql.binlog.event.WriteRowsEventData;
import com.github.shyiko.mysql.binlog.event.deserialization.ColumnType;
import com.github.shyiko.mysql.binlog.event.deserialization.EventDeserializer;
import com.github.shyiko.mysql.binlog.io.ByteArrayInputStream;
import io.debezium.connector.mysql.RowDeserializers;
import org.junit.jupiter.api.Test;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.Serializable;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.BitSet;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.function.LongPredicate;

import static org.assertj.core.api.Assertions.assertThat;

/** Tests for {@link TableFilteringRowDeserializers}. */
class TableFilteringRowDeserializersTest {

    private static final long CAPTURED = 85L;
    private static final long NOT_CAPTURED = 87L;

    private final Map<Long, TableMapEventData> tableMaps = new HashMap<>();

    TableFilteringRowDeserializersTest() {
        tableMaps.put(CAPTURED, tableMap(CAPTURED, "orders"));
        tableMaps.put(NOT_CAPTURED, tableMap(NOT_CAPTURED, "audit_log"));
    }

    @Test
    void testCapturedTableRowsDecodedAsByDebezium() throws IOException {
        byte[] write = writeRowsEvent(CAPTURED, row(1, "asha"), row(2, "ravi"));
        byte[] update = updateRowsEvent(CAPTURED, row(1, "asha"), row(1, "asha-paid"));
        byte[] delete = deleteRowsEvent(CAPTURED, row(2, "ravi"));

        List<Event> filtered =
                readAll(filteringDeserializer(id -> id == CAPTURED), write, update, delete);
        List<Event> debezium = readAll(debeziumDeserializer(), write, update, delete);

        assertThat(filtered).hasSize(3);
        WriteRowsEventData filteredWrite = filtered.get(0).getData();
        WriteRowsEventData debeziumWrite = debezium.get(0).getData();
        assertThat(filteredWrite.getTableId()).isEqualTo(CAPTURED);
        assertThat(filteredWrite.getIncludedColumns())
                .isEqualTo(debeziumWrite.getIncludedColumns());
        assertThat(filteredWrite.getRows()).hasSize(2);
        assertRowsEqual(filteredWrite.getRows(), debeziumWrite.getRows());
        assertThat(filteredWrite.getRows().get(1)[0]).isEqualTo(2);
        assertThat(filteredWrite.getRows().get(1)[1]).isEqualTo(bytes("ravi"));

        UpdateRowsEventData filteredUpdate = filtered.get(1).getData();
        UpdateRowsEventData debeziumUpdate = debezium.get(1).getData();
        assertThat(filteredUpdate.getIncludedColumnsBeforeUpdate())
                .isEqualTo(debeziumUpdate.getIncludedColumnsBeforeUpdate());
        assertThat(filteredUpdate.getIncludedColumns())
                .isEqualTo(debeziumUpdate.getIncludedColumns());
        assertThat(filteredUpdate.getRows()).hasSize(1);
        assertRowsEqual(
                Collections.singletonList(filteredUpdate.getRows().get(0).getKey()),
                Collections.singletonList(debeziumUpdate.getRows().get(0).getKey()));
        assertRowsEqual(
                Collections.singletonList(filteredUpdate.getRows().get(0).getValue()),
                Collections.singletonList(debeziumUpdate.getRows().get(0).getValue()));
        assertThat(filteredUpdate.getRows().get(0).getValue()[1]).isEqualTo(bytes("asha-paid"));

        DeleteRowsEventData filteredDelete = filtered.get(2).getData();
        DeleteRowsEventData debeziumDelete = debezium.get(2).getData();
        assertThat(filteredDelete.getRows()).hasSize(1);
        assertRowsEqual(filteredDelete.getRows(), debeziumDelete.getRows());
    }

    @Test
    void testUncapturedTableRowsSkippedAndStreamStaysAligned() throws IOException {
        List<Event> events =
                readAll(
                        filteringDeserializer(id -> id == CAPTURED),
                        writeRowsEvent(NOT_CAPTURED, row(10, "order 3 created"), row(11, "paid")),
                        updateRowsEvent(NOT_CAPTURED, row(10, "a"), row(10, "b")),
                        deleteRowsEvent(NOT_CAPTURED, row(11, "paid")),
                        writeRowsEvent(CAPTURED, row(3, "meena")));

        assertThat(events).hasSize(4);
        WriteRowsEventData skippedWrite = events.get(0).getData();
        assertThat(skippedWrite.getTableId()).isEqualTo(NOT_CAPTURED);
        assertThat(skippedWrite.getRows()).isEmpty();
        UpdateRowsEventData skippedUpdate = events.get(1).getData();
        assertThat(skippedUpdate.getTableId()).isEqualTo(NOT_CAPTURED);
        assertThat(skippedUpdate.getRows()).isEmpty();
        DeleteRowsEventData skippedDelete = events.get(2).getData();
        assertThat(skippedDelete.getTableId()).isEqualTo(NOT_CAPTURED);
        assertThat(skippedDelete.getRows()).isEmpty();

        WriteRowsEventData captured = events.get(3).getData();
        assertThat(captured.getTableId()).isEqualTo(CAPTURED);
        assertThat(captured.getRows()).hasSize(1);
        assertThat(captured.getRows().get(0)[0]).isEqualTo(3);
        assertThat(captured.getRows().get(0)[1]).isEqualTo(bytes("meena"));
    }

    @Test
    void testAllTablesDecodedWhenEveryTableIsCaptured() throws IOException {
        List<Event> events =
                readAll(
                        filteringDeserializer(id -> true),
                        writeRowsEvent(NOT_CAPTURED, row(10, "order 3 created")));

        WriteRowsEventData data = events.get(0).getData();
        assertThat(data.getRows()).hasSize(1);
        assertThat(data.getRows().get(0)[1]).isEqualTo(bytes("order 3 created"));
    }

    private EventDeserializer filteringDeserializer(LongPredicate isCaptured) {
        EventDeserializer deserializer = new EventDeserializer();
        deserializer.setEventDataDeserializer(
                EventType.EXT_WRITE_ROWS,
                new TableFilteringRowDeserializers.WriteRowsDeserializer(tableMaps, isCaptured)
                        .setMayContainExtraInformation(true));
        deserializer.setEventDataDeserializer(
                EventType.EXT_UPDATE_ROWS,
                new TableFilteringRowDeserializers.UpdateRowsDeserializer(tableMaps, isCaptured)
                        .setMayContainExtraInformation(true));
        deserializer.setEventDataDeserializer(
                EventType.EXT_DELETE_ROWS,
                new TableFilteringRowDeserializers.DeleteRowsDeserializer(tableMaps, isCaptured)
                        .setMayContainExtraInformation(true));
        return deserializer;
    }

    private EventDeserializer debeziumDeserializer() {
        EventDeserializer deserializer = new EventDeserializer();
        deserializer.setEventDataDeserializer(
                EventType.EXT_WRITE_ROWS,
                new RowDeserializers.WriteRowsDeserializer(tableMaps)
                        .setMayContainExtraInformation(true));
        deserializer.setEventDataDeserializer(
                EventType.EXT_UPDATE_ROWS,
                new RowDeserializers.UpdateRowsDeserializer(tableMaps)
                        .setMayContainExtraInformation(true));
        deserializer.setEventDataDeserializer(
                EventType.EXT_DELETE_ROWS,
                new RowDeserializers.DeleteRowsDeserializer(tableMaps)
                        .setMayContainExtraInformation(true));
        return deserializer;
    }

    private static List<Event> readAll(EventDeserializer deserializer, byte[]... events)
            throws IOException {
        ByteArrayOutputStream stream = new ByteArrayOutputStream();
        for (byte[] event : events) {
            stream.write(event);
        }
        ByteArrayInputStream in = new ByteArrayInputStream(stream.toByteArray());
        List<Event> result = new ArrayList<>();
        for (Event event; (event = deserializer.nextEvent(in)) != null; ) {
            result.add(event);
        }
        return result;
    }

    private static void assertRowsEqual(
            List<Serializable[]> actual, List<Serializable[]> expected) {
        assertThat(actual).hasSameSizeAs(expected);
        for (int i = 0; i < actual.size(); i++) {
            assertThat(actual.get(i)).containsExactly(expected.get(i));
        }
    }

    /** Table (id INT, name VARCHAR(40)), as a TABLE_MAP event describes it. */
    private static TableMapEventData tableMap(long tableId, String table) {
        TableMapEventData data = new TableMapEventData();
        data.setTableId(tableId);
        data.setDatabase("shop");
        data.setTable(table);
        data.setColumnTypes(
                new byte[] {(byte) ColumnType.LONG.getCode(), (byte) ColumnType.VARCHAR.getCode()});
        data.setColumnMetadata(new int[] {0, 160});
        data.setColumnNullability(new BitSet());
        return data;
    }

    /** One row image: an all-present null bitmap, the INT, then the VARCHAR with its length. */
    private static byte[] row(int id, String name) {
        byte[] text = bytes(name);
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        out.write(0);
        out.write(id & 0xFF);
        out.write((id >> 8) & 0xFF);
        out.write((id >> 16) & 0xFF);
        out.write((id >> 24) & 0xFF);
        out.write(text.length);
        out.write(text, 0, text.length);
        return out.toByteArray();
    }

    private static byte[] writeRowsEvent(long tableId, byte[]... rows) {
        return rowsEvent(EventType.EXT_WRITE_ROWS, tableId, 1, rows);
    }

    private static byte[] updateRowsEvent(long tableId, byte[] before, byte[] after) {
        return rowsEvent(EventType.EXT_UPDATE_ROWS, tableId, 2, before, after);
    }

    private static byte[] deleteRowsEvent(long tableId, byte[]... rows) {
        return rowsEvent(EventType.EXT_DELETE_ROWS, tableId, 1, rows);
    }

    /** A v2 row event without checksum: 19-byte header, post-header, column bitmaps, rows. */
    private static byte[] rowsEvent(EventType type, long tableId, int bitmaps, byte[]... rows) {
        ByteArrayOutputStream body = new ByteArrayOutputStream();
        writeLittleEndian(body, tableId, 6);
        writeLittleEndian(body, 0, 2); // flags
        writeLittleEndian(body, 2, 2); // extra data length, counting itself
        body.write(2); // column count
        for (int i = 0; i < bitmaps; i++) {
            body.write(0b11); // both columns present
        }
        for (byte[] row : rows) {
            body.write(row, 0, row.length);
        }
        byte[] data = body.toByteArray();

        ByteArrayOutputStream event = new ByteArrayOutputStream();
        writeLittleEndian(event, 1798800397L, 4); // timestamp
        event.write(eventTypeCode(type));
        writeLittleEndian(event, 1, 4); // server id
        writeLittleEndian(event, 19 + data.length, 4); // event length
        writeLittleEndian(event, 0, 4); // next position
        writeLittleEndian(event, 0, 2); // flags
        event.write(data, 0, data.length);
        return event.toByteArray();
    }

    private static int eventTypeCode(EventType type) {
        switch (type) {
            case EXT_WRITE_ROWS:
                return 30;
            case EXT_UPDATE_ROWS:
                return 31;
            case EXT_DELETE_ROWS:
                return 32;
            default:
                throw new IllegalArgumentException(type.toString());
        }
    }

    private static void writeLittleEndian(ByteArrayOutputStream out, long value, int length) {
        for (int i = 0; i < length; i++) {
            out.write((int) (value >> (8 * i)) & 0xFF);
        }
    }

    private static byte[] bytes(String text) {
        return text.getBytes(StandardCharsets.UTF_8);
    }
}
