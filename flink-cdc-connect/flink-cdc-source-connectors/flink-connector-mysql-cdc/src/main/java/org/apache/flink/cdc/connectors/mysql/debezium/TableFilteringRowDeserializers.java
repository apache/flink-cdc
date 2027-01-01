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

import org.apache.flink.cdc.common.annotation.Internal;

import com.github.shyiko.mysql.binlog.event.DeleteRowsEventData;
import com.github.shyiko.mysql.binlog.event.TableMapEventData;
import com.github.shyiko.mysql.binlog.event.UpdateRowsEventData;
import com.github.shyiko.mysql.binlog.event.WriteRowsEventData;
import com.github.shyiko.mysql.binlog.io.ByteArrayInputStream;
import io.debezium.connector.mysql.RowDeserializers;

import java.io.IOException;
import java.io.Serializable;
import java.util.AbstractMap;
import java.util.BitSet;
import java.util.Collections;
import java.util.LinkedList;
import java.util.List;
import java.util.Map;
import java.util.function.LongPredicate;

/**
 * Debezium's row event deserializers that do not decode the rows of tables the source does not
 * capture. The table id comes first in a row event, so an uncaptured table's event is answered with
 * no rows and the binlog client skips the rest of it. Captured tables are decoded as by Debezium;
 * the layout read here is that of mysql-binlog-connector-java's row event deserializers.
 *
 * <p>The table id cannot be peeked with mark/reset: the stream's reset() does not restore the bytes
 * left in the event, so the last row would be cut short.
 */
@Internal
public final class TableFilteringRowDeserializers {

    private TableFilteringRowDeserializers() {}

    /** Reads the flags and extra data after the table id, and returns the column count. */
    private static int readColumnCount(ByteArrayInputStream in, boolean mayContainExtraInformation)
            throws IOException {
        in.readInteger(2); // flags
        if (mayContainExtraInformation) {
            int extraInfoLength = in.readInteger(2);
            in.skip(extraInfoLength - 2);
        }
        return in.readPackedInteger();
    }

    /** {@link RowDeserializers.WriteRowsDeserializer} skipping uncaptured tables. */
    public static class WriteRowsDeserializer extends RowDeserializers.WriteRowsDeserializer {

        private final LongPredicate isCaptured;
        private boolean mayContainExtraInformation;

        public WriteRowsDeserializer(
                Map<Long, TableMapEventData> tableMapEventByTableId, LongPredicate isCaptured) {
            super(tableMapEventByTableId);
            this.isCaptured = isCaptured;
        }

        @Override
        public WriteRowsDeserializer setMayContainExtraInformation(
                boolean mayContainExtraInformation) {
            super.setMayContainExtraInformation(mayContainExtraInformation);
            this.mayContainExtraInformation = mayContainExtraInformation;
            return this;
        }

        @Override
        public WriteRowsEventData deserialize(ByteArrayInputStream in) throws IOException {
            WriteRowsEventData data = new WriteRowsEventData();
            data.setTableId(in.readLong(6));
            if (!isCaptured.test(data.getTableId())) {
                data.setRows(Collections.emptyList());
                return data;
            }
            BitSet columns = in.readBitSet(readColumnCount(in, mayContainExtraInformation), true);
            data.setIncludedColumns(columns);
            List<Serializable[]> rows = new LinkedList<>();
            while (in.available() > 0) {
                rows.add(deserializeRow(data.getTableId(), columns, in));
            }
            data.setRows(rows);
            return data;
        }
    }

    /** {@link RowDeserializers.UpdateRowsDeserializer} skipping uncaptured tables. */
    public static class UpdateRowsDeserializer extends RowDeserializers.UpdateRowsDeserializer {

        private final LongPredicate isCaptured;
        private boolean mayContainExtraInformation;

        public UpdateRowsDeserializer(
                Map<Long, TableMapEventData> tableMapEventByTableId, LongPredicate isCaptured) {
            super(tableMapEventByTableId);
            this.isCaptured = isCaptured;
        }

        @Override
        public UpdateRowsDeserializer setMayContainExtraInformation(
                boolean mayContainExtraInformation) {
            super.setMayContainExtraInformation(mayContainExtraInformation);
            this.mayContainExtraInformation = mayContainExtraInformation;
            return this;
        }

        @Override
        public UpdateRowsEventData deserialize(ByteArrayInputStream in) throws IOException {
            UpdateRowsEventData data = new UpdateRowsEventData();
            data.setTableId(in.readLong(6));
            if (!isCaptured.test(data.getTableId())) {
                data.setRows(Collections.emptyList());
                return data;
            }
            int columnCount = readColumnCount(in, mayContainExtraInformation);
            BitSet before = in.readBitSet(columnCount, true);
            BitSet after = in.readBitSet(columnCount, true);
            data.setIncludedColumnsBeforeUpdate(before);
            data.setIncludedColumns(after);
            List<Map.Entry<Serializable[], Serializable[]>> rows = new LinkedList<>();
            while (in.available() > 0) {
                rows.add(
                        new AbstractMap.SimpleEntry<>(
                                deserializeRow(data.getTableId(), before, in),
                                deserializeRow(data.getTableId(), after, in)));
            }
            data.setRows(rows);
            return data;
        }
    }

    /** {@link RowDeserializers.DeleteRowsDeserializer} skipping uncaptured tables. */
    public static class DeleteRowsDeserializer extends RowDeserializers.DeleteRowsDeserializer {

        private final LongPredicate isCaptured;
        private boolean mayContainExtraInformation;

        public DeleteRowsDeserializer(
                Map<Long, TableMapEventData> tableMapEventByTableId, LongPredicate isCaptured) {
            super(tableMapEventByTableId);
            this.isCaptured = isCaptured;
        }

        @Override
        public DeleteRowsDeserializer setMayContainExtraInformation(
                boolean mayContainExtraInformation) {
            super.setMayContainExtraInformation(mayContainExtraInformation);
            this.mayContainExtraInformation = mayContainExtraInformation;
            return this;
        }

        @Override
        public DeleteRowsEventData deserialize(ByteArrayInputStream in) throws IOException {
            DeleteRowsEventData data = new DeleteRowsEventData();
            data.setTableId(in.readLong(6));
            if (!isCaptured.test(data.getTableId())) {
                data.setRows(Collections.emptyList());
                return data;
            }
            BitSet columns = in.readBitSet(readColumnCount(in, mayContainExtraInformation), true);
            data.setIncludedColumns(columns);
            List<Serializable[]> rows = new LinkedList<>();
            while (in.available() > 0) {
                rows.add(deserializeRow(data.getTableId(), columns, in));
            }
            data.setRows(rows);
            return data;
        }
    }
}
