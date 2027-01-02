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

package org.apache.flink.cdc.connectors.mysql.source.reader;

import org.apache.flink.api.connector.source.SourceOutput;
import org.apache.flink.cdc.connectors.mysql.schema.PositionedTableChange;
import org.apache.flink.cdc.connectors.mysql.schema.PositionedTableChange.Removal;
import org.apache.flink.cdc.connectors.mysql.source.metrics.MySqlSourceReaderMetrics;
import org.apache.flink.cdc.connectors.mysql.source.offset.BinlogOffset;
import org.apache.flink.cdc.connectors.mysql.source.split.MySqlBinlogSplitState;
import org.apache.flink.cdc.connectors.mysql.source.split.MySqlSplit;
import org.apache.flink.cdc.connectors.mysql.source.split.MySqlSplitSerializer;
import org.apache.flink.cdc.connectors.mysql.source.split.MySqlSplitState;
import org.apache.flink.cdc.connectors.mysql.source.split.SourceRecords;
import org.apache.flink.cdc.connectors.mysql.source.utils.RecordUtils;
import org.apache.flink.cdc.debezium.DebeziumDeserializationSchema;
import org.apache.flink.cdc.debezium.history.FlinkJsonTableChangeSerializer;
import org.apache.flink.connector.base.source.reader.RecordEmitter;
import org.apache.flink.util.Collector;

import io.debezium.document.Array;
import io.debezium.relational.Table;
import io.debezium.relational.TableId;
import io.debezium.relational.history.HistoryRecord;
import io.debezium.relational.history.TableChanges;
import org.apache.kafka.connect.source.SourceRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.annotation.Nullable;

import java.util.Arrays;
import java.util.Iterator;
import java.util.regex.Pattern;

/**
 * The {@link RecordEmitter} implementation for {@link MySqlSourceReader}.
 *
 * <p>The {@link RecordEmitter} buffers the snapshot records of split and call the binlog reader to
 * emit records rather than emit the records directly.
 */
public class MySqlRecordEmitter<T> implements RecordEmitter<SourceRecords, T, MySqlSplitState> {

    private static final Logger LOG = LoggerFactory.getLogger(MySqlRecordEmitter.class);
    private static final FlinkJsonTableChangeSerializer TABLE_CHANGE_SERIALIZER =
            new FlinkJsonTableChangeSerializer();
    private static final Pattern REMOVES_ROWS_PATTERN =
            Pattern.compile(
                    "(\\s|/\\*.*?\\*/)*(TRUNCATE|DROP(\\s|/\\*.*?\\*/)+TABLE)\\b",
                    Pattern.CASE_INSENSITIVE | Pattern.DOTALL);

    private final DebeziumDeserializationSchema<T> debeziumDeserializationSchema;
    private final MySqlSourceReaderMetrics sourceReaderMetrics;
    private final boolean includeSchemaChanges;
    private final boolean includeHeartbeatEvents;
    private final boolean includeTransactionMetadataEvents;
    private final OutputCollector<T> outputCollector;

    public MySqlRecordEmitter(
            DebeziumDeserializationSchema<T> debeziumDeserializationSchema,
            MySqlSourceReaderMetrics sourceReaderMetrics,
            boolean includeSchemaChanges,
            boolean includeHeartbeatEvents,
            boolean includeTransactionMetadataEvents) {
        this.debeziumDeserializationSchema = debeziumDeserializationSchema;
        this.sourceReaderMetrics = sourceReaderMetrics;
        this.includeSchemaChanges = includeSchemaChanges;
        this.includeHeartbeatEvents = includeHeartbeatEvents;
        this.includeTransactionMetadataEvents = includeTransactionMetadataEvents;
        this.outputCollector = new OutputCollector<>();
    }

    @Override
    public void emitRecord(
            SourceRecords sourceRecords, SourceOutput<T> output, MySqlSplitState splitState)
            throws Exception {
        final Iterator<SourceRecord> elementIterator = sourceRecords.iterator();
        while (elementIterator.hasNext()) {
            processElement(elementIterator.next(), output, splitState);
        }
    }

    protected void processElement(
            SourceRecord element, SourceOutput<T> output, MySqlSplitState splitState)
            throws Exception {
        if (RecordUtils.isWatermarkEvent(element)) {
            BinlogOffset watermark = RecordUtils.getWatermark(element);
            if (RecordUtils.isHighWatermarkEvent(element) && splitState.isSnapshotSplitState()) {
                splitState.asSnapshotSplitState().setHighWatermark(watermark);
                final byte[] tableSchemas = RecordUtils.getTableSchemas(element);
                if (tableSchemas != null) {
                    splitState
                            .asSnapshotSplitState()
                            .setTableSchemas(
                                    MySqlSplitSerializer.deserializeTableSchemas(tableSchemas));
                }
            }
        } else if (RecordUtils.isSchemaChangeEvent(element) && splitState.isBinlogSplitState()) {
            HistoryRecord historyRecord = RecordUtils.getHistoryRecord(element);
            Array tableChanges =
                    historyRecord.document().getArray(HistoryRecord.Fields.TABLE_CHANGES);
            TableChanges changes = TABLE_CHANGE_SERIALIZER.deserialize(tableChanges, true);
            final MySqlBinlogSplitState binlogSplitState = splitState.asBinlogSplitState();
            // The starting offset can still be before the DDL statement. After a restart, the
            // events in between must not be read with the new schema.
            final BinlogOffset validFrom = RecordUtils.getBinlogPositionAfterSchemaChange(element);
            final boolean isTableSchemaUpdate = RecordUtils.isTableSchemaUpdate(historyRecord);
            for (TableChanges.TableChange tableChange : changes) {
                final TableChanges.TableChange previous =
                        binlogSplitState.getTableSchemas().get(tableChange.getId());
                binlogSplitState.recordSchema(
                        tableChange.getId(),
                        isTableSchemaUpdate
                                ? updateTableSchema(
                                        previous,
                                        tableChange,
                                        RecordUtils.getRemoval(historyRecord),
                                        validFrom)
                                : new PositionedTableChange(
                                        tableChange,
                                        validFrom,
                                        null,
                                        getSplitTable(previous, tableChange)));
            }
            if (includeSchemaChanges && !isTableSchemaUpdate) {
                BinlogOffset position = RecordUtils.getBinlogPosition(element);
                binlogSplitState.setStartingOffset(position);
                if (!removesRowsBeforeSnapshot(
                        element, historyRecord, validFrom, binlogSplitState)) {
                    emitElement(element, output);
                }
            }
        } else if (RecordUtils.isDataChangeRecord(element)) {
            updateStartingOffsetForSplit(splitState, element);
            reportMetrics(element);
            emitElement(element, output);
        } else if (RecordUtils.isHeartbeatEvent(element)) {
            updateStartingOffsetForSplit(splitState, element);
            if (includeHeartbeatEvents) {
                emitElement(element, output);
            }
        } else if (RecordUtils.isTransactionMetadataEvent(element)) {
            updateStartingOffsetForSplit(splitState, element);
            if (includeTransactionMetadataEvents) {
                emitElement(element, output);
            }
        } else {
            // unknown element
            LOG.info("Meet unknown element {}, just skip.", element);
        }
    }

    private static PositionedTableChange updateTableSchema(
            @Nullable TableChanges.TableChange previous,
            TableChanges.TableChange tableChange,
            @Nullable Removal removal,
            BinlogOffset offset) {
        if (removal != null) {
            // keep the last known schema, the new table can still have the same columns
            return new PositionedTableChange(
                    previous == null ? tableChange : previous,
                    offset,
                    removal,
                    PositionedTableChange.splitTableOf(previous));
        }
        // the schema is read with the first row, but it is valid since the table was removed
        final BinlogOffset removedAt = PositionedTableChange.validFromOf(previous);
        return new PositionedTableChange(
                tableChange,
                removedAt == null ? offset : removedAt,
                null,
                getSplitTable(previous, tableChange));
    }

    /** The primary key from before the statement still decides which split a row belongs to. */
    @Nullable
    private static Table getSplitTable(
            @Nullable TableChanges.TableChange previous, TableChanges.TableChange tableChange) {
        final Table splitTable = PositionedTableChange.splitTableOf(previous);
        if (splitTable != null || previous == null) {
            return splitTable;
        }
        return previous.getTable()
                        .primaryKeyColumnNames()
                        .equals(tableChange.getTable().primaryKeyColumnNames())
                ? null
                : previous.getTable();
    }

    /**
     * The binlog reading can start before the snapshot of a table. A statement that removed all
     * rows of the table before its snapshot must not remove the rows of the snapshot downstream.
     */
    private static boolean removesRowsBeforeSnapshot(
            SourceRecord element,
            HistoryRecord historyRecord,
            BinlogOffset offset,
            MySqlBinlogSplitState splitState) {
        final String ddl = historyRecord.document().getString(HistoryRecord.Fields.DDL_STATEMENTS);
        if (ddl == null || !REMOVES_ROWS_PATTERN.matcher(ddl).lookingAt()) {
            return false;
        }
        // DROP TABLE a, b has a record with its own statement for each table, but with the names of
        // both tables
        final TableId tableIds = RecordUtils.getTableId(element);
        final String[] tables = tableIds.table().split(",");
        return Arrays.stream(tables)
                .filter(table -> tables.length == 1 || ddl.contains("`" + table + "`"))
                .anyMatch(
                        table ->
                                splitState.isContainedInSnapshot(
                                        new TableId(tableIds.catalog(), null, table), offset));
    }

    private void updateStartingOffsetForSplit(MySqlSplitState splitState, SourceRecord element) {
        if (splitState.isBinlogSplitState()) {
            BinlogOffset position = RecordUtils.getBinlogPosition(element);
            splitState.asBinlogSplitState().setStartingOffset(position);
        }
    }

    private void emitElement(SourceRecord element, SourceOutput<T> output) throws Exception {
        outputCollector.output = output;
        outputCollector.currentMessageTimestamp = RecordUtils.getMessageTimestamp(element);
        debeziumDeserializationSchema.deserialize(element, outputCollector);
    }

    public void applySplit(MySqlSplit split) {}

    private void reportMetrics(SourceRecord element) {

        Long messageTimestamp = RecordUtils.getMessageTimestamp(element);

        if (messageTimestamp != null && messageTimestamp > 0L) {
            // report fetch delay
            Long fetchTimestamp = RecordUtils.getFetchTimestamp(element);
            if (fetchTimestamp != null && fetchTimestamp >= messageTimestamp) {
                // report fetch delay
                sourceReaderMetrics.recordFetchDelay(fetchTimestamp - messageTimestamp);
            }
        }
    }

    private static class OutputCollector<T> implements Collector<T> {
        private SourceOutput<T> output;
        private Long currentMessageTimestamp;

        @Override
        public void collect(T record) {
            if (currentMessageTimestamp != null && currentMessageTimestamp > 0) {
                // Only binlog event contains a valid timestamp. We use the output with timestamp to
                // report the event time and let the source operator to report
                // "currentEmitEventTimeLag" correctly.
                output.collect(record, currentMessageTimestamp);
            } else {
                // Records in snapshot mode have a zero timestamp in the message. We use the output
                // without timestamp to collect the record. Metric "currentEmitEventTimeLag" will
                // not be updated in the source operator in this case.
                output.collect(record);
            }
        }

        @Override
        public void close() {
            // do nothing
        }
    }
}
