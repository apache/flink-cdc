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

package org.apache.flink.cdc.connectors.mysql.debezium.task;

import org.apache.flink.cdc.common.annotation.VisibleForTesting;
import org.apache.flink.cdc.connectors.mysql.debezium.dispatcher.EventDispatcherImpl;
import org.apache.flink.cdc.connectors.mysql.debezium.dispatcher.SignalEventDispatcher;
import org.apache.flink.cdc.connectors.mysql.debezium.reader.StoppableChangeEventSourceContext;
import org.apache.flink.cdc.connectors.mysql.schema.PositionedTableChange.Removal;
import org.apache.flink.cdc.connectors.mysql.source.config.MySqlSourceConfig;
import org.apache.flink.cdc.connectors.mysql.source.offset.BinlogOffset;
import org.apache.flink.cdc.connectors.mysql.source.split.MySqlBinlogSplit;
import org.apache.flink.cdc.connectors.mysql.source.utils.RecordUtils;
import org.apache.flink.cdc.connectors.mysql.source.utils.StatementUtils;

import com.github.shyiko.mysql.binlog.event.Event;
import com.github.shyiko.mysql.binlog.event.EventType;
import com.github.shyiko.mysql.binlog.event.QueryEventData;
import com.github.shyiko.mysql.binlog.event.TableMapEventData;
import io.debezium.DebeziumException;
import io.debezium.connector.mysql.MySqlConnection;
import io.debezium.connector.mysql.MySqlConnectorConfig;
import io.debezium.connector.mysql.MySqlDatabaseSchema;
import io.debezium.connector.mysql.MySqlOffsetContext;
import io.debezium.connector.mysql.MySqlPartition;
import io.debezium.connector.mysql.MySqlStreamingChangeEventSource;
import io.debezium.connector.mysql.MySqlStreamingChangeEventSourceMetrics;
import io.debezium.connector.mysql.MySqlTaskContext;
import io.debezium.pipeline.ErrorHandler;
import io.debezium.relational.Table;
import io.debezium.relational.TableId;
import io.debezium.schema.SchemaChangeEvent;
import io.debezium.schema.SchemaChangeEvent.SchemaChangeEventType;
import io.debezium.util.Clock;
import org.apache.commons.lang3.StringUtils;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.annotation.Nullable;

import java.time.Instant;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.function.Predicate;

import static org.apache.flink.cdc.connectors.mysql.source.assigners.MySqlBinlogSplitAssigner.BINLOG_SPLIT_ID;
import static org.apache.flink.cdc.connectors.mysql.source.offset.BinlogOffsetUtils.isNonStoppingOffset;

/**
 * Task to read all binlog for table and also supports read bounded (from lowWatermark to
 * highWatermark) binlog.
 */
public class MySqlBinlogSplitReadTask extends MySqlStreamingChangeEventSource {

    private static final Logger LOG = LoggerFactory.getLogger(MySqlBinlogSplitReadTask.class);

    private final MySqlDatabaseSchema databaseSchema;
    private final MySqlBinlogSplit binlogSplit;
    private final EventDispatcherImpl<TableId> eventDispatcher;
    private final SignalEventDispatcher signalEventDispatcher;
    private final ErrorHandler errorHandler;
    private final Predicate<Event> eventFilter;

    private final BinlogTableSchemas tableSchemas;

    private boolean inTransaction;
    private ChangeEventSourceContext context;
    private MySqlPartition partition;
    private MySqlOffsetContext offsetContext;
    private String currentStatement;

    public MySqlBinlogSplitReadTask(
            MySqlSourceConfig sourceConfig,
            MySqlConnectorConfig connectorConfig,
            MySqlConnection connection,
            EventDispatcherImpl<TableId> dispatcher,
            SignalEventDispatcher signalEventDispatcher,
            ErrorHandler errorHandler,
            Clock clock,
            MySqlTaskContext taskContext,
            MySqlStreamingChangeEventSourceMetrics metrics,
            MySqlBinlogSplit binlogSplit,
            boolean tableIdCaseInsensitive,
            Predicate<Event> eventFilter) {
        super(connectorConfig, connection, dispatcher, errorHandler, clock, taskContext, metrics);
        this.databaseSchema = taskContext.getSchema();
        this.binlogSplit = binlogSplit;
        this.eventDispatcher = dispatcher;
        this.errorHandler = errorHandler;
        this.signalEventDispatcher = signalEventDispatcher;
        this.eventFilter = eventFilter;
        this.tableSchemas =
                new BinlogTableSchemas(
                        sourceConfig, databaseSchema, binlogSplit, tableIdCaseInsensitive);
        dispatcher.setSchemaChangeFilter(this::beforeSchemaChange);
    }

    @Override
    public void execute(
            ChangeEventSourceContext context,
            MySqlPartition partition,
            MySqlOffsetContext offsetContext)
            throws InterruptedException {
        this.context = context;
        this.partition = partition;
        this.offsetContext = offsetContext;
        super.execute(context, partition, offsetContext);
    }

    @Override
    protected void handleEvent(
            MySqlPartition partition, MySqlOffsetContext offsetContext, Event event) {
        // The binlog client can deliver more events before the reader observes the failure.
        if (errorHandler.getProducerThrowable() != null || !eventFilter.test(event)) {
            return;
        }
        try {
            updateTransactionState(event);
            final List<TableId> templates = installReachedSchemas(offsetContext, event);
            super.handleEvent(partition, offsetContext, event);
            removeTemplates(partition, offsetContext, templates);
        } catch (RuntimeException e) {
            // the binlog client only logs the exception
            errorHandler.setProducerThrowable(
                    new DebeziumException("Error processing binlog event", e));
        }
        // check do we need to stop for read binlog for snapshot split.
        if (isBoundedRead() && errorHandler.getProducerThrowable() == null) {
            final BinlogOffset currentBinlogOffset = getCompletedOffset(offsetContext, event);
            // reach the high watermark, the binlog reader should finished
            if (currentBinlogOffset.isAtOrAfter(binlogSplit.getEndingOffset())) {
                // send binlog end event
                try {
                    signalEventDispatcher.dispatchWatermarkEvent(
                            binlogSplit,
                            currentBinlogOffset,
                            SignalEventDispatcher.WatermarkKind.BINLOG_END);
                } catch (InterruptedException e) {
                    LOG.error("Send signal event error.", e);
                    errorHandler.setProducerThrowable(
                            new DebeziumException("Error processing binlog signal event", e));
                }
                // tell reader the binlog task finished
                ((StoppableChangeEventSourceContext) context).stopChangeEventSource();
            }
        }
    }

    private void updateTransactionState(Event event) {
        final EventType eventType = event.getHeader().getEventType();
        if (eventType == EventType.XID || eventType == EventType.XA_PREPARE) {
            inTransaction = false;
        } else if (eventType == EventType.QUERY) {
            final String sql = ((QueryEventData) unwrapData(event)).getSql().trim();
            if (sql.equalsIgnoreCase("BEGIN")
                    || StringUtils.startsWithIgnoreCase(sql, "XA START")) {
                inTransaction = true;
            } else if (sql.equalsIgnoreCase("COMMIT") || sql.equalsIgnoreCase("ROLLBACK")) {
                inTransaction = false;
            }
        }
    }

    /**
     * With GTIDs, the offset does not contain a finished DDL statement or XA transaction until the
     * next transaction starts, which can take forever if no other transaction follows.
     */
    private BinlogOffset getCompletedOffset(MySqlOffsetContext offsetContext, Event event) {
        final BinlogOffset offset = RecordUtils.getBinlogPosition(offsetContext.getOffset());
        final EventType eventType = event.getHeader().getEventType();
        if (offset.getGtidSet() == null
                || inTransaction
                || eventType != EventType.QUERY && eventType != EventType.XA_PREPARE) {
            return offset;
        }
        final Map<String, String> completedOffset = new HashMap<>(offset.getOffset());
        completedOffset.put(BinlogOffset.GTID_SET_KEY, offsetContext.gtidSet());
        return BinlogOffset.builder().setOffsetMap(completedOffset).build();
    }

    /**
     * Installs the table schemas that are needed for the event and valid at its offset. Returns the
     * tables that the parser must only know while it handles the event.
     */
    private List<TableId> installReachedSchemas(MySqlOffsetContext offsetContext, Event event) {
        final boolean isTableMap = event.getHeader().getEventType() == EventType.TABLE_MAP;
        if (!tableSchemas.hasPendingSchemas() || !isTableMap && !isDdlStatement(event)) {
            return Collections.emptyList();
        }
        final BinlogOffset offset = RecordUtils.getBinlogPosition(offsetContext.getOffset());
        if (isTableMap) {
            tableSchemas.installReachedSchema(getTableId(unwrapData(event)), offset);
            return Collections.emptyList();
        }
        tableSchemas.installReachedSchemas(offset);
        return tableSchemas.installTemplates(((QueryEventData) unwrapData(event)).getSql());
    }

    private void removeTemplates(
            MySqlPartition partition, MySqlOffsetContext offsetContext, List<TableId> templates) {
        for (TableId tableId : templates) {
            // the schema has no other method to remove a table
            databaseSchema.parseStreamingDdl(
                    partition,
                    "DROP TABLE IF EXISTS " + StatementUtils.quote(tableId),
                    tableId.catalog(),
                    offsetContext,
                    Instant.now());
        }
    }

    private boolean isDdlStatement(Event event) {
        if (event.getHeader().getEventType() != EventType.QUERY) {
            return false;
        }
        final String sql = ((QueryEventData) unwrapData(event)).getSql().trim();
        return !sql.equalsIgnoreCase("BEGIN")
                && !sql.equalsIgnoreCase("COMMIT")
                && !StringUtils.startsWithIgnoreCase(sql, "XA ");
    }

    private static TableId getTableId(TableMapEventData tableMap) {
        return new TableId(tableMap.getDatabase(), null, tableMap.getTable());
    }

    @Override
    protected void handleQueryEvent(
            MySqlPartition partition, MySqlOffsetContext offsetContext, Event event)
            throws InterruptedException {
        if (binlogSplit.splitId().equals(BINLOG_SPLIT_ID)) {
            currentStatement = ((QueryEventData) unwrapData(event)).getSql();
            tableSchemas.beforeStatement(currentStatement);
        }
        super.handleQueryEvent(partition, offsetContext, event);
        dispatchRemovedTables();
    }

    /**
     * Is called before each schema change of a statement, and returns whether to dispatch it. The
     * state must know that a table was removed before the record of the statement moves the offset
     * behind the statement.
     */
    private boolean beforeSchemaChange(@Nullable TableId tableId) throws InterruptedException {
        dispatchRemovedTables();
        return tableId == null || !tableSchemas.isBeforeSchema(tableId);
    }

    private void dispatchRemovedTables() throws InterruptedException {
        for (TableId tableId : tableSchemas.pollRemovedTables()) {
            dispatchTableSchemaUpdate(
                    Table.editor().tableId(tableId).create(),
                    BinlogTableSchemas.getRemoval(currentStatement));
        }
    }

    @Override
    protected void handleUpdateTableMetadata(
            MySqlPartition partition, MySqlOffsetContext offsetContext, Event event)
            throws InterruptedException {
        final TableMapEventData tableMap = unwrapData(event);
        final TableId tableId = getTableId(tableMap);
        if (tableSchemas.isBeforeSchema(tableId) || tableSchemas.isAddedLater(tableId)) {
            LOG.debug("Skip an event of table {} that is not read yet.", tableId);
            return;
        }
        final Table replacingTable =
                tableSchemas.findReplacingTable(
                        partition,
                        tableId,
                        tableMap.getColumnTypes().length,
                        event.getHeader().getTimestamp());
        if (replacingTable != null) {
            databaseSchema.refresh(replacingTable);
            dispatchTableSchemaUpdate(replacingTable, null);
        }
        super.handleUpdateTableMetadata(partition, offsetContext, event);
    }

    /** Sends a record that only updates the table schemas in the state. */
    private void dispatchTableSchemaUpdate(Table table, @Nullable Removal removal)
            throws InterruptedException {
        final String database = table.id().catalog();
        offsetContext.tableEvent(database, Collections.singleton(table.id()), Instant.now());
        final SchemaChangeEvent tableChange =
                SchemaChangeEvent.of(
                        removal == null ? SchemaChangeEventType.ALTER : SchemaChangeEventType.DROP,
                        partition,
                        offsetContext,
                        database,
                        null,
                        RecordUtils.toTableSchemaUpdate(removal),
                        table,
                        false);
        eventDispatcher.dispatchSchemaChangeEvent(
                partition,
                table.id(),
                receiver -> {
                    try {
                        receiver.schemaChangeEvent(tableChange);
                    } catch (Exception e) {
                        throw new DebeziumException(e);
                    }
                });
    }

    private boolean isBoundedRead() {
        return !isNonStoppingOffset(binlogSplit.getEndingOffset());
    }

    @VisibleForTesting
    public Predicate<Event> getEventFilter() {
        return eventFilter;
    }
}
