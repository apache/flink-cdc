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
import org.apache.flink.cdc.common.event.AlterColumnTypeEvent;
import org.apache.flink.cdc.common.event.CreateTableEvent;
import org.apache.flink.cdc.common.event.Event;
import org.apache.flink.cdc.common.event.SchemaChangeEvent;
import org.apache.flink.cdc.common.schema.Schema;
import org.apache.flink.cdc.common.types.DataType;
import org.apache.flink.cdc.common.types.DataTypeFamily;
import org.apache.flink.cdc.common.utils.SchemaMergingUtils;
import org.apache.flink.cdc.common.utils.SchemaUtils;
import org.apache.flink.cdc.connectors.mysql.schema.MySqlFieldDefinition;
import org.apache.flink.cdc.connectors.mysql.schema.MySqlTableDefinition;
import org.apache.flink.cdc.connectors.mysql.schema.PositionedTableChange;
import org.apache.flink.cdc.connectors.mysql.schema.PositionedTableChange.Removal;
import org.apache.flink.cdc.connectors.mysql.source.config.MySqlSourceConfig;
import org.apache.flink.cdc.connectors.mysql.source.metrics.MySqlSourceReaderMetrics;
import org.apache.flink.cdc.connectors.mysql.source.split.MySqlBinlogSplitState;
import org.apache.flink.cdc.connectors.mysql.source.split.MySqlSnapshotSplit;
import org.apache.flink.cdc.connectors.mysql.source.split.MySqlSplit;
import org.apache.flink.cdc.connectors.mysql.source.split.MySqlSplitState;
import org.apache.flink.cdc.connectors.mysql.source.utils.StatementUtils;
import org.apache.flink.cdc.connectors.mysql.table.StartupOptions;
import org.apache.flink.cdc.connectors.mysql.utils.MySqlTypeUtils;
import org.apache.flink.cdc.debezium.DebeziumDeserializationSchema;
import org.apache.flink.cdc.debezium.event.DebeziumEventDeserializationSchema;
import org.apache.flink.cdc.debezium.history.FlinkJsonTableChangeSerializer;
import org.apache.flink.connector.base.source.reader.RecordEmitter;
import org.apache.flink.util.FlinkRuntimeException;

import io.debezium.connector.mysql.antlr.MySqlAntlrDdlParser;
import io.debezium.jdbc.JdbcConnection;
import io.debezium.relational.Column;
import io.debezium.relational.RelationalDatabaseConnectorConfig;
import io.debezium.relational.Table;
import io.debezium.relational.TableId;
import io.debezium.relational.Tables;
import io.debezium.relational.history.HistoryRecord;
import io.debezium.relational.history.TableChanges;
import io.debezium.text.ParsingException;
import org.apache.commons.lang3.StringUtils;
import org.apache.kafka.connect.source.SourceRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import static org.apache.flink.cdc.connectors.mysql.debezium.DebeziumUtils.openJdbcConnection;
import static org.apache.flink.cdc.connectors.mysql.source.utils.RecordUtils.getHistoryRecord;
import static org.apache.flink.cdc.connectors.mysql.source.utils.RecordUtils.getTableId;
import static org.apache.flink.cdc.connectors.mysql.source.utils.RecordUtils.isDataChangeRecord;
import static org.apache.flink.cdc.connectors.mysql.source.utils.RecordUtils.isLowWatermarkEvent;
import static org.apache.flink.cdc.connectors.mysql.source.utils.RecordUtils.isSchemaChangeEvent;
import static org.apache.flink.cdc.connectors.mysql.source.utils.RecordUtils.isTableSchemaUpdate;
import static org.apache.flink.cdc.connectors.mysql.source.utils.TableDiscoveryUtils.listTables;

/** The {@link RecordEmitter} implementation for pipeline mysql connector. */
public class MySqlPipelineRecordEmitter extends MySqlRecordEmitter<Event> {

    private static final Logger LOG = LoggerFactory.getLogger(MySqlPipelineRecordEmitter.class);

    private final MySqlSourceConfig sourceConfig;
    private MySqlAntlrDdlParser mySqlAntlrDdlParser;

    // Used when startup mode is initial
    private Set<TableId> alreadySendCreateTableTables;

    // Used when startup mode is snapshot
    private boolean shouldEmitAllCreateTableEventsInSnapshotMode = true;
    private boolean isBounded = false;
    private final boolean isTableIdCaseInsensitive;

    private final DebeziumDeserializationSchema<Event> debeziumDeserializationSchema;

    private final Map<TableId, CreateTableEvent> createTableEventCache;

    /** The types that were changed since the splits of a table were created. */
    private final Map<TableId, SchemaChangeEvent> typeChanges = new HashMap<>();

    public MySqlPipelineRecordEmitter(
            DebeziumDeserializationSchema<Event> debeziumDeserializationSchema,
            MySqlSourceReaderMetrics sourceReaderMetrics,
            MySqlSourceConfig sourceConfig,
            boolean isTableIdCaseInsensitive) {
        super(
                debeziumDeserializationSchema,
                sourceReaderMetrics,
                sourceConfig.isIncludeSchemaChanges(),
                false, // Explicitly disable heartbeat events
                false); // Explicitly disable transaction metadata events
        this.debeziumDeserializationSchema = debeziumDeserializationSchema;
        this.sourceConfig = sourceConfig;
        this.alreadySendCreateTableTables = new HashSet<>();
        this.createTableEventCache =
                ((DebeziumEventDeserializationSchema) debeziumDeserializationSchema)
                        .getCreateTableEventCache();
        this.isBounded = StartupOptions.snapshot().equals(sourceConfig.getStartupOptions());
        this.isTableIdCaseInsensitive = isTableIdCaseInsensitive;
    }

    @Override
    public void applySplit(MySqlSplit split) {
        if ((isBounded) && createTableEventCache.isEmpty() && split instanceof MySqlSnapshotSplit) {
            // TableSchemas in MySqlSnapshotSplit only contains one table.
            createTableEventCache.putAll(generateCreateTableEvent(sourceConfig));
        } else {
            for (TableChanges.TableChange tableChange : split.getTableSchemas().values()) {
                if (PositionedTableChange.removalOf(tableChange) == Removal.DROPPED) {
                    // it is sent with its next schema if it is created again
                    continue;
                }
                CreateTableEvent createTableEvent =
                        new CreateTableEvent(
                                toCdcTableId(tableChange.getId()),
                                buildSchemaFromTable(tableChange.getTable()));
                ((DebeziumEventDeserializationSchema) debeziumDeserializationSchema)
                        .applyChangeEvent(createTableEvent);
                final Table splitTable = PositionedTableChange.splitTableOf(tableChange);
                if (splitTable != null && split.isBinlogSplit()) {
                    addTypeChanges(tableChange.getId(), splitTable, createTableEvent.getSchema());
                }
            }
        }
    }

    @Override
    protected void processElement(
            SourceRecord element, SourceOutput<Event> output, MySqlSplitState splitState)
            throws Exception {
        if (shouldEmitAllCreateTableEventsInSnapshotMode && isBounded) {
            // In snapshot mode, we simply emit all schemas at once.
            createTableEventCache.forEach(
                    (tableId, createTableEvent) -> {
                        output.collect(createTableEvent);
                    });
            shouldEmitAllCreateTableEventsInSnapshotMode = false;
        } else if (isLowWatermarkEvent(element) && splitState.isSnapshotSplitState()) {
            // In Snapshot phase of INITIAL startup mode, we lazily send CreateTableEvent to
            // downstream to avoid checkpoint timeout.
            MySqlSnapshotSplit split = splitState.asSnapshotSplitState().toMySqlSplit();
            TableId tableId = split.getTableId();
            if (!alreadySendCreateTableTables.contains(tableId)) {
                try (JdbcConnection jdbc = openJdbcConnection(sourceConfig)) {
                    sendCreateTableEvent(jdbc, split, output);
                    alreadySendCreateTableTables.add(tableId);
                }
            }
        } else {
            boolean isDataChangeRecord = isDataChangeRecord(element);
            if (isDataChangeRecord || isSchemaChangeEvent(element)) {
                TableId tableId = getTableId(element);
                if (!alreadySendCreateTableTables.contains(tableId)) {
                    CreateTableEvent createTableEvent = createTableEventCache.get(tableId);
                    // New created table in binlog reading phase.
                    if (createTableEvent != null) {
                        output.collect(createTableEvent);
                    }
                    alreadySendCreateTableTables.add(tableId);
                }
                final SchemaChangeEvent typeChange = typeChanges.remove(tableId);
                if (typeChange != null) {
                    output.collect(typeChange);
                }
                // In rare case, we may miss some CreateTableEvents before DataChangeEvents.
                // Don't send CreateTableEvent for SchemaChangeEvents as it's the latest schema.
                if (isDataChangeRecord && !createTableEventCache.containsKey(tableId)) {
                    try (JdbcConnection jdbc = openJdbcConnection(sourceConfig)) {
                        Schema schema = getSchema(jdbc, tableId);
                        CreateTableEvent createTableEvent =
                                new CreateTableEvent(
                                        org.apache.flink.cdc.common.event.TableId.tableId(
                                                tableId.catalog(), tableId.table()),
                                        schema);
                        output.collect(createTableEvent);
                        createTableEventCache.put(tableId, createTableEvent);
                    }
                }
            }
        }
        if (isSchemaChangeEvent(element)
                && splitState.isBinlogSplitState()
                && sourceConfig.isIncludeSchemaChanges()) {
            emitChangesOfReplacedTable(element, output, splitState.asBinlogSplitState());
        }
        super.processElement(element, output, splitState);
    }

    private void addTypeChanges(TableId tableId, Table splitTable, Schema schema) {
        if (sourceConfig.isIncludeSchemaChanges()) {
            SchemaMergingUtils.getSchemaDifference(
                            toCdcTableId(tableId),
                            withCurrentColumns(buildSchemaFromTable(splitTable), schema),
                            schema)
                    .stream()
                    .filter(event -> event instanceof AlterColumnTypeEvent)
                    .forEach(event -> typeChanges.put(tableId, event));
        }
    }

    /**
     * The copy that an online schema change tool made of a table can have other columns, but no
     * statement in the binlog tells them if the copy was created before the job started.
     */
    private void emitChangesOfReplacedTable(
            SourceRecord element, SourceOutput<Event> output, MySqlBinlogSplitState splitState)
            throws IOException {
        final HistoryRecord historyRecord = getHistoryRecord(element);
        if (!isTableSchemaUpdate(historyRecord)) {
            return;
        }
        for (TableChanges.TableChange tableChange :
                new FlinkJsonTableChangeSerializer()
                        .deserialize(
                                historyRecord
                                        .document()
                                        .getArray(HistoryRecord.Fields.TABLE_CHANGES),
                                true)) {
            if (tableChange.getType() == TableChanges.TableChangeType.DROP) {
                continue;
            }
            final TableChanges.TableChange previous =
                    splitState.getTableSchemas().get(tableChange.getId());
            final Schema schema = buildSchemaFromTable(tableChange.getTable());
            final org.apache.flink.cdc.common.event.TableId tableId =
                    toCdcTableId(tableChange.getId());
            Schema evolvedSchema =
                    previous == null || PositionedTableChange.removalOf(previous) == Removal.DROPPED
                            ? null
                            : buildSchemaFromTable(previous.getTable());
            final List<SchemaChangeEvent> events =
                    SchemaMergingUtils.getSchemaDifference(tableId, evolvedSchema, schema);
            for (SchemaChangeEvent event : events) {
                evolvedSchema = SchemaUtils.applySchemaChangeEvent(evolvedSchema, event);
            }
            if (evolvedSchema != null
                    && !evolvedSchema.getColumnNames().equals(schema.getColumnNames())) {
                throw new FlinkRuntimeException(
                        String.format(
                                "Table %s was replaced by a table with the columns %s, but the "
                                        + "order of the columns %s cannot be changed downstream.",
                                tableId, schema.getColumnNames(), evolvedSchema.getColumnNames()));
            }
            events.forEach(output::collect);
            createTableEventCache.put(tableChange.getId(), new CreateTableEvent(tableId, schema));
        }
    }

    private org.apache.flink.cdc.common.event.TableId toCdcTableId(TableId dbzTableId) {
        return org.apache.flink.cdc.common.event.TableId.tableId(
                dbzTableId.catalog(), dbzTableId.table());
    }

    private void sendCreateTableEvent(
            JdbcConnection jdbc, MySqlSnapshotSplit split, SourceOutput<Event> output) {
        TableId tableId = split.getTableId();
        Schema splitSchema = buildSchemaFromTable(split.getTableSchemas().get(tableId).getTable());
        output.collect(
                new CreateTableEvent(
                        toCdcTableId(tableId),
                        withCurrentColumns(splitSchema, getSchema(jdbc, tableId))));
    }

    /**
     * If the table was altered after it was split, its splits are still read with the types from
     * that time. The primary key, the comments and the nullability do not matter for reading them,
     * and neither do the lengths of text and binary columns, so the current ones are sent.
     */
    private static Schema withCurrentColumns(Schema splitSchema, Schema currentSchema) {
        List<org.apache.flink.cdc.common.schema.Column> columns =
                splitSchema.getColumns().stream()
                        .map(
                                column ->
                                        currentSchema.getColumns().stream()
                                                .filter(
                                                        current ->
                                                                current.getName()
                                                                        .equalsIgnoreCase(
                                                                                column.getName()))
                                                .findFirst()
                                                .map(
                                                        current ->
                                                                isReadable(current, column)
                                                                        ? current
                                                                        : column.copy(
                                                                                current.getName()))
                                                .orElse(column))
                        .collect(Collectors.toList());
        // the table can already have other columns if all its splits are read
        boolean hasPrimaryKey =
                columns.stream()
                        .map(org.apache.flink.cdc.common.schema.Column::getName)
                        .collect(Collectors.toList())
                        .containsAll(currentSchema.primaryKeys());
        return (hasPrimaryKey ? currentSchema : splitSchema)
                .copy(columns)
                .copy(currentSchema.comment());
    }

    /** Whether the splits that are read with the type of a column fit its current type. */
    private static boolean isReadable(
            org.apache.flink.cdc.common.schema.Column current,
            org.apache.flink.cdc.common.schema.Column splitColumn) {
        DataType currentType = current.getType();
        DataType splitType = splitColumn.getType();
        return Stream.of(DataTypeFamily.CHARACTER_STRING, DataTypeFamily.BINARY_STRING)
                        .anyMatch(family -> splitType.is(family) && currentType.is(family))
                || splitType.nullable().equals(currentType.nullable());
    }

    private Schema getSchema(JdbcConnection jdbc, TableId tableId) {
        String ddlStatement = showCreateTable(jdbc, tableId);
        try {
            return parseDDL(ddlStatement, tableId);
        } catch (ParsingException pe) {
            LOG.warn(
                    "Failed to parse DDL: \n{}\nWill try parsing by describing table.",
                    ddlStatement,
                    pe);
        }
        ddlStatement = describeTable(jdbc, tableId);
        return parseDDL(ddlStatement, tableId);
    }

    private String showCreateTable(JdbcConnection jdbc, TableId tableId) {
        final String showCreateTableQuery =
                String.format("SHOW CREATE TABLE %s", StatementUtils.quote(tableId));
        try {
            return jdbc.queryAndMap(
                    showCreateTableQuery,
                    rs -> {
                        String ddlStatement = null;
                        while (rs.next()) {
                            ddlStatement = rs.getString(2);
                        }
                        return ddlStatement;
                    });
        } catch (SQLException e) {
            throw new RuntimeException(
                    String.format("Failed to show create table for %s", tableId), e);
        }
    }

    private String describeTable(JdbcConnection jdbc, TableId tableId) {
        List<MySqlFieldDefinition> fieldMetas = new ArrayList<>();
        List<String> primaryKeys = new ArrayList<>();
        try {
            return jdbc.queryAndMap(
                    String.format("DESC %s", StatementUtils.quote(tableId)),
                    rs -> {
                        while (rs.next()) {
                            MySqlFieldDefinition meta = new MySqlFieldDefinition();
                            meta.setColumnName(rs.getString("Field"));
                            meta.setColumnType(rs.getString("Type"));
                            meta.setNullable(
                                    StringUtils.equalsIgnoreCase(rs.getString("Null"), "YES"));
                            meta.setKey("PRI".equalsIgnoreCase(rs.getString("Key")));
                            meta.setUnique("UNI".equalsIgnoreCase(rs.getString("Key")));
                            meta.setDefaultValue(rs.getString("Default"));
                            meta.setExtra(rs.getString("Extra"));
                            if (meta.isKey()) {
                                primaryKeys.add(meta.getColumnName());
                            }
                            fieldMetas.add(meta);
                        }
                        return new MySqlTableDefinition(tableId, fieldMetas, primaryKeys).toDdl();
                    });
        } catch (SQLException e) {
            throw new RuntimeException(String.format("Failed to describe table %s", tableId), e);
        }
    }

    private Schema parseDDL(String ddlStatement, TableId tableId) {
        Table table = parseDdl(ddlStatement, tableId);
        return buildSchemaFromTable(table);
    }

    private Schema buildSchemaFromTable(Table table) {
        List<Column> columns = table.columns();
        Schema.Builder tableBuilder = Schema.newBuilder();
        for (int i = 0; i < columns.size(); i++) {
            Column column = columns.get(i);

            String colName =
                    this.isTableIdCaseInsensitive
                            ? column.name().toLowerCase(Locale.ROOT)
                            : column.name();
            DataType dataType =
                    MySqlTypeUtils.fromDbzColumn(column, sourceConfig.isTreatTinyInt1AsBoolean());
            if (!column.isOptional()) {
                dataType = dataType.notNull();
            }
            tableBuilder.physicalColumn(
                    colName,
                    dataType,
                    column.comment(),
                    column.defaultValueExpression().orElse(null));
        }
        tableBuilder.comment(table.comment());

        List<String> primaryKey = table.primaryKeyColumnNames();
        if (Objects.nonNull(primaryKey) && !primaryKey.isEmpty()) {
            if (this.isTableIdCaseInsensitive) {
                primaryKey =
                        primaryKey.stream()
                                .map(key -> key.toLowerCase(Locale.ROOT))
                                .collect(Collectors.toList());
            }
            tableBuilder.primaryKey(primaryKey);
        }
        return tableBuilder.build();
    }

    private synchronized Table parseDdl(String ddlStatement, TableId tableId) {
        MySqlAntlrDdlParser mySqlAntlrDdlParser = getParser();
        mySqlAntlrDdlParser.setCurrentDatabase(tableId.catalog());
        Tables tables = new Tables();
        mySqlAntlrDdlParser.parse(ddlStatement, tables);
        return tables.forTable(tableId);
    }

    private synchronized MySqlAntlrDdlParser getParser() {
        if (mySqlAntlrDdlParser == null) {
            boolean includeComments =
                    sourceConfig
                            .getDbzConfiguration()
                            .getBoolean(
                                    RelationalDatabaseConnectorConfig.INCLUDE_SCHEMA_COMMENTS
                                            .name(),
                                    false);
            mySqlAntlrDdlParser =
                    new MySqlAntlrDdlParser(
                            true, false, includeComments, null, Tables.TableFilter.includeAll());
        }
        return mySqlAntlrDdlParser;
    }

    private Map<TableId, CreateTableEvent> generateCreateTableEvent(
            MySqlSourceConfig sourceConfig) {
        try (JdbcConnection jdbc = openJdbcConnection(sourceConfig)) {
            Map<TableId, CreateTableEvent> createTableEventCache = new HashMap<>();
            List<TableId> capturedTableIds =
                    listTables(
                            jdbc, sourceConfig.getDatabaseFilter(), sourceConfig.getTableFilter());
            for (TableId tableId : capturedTableIds) {
                Schema schema = getSchema(jdbc, tableId);
                createTableEventCache.put(
                        tableId,
                        new CreateTableEvent(
                                org.apache.flink.cdc.common.event.TableId.tableId(
                                        tableId.catalog(), tableId.table()),
                                schema));
            }
            return createTableEventCache;
        } catch (SQLException e) {
            throw new RuntimeException("Cannot start emitter to fetch table schema.", e);
        }
    }
}
