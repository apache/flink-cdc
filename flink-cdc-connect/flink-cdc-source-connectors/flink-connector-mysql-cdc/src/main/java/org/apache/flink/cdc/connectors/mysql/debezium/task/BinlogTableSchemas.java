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

import org.apache.flink.cdc.connectors.mysql.debezium.DebeziumUtils;
import org.apache.flink.cdc.connectors.mysql.schema.MySqlSchema;
import org.apache.flink.cdc.connectors.mysql.schema.PositionedTableChange;
import org.apache.flink.cdc.connectors.mysql.schema.PositionedTableChange.Removal;
import org.apache.flink.cdc.connectors.mysql.source.config.MySqlSourceConfig;
import org.apache.flink.cdc.connectors.mysql.source.offset.BinlogOffset;
import org.apache.flink.cdc.connectors.mysql.source.split.MySqlBinlogSplit;
import org.apache.flink.util.ExceptionUtils;
import org.apache.flink.util.FlinkRuntimeException;

import com.mysql.cj.exceptions.MysqlErrorNumbers;
import io.debezium.connector.mysql.MySqlConnection;
import io.debezium.connector.mysql.MySqlDatabaseSchema;
import io.debezium.connector.mysql.MySqlPartition;
import io.debezium.relational.Table;
import io.debezium.relational.TableId;
import io.debezium.relational.history.TableChanges.TableChange;
import org.apache.commons.lang3.StringUtils;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.annotation.Nullable;

import java.sql.SQLException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.regex.Pattern;
import java.util.stream.Collectors;

/**
 * Keeps the table schemas up to date while the binlog of a split is read, so that the events of a
 * table are read with the schema they were written with.
 *
 * <p>A schema of the split can be <i>pending</i>: it is only valid from an offset that is not
 * reached yet. Older events of the table are skipped, they are already contained in the snapshot or
 * in the state.
 *
 * <p>A table can be <i>removed</i>: it was dropped or renamed, and another table can get its name
 * without a statement that contains the columns, for example the copy of an online schema change
 * tool. The schema is then read from MySQL with the first event of the new table.
 */
class BinlogTableSchemas {

    private static final Logger LOG = LoggerFactory.getLogger(BinlogTableSchemas.class);
    private static final Pattern DROP_PATTERN =
            Pattern.compile("(\\s|/\\*.*?\\*/)*DROP\\b", Pattern.CASE_INSENSITIVE | Pattern.DOTALL);
    private static final List<Integer> TABLE_DOES_NOT_EXIST_ERRORS =
            Arrays.asList(MysqlErrorNumbers.ER_NO_SUCH_TABLE, MysqlErrorNumbers.ER_BAD_DB_ERROR);

    private final MySqlSourceConfig sourceConfig;
    private final MySqlDatabaseSchema databaseSchema;
    private final boolean tableIdCaseInsensitive;

    private final Map<TableId, PositionedTableChange> pendingSchemas = new HashMap<>();

    /** The removed tables with their last known schemas. */
    private final Map<TableId, Table> removedTables = new HashMap<>();

    /** The captured tables that the current statement can drop or rename. */
    private final List<Table> removableTables = new ArrayList<>();

    /** The tables with a snapshot, only filled if newly added tables are scanned. */
    private final Set<TableId> snapshotTables;

    BinlogTableSchemas(
            MySqlSourceConfig sourceConfig,
            MySqlDatabaseSchema databaseSchema,
            MySqlBinlogSplit binlogSplit,
            boolean tableIdCaseInsensitive) {
        this.sourceConfig = sourceConfig;
        this.databaseSchema = databaseSchema;
        this.tableIdCaseInsensitive = tableIdCaseInsensitive;
        for (TableChange schema : binlogSplit.getTableSchemas().values()) {
            if (PositionedTableChange.isValidAfter(schema, binlogSplit.getStartingOffset())) {
                pendingSchemas.put(normalize(schema.getId()), (PositionedTableChange) schema);
            } else if (PositionedTableChange.removalOf(schema) != null) {
                removedTables.put(normalize(schema.getId()), schema.getTable());
            }
        }
        this.snapshotTables =
                sourceConfig.isScanNewlyAddedTableEnabled()
                        ? binlogSplit.getFinishedSnapshotSplitInfos().stream()
                                .map(splitInfo -> normalize(splitInfo.getTableId()))
                                .collect(Collectors.toSet())
                        : Collections.emptySet();
    }

    // --------------------------------------------------------------------------------------------
    //  Pending schemas
    // --------------------------------------------------------------------------------------------

    boolean hasPendingSchemas() {
        return !pendingSchemas.isEmpty();
    }

    /** Whether the current event is older than the schema of the table, and has to be skipped. */
    boolean isBeforeSchema(TableId tableId) {
        return hasPendingSchemas() && pendingSchemas.containsKey(normalize(tableId));
    }

    /** The events of a newly added table are not read before its snapshot is finished. */
    boolean isAddedLater(TableId tableId) {
        return !snapshotTables.isEmpty()
                && !snapshotTables.contains(normalize(tableId))
                && sourceConfig.getTableFilter().test(tableId);
    }

    void installReachedSchema(TableId tableId, BinlogOffset offset) {
        final PositionedTableChange schema = pendingSchemas.get(normalize(tableId));
        if (schema != null && offset.isAtOrAfter(schema.getValidFrom())) {
            install(schema);
            pendingSchemas.remove(normalize(tableId));
        }
    }

    void installReachedSchemas(BinlogOffset offset) {
        final List<TableId> tables =
                pendingSchemas.values().stream()
                        .map(TableChange::getId)
                        .collect(Collectors.toList());
        tables.forEach(tableId -> installReachedSchema(tableId, offset));
    }

    private void install(PositionedTableChange schema) {
        LOG.info(
                "Read the binlog events of table {} from offset {}.",
                schema.getId(),
                schema.getValidFrom());
        if (PositionedTableChange.removalOf(schema) != null) {
            removedTables.put(normalize(schema.getId()), schema.getTable());
        } else {
            databaseSchema.refresh(schema.getTable());
        }
    }

    /**
     * A {@code CREATE TABLE ... LIKE} or {@code RENAME} statement needs the schema of the other
     * table, even if this schema is pending. Returns the tables that must be removed from the
     * parser after the statement, because other statements may not fit their schemas.
     *
     * <p>The new table gets the pending schema, even if the other table was altered in between.
     */
    List<TableId> installTemplates(String sql) {
        if (!StringUtils.containsIgnoreCase(sql, "LIKE")
                && !StringUtils.containsIgnoreCase(sql, "RENAME")) {
            return Collections.emptyList();
        }
        final List<TableId> templates = new ArrayList<>();
        for (PositionedTableChange schema : pendingSchemas.values()) {
            if (StringUtils.containsIgnoreCase(sql, schema.getId().table())) {
                databaseSchema.refresh(schema.getTable());
                templates.add(schema.getId());
            }
        }
        return templates;
    }

    // --------------------------------------------------------------------------------------------
    //  Removed tables
    // --------------------------------------------------------------------------------------------

    /** Remembers the captured tables, if the statement can drop or rename them. */
    void beforeStatement(String sql) {
        if (StringUtils.containsIgnoreCase(sql, "DROP")
                || StringUtils.containsIgnoreCase(sql, "RENAME")) {
            databaseSchema.tableIds().stream()
                    .filter(sourceConfig.getTableFilter())
                    .map(databaseSchema::tableFor)
                    .forEach(removableTables::add);
        }
    }

    /** Returns the tables that were known before the statement and are not known any more. */
    List<TableId> pollRemovedTables() {
        final List<TableId> removed = new ArrayList<>();
        for (Table table : removableTables) {
            if (databaseSchema.tableFor(table.id()) == null) {
                removedTables.put(normalize(table.id()), table);
                removed.add(table.id());
            }
        }
        removableTables.clear();
        return removed;
    }

    static Removal getRemoval(String sql) {
        return DROP_PATTERN.matcher(sql).lookingAt() ? Removal.DROPPED : Removal.RENAMED;
    }

    /**
     * Returns the schema of a table that got the name of a removed table, or null if the table was
     * not removed or its schema cannot be determined.
     *
     * <p>MySQL only returns the current schema. If the table was changed after the event, the last
     * known schema is preferred. It is right if the table was replaced by a copy with the same
     * columns, for example to add an index.
     */
    @Nullable
    Table findReplacingTable(
            MySqlPartition partition, TableId tableId, int columnCount, long eventTimestamp) {
        final Table removedTable =
                removedTables.isEmpty() ? null : removedTables.get(normalize(tableId));
        if (removedTable == null || databaseSchema.tableFor(tableId) != null) {
            return null;
        }
        Table currentTable = null;
        boolean changedLater = true;
        // the connection of the reader is not used while the binlog is read and can be closed
        try (MySqlConnection jdbc = DebeziumUtils.createMySqlConnection(sourceConfig);
                MySqlSchema schema = new MySqlSchema(sourceConfig, tableIdCaseInsensitive)) {
            currentTable = schema.getTableSchema(partition, jdbc, tableId).getTable();
            changedLater = DebeziumUtils.isTableChangedAfter(jdbc, tableId, eventTimestamp);
        } catch (FlinkRuntimeException e) {
            if (!ExceptionUtils.findThrowable(e, SQLException.class)
                    .filter(cause -> TABLE_DOES_NOT_EXIST_ERRORS.contains(cause.getErrorCode()))
                    .isPresent()) {
                throw e;
            }
        } catch (SQLException e) {
            throw new FlinkRuntimeException("Failed to read the schema of table " + tableId, e);
        }
        final List<Table> candidates =
                changedLater
                        ? Arrays.asList(removedTable, currentTable)
                        : Arrays.asList(currentTable, removedTable);
        for (Table table : candidates) {
            if (table != null && table.columns().size() == columnCount) {
                if (table == currentTable) {
                    LOG.info("Read the schema of table {}, because it was replaced.", tableId);
                } else {
                    LOG.warn(
                            "Table {} was replaced and changed since then. Use its last known schema.",
                            tableId);
                }
                return table;
            }
        }
        return null;
    }

    private TableId normalize(TableId tableId) {
        return tableIdCaseInsensitive ? tableId.toLowercase() : tableId;
    }
}
