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

package org.apache.flink.cdc.connectors.mysql.source.assigners;

import org.apache.flink.api.connector.source.Boundedness;
import org.apache.flink.cdc.connectors.mysql.schema.PositionedTableChange;
import org.apache.flink.cdc.connectors.mysql.source.assigners.state.ChunkSplitterState;
import org.apache.flink.cdc.connectors.mysql.source.assigners.state.HybridPendingSplitsState;
import org.apache.flink.cdc.connectors.mysql.source.assigners.state.SnapshotPendingSplitsState;
import org.apache.flink.cdc.connectors.mysql.source.config.MySqlSourceConfig;
import org.apache.flink.cdc.connectors.mysql.source.config.MySqlSourceConfigFactory;
import org.apache.flink.cdc.connectors.mysql.source.enumerator.MySqlSourceEnumerator;
import org.apache.flink.cdc.connectors.mysql.source.events.BinlogSplitTableSchemasEvent;
import org.apache.flink.cdc.connectors.mysql.source.events.BinlogSplitTableSchemasRequestEvent;
import org.apache.flink.cdc.connectors.mysql.source.events.FinishedSnapshotSplitsReportEvent;
import org.apache.flink.cdc.connectors.mysql.source.offset.BinlogOffset;
import org.apache.flink.cdc.connectors.mysql.source.split.FinishedSnapshotSplitInfo;
import org.apache.flink.cdc.connectors.mysql.source.split.MySqlBinlogSplit;
import org.apache.flink.cdc.connectors.mysql.source.split.MySqlSchemalessSnapshotSplit;
import org.apache.flink.cdc.connectors.mysql.source.split.MySqlSnapshotSplit;
import org.apache.flink.cdc.connectors.mysql.source.split.MySqlSplitSerializer;
import org.apache.flink.cdc.connectors.mysql.source.utils.MockMySqlSplitEnumeratorEnumeratorContext;
import org.apache.flink.table.api.DataTypes;
import org.apache.flink.table.types.logical.RowType;

import io.debezium.relational.Column;
import io.debezium.relational.Table;
import io.debezium.relational.TableId;
import io.debezium.relational.history.TableChanges.TableChange;
import io.debezium.relational.history.TableChanges.TableChangeType;
import org.junit.jupiter.api.Test;

import java.sql.Types;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import static org.apache.flink.cdc.connectors.mysql.testutils.MetricsUtils.getMySqlSplitEnumeratorContext;
import static org.assertj.core.api.Assertions.assertThat;

/** Tests how the coordinator uses the binlog offsets of the table schemas. */
class MySqlTableSchemaOffsetTest {

    private static final RowType SPLIT_KEY_TYPE =
            (RowType) DataTypes.ROW(DataTypes.FIELD("id", DataTypes.INT())).getLogicalType();

    private final MockMySqlSplitEnumeratorEnumeratorContext context =
            getMySqlSplitEnumeratorContext();

    @Test
    void testFirstTableSchemaIsKept() {
        final TableChange first = new TableChange(TableChangeType.CREATE, table("a", 1));
        final MySqlHybridSplitAssigner assigner = createAssigner(false, first);
        assigner.addSplits(
                Collections.singletonList(
                        new MySqlSnapshotSplit(
                                first.getId(),
                                0,
                                SPLIT_KEY_TYPE,
                                null,
                                null,
                                null,
                                tableSchemas(schema("a", 30L, 2)))));

        final HybridPendingSplitsState state =
                (HybridPendingSplitsState) assigner.snapshotState(1L);
        assertThat(state.getSnapshotPendingSplits().getTableSchemas())
                .containsExactly(new HashMap.SimpleEntry<>(first.getId(), first));
    }

    @Test
    void testSchemaOfTheLowestHighWatermarkIsUsed() throws Exception {
        final MySqlHybridSplitAssigner assigner = createAssigner(false, schema("a", 30L, 1));
        final MySqlSourceEnumerator enumerator = createEnumerator(assigner);

        // the finished split in the state has the high watermark 50
        reportFinishedSplit(enumerator, 1, schema("a", 60L, 2));
        assertThat(assigner.getPositionedTableSchemas()).containsOnly(positioned("a", 30L, 1));

        reportFinishedSplit(enumerator, 2, schema("a", 40L, 3));
        assertThat(assigner.getPositionedTableSchemas()).containsOnly(positioned("a", 40L, 3));

        reportFinishedSplit(enumerator, 3, schema("a", 45L, 4));
        assertThat(assigner.getPositionedTableSchemas()).containsOnly(positioned("a", 40L, 3));

        // the table is not captured any more
        reportFinishedSplit(enumerator, 0, schema("excluded", 10L, 1));
        assertThat(assigner.getPositionedTableSchemas()).containsOnly(positioned("a", 40L, 3));
    }

    @Test
    void testLaterSplitsAreReadWithTheTableOfTheFirstSplits() throws Exception {
        final TableChange first = new TableChange(TableChangeType.CREATE, table("a", 1));
        final MySqlHybridSplitAssigner assigner = createAssigner(false, first);
        reportFinishedSplit(
                createEnumerator(assigner),
                1,
                new PositionedTableChange(schema("a", 40L, 2), offset(40), null, first.getTable()));
        assigner.addSplits(
                Collections.singletonList(
                        new MySqlSnapshotSplit(
                                first.getId(),
                                2,
                                SPLIT_KEY_TYPE,
                                null,
                                null,
                                null,
                                tableSchemas(first))));

        final MySqlSnapshotSplit split = assigner.getNext().get().asSnapshotSplit();
        assertThat(split.getTableSchemas()).isEqualTo(tableSchemas(first));
    }

    @Test
    void testTableSchemasAreSentInGroups() throws Exception {
        // about 250 bytes per column
        final TableChange[] schemas = new TableChange[7];
        for (int i = 0; i < schemas.length; i++) {
            schemas[i] = schema("table" + i, i, 2_000);
        }
        final MySqlSourceEnumerator enumerator = createEnumerator(createAssigner(false, schemas));

        final Map<TableId, TableChange> received = new HashMap<>();
        String lastTable = null;
        int groups = 0;
        BinlogSplitTableSchemasEvent event;
        do {
            enumerator.handleSourceEvent(
                    0, new BinlogSplitTableSchemasRequestEvent("binlog-split", lastTable));
            event = lastSchemasEvent();
            assertThat(event.getPreviousTable()).isEqualTo(lastTable);
            assertThat(event.getTableSchemas()).isNotEmpty();
            assertThat(event.getTableSchemas().stream().mapToInt(schema -> schema.length).sum())
                    .isLessThan(2 * 1024 * 1024);
            for (byte[] serialized : event.getTableSchemas()) {
                final Map<TableId, TableChange> schema =
                        MySqlSplitSerializer.deserializeTableSchemas(serialized);
                lastTable = schema.keySet().iterator().next().identifier();
                received.putAll(schema);
            }
            groups++;
        } while (!event.isLastGroup());

        assertThat(groups).isGreaterThan(1);
        assertThat(received.values()).containsExactlyInAnyOrder(schemas);
    }

    @Test
    void testSchemaOfNewlyAddedTableIsReplaced() {
        final TableChange oldTable = schema("old", 40L, 2);
        final TableChange laterSchema = schema("new", 90L, 3);
        final TableChange snapshotSchema = schema("new", 20L, 1);
        final Map<TableId, TableChange> schemas = new HashMap<>();
        schemas.put(oldTable.getId(), oldTable);
        schemas.put(laterSchema.getId(), laterSchema);
        final MySqlBinlogSplit split =
                new MySqlBinlogSplit(
                        "binlog-split",
                        offset(100),
                        BinlogOffset.ofNonStopping(),
                        new ArrayList<>(Collections.singletonList(finishedSplit(oldTable, 0, 10))),
                        schemas,
                        3);

        MySqlBinlogSplit updated = split;
        for (int i = 0; i < 2; i++) {
            // the second group must not drop the schema of a table that is already known
            updated =
                    MySqlBinlogSplit.appendFinishedSplitInfos(
                            updated,
                            new ArrayList<>(
                                    Collections.singletonList(finishedSplit(laterSchema, i, 50))));
        }
        assertThat(updated.getStartingOffset()).isEqualTo(offset(50));
        assertThat(updated.getTablesWithoutSchema()).containsExactly(laterSchema.getId());
        assertThat(updated.getTableSchemas()).containsOnlyKeys(oldTable.getId());

        updated =
                MySqlBinlogSplit.addSnapshotTableSchemas(
                        updated,
                        Stream.of(schema("old", 5L, 1), snapshotSchema)
                                .collect(Collectors.toMap(TableChange::getId, schema -> schema)));
        assertThat(updated.getStartingOffset()).isEqualTo(offset(20));
        assertThat(updated.getTableSchemas().values())
                .containsExactlyInAnyOrder(oldTable, snapshotSchema);
        // the split that is still being read is not changed
        assertThat(split.getTableSchemas()).hasSize(2);
    }

    @Test
    void testTableSchemasWithoutOffsetAreNotSent() throws Exception {
        final MySqlSourceEnumerator enumerator =
                createEnumerator(
                        createAssigner(
                                false, new TableChange(TableChangeType.CREATE, table("a", 1))));

        enumerator.handleSourceEvent(
                0, new BinlogSplitTableSchemasRequestEvent("binlog-split", null));

        assertThat(lastSchemasEvent().getTableSchemas()).isEmpty();
        assertThat(lastSchemasEvent().isLastGroup()).isTrue();
    }

    @Test
    void testTableSchemasAreOnlyReleasedForTheCurrentReader() throws Exception {
        final MySqlHybridSplitAssigner assigner = createAssigner(true, schema("a", 30L, 1));
        final MySqlSourceEnumerator enumerator = createEnumerator(assigner);
        assertThat(assigner.getNext()).isPresent();
        enumerator.handleSourceEvent(
                0, new BinlogSplitTableSchemasRequestEvent("binlog-split", null));
        final long generation = lastSchemasEvent().getBinlogAssignmentGeneration();

        // the reader fails after it received the schemas, its late event must not release them
        assigner.onBinlogReaderReset();
        assigner.onBinlogSplitMetaAssembled(generation);
        assigner.snapshotState(1L);
        assigner.notifyCheckpointComplete(1L);
        assertThat(assigner.isSnapshotMetaReleased()).isFalse();

        assigner.onBinlogSplitMetaAssembled(assigner.getBinlogAssignmentGeneration());
        assigner.snapshotState(2L);
        assigner.notifyCheckpointComplete(2L);
        assertThat(assigner.isSnapshotMetaReleased()).isTrue();
    }

    // ------------------------------------------------------------------------------------------

    private BinlogSplitTableSchemasEvent lastSchemasEvent() throws Exception {
        final List<?> events = context.getSentSourceEvent().get(0);
        return (BinlogSplitTableSchemasEvent) events.get(events.size() - 1);
    }

    private static BinlogOffset offset(long position) {
        return BinlogOffset.ofBinlogFilePosition("mysql-bin.000001", position);
    }

    private static Table table(String name, int columns) {
        final List<Column> tableColumns = new ArrayList<>();
        for (int i = 0; i < columns; i++) {
            tableColumns.add(
                    Column.editor()
                            .name("column" + i)
                            .type("INT", "INT")
                            .jdbcType(Types.INTEGER)
                            .position(i + 1)
                            .optional(false)
                            .create());
        }
        return Table.editor()
                .tableId(new TableId("db", null, name))
                .addColumns(tableColumns)
                .setPrimaryKeyNames("column0")
                .create();
    }

    private static TableChange schema(String name, long position, int columns) {
        return new PositionedTableChange(
                new TableChange(TableChangeType.CREATE, table(name, columns)), offset(position));
    }

    private static Map<TableId, TableChange> tableSchemas(TableChange schema) {
        return Collections.singletonMap(schema.getId(), schema);
    }

    private static PositionedTableChange positioned(String name, long position, int columns) {
        return (PositionedTableChange) schema(name, position, columns);
    }

    /** The high watermark of the split is the offset of the schema. */
    private static void reportFinishedSplit(
            MySqlSourceEnumerator enumerator, int id, TableChange schema) throws Exception {
        final String splitId = schema.getId() + ":" + id;
        enumerator.handleSourceEvent(
                0,
                new FinishedSnapshotSplitsReportEvent(
                        Collections.singletonMap(
                                splitId, PositionedTableChange.validFromOf(schema)),
                        Collections.singletonMap(
                                splitId,
                                MySqlSplitSerializer.serializeTableSchemas(tableSchemas(schema)))));
    }

    private static FinishedSnapshotSplitInfo finishedSplit(
            TableChange schema, int id, long highWatermark) {
        return new FinishedSnapshotSplitInfo(
                schema.getId(), schema.getId() + ":" + id, null, null, offset(highWatermark));
    }

    private MySqlSourceEnumerator createEnumerator(MySqlHybridSplitAssigner assigner) {
        return new MySqlSourceEnumerator(
                context, createConfig(false), assigner, Boundedness.CONTINUOUS_UNBOUNDED);
    }

    private MySqlHybridSplitAssigner createAssigner(boolean release, TableChange... schemas) {
        final Map<TableId, TableChange> tableSchemas = new HashMap<>();
        final LinkedHashMap<String, MySqlSchemalessSnapshotSplit> splits = new LinkedHashMap<>();
        final Map<String, BinlogOffset> finishedOffsets = new HashMap<>();
        for (TableChange schema : schemas) {
            final String splitId = schema.getId() + ":0";
            tableSchemas.put(schema.getId(), schema);
            splits.put(
                    splitId,
                    new MySqlSchemalessSnapshotSplit(
                            schema.getId(), splitId, SPLIT_KEY_TYPE, null, null, offset(50)));
            finishedOffsets.put(splitId, offset(50));
        }
        return new MySqlHybridSplitAssigner(
                createConfig(release),
                1,
                new HybridPendingSplitsState(
                        new SnapshotPendingSplitsState(
                                new ArrayList<>(tableSchemas.keySet()),
                                new ArrayList<>(),
                                splits,
                                tableSchemas,
                                finishedOffsets,
                                AssignerStatus.INITIAL_ASSIGNING_FINISHED,
                                new ArrayList<>(),
                                false,
                                true,
                                ChunkSplitterState.NO_SPLITTING_TABLE_STATE),
                        false),
                context);
    }

    private static MySqlSourceConfig createConfig(boolean releaseSnapshotMetadata) {
        return new MySqlSourceConfigFactory()
                .hostname("localhost")
                .username("user")
                .password("password")
                .databaseList("db")
                .tableList("db.*")
                .releaseSnapshotMetadataEnabled(releaseSnapshotMetadata)
                .createConfig(0);
    }
}
