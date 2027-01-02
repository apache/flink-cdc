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

import org.apache.flink.api.connector.source.SplitEnumeratorContext;
import org.apache.flink.cdc.connectors.mysql.debezium.DebeziumUtils;
import org.apache.flink.cdc.connectors.mysql.schema.MySqlSchema;
import org.apache.flink.cdc.connectors.mysql.schema.PositionedTableChange;
import org.apache.flink.cdc.connectors.mysql.source.assigners.state.ChunkSplitterState;
import org.apache.flink.cdc.connectors.mysql.source.assigners.state.SnapshotPendingSplitsState;
import org.apache.flink.cdc.connectors.mysql.source.config.MySqlSourceConfig;
import org.apache.flink.cdc.connectors.mysql.source.config.MySqlSourceOptions;
import org.apache.flink.cdc.connectors.mysql.source.connection.JdbcConnectionPools;
import org.apache.flink.cdc.connectors.mysql.source.offset.BinlogOffset;
import org.apache.flink.cdc.connectors.mysql.source.reader.MySqlSourceReader;
import org.apache.flink.cdc.connectors.mysql.source.split.FinishedSnapshotSplitInfo;
import org.apache.flink.cdc.connectors.mysql.source.split.MySqlSchemalessSnapshotSplit;
import org.apache.flink.cdc.connectors.mysql.source.split.MySqlSnapshotSplit;
import org.apache.flink.cdc.connectors.mysql.source.split.MySqlSplit;
import org.apache.flink.util.FlinkRuntimeException;
import org.apache.flink.util.Preconditions;

import org.apache.flink.shaded.guava31.com.google.common.util.concurrent.ThreadFactoryBuilder;

import io.debezium.connector.mysql.MySqlPartition;
import io.debezium.jdbc.JdbcConnection;
import io.debezium.relational.Table;
import io.debezium.relational.TableId;
import io.debezium.relational.history.TableChanges;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.annotation.Nullable;

import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.LinkedList;
import java.util.List;
import java.util.Map;
import java.util.Map.Entry;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ThreadFactory;
import java.util.stream.Collectors;

/**
 * A {@link MySqlSplitAssigner} that splits tables into small chunk splits based on primary key
 * range and chunk size.
 *
 * @see MySqlSourceOptions#SCAN_INCREMENTAL_SNAPSHOT_CHUNK_SIZE
 */
public class MySqlSnapshotSplitAssigner implements MySqlSplitAssigner {
    private static final Logger LOG = LoggerFactory.getLogger(MySqlSnapshotSplitAssigner.class);

    private final List<TableId> alreadyProcessedTables;
    private final List<MySqlSchemalessSnapshotSplit> remainingSplits;

    /**
     * The splits that have been assigned to a reader. Once a split is finished, it remains in this
     * map. An entry added to {@link #splitFinishedOffsets} indicates that the split has been
     * finished. If reading the split fails, it is removed from this map.
     *
     * <p>{@link MySqlSourceReader} relies on the order of elements within the map:
     *
     * <ol>
     *   <li>It must correspond to the order of assignment of the splits to readers.
     *   <li>The order must be retained across job restarts.
     * </ol>
     */
    private final LinkedHashMap<String, MySqlSchemalessSnapshotSplit> assignedSplits;

    private final Map<TableId, TableChanges.TableChange> tableSchemas;
    private final Map<String, BinlogOffset> splitFinishedOffsets;
    private final MySqlSourceConfig sourceConfig;
    private final int currentParallelism;
    private final List<TableId> remainingTables;
    private final boolean isRemainingTablesCheckpointed;
    private final SplitEnumeratorContext<MySqlSplit> enumeratorContext;

    private final MySqlPartition partition;
    private final Object lock = new Object();

    private volatile Throwable uncaughtSplitterException;
    private AssignerStatus assignerStatus;
    private MySqlChunkSplitter chunkSplitter;
    private boolean isTableIdCaseSensitive;
    private ExecutorService executor;

    @Nullable private Long checkpointIdToFinish;

    /** The lowest high watermarks of the finished splits of each table, created lazily. */
    @Nullable private Map<TableId, BinlogOffset> lowestHighWatermarks;

    /** Whether the snapshot split metadata has been released. */
    private boolean snapshotMetaReleased;

    public MySqlSnapshotSplitAssigner(
            MySqlSourceConfig sourceConfig,
            int currentParallelism,
            List<TableId> remainingTables,
            boolean isTableIdCaseSensitive,
            SplitEnumeratorContext<MySqlSplit> enumeratorContext) {
        this(
                sourceConfig,
                currentParallelism,
                new ArrayList<>(),
                new ArrayList<>(),
                new LinkedHashMap<>(),
                new HashMap<>(),
                new HashMap<>(),
                AssignerStatus.INITIAL_ASSIGNING,
                remainingTables,
                isTableIdCaseSensitive,
                true,
                ChunkSplitterState.NO_SPLITTING_TABLE_STATE,
                false,
                enumeratorContext);
    }

    public MySqlSnapshotSplitAssigner(
            MySqlSourceConfig sourceConfig,
            int currentParallelism,
            SnapshotPendingSplitsState checkpoint,
            SplitEnumeratorContext<MySqlSplit> enumeratorContext) {
        this(
                sourceConfig,
                currentParallelism,
                checkpoint.getAlreadyProcessedTables(),
                checkpoint.getRemainingSplits(),
                checkpoint.getAssignedSplits(),
                checkpoint.getTableSchemas(),
                checkpoint.getSplitFinishedOffsets(),
                checkpoint.getSnapshotAssignerStatus(),
                checkpoint.getRemainingTables(),
                checkpoint.isTableIdCaseSensitive(),
                checkpoint.isRemainingTablesCheckpointed(),
                checkpoint.getChunkSplitterState(),
                checkpoint.isSnapshotMetaReleased(),
                enumeratorContext);
    }

    private MySqlSnapshotSplitAssigner(
            MySqlSourceConfig sourceConfig,
            int currentParallelism,
            List<TableId> alreadyProcessedTables,
            List<MySqlSchemalessSnapshotSplit> remainingSplits,
            LinkedHashMap<String, MySqlSchemalessSnapshotSplit> assignedSplits,
            Map<TableId, TableChanges.TableChange> tableSchemas,
            Map<String, BinlogOffset> splitFinishedOffsets,
            AssignerStatus assignerStatus,
            List<TableId> remainingTables,
            boolean isTableIdCaseSensitive,
            boolean isRemainingTablesCheckpointed,
            ChunkSplitterState chunkSplitterState,
            boolean snapshotMetaReleased,
            SplitEnumeratorContext<MySqlSplit> enumeratorContext) {
        this.sourceConfig = sourceConfig;
        this.currentParallelism = currentParallelism;
        this.alreadyProcessedTables = alreadyProcessedTables;
        this.remainingSplits = new CopyOnWriteArrayList<>(remainingSplits);
        this.assignedSplits = assignedSplits;
        this.tableSchemas = tableSchemas;
        this.splitFinishedOffsets = splitFinishedOffsets;
        this.assignerStatus = assignerStatus;
        this.remainingTables = new CopyOnWriteArrayList<>(remainingTables);
        this.isRemainingTablesCheckpointed = isRemainingTablesCheckpointed;
        this.isTableIdCaseSensitive = isTableIdCaseSensitive;
        this.chunkSplitter =
                createChunkSplitter(sourceConfig, isTableIdCaseSensitive, chunkSplitterState);
        this.partition =
                new MySqlPartition(sourceConfig.getMySqlConnectorConfig().getLogicalName());
        this.enumeratorContext = enumeratorContext;
        // The released flag is persisted in the checkpoint (PendingSplitsStateSerializer v6), so
        // restore it directly rather than inferring it from the state shape.
        this.snapshotMetaReleased = snapshotMetaReleased;
    }

    @Override
    public void open() {
        shouldEnterProcessingBacklog();
        chunkSplitter.open();
        discoveryCaptureTables();
        captureNewlyAddedTables();
        startAsynchronouslySplit();
    }

    private void discoveryCaptureTables() {
        // discovery the tables lazily
        if (needToDiscoveryTables()) {
            long start = System.currentTimeMillis();
            LOG.debug("The remainingTables is empty, start to discovery tables");
            try (JdbcConnection jdbc = DebeziumUtils.openJdbcConnection(sourceConfig)) {
                final List<TableId> discoverTables =
                        DebeziumUtils.discoverCapturedTables(jdbc, sourceConfig);
                this.remainingTables.addAll(discoverTables);
                this.isTableIdCaseSensitive = DebeziumUtils.isTableIdCaseSensitive(jdbc);
            } catch (Exception e) {
                throw new FlinkRuntimeException("Failed to discovery tables to capture", e);
            }
            LOG.debug(
                    "Discovery tables success, time cost: {} ms.",
                    System.currentTimeMillis() - start);
        }
        // when restore the job from legacy savepoint, the legacy state may haven't snapshot
        // remaining tables, discovery remaining table here
        else if (!isRemainingTablesCheckpointed
                && !AssignerStatus.isSnapshotAssigningFinished(assignerStatus)) {
            try (JdbcConnection jdbc = DebeziumUtils.openJdbcConnection(sourceConfig)) {
                final List<TableId> discoverTables =
                        DebeziumUtils.discoverCapturedTables(jdbc, sourceConfig);
                discoverTables.removeAll(alreadyProcessedTables);
                this.remainingTables.addAll(discoverTables);
                this.isTableIdCaseSensitive = DebeziumUtils.isTableIdCaseSensitive(jdbc);
            } catch (Exception e) {
                throw new FlinkRuntimeException(
                        "Failed to discover remaining tables to capture", e);
            }
        }
    }

    private void captureNewlyAddedTables() {
        // Don't scan newly added table in snapshot mode.
        if (sourceConfig.isScanNewlyAddedTableEnabled()
                && !sourceConfig.getStartupOptions().isSnapshotOnly()) {
            // check whether we got newly added tables
            try (JdbcConnection jdbc = DebeziumUtils.openJdbcConnection(sourceConfig)) {
                final List<TableId> currentCapturedTables =
                        DebeziumUtils.discoverCapturedTables(jdbc, sourceConfig);
                final Set<TableId> previousCapturedTables = new HashSet<>();
                List<TableId> tablesInRemainingSplits =
                        remainingSplits.stream()
                                .map(MySqlSnapshotSplit::getTableId)
                                .collect(Collectors.toList());
                previousCapturedTables.addAll(tablesInRemainingSplits);
                previousCapturedTables.addAll(alreadyProcessedTables);
                previousCapturedTables.addAll(remainingTables);

                // Get the removed tables with the new table filter
                Set<TableId> tablesToRemove = new HashSet<>(previousCapturedTables);
                tablesToRemove.removeAll(currentCapturedTables);

                // Get the newly added tables
                currentCapturedTables.removeAll(previousCapturedTables);
                List<TableId> newlyAddedTables = currentCapturedTables;

                // case 1: there are old tables to remove from state
                // Table removal must happen regardless of assigner status. When a table
                // is excluded after splits have been assigned but before they are finished,
                // we must remove those splits to prevent the assigner from waiting indefinitely
                // for splits that will never be reported as finished.
                if (!tablesToRemove.isEmpty()) {

                    // remove unassigned tables/splits if it does not satisfy new table filter
                    List<String> splitsToRemove = new LinkedList<>();
                    for (Entry<String, MySqlSchemalessSnapshotSplit> splitEntry :
                            assignedSplits.entrySet()) {
                        if (tablesToRemove.contains(splitEntry.getValue().getTableId())) {
                            splitsToRemove.add(splitEntry.getKey());
                        }
                    }
                    splitsToRemove.forEach(assignedSplits.keySet()::remove);
                    splitsToRemove.forEach(splitFinishedOffsets.keySet()::remove);
                    tableSchemas
                            .entrySet()
                            .removeIf(schema -> tablesToRemove.contains(schema.getKey()));
                    remainingSplits.removeIf(split -> tablesToRemove.contains(split.getTableId()));
                    LOG.info("Enumerator remove tables after restart: {}", tablesToRemove);
                    remainingTables.removeAll(tablesToRemove);
                    alreadyProcessedTables.removeIf(tableId -> tablesToRemove.contains(tableId));
                }

                // Adding new tables should only happen when assigning is finished.
                if (!AssignerStatus.isAssigningFinished(assignerStatus)) {
                    return;
                }

                // case 2: there are new tables to add
                if (!newlyAddedTables.isEmpty()) {
                    LOG.info("Found newly added tables, start capture newly added tables process");

                    remainingTables.addAll(newlyAddedTables);
                    this.startAssignNewlyAddedTables();
                }
            } catch (Exception e) {
                throw new FlinkRuntimeException(
                        "Failed to discover remaining tables to capture", e);
            }
        }
    }

    private void startAsynchronouslySplit() {
        if (chunkSplitter.hasNextChunk() || !remainingTables.isEmpty()) {
            if (executor == null) {
                ThreadFactory threadFactory =
                        new ThreadFactoryBuilder().setNameFormat("snapshot-splitting").build();
                this.executor = Executors.newSingleThreadExecutor(threadFactory);
            }
            executor.submit(this::splitChunksForRemainingTables);
        }
    }

    private void splitTable(TableId nextTable) {
        LOG.info("Start splitting table {} into chunks...", nextTable);
        long start = System.currentTimeMillis();
        int chunkNum = 0;
        boolean hasRecordSchema = false;
        // split the given table into chunks (snapshot splits)
        do {
            synchronized (lock) {
                List<MySqlSnapshotSplit> splits;
                try {
                    splits = chunkSplitter.splitChunks(partition, nextTable);
                } catch (Exception e) {
                    throw new IllegalStateException(
                            "Error when splitting chunks for " + nextTable, e);
                }

                if (!hasRecordSchema && !splits.isEmpty()) {
                    hasRecordSchema = true;
                    addTableSchemas(splits.iterator().next().getTableSchemas());
                }

                for (MySqlSnapshotSplit split : splits) {
                    MySqlSchemalessSnapshotSplit schemalessSnapshotSplit =
                            split.toSchemalessSnapshotSplit();
                    if (sourceConfig.isAssignUnboundedChunkFirst() && split.getSplitEnd() == null) {
                        // assign unbounded split first
                        remainingSplits.add(0, schemalessSnapshotSplit);
                    } else {
                        remainingSplits.add(schemalessSnapshotSplit);
                    }
                }

                chunkNum += splits.size();
                if (!chunkSplitter.hasNextChunk()) {
                    remainingTables.remove(nextTable);
                }
                lock.notify();
            }
        } while (chunkSplitter.hasNextChunk());
        long end = System.currentTimeMillis();
        LOG.info(
                "Split table {} into {} chunks, time cost: {}ms.",
                nextTable,
                chunkNum,
                end - start);
    }

    @Override
    public Optional<MySqlSplit> getNext() {
        waitTableDiscoveryReady();
        synchronized (lock) {
            checkSplitterErrors();
            if (!remainingSplits.isEmpty()) {
                // return remaining splits firstly
                Iterator<MySqlSchemalessSnapshotSplit> iterator = remainingSplits.iterator();
                MySqlSchemalessSnapshotSplit split = iterator.next();
                remainingSplits.remove(split);
                assignedSplits.put(split.splitId(), split);
                addAlreadyProcessedTablesIfNotExists(split.getTableId());
                return Optional.of(
                        split.toMySqlSnapshotSplit(getSplitTableSchema(split.getTableId())));
            } else if (!remainingTables.isEmpty()) {
                try {
                    // wait for the asynchronous split to complete
                    lock.wait();
                } catch (InterruptedException e) {
                    throw new FlinkRuntimeException(
                            "InterruptedException while waiting for asynchronously snapshot split");
                }
                return getNext();
            } else {
                closeExecutorService();
                return Optional.empty();
            }
        }
    }

    @Override
    public boolean waitingForFinishedSplits() {
        return !allSnapshotSplitsFinished();
    }

    @Override
    public List<FinishedSnapshotSplitInfo> getFinishedSplitInfos() {
        if (waitingForFinishedSplits()) {
            LOG.error(
                    "The assigner is not ready to offer finished split information, this should not be called");
            throw new FlinkRuntimeException(
                    "The assigner is not ready to offer finished split information, this should not be called");
        }
        final List<MySqlSchemalessSnapshotSplit> assignedSnapshotSplit =
                new ArrayList<>(assignedSplits.values());
        List<FinishedSnapshotSplitInfo> finishedSnapshotSplitInfos = new ArrayList<>();
        for (MySqlSchemalessSnapshotSplit split : assignedSnapshotSplit) {
            String splitId = split.splitId();
            BinlogOffset binlogOffset = splitFinishedOffsets.get(splitId);
            finishedSnapshotSplitInfos.add(
                    new FinishedSnapshotSplitInfo(
                            split.getTableId(),
                            splitId,
                            split.getSplitStart(),
                            split.getSplitEnd(),
                            binlogOffset));
        }
        return finishedSnapshotSplitInfos;
    }

    /**
     * Keeps the schema of the split with the lowest high watermark, because the binlog of the table
     * is read from there. The splits that were read later contain the changes in between.
     */
    @Override
    public void updateTableSchema(
            TableId tableId, TableChanges.TableChange tableSchema, BinlogOffset highWatermark) {
        final BinlogOffset lowestHighWatermark = getLowestHighWatermarks().get(tableId);
        if (lowestHighWatermark != null && !highWatermark.isBefore(lowestHighWatermark)) {
            return;
        }
        synchronized (lock) {
            // the table can be excluded since the split was assigned
            if (tableSchemas.containsKey(tableId)) {
                tableSchemas.put(tableId, tableSchema);
                getLowestHighWatermarks().put(tableId, highWatermark);
            }
        }
    }

    private Map<TableId, BinlogOffset> getLowestHighWatermarks() {
        if (lowestHighWatermarks == null) {
            lowestHighWatermarks = new HashMap<>();
            splitFinishedOffsets.forEach(
                    (splitId, highWatermark) ->
                            lowestHighWatermarks.merge(
                                    assignedSplits.get(splitId).getTableId(),
                                    highWatermark,
                                    (left, right) -> left.isBefore(right) ? left : right));
        }
        return lowestHighWatermarks;
    }

    @Override
    public void onFinishedSplits(Map<String, BinlogOffset> splitFinishedOffsets) {
        this.splitFinishedOffsets.putAll(splitFinishedOffsets);
        if (allSnapshotSplitsFinished()) {
            if (reportsProcessingBacklog()) {
                enumeratorContext.setIsProcessingBacklog(false);
            }
            if (AssignerStatus.isAssigningSnapshotSplits(assignerStatus)) {
                // Skip the waiting checkpoint when current parallelism is 1 which means we do not
                // need
                // to care about the global output data order of snapshot splits and binlog split.
                if (currentParallelism == 1) {
                    assignerStatus = assignerStatus.onFinish();
                    LOG.info(
                            "Snapshot split assigner received all splits finished and the job parallelism is 1, snapshot split assigner is turn into finished status.");
                } else {
                    LOG.info(
                            "Snapshot split assigner received all splits finished, waiting for a complete checkpoint to mark the assigner finished.");
                }
            }
        }
    }

    /**
     * Returns the table that the splits were created for if they still depend on it, otherwise the
     * known schema.
     */
    private TableChanges.TableChange getSplitTableSchema(TableId tableId) {
        final TableChanges.TableChange tableSchema = tableSchemas.get(tableId);
        final Table splitTable = PositionedTableChange.splitTableOf(tableSchema);
        return splitTable == null
                ? tableSchema
                : new TableChanges.TableChange(TableChanges.TableChangeType.CREATE, splitTable);
    }

    /** Does not replace the schema that a finished split has reported. */
    private void addTableSchemas(Map<TableId, TableChanges.TableChange> newTableSchemas) {
        newTableSchemas.forEach(tableSchemas::putIfAbsent);
    }

    @Override
    public void addSplits(Collection<MySqlSplit> splits) {
        for (MySqlSplit split : splits) {
            addTableSchemas(split.asSnapshotSplit().getTableSchemas());
            remainingSplits.add(split.asSnapshotSplit().toSchemalessSnapshotSplit());
            // we should remove the add-backed splits from the assigned list,
            // because they are failed
            assignedSplits.remove(split.splitId());
            splitFinishedOffsets.remove(split.splitId());
        }
    }

    @Override
    public SnapshotPendingSplitsState snapshotState(long checkpointId) {
        SnapshotPendingSplitsState state =
                new SnapshotPendingSplitsState(
                        alreadyProcessedTables,
                        remainingSplits,
                        assignedSplits,
                        tableSchemas,
                        splitFinishedOffsets,
                        assignerStatus,
                        remainingTables,
                        isTableIdCaseSensitive,
                        true,
                        chunkSplitter.snapshotState(checkpointId),
                        snapshotMetaReleased);
        // we need a complete checkpoint before mark this assigner to be finished, to wait for
        // all records of snapshot splits are completely processed
        if (checkpointIdToFinish == null
                && AssignerStatus.isAssigningSnapshotSplits(assignerStatus)
                && allSnapshotSplitsFinished()) {
            checkpointIdToFinish = checkpointId;
        }
        return state;
    }

    @Override
    public void notifyCheckpointComplete(long checkpointId) {
        // we have waited for at-least one complete checkpoint after all snapshot-splits are
        // finished, then we can mark snapshot assigner as finished.
        if (checkpointIdToFinish != null
                && AssignerStatus.isAssigningSnapshotSplits(assignerStatus)
                && allSnapshotSplitsFinished()) {
            if (checkpointId >= checkpointIdToFinish) {
                assignerStatus = assignerStatus.onFinish();
            }
            LOG.info("Snapshot split assigner is turn into finished status.");
        }
    }

    @Override
    public AssignerStatus getAssignerStatus() {
        return assignerStatus;
    }

    @Override
    public void startAssignNewlyAddedTables() {
        Preconditions.checkState(
                AssignerStatus.isAssigningFinished(assignerStatus),
                "Invalid assigner status %s",
                assignerStatus);
        assignerStatus = assignerStatus.startAssignNewlyTables();
    }

    @Override
    public void onBinlogSplitUpdated() {
        Preconditions.checkState(
                AssignerStatus.isNewlyAddedAssigningSnapshotFinished(assignerStatus),
                "Invalid assigner status %s",
                assignerStatus);
        assignerStatus = assignerStatus.onBinlogSplitUpdated();
    }

    @Override
    public void close() {
        closeExecutorService();
        if (chunkSplitter != null) {
            try {
                chunkSplitter.close();
                // clear jdbc connection pools
                JdbcConnectionPools.getInstance().clear();
            } catch (Exception e) {
                LOG.warn("Fail to close the chunk splitter.");
            }
        }
    }

    private void closeExecutorService() {
        if (executor != null) {
            executor.shutdown();
        }
    }

    private void addAlreadyProcessedTablesIfNotExists(TableId tableId) {
        if (!alreadyProcessedTables.contains(tableId)) {
            alreadyProcessedTables.add(tableId);
        }
    }

    private void waitTableDiscoveryReady() {
        while (needToDiscoveryTables()) {
            LOG.debug("Current assigner is discovering tables, wait tables ready...");
            try {
                Thread.sleep(200);
            } catch (InterruptedException e) {
                // nothing to do
            }
        }
    }

    /** Indicates there is no more splits available in this assigner. */
    public boolean noMoreSplits() {
        return !needToDiscoveryTables() && remainingTables.isEmpty() && remainingSplits.isEmpty();
    }

    /** Indicates current assigner need to discovery tables or not. */
    public boolean needToDiscoveryTables() {
        return remainingTables.isEmpty()
                && remainingSplits.isEmpty()
                && alreadyProcessedTables.isEmpty();
    }

    public Map<String, MySqlSchemalessSnapshotSplit> getAssignedSplits() {
        return assignedSplits;
    }

    /** Returns a copy, because schemas are added while tables are split asynchronously. */
    public Map<TableId, TableChanges.TableChange> getTableSchemas() {
        synchronized (lock) {
            return new HashMap<>(tableSchemas);
        }
    }

    public Map<String, BinlogOffset> getSplitFinishedOffsets() {
        return splitFinishedOffsets;
    }

    /**
     * Releases the heavyweight snapshot split metadata (assigned splits, finished offsets, table
     * schemas) after the binlog phase begins, so it is no longer held in the coordinator nor
     * checkpointed. Keeps {@link #alreadyProcessedTables} and the assigner status so a restore does
     * not re-discover tables. Only called once the binlog split is assigned and checkpoint-covered.
     */
    public void releaseSnapshotMetadata() {
        if (snapshotMetaReleased) {
            return;
        }
        assignedSplits.clear();
        lowestHighWatermarks = null;
        splitFinishedOffsets.clear();
        tableSchemas.clear();
        snapshotMetaReleased = true;
        LOG.info("Released snapshot split metadata after entering the binlog phase.");
    }

    /** Returns whether {@link #releaseSnapshotMetadata()} has already been performed. */
    public boolean isSnapshotMetaReleased() {
        return snapshotMetaReleased;
    }

    // -------------------------------------------------------------------------------------------

    /**
     * Returns whether all splits are finished which means no more splits and all assigned splits
     * are finished.
     */
    private boolean allSnapshotSplitsFinished() {
        return noMoreSplits() && assignedSplits.size() == splitFinishedOffsets.size();
    }

    private void splitChunksForRemainingTables() {
        try {
            // restore from a checkpoint and start to split the table from the previous
            // checkpoint
            if (chunkSplitter.hasNextChunk()) {
                LOG.info(
                        "Start splitting remaining chunks for table {}",
                        chunkSplitter.getCurrentSplittingTableId());
                splitTable(chunkSplitter.getCurrentSplittingTableId());
            }

            // split the remaining tables
            for (TableId nextTable : remainingTables) {
                splitTable(nextTable);
            }
        } catch (Throwable e) {
            synchronized (lock) {
                if (uncaughtSplitterException == null) {
                    uncaughtSplitterException = e;
                } else {
                    uncaughtSplitterException.addSuppressed(e);
                }
                // Release the potential waiting getNext() call
                lock.notify();
            }
        }
    }

    private void checkSplitterErrors() {
        if (uncaughtSplitterException != null) {
            throw new FlinkRuntimeException(
                    "Chunk splitting has encountered exception", uncaughtSplitterException);
        }
    }

    private static MySqlChunkSplitter createChunkSplitter(
            MySqlSourceConfig sourceConfig,
            boolean isTableIdCaseSensitive,
            ChunkSplitterState chunkSplitterState) {
        MySqlSchema mySqlSchema = new MySqlSchema(sourceConfig, isTableIdCaseSensitive);
        if (!ChunkSplitterState.NO_SPLITTING_TABLE_STATE.equals(chunkSplitterState)) {
            TableId tableId = chunkSplitterState.getCurrentSplittingTableId();
            return new MySqlChunkSplitter(
                    mySqlSchema,
                    sourceConfig,
                    tableId != null && sourceConfig.getTableFilter().test(tableId)
                            ? chunkSplitterState
                            : ChunkSplitterState.NO_SPLITTING_TABLE_STATE);
        }
        return new MySqlChunkSplitter(mySqlSchema, sourceConfig);
    }

    private void shouldEnterProcessingBacklog() {
        if (assignerStatus == AssignerStatus.INITIAL_ASSIGNING && reportsProcessingBacklog()) {
            enumeratorContext.setIsProcessingBacklog(true);
        }
    }

    /**
     * A snapshot-only source does not report backlog: its readers finish when the snapshot ends,
     * and Flink fails a reader that a backlog event reaches just after it finished (FLINK-41644).
     */
    private boolean reportsProcessingBacklog() {
        return !sourceConfig.getStartupOptions().isSnapshotOnly();
    }
}
