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

import org.apache.flink.api.connector.source.SourceEvent;
import org.apache.flink.api.connector.source.util.ratelimit.RateLimiterStrategy;
import org.apache.flink.cdc.common.annotation.VisibleForTesting;
import org.apache.flink.cdc.connectors.mysql.debezium.DebeziumUtils;
import org.apache.flink.cdc.connectors.mysql.schema.PositionedTableChange;
import org.apache.flink.cdc.connectors.mysql.schema.PositionedTableChange.Removal;
import org.apache.flink.cdc.connectors.mysql.source.config.MySqlSourceConfig;
import org.apache.flink.cdc.connectors.mysql.source.config.MySqlSourceOptions;
import org.apache.flink.cdc.connectors.mysql.source.events.BinlogSplitAssignedEvent;
import org.apache.flink.cdc.connectors.mysql.source.events.BinlogSplitMetaAssembledEvent;
import org.apache.flink.cdc.connectors.mysql.source.events.BinlogSplitMetaEvent;
import org.apache.flink.cdc.connectors.mysql.source.events.BinlogSplitMetaRequestEvent;
import org.apache.flink.cdc.connectors.mysql.source.events.BinlogSplitTableSchemasEvent;
import org.apache.flink.cdc.connectors.mysql.source.events.BinlogSplitTableSchemasRequestEvent;
import org.apache.flink.cdc.connectors.mysql.source.events.BinlogSplitUpdateAckEvent;
import org.apache.flink.cdc.connectors.mysql.source.events.BinlogSplitUpdateRequestEvent;
import org.apache.flink.cdc.connectors.mysql.source.events.FinishedSnapshotSplitsAckEvent;
import org.apache.flink.cdc.connectors.mysql.source.events.FinishedSnapshotSplitsReportEvent;
import org.apache.flink.cdc.connectors.mysql.source.events.FinishedSnapshotSplitsRequestEvent;
import org.apache.flink.cdc.connectors.mysql.source.events.LatestFinishedSplitsNumberEvent;
import org.apache.flink.cdc.connectors.mysql.source.events.LatestFinishedSplitsNumberRequestEvent;
import org.apache.flink.cdc.connectors.mysql.source.offset.BinlogOffset;
import org.apache.flink.cdc.connectors.mysql.source.split.FinishedSnapshotSplitInfo;
import org.apache.flink.cdc.connectors.mysql.source.split.MySqlBinlogSplit;
import org.apache.flink.cdc.connectors.mysql.source.split.MySqlBinlogSplitState;
import org.apache.flink.cdc.connectors.mysql.source.split.MySqlSnapshotSplit;
import org.apache.flink.cdc.connectors.mysql.source.split.MySqlSnapshotSplitState;
import org.apache.flink.cdc.connectors.mysql.source.split.MySqlSplit;
import org.apache.flink.cdc.connectors.mysql.source.split.MySqlSplitSerializer;
import org.apache.flink.cdc.connectors.mysql.source.split.MySqlSplitState;
import org.apache.flink.cdc.connectors.mysql.source.split.SourceRecords;
import org.apache.flink.cdc.connectors.mysql.source.utils.ChunkUtils;
import org.apache.flink.cdc.connectors.mysql.source.utils.TableDiscoveryUtils;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.connector.base.source.reader.SingleThreadMultiplexSourceReaderBaseAdapter;
import org.apache.flink.connector.base.source.reader.fetcher.SingleThreadFetcherManager;
import org.apache.flink.util.FlinkRuntimeException;
import org.apache.flink.util.Preconditions;

import io.debezium.connector.mysql.MySqlConnection;
import io.debezium.connector.mysql.MySqlPartition;
import io.debezium.relational.TableId;
import io.debezium.relational.history.TableChanges;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.annotation.Nullable;

import java.io.IOException;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.function.Supplier;
import java.util.stream.Collectors;

import static org.apache.flink.cdc.connectors.mysql.source.assigners.MySqlBinlogSplitAssigner.BINLOG_SPLIT_ID;

/** The source reader for MySQL source splits. */
public class MySqlSourceReader<T>
        extends SingleThreadMultiplexSourceReaderBaseAdapter<
                SourceRecords, T, MySqlSplit, MySqlSplitState> {

    private static final Logger LOG = LoggerFactory.getLogger(MySqlSourceReader.class);
    private final MySqlSourceConfig sourceConfig;
    private final Map<String, MySqlSnapshotSplit> finishedUnackedSplits;
    private final Map<String, MySqlBinlogSplit> uncompletedBinlogSplits;
    private final int subtaskId;
    private final MySqlSourceReaderContext mySqlSourceReaderContext;
    private volatile MySqlBinlogSplit suspendedBinlogSplit;
    private final MySqlRecordEmitter<T> recordEmitter;
    private final MySqlPartition partition;

    /**
     * The schemas the enumerator sent for the uncompleted binlog split so far, null if they were
     * not requested.
     */
    @Nullable private Map<TableId, TableChanges.TableChange> snapshotTableSchemas;

    /** The identifier of the last table in {@link #snapshotTableSchemas}. */
    @Nullable private String lastSnapshotTable;

    /**
     * Generation the reader learned from the meta groups or table schemas it was served, echoed in
     * {@link BinlogSplitMetaAssembledEvent} so the coordinator can drop a stale signal from a
     * failed attempt. Stays {@link BinlogSplitMetaAssembledEvent#COMPLETE_WITHOUT_META_GENERATION}
     * if the reader requested nothing. Not checkpointed: on restart it resets to that sentinel,
     * which is safe because a reader reports the sentinel only while it holds a complete split.
     */
    private long binlogAssignmentGeneration =
            BinlogSplitMetaAssembledEvent.COMPLETE_WITHOUT_META_GENERATION;

    public MySqlSourceReader(
            Supplier<MySqlSplitReader> splitReaderSupplier,
            MySqlRecordEmitter<T> recordEmitter,
            Configuration config,
            MySqlSourceReaderContext context,
            MySqlSourceConfig sourceConfig) {
        super(
                new SingleThreadFetcherManager<>(splitReaderSupplier::get),
                recordEmitter,
                null,
                config,
                context.getSourceReaderContext(),
                sourceConfig.getScanRateLimitRecordsPerSecond()
                                == MySqlSourceOptions.SCAN_RATE_LIMIT_RECORDS_PER_SECOND
                                        .defaultValue()
                        ? null
                        : RateLimiterStrategy.perSecond(
                                sourceConfig.getScanRateLimitRecordsPerSecond()));
        this.recordEmitter = recordEmitter;
        this.sourceConfig = sourceConfig;
        this.finishedUnackedSplits = new HashMap<>();
        this.uncompletedBinlogSplits = new HashMap<>();
        this.subtaskId = context.getSourceReaderContext().getIndexOfSubtask();
        this.mySqlSourceReaderContext = context;
        this.suspendedBinlogSplit = null;
        this.partition =
                new MySqlPartition(sourceConfig.getMySqlConnectorConfig().getLogicalName());
    }

    @Override
    public void start() {
        if (getNumberOfCurrentlyAssignedSplits() <= 1 && !isWaitingForBinlogSplit()) {
            context.sendSplitRequest();
        }
    }

    /**
     * A job can be restored in the snapshot startup mode while it still has to read a binlog split.
     * A split request is then answered with the signal that there are no more splits, and the
     * reader would finish before this split is complete.
     */
    private boolean isWaitingForBinlogSplit() {
        return sourceConfig.getStartupOptions().isSnapshotOnly()
                && !uncompletedBinlogSplits.isEmpty();
    }

    @Override
    protected MySqlSplitState initializedState(MySqlSplit split) {
        recordEmitter.applySplit(split);
        if (split.isSnapshotSplit()) {
            return new MySqlSnapshotSplitState(split.asSnapshotSplit());
        } else {
            return new MySqlBinlogSplitState(split.asBinlogSplit());
        }
    }

    @Override
    public List<MySqlSplit> snapshotState(long checkpointId) {
        List<MySqlSplit> stateSplits = super.snapshotState(checkpointId);

        // unfinished splits
        List<MySqlSplit> unfinishedSplits =
                stateSplits.stream()
                        .filter(split -> !finishedUnackedSplits.containsKey(split.splitId()))
                        .collect(Collectors.toList());

        // add finished snapshot splits that did not receive ack yet
        unfinishedSplits.addAll(finishedUnackedSplits.values());

        // add binlog splits who are uncompleted
        unfinishedSplits.addAll(uncompletedBinlogSplits.values());

        // add suspended BinlogSplit
        if (suspendedBinlogSplit != null) {
            unfinishedSplits.add(suspendedBinlogSplit);
        }

        logCurrentBinlogOffsets(unfinishedSplits, checkpointId);

        return unfinishedSplits;
    }

    @Override
    protected void onSplitFinished(Map<String, MySqlSplitState> finishedSplitIds) {
        boolean requestNextSplit = true;
        if (isNewlyAddedTableSplitAndBinlogSplit(finishedSplitIds)) {
            MySqlSplitState mySqlBinlogSplitState = finishedSplitIds.remove(BINLOG_SPLIT_ID);
            finishedSplitIds
                    .values()
                    .forEach(
                            newAddedSplitState ->
                                    finishedUnackedSplits.put(
                                            newAddedSplitState.toMySqlSplit().splitId(),
                                            newAddedSplitState.toMySqlSplit().asSnapshotSplit()));
            Preconditions.checkState(finishedSplitIds.values().size() == 1);
            LOG.info(
                    "Source reader {} finished binlog split and snapshot split {}",
                    subtaskId,
                    finishedSplitIds.values().iterator().next().toMySqlSplit().splitId());
            this.addSplits(Collections.singletonList(mySqlBinlogSplitState.toMySqlSplit()));
        } else {
            Preconditions.checkState(finishedSplitIds.size() == 1);
            for (MySqlSplitState mySqlSplitState : finishedSplitIds.values()) {
                MySqlSplit mySqlSplit = mySqlSplitState.toMySqlSplit();
                if (mySqlSplit.isBinlogSplit()) {
                    // Two possibilities that finish a binlog split:
                    //
                    // 1. Binlog reader is suspended by enumerator because new tables have been
                    // finished its snapshot reading.
                    // Under this case mySqlSourceReaderContext.isBinlogSplitReaderSuspended() is
                    // true and need to request the latest finished splits number.
                    //
                    // 2. Binlog reader reaches the ending offset of the split. We need to do
                    // nothing under this case.
                    if (mySqlSourceReaderContext.isBinlogSplitReaderSuspended()) {
                        suspendedBinlogSplit =
                                MySqlBinlogSplit.toSuspendedBinlogSplit(mySqlSplit.asBinlogSplit());
                        LOG.info(
                                "Source reader {} suspended binlog split reader success after the newly added table process, current offset {}",
                                subtaskId,
                                suspendedBinlogSplit.getStartingOffset());
                        context.sendSourceEventToCoordinator(
                                new LatestFinishedSplitsNumberRequestEvent());
                        // do not request next split when the reader is suspended
                        requestNextSplit = false;
                    }
                } else {
                    finishedUnackedSplits.put(mySqlSplit.splitId(), mySqlSplit.asSnapshotSplit());
                }
            }
            reportFinishedSnapshotSplitsIfNeed();
        }

        if (requestNextSplit) {
            context.sendSplitRequest();
        }
    }

    /**
     * During the newly added table process, for the source reader who holds the binlog split, we
     * return the latest finished snapshot split and binlog split as well, this design let us have
     * opportunity to exchange binlog reading and snapshot reading, we put the binlog split back.
     */
    private boolean isNewlyAddedTableSplitAndBinlogSplit(
            Map<String, MySqlSplitState> finishedSplitIds) {
        return finishedSplitIds.containsKey(BINLOG_SPLIT_ID) && finishedSplitIds.size() == 2;
    }

    @Override
    public void addSplits(List<MySqlSplit> splits) {
        addSplits(splits, true);
    }

    /**
     * Adds a list of splits for this reader to read.
     *
     * @param splits the splits to add.
     * @param checkTableChangeForBinlogSplit to check the captured table list change or not, it
     *     should be true for reader which is during restoration from a checkpoint or savepoint.
     */
    private void addSplits(List<MySqlSplit> splits, boolean checkTableChangeForBinlogSplit) {
        // restore for finishedUnackedSplits
        List<MySqlSplit> unfinishedSplits = new ArrayList<>();
        for (MySqlSplit split : splits) {
            LOG.info("Source reader {} adds split {}", subtaskId, split);
            if (split.isSnapshotSplit()) {
                MySqlSnapshotSplit snapshotSplit = split.asSnapshotSplit();
                if (sourceConfig.getTableFilter().test(split.asSnapshotSplit().getTableId())) {
                    if (snapshotSplit.isSnapshotReadFinished()) {
                        finishedUnackedSplits.put(snapshotSplit.splitId(), snapshotSplit);
                    } else {
                        unfinishedSplits.add(split);
                    }
                } else {
                    if (sourceConfig.isScanNewlyAddedTableEnabled()) {
                        LOG.info(
                                "The subtask {} is skipping split {} because it does not match new table filter.",
                                subtaskId,
                                split.splitId());
                    } else {
                        LOG.warn(
                                "The subtask {} is skipping split {} because it does not match new table filter, but ScanNewlyAddedTable is not enabled.",
                                subtaskId,
                                split.splitId());
                    }
                }
            } else {
                MySqlBinlogSplit binlogSplit = split.asBinlogSplit();
                // When restore from a checkpoint, the finished split infos may contain some splits
                // for the deleted tables.
                // We need to remove these splits for the deleted tables at the finished split
                // infos.
                if (checkTableChangeForBinlogSplit) {
                    binlogSplit =
                            MySqlBinlogSplit.filterOutdatedSplitInfos(
                                    binlogSplit,
                                    sourceConfig
                                            .getMySqlConnectorConfig()
                                            .getTableFilters()
                                            .dataCollectionFilter());
                }

                // Try to discovery table schema once for newly added tables when source reader
                // start or restore
                boolean checkNewlyAddedTableSchema =
                        !mySqlSourceReaderContext.isHasAssignedBinlogSplit()
                                && sourceConfig.isScanNewlyAddedTableEnabled();
                mySqlSourceReaderContext.setHasAssignedBinlogSplit(true);

                // the binlog split is suspended
                if (binlogSplit.isSuspended()) {
                    suspendedBinlogSplit = binlogSplit;
                    // A suspended split can be restored directly from a checkpoint after region
                    // failover. In that case there is no running binlog reader to finish and send
                    // this request from onSplitFinished(), so request the latest finished split
                    // count here to resume the update protocol.
                    context.sendSourceEventToCoordinator(
                            new LatestFinishedSplitsNumberRequestEvent());
                } else if (!binlogSplit.isCompletedSplit()) {
                    uncompletedBinlogSplits.put(binlogSplit.splitId(), binlogSplit);
                    requestBinlogSplitMetaIfNeeded(binlogSplit);
                } else if (snapshotTableSchemas == null
                        && !binlogSplit.getTablesWithoutSchema().isEmpty()) {
                    uncompletedBinlogSplits.put(binlogSplit.splitId(), binlogSplit);
                    snapshotTableSchemas = new HashMap<>();
                    lastSnapshotTable = null;
                    requestSnapshotTableSchemas(binlogSplit.splitId());
                } else {
                    uncompletedBinlogSplits.remove(binlogSplit.splitId());
                    // The enumerator has no schemas of tables that were created after the
                    // snapshot started, or that were split by a version without their offsets.
                    boolean checkMissingTableSchema = snapshotTableSchemas != null;
                    snapshotTableSchemas = null;
                    MySqlBinlogSplit mySqlBinlogSplit =
                            discoverTableSchemasForBinlogSplit(
                                    binlogSplit,
                                    sourceConfig,
                                    checkNewlyAddedTableSchema || checkMissingTableSchema,
                                    checkMissingTableSchema);
                    unfinishedSplits.add(mySqlBinlogSplit);
                    // binlog split is complete: tell the enumerator so it can release the snapshot
                    // metadata. Also fires on restore of a complete split, which is fine. The
                    // generation ties this signal to the current assignment.
                    context.sendSourceEventToCoordinator(
                            new BinlogSplitMetaAssembledEvent(binlogAssignmentGeneration));
                }
                LOG.info(
                        "Source reader {} received the binlog split : {}.", subtaskId, binlogSplit);
                context.sendSourceEventToCoordinator(new BinlogSplitAssignedEvent());
            }
        }
        // notify split enumerator again about the finished unacked snapshot splits
        reportFinishedSnapshotSplitsIfNeed();
        // add all un-finished splits (including binlog split) to SourceReaderBase
        if (!unfinishedSplits.isEmpty()) {
            super.addSplits(unfinishedSplits);
        } else if (isWaitingForBinlogSplit()) {
            LOG.info("Source reader {} waits until its binlog split is complete.", subtaskId);
        } else if (suspendedBinlogSplit
                        != null // request new snapshot split if the binlog split is suspended
                || getNumberOfCurrentlyAssignedSplits()
                        <= 1 // request when all splits are in removed tables
        ) {
            context.sendSplitRequest();
        }
    }

    @Override
    public void handleSourceEvents(SourceEvent sourceEvent) {
        if (sourceEvent instanceof FinishedSnapshotSplitsAckEvent) {
            FinishedSnapshotSplitsAckEvent ackEvent = (FinishedSnapshotSplitsAckEvent) sourceEvent;
            LOG.debug(
                    "Source reader {} receives ack event for {} from enumerator.",
                    subtaskId,
                    ackEvent.getFinishedSplits());
            for (String splitId : ackEvent.getFinishedSplits()) {
                this.finishedUnackedSplits.remove(splitId);
            }
        } else if (sourceEvent instanceof FinishedSnapshotSplitsRequestEvent) {
            // report finished snapshot splits
            LOG.debug(
                    "Source reader {} receives request to report finished snapshot splits.",
                    subtaskId);
            reportFinishedSnapshotSplitsIfNeed();
        } else if (sourceEvent instanceof BinlogSplitMetaEvent) {
            LOG.debug(
                    "Source reader {} receives binlog meta with group id {}.",
                    subtaskId,
                    ((BinlogSplitMetaEvent) sourceEvent).getMetaGroupId());
            fillMetadataForBinlogSplit((BinlogSplitMetaEvent) sourceEvent);
        } else if (sourceEvent instanceof BinlogSplitTableSchemasEvent) {
            receiveSnapshotTableSchemas((BinlogSplitTableSchemasEvent) sourceEvent);
        } else if (sourceEvent instanceof BinlogSplitUpdateRequestEvent) {
            LOG.info("Source reader {} receives binlog split update event.", subtaskId);
            handleBinlogSplitUpdateRequest();
        } else if (sourceEvent instanceof LatestFinishedSplitsNumberEvent) {
            updateBinlogSplit((LatestFinishedSplitsNumberEvent) sourceEvent);
        } else {
            super.handleSourceEvents(sourceEvent);
        }
    }

    private void handleBinlogSplitUpdateRequest() {
        mySqlSourceReaderContext.suspendBinlogSplitReader();
    }

    private void updateBinlogSplit(LatestFinishedSplitsNumberEvent sourceEvent) {
        if (suspendedBinlogSplit != null) {
            final int finishedSplitsSize = sourceEvent.getLatestFinishedSplitsNumber();
            final MySqlBinlogSplit binlogSplit =
                    MySqlBinlogSplit.toNormalBinlogSplit(suspendedBinlogSplit, finishedSplitsSize);
            suspendedBinlogSplit = null;
            this.addSplits(Collections.singletonList(binlogSplit), false);

            context.sendSourceEventToCoordinator(new BinlogSplitUpdateAckEvent());
            LOG.info(
                    "Source reader {} notifies enumerator that binlog split has been updated.",
                    subtaskId);

            mySqlSourceReaderContext.wakeupSuspendedBinlogSplitReader();
            LOG.info(
                    "Source reader {} wakes up suspended binlog reader as binlog split has been updated.",
                    subtaskId);
        } else {
            LOG.warn("Unexpected event {}, this should not happen.", sourceEvent);
        }
    }

    private void reportFinishedSnapshotSplitsIfNeed() {
        if (!finishedUnackedSplits.isEmpty()) {
            final Map<String, BinlogOffset> finishedOffsets = new HashMap<>();
            final Map<String, byte[]> tableSchemas = new HashMap<>();
            final Map<TableId, MySqlSnapshotSplit> lowestSplits = new HashMap<>();
            for (MySqlSnapshotSplit split : finishedUnackedSplits.values()) {
                finishedOffsets.put(split.splitId(), split.getHighWatermark());
                lowestSplits.merge(
                        split.getTableId(),
                        split,
                        (left, right) ->
                                left.getHighWatermark().isBefore(right.getHighWatermark())
                                        ? left
                                        : right);
            }
            for (MySqlSnapshotSplit split : lowestSplits.values()) {
                try {
                    tableSchemas.put(
                            split.splitId(),
                            MySqlSplitSerializer.serializeTableSchemas(split.getTableSchemas()));
                } catch (IOException e) {
                    throw new FlinkRuntimeException(
                            "Failed to serialize the table schema of split " + split, e);
                }
            }
            FinishedSnapshotSplitsReportEvent reportEvent =
                    new FinishedSnapshotSplitsReportEvent(finishedOffsets, tableSchemas);
            context.sendSourceEventToCoordinator(reportEvent);
            LOG.info(
                    "Source reader {} reports offsets of finished snapshot splits {}.",
                    subtaskId,
                    finishedOffsets);
        }
    }

    /** Requests the next schemas of the tables with a snapshot. */
    private void requestSnapshotTableSchemas(String splitId) {
        context.sendSourceEventToCoordinator(
                new BinlogSplitTableSchemasRequestEvent(splitId, lastSnapshotTable));
    }

    private void receiveSnapshotTableSchemas(BinlogSplitTableSchemasEvent schemasEvent) {
        final MySqlBinlogSplit binlogSplit = uncompletedBinlogSplits.get(schemasEvent.getSplitId());
        if (binlogSplit == null
                || snapshotTableSchemas == null
                || !Objects.equals(lastSnapshotTable, schemasEvent.getPreviousTable())) {
            LOG.info("Source reader {} ignores table schemas that it did not request.", subtaskId);
            return;
        }
        this.binlogAssignmentGeneration = schemasEvent.getBinlogAssignmentGeneration();
        try {
            for (byte[] serialized : schemasEvent.getTableSchemas()) {
                final Map<TableId, TableChanges.TableChange> tableSchema =
                        MySqlSplitSerializer.deserializeTableSchemas(serialized);
                snapshotTableSchemas.putAll(tableSchema);
                lastSnapshotTable = tableSchema.keySet().iterator().next().identifier();
            }
        } catch (IOException e) {
            throw new FlinkRuntimeException("Failed to deserialize the table schemas.", e);
        }
        if (!schemasEvent.isLastGroup()) {
            requestSnapshotTableSchemas(binlogSplit.splitId());
        } else {
            LOG.info(
                    "Source reader {} received the schemas of {} tables for the binlog split.",
                    subtaskId,
                    snapshotTableSchemas.size());
            this.addSplits(
                    Collections.singletonList(
                            MySqlBinlogSplit.addSnapshotTableSchemas(
                                    binlogSplit, snapshotTableSchemas)));
        }
    }

    private void requestBinlogSplitMetaIfNeeded(MySqlBinlogSplit binlogSplit) {
        final String splitId = binlogSplit.splitId();
        if (!binlogSplit.isCompletedSplit()) {
            final int nextMetaGroupId =
                    ChunkUtils.getNextMetaGroupId(
                            binlogSplit.getFinishedSnapshotSplitInfos().size(),
                            sourceConfig.getSplitMetaGroupSize());
            BinlogSplitMetaRequestEvent splitMetaRequestEvent =
                    new BinlogSplitMetaRequestEvent(
                            splitId, nextMetaGroupId, binlogSplit.getTotalFinishedSplitSize());
            context.sendSourceEventToCoordinator(splitMetaRequestEvent);
        } else {
            LOG.info("Source reader {} collects meta of binlog split success", subtaskId);
            this.addSplits(Collections.singletonList(binlogSplit));
        }
    }

    private void fillMetadataForBinlogSplit(BinlogSplitMetaEvent metadataEvent) {
        MySqlBinlogSplit binlogSplit = uncompletedBinlogSplits.get(metadataEvent.getSplitId());
        if (binlogSplit != null) {
            // Track the generation this metadata was served under, so the assembled event we send
            // once the split is complete is tied to the current assignment.
            this.binlogAssignmentGeneration = metadataEvent.getBinlogAssignmentGeneration();
            final int receivedMetaGroupId = metadataEvent.getMetaGroupId();
            final int receivedTotalFinishedSplitSize = metadataEvent.getTotalFinishedSplitSize();
            final int expectedMetaGroupId =
                    ChunkUtils.getNextMetaGroupId(
                            binlogSplit.getFinishedSnapshotSplitInfos().size(),
                            sourceConfig.getSplitMetaGroupSize());
            if (receivedTotalFinishedSplitSize < binlogSplit.getTotalFinishedSplitSize()) {
                LOG.warn(
                        "Source reader {} receives out of bound finished split size. The received finished split size is {}, but expected is {}, truncate it",
                        subtaskId,
                        receivedTotalFinishedSplitSize,
                        binlogSplit.getTotalFinishedSplitSize());
                binlogSplit =
                        MySqlBinlogSplit.toNormalBinlogSplit(
                                binlogSplit, receivedTotalFinishedSplitSize);
                uncompletedBinlogSplits.put(binlogSplit.splitId(), binlogSplit);
            } else if (receivedMetaGroupId == expectedMetaGroupId) {
                int expectedNumberOfAlreadyRetrievedElements =
                        binlogSplit.getFinishedSnapshotSplitInfos().size()
                                % sourceConfig.getSplitMetaGroupSize();
                List<byte[]> metaGroup = metadataEvent.getMetaGroup();
                if (expectedNumberOfAlreadyRetrievedElements > 0) {
                    LOG.info(
                            "Source reader {} is discarding the first {} out of {} elements of meta group {}.",
                            subtaskId,
                            expectedNumberOfAlreadyRetrievedElements,
                            metaGroup.size(),
                            receivedMetaGroupId);
                    metaGroup =
                            metaGroup.subList(
                                    expectedNumberOfAlreadyRetrievedElements, metaGroup.size());
                }
                List<FinishedSnapshotSplitInfo> newAddedMetadataGroup =
                        metaGroup.stream()
                                .map(FinishedSnapshotSplitInfo::deserialize)
                                .collect(Collectors.toList());

                uncompletedBinlogSplits.put(
                        binlogSplit.splitId(),
                        MySqlBinlogSplit.appendFinishedSplitInfos(
                                binlogSplit, newAddedMetadataGroup));
                LOG.debug(
                        "Source reader {} fills metadata of group {} to binlog split",
                        subtaskId,
                        newAddedMetadataGroup.size());
            } else {
                LOG.warn(
                        "Source reader {} receives out of oder binlog meta event for split {}, the received meta group id is {}, but expected is {}, ignore it",
                        subtaskId,
                        metadataEvent.getSplitId(),
                        receivedMetaGroupId,
                        expectedMetaGroupId);
            }
            requestBinlogSplitMetaIfNeeded(uncompletedBinlogSplits.get(binlogSplit.splitId()));
        } else {
            LOG.warn(
                    "Source reader {} receives binlog meta event for split {}, but the uncompleted split map does not contain it",
                    subtaskId,
                    metadataEvent.getSplitId());
        }
    }

    private MySqlBinlogSplit discoverTableSchemasForBinlogSplit(
            MySqlBinlogSplit split,
            MySqlSourceConfig sourceConfig,
            boolean checkNewlyAddedTableSchema,
            boolean checkMissingTableSchema) {
        if (split.getTableSchemas().isEmpty() || checkNewlyAddedTableSchema) {
            try (MySqlConnection jdbc = DebeziumUtils.createMySqlConnection(sourceConfig)) {
                Map<TableId, TableChanges.TableChange> tableSchemas;
                if (split.getTableSchemas().isEmpty()) {
                    tableSchemas =
                            TableDiscoveryUtils.discoverSchemaForCapturedTables(
                                    partition, sourceConfig, jdbc);
                    LOG.info(
                            "Source reader {} discovers table schema for binlog split {} success",
                            subtaskId,
                            split.splitId());
                } else {
                    List<TableId> existedTables = new ArrayList<>(split.getTableSchemas().keySet());
                    tableSchemas =
                            TableDiscoveryUtils.discoverSchemaForNewAddedTables(
                                    partition, existedTables, sourceConfig, jdbc);
                    if (checkMissingTableSchema) {
                        // Tables without a snapshot were created after it started. The binlog can
                        // contain older versions of them, so their first schema is not known,
                        // like the one of a dropped table.
                        final Set<TableId> snapshotTables =
                                split.getFinishedSnapshotSplitInfos().stream()
                                        .map(FinishedSnapshotSplitInfo::getTableId)
                                        .collect(Collectors.toSet());
                        tableSchemas.replaceAll(
                                (tableId, schema) ->
                                        snapshotTables.contains(tableId)
                                                ? schema
                                                : new PositionedTableChange(
                                                        schema,
                                                        split.getStartingOffset(),
                                                        Removal.DROPPED));
                    }
                    LOG.info(
                            "Source reader {} discovers table schema for new added tables of binlog split {} success",
                            subtaskId,
                            split.splitId());
                }
                return MySqlBinlogSplit.fillTableSchemas(split, tableSchemas);
            } catch (SQLException e) {
                LOG.error(
                        "Source reader {} failed to obtains table schemas due to {}",
                        subtaskId,
                        e.getMessage());
                throw new FlinkRuntimeException(e);
            }
        } else {
            LOG.warn(
                    "Source reader {} skip the table schema discovery, the binlog split {} has table schemas yet.",
                    subtaskId,
                    split);
            return split;
        }
    }

    private void logCurrentBinlogOffsets(List<MySqlSplit> splits, long checkpointId) {
        if (!LOG.isInfoEnabled()) {
            return;
        }
        for (MySqlSplit split : splits) {
            if (!split.isBinlogSplit()) {
                return;
            }
            BinlogOffset offset = split.asBinlogSplit().getStartingOffset();
            LOG.info(
                    "Binlog offset for tables {} on checkpoint {}: {}",
                    split.asBinlogSplit().getTables(),
                    checkpointId,
                    offset);
        }
    }

    @Override
    protected MySqlSplit toSplitType(String splitId, MySqlSplitState splitState) {
        return splitState.toMySqlSplit();
    }

    @VisibleForTesting
    public Map<String, MySqlSnapshotSplit> getFinishedUnackedSplits() {
        return finishedUnackedSplits;
    }
}
