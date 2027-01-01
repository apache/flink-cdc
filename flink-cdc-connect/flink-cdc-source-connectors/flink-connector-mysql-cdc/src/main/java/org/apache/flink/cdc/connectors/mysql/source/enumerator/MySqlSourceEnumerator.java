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

package org.apache.flink.cdc.connectors.mysql.source.enumerator;

import org.apache.flink.api.connector.source.Boundedness;
import org.apache.flink.api.connector.source.SourceEvent;
import org.apache.flink.api.connector.source.SplitEnumerator;
import org.apache.flink.api.connector.source.SplitEnumeratorContext;
import org.apache.flink.cdc.common.annotation.Internal;
import org.apache.flink.cdc.connectors.mysql.schema.PositionedTableChange;
import org.apache.flink.cdc.connectors.mysql.source.assigners.MySqlHybridSplitAssigner;
import org.apache.flink.cdc.connectors.mysql.source.assigners.MySqlSplitAssigner;
import org.apache.flink.cdc.connectors.mysql.source.assigners.state.PendingSplitsState;
import org.apache.flink.cdc.connectors.mysql.source.config.MySqlSourceConfig;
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
import org.apache.flink.cdc.connectors.mysql.source.split.MySqlSplit;
import org.apache.flink.cdc.connectors.mysql.source.split.MySqlSplitSerializer;
import org.apache.flink.util.CollectionUtil;
import org.apache.flink.util.FlinkRuntimeException;

import org.apache.flink.shaded.guava31.com.google.common.collect.Lists;

import io.debezium.relational.TableId;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.annotation.Nullable;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.TreeSet;
import java.util.stream.Collectors;

import static org.apache.flink.cdc.connectors.mysql.source.assigners.AssignerStatus.isNewlyAddedAssigningFinished;
import static org.apache.flink.cdc.connectors.mysql.source.assigners.AssignerStatus.isNewlyAddedAssigningSnapshotFinished;

/**
 * A MySQL CDC source enumerator that enumerates receive the split request and assign the split to
 * source readers.
 */
@Internal
public class MySqlSourceEnumerator implements SplitEnumerator<MySqlSplit, PendingSplitsState> {
    private static final Logger LOG = LoggerFactory.getLogger(MySqlSourceEnumerator.class);
    private static final long CHECK_EVENT_INTERVAL = 30_000L;

    /** Keeps an event with table schemas well below the RPC frame size. */
    private static final int TABLE_SCHEMAS_GROUP_BYTES = 1024 * 1024;

    private final SplitEnumeratorContext<MySqlSplit> context;
    private final MySqlSourceConfig sourceConfig;
    private final MySqlSplitAssigner splitAssigner;

    private final Boundedness boundedness;

    // using TreeSet to prefer assigning binlog split to task-0 for easier debug
    private final TreeSet<Integer> readersAwaitingSplit;
    private List<List<FinishedSnapshotSplitInfo>> binlogSplitMeta;

    @Nullable private Integer binlogSplitTaskId;

    private boolean isBinlogSplitUpdateRequestAlreadySent = false;

    public MySqlSourceEnumerator(
            SplitEnumeratorContext<MySqlSplit> context,
            MySqlSourceConfig sourceConfig,
            MySqlSplitAssigner splitAssigner,
            Boundedness boundedness) {
        this.context = context;
        this.sourceConfig = sourceConfig;
        this.splitAssigner = splitAssigner;
        this.boundedness = boundedness;
        this.readersAwaitingSplit = new TreeSet<>();
    }

    @Override
    public void start() {
        splitAssigner.open();
        requestBinlogSplitUpdateIfNeed();
        this.context.callAsync(
                this::getRegisteredReader,
                this::syncWithReaders,
                CHECK_EVENT_INTERVAL,
                CHECK_EVENT_INTERVAL);
    }

    @Override
    public void handleSplitRequest(int subtaskId, @Nullable String requesterHostname) {
        if (!context.registeredReaders().containsKey(subtaskId)) {
            // reader failed between sending the request and now. skip this request.
            return;
        }

        readersAwaitingSplit.add(subtaskId);
        assignSplits();
    }

    @Override
    public void addSplitsBack(List<MySqlSplit> splits, int subtaskId) {
        LOG.debug("The enumerator adds splits back: {}", splits);
        Optional<MySqlSplit> binlogSplit =
                splits.stream().filter(MySqlSplit::isBinlogSplit).findAny();
        if (binlogSplit.isPresent()) {
            LOG.info("The enumerator adds add binlog split back: {}", binlogSplit);
            this.binlogSplitTaskId = null;
            // The split is coming back to the coordinator; addSplits below resets the assembly.
        } else if (binlogSplitTaskId != null
                && binlogSplitTaskId.equals(subtaskId)
                && splitAssigner instanceof MySqlHybridSplitAssigner) {
            // The binlog holder reset but handed nothing back (a checkpoint-covered reset the
            // reader restores itself), so addSplits will not see it; invalidate the assembly here.
            LOG.info(
                    "The binlog reader on subtask {} reset without handing its split back; "
                            + "invalidating any assembled binlog split metadata.",
                    subtaskId);
            ((MySqlHybridSplitAssigner) splitAssigner).onBinlogReaderReset();
        }
        if (!CollectionUtil.isNullOrEmpty(splits)) {
            splitAssigner.addSplits(splits);
        }
    }

    @Override
    public void addReader(int subtaskId) {
        // Reconcile the binlog split after newly added table snapshot splits finished. The
        // NEWLY_ADDED_ASSIGNING_FINISHED branch is needed for region failover: the enumerator
        // remains alive with the latest finished split metadata, while the restarted reader may
        // restore an older binlog split from the last completed checkpoint.
        if (isNewlyAddedAssigningSnapshotFinished(splitAssigner.getAssignerStatus())
                || isNewlyAddedAssigningFinished(splitAssigner.getAssignerStatus())) {
            LOG.info(
                    "The enumerator sends BinlogSplitUpdateRequestEvent to subtask {} when adding "
                            + "reader under assigner status {}.",
                    subtaskId,
                    splitAssigner.getAssignerStatus());
            context.sendEventToSourceReader(subtaskId, new BinlogSplitUpdateRequestEvent());
        }
    }

    @Override
    public void handleSourceEvent(int subtaskId, SourceEvent sourceEvent) {
        if (sourceEvent instanceof FinishedSnapshotSplitsReportEvent) {
            LOG.info(
                    "The enumerator under {} receives finished split offsets {} from subtask {}.",
                    splitAssigner.getAssignerStatus(),
                    sourceEvent,
                    subtaskId);
            FinishedSnapshotSplitsReportEvent reportEvent =
                    (FinishedSnapshotSplitsReportEvent) sourceEvent;
            Map<String, BinlogOffset> finishedOffsets = reportEvent.getFinishedOffsets();

            updateTableSchemas(reportEvent);
            splitAssigner.onFinishedSplits(finishedOffsets);
            requestBinlogSplitUpdateIfNeed();

            // send acknowledge event
            FinishedSnapshotSplitsAckEvent ackEvent =
                    new FinishedSnapshotSplitsAckEvent(new ArrayList<>(finishedOffsets.keySet()));
            context.sendEventToSourceReader(subtaskId, ackEvent);
        } else if (sourceEvent instanceof BinlogSplitMetaRequestEvent) {
            LOG.debug(
                    "The enumerator receives request for binlog split meta from subtask {}.",
                    subtaskId);
            sendBinlogMeta(subtaskId, (BinlogSplitMetaRequestEvent) sourceEvent);
        } else if (sourceEvent instanceof BinlogSplitTableSchemasRequestEvent) {
            sendTableSchemas(subtaskId, (BinlogSplitTableSchemasRequestEvent) sourceEvent);
        } else if (sourceEvent instanceof BinlogSplitUpdateAckEvent) {
            LOG.info(
                    "The enumerator receives event that the binlog split has been updated from subtask {}. ",
                    subtaskId);
            if (isNewlyAddedAssigningFinished(splitAssigner.getAssignerStatus())) {
                LOG.info(
                        "Ignore the duplicated binlog split update acknowledgement from subtask {} "
                                + "under assigner status {}.",
                        subtaskId,
                        splitAssigner.getAssignerStatus());
            } else {
                splitAssigner.onBinlogSplitUpdated();
            }
        } else if (sourceEvent instanceof LatestFinishedSplitsNumberRequestEvent) {
            LOG.info(
                    "The enumerator receives request from subtask {} for the latest finished splits number after added newly tables. ",
                    subtaskId);
            handleLatestFinishedSplitNumberRequest(subtaskId);
        } else if (sourceEvent instanceof BinlogSplitAssignedEvent) {
            LOG.info(
                    "The enumerator receives notice from subtask {} for the binlog split assignment. ",
                    subtaskId);
            // Only learn the holder from this event when it is unknown (e.g. after a coordinator
            // restart). A real reassignment sets it via assignSplits, so an event naming a
            // different subtask than the known holder is stale and must not overwrite it.
            if (binlogSplitTaskId == null) {
                binlogSplitTaskId = subtaskId;
            } else if (!binlogSplitTaskId.equals(subtaskId)) {
                LOG.info(
                        "Ignoring a stale binlog split assigned event from subtask {}; the binlog "
                                + "split is currently held by subtask {}.",
                        subtaskId,
                        binlogSplitTaskId);
            }
        } else if (sourceEvent instanceof BinlogSplitMetaAssembledEvent) {
            LOG.info(
                    "The enumerator receives notice from subtask {} that the binlog split metadata has been fully assembled. ",
                    subtaskId);
            if (splitAssigner instanceof MySqlHybridSplitAssigner) {
                ((MySqlHybridSplitAssigner) splitAssigner)
                        .onBinlogSplitMetaAssembled(
                                ((BinlogSplitMetaAssembledEvent) sourceEvent)
                                        .getBinlogAssignmentGeneration());
            }
        }
    }

    @Override
    public PendingSplitsState snapshotState(long checkpointId) {
        return splitAssigner.snapshotState(checkpointId);
    }

    @Override
    public void notifyCheckpointComplete(long checkpointId) {
        splitAssigner.notifyCheckpointComplete(checkpointId);
        // Once the assigner has released the snapshot metadata, drop the enumerator's cached binlog
        // split meta groups too: it is a second copy of the same finished-split infos.
        if (binlogSplitMeta != null
                && splitAssigner instanceof MySqlHybridSplitAssigner
                && ((MySqlHybridSplitAssigner) splitAssigner).isSnapshotMetaReleased()) {
            binlogSplitMeta = null;
        }
        // binlog split may be available after checkpoint complete
        assignSplits();
    }

    @Override
    public void close() throws IOException {
        LOG.info("Closing enumerator...");
        splitAssigner.close();
    }

    // ------------------------------------------------------------------------------------------

    private void assignSplits() {
        final Iterator<Integer> awaitingReader = readersAwaitingSplit.iterator();

        while (awaitingReader.hasNext()) {
            int nextAwaiting = awaitingReader.next();
            // if the reader that requested another split has failed in the meantime, remove
            // it from the list of waiting readers
            if (!context.registeredReaders().containsKey(nextAwaiting)) {
                awaitingReader.remove();
                continue;
            }

            if (shouldCloseIdleReader(nextAwaiting)) {
                // close idle readers when snapshot phase finished.
                context.signalNoMoreSplits(nextAwaiting);
                awaitingReader.remove();
                LOG.info("Close idle reader of subtask {}", nextAwaiting);
                continue;
            }

            Optional<MySqlSplit> split = splitAssigner.getNext();
            if (split.isPresent()) {
                final MySqlSplit mySqlSplit = split.get();
                context.assignSplit(mySqlSplit, nextAwaiting);
                if (mySqlSplit instanceof MySqlBinlogSplit) {
                    this.binlogSplitTaskId = nextAwaiting;
                }
                awaitingReader.remove();
                LOG.info("The enumerator assigns split {} to subtask {}", mySqlSplit, nextAwaiting);
            } else {
                // there is no available splits by now, skip assigning
                requestBinlogSplitUpdateIfNeed();
                break;
            }
        }
    }

    private boolean shouldCloseIdleReader(int nextAwaiting) {
        // When no unassigned split anymore, Signal NoMoreSplitsEvent to awaiting reader in two
        // situations:
        // 1. When Set StartupMode = snapshot mode(also bounded), there's no more splits in the
        // assigner.
        // 2. When set scan.incremental.close-idle-reader.enabled = true, there's no more splits in
        // the assigner.
        return splitAssigner.noMoreSplits()
                && (boundedness == Boundedness.BOUNDED
                        || (sourceConfig.isCloseIdleReaders()
                                && (binlogSplitTaskId != null
                                        && !binlogSplitTaskId.equals(nextAwaiting))));
    }

    private int[] getRegisteredReader() {
        return this.context.registeredReaders().keySet().stream()
                .mapToInt(Integer::intValue)
                .toArray();
    }

    private void syncWithReaders(int[] subtaskIds, Throwable t) {
        if (t != null) {
            throw new FlinkRuntimeException("Failed to list obtain registered readers due to:", t);
        }
        // when the SourceEnumerator restores or the communication failed between
        // SourceEnumerator and SourceReader, it may missed some notification event.
        // tell all SourceReader(s) to report there finished but unacked splits.
        if (splitAssigner.waitingForFinishedSplits()) {
            for (int subtaskId : subtaskIds) {
                context.sendEventToSourceReader(
                        subtaskId, new FinishedSnapshotSplitsRequestEvent());
            }
        }

        requestBinlogSplitUpdateIfNeed();
    }

    private void requestBinlogSplitUpdateIfNeed() {
        if (!isBinlogSplitUpdateRequestAlreadySent
                && isNewlyAddedAssigningSnapshotFinished(splitAssigner.getAssignerStatus())) {
            for (int subtaskId : getRegisteredReader()) {
                isBinlogSplitUpdateRequestAlreadySent = true;
                LOG.info(
                        "The enumerator requests subtask {} to update the binlog split after newly added table.",
                        subtaskId);
                context.sendEventToSourceReader(subtaskId, new BinlogSplitUpdateRequestEvent());
            }
        }
    }

    private void updateTableSchemas(FinishedSnapshotSplitsReportEvent reportEvent) {
        reportEvent
                .getTableSchemas()
                .forEach(
                        (splitId, tableSchemas) -> {
                            final BinlogOffset highWatermark =
                                    reportEvent.getFinishedOffsets().get(splitId);
                            try {
                                MySqlSplitSerializer.deserializeTableSchemas(tableSchemas)
                                        .forEach(
                                                (tableId, tableSchema) ->
                                                        splitAssigner.updateTableSchema(
                                                                tableId,
                                                                tableSchema,
                                                                highWatermark));
                            } catch (IOException e) {
                                throw new FlinkRuntimeException(
                                        "Failed to deserialize the table schema of split "
                                                + splitId,
                                        e);
                            }
                        });
    }

    /** Sends the next table schemas, up to about {@link #TABLE_SCHEMAS_GROUP_BYTES}. */
    private void sendTableSchemas(int subTask, BinlogSplitTableSchemasRequestEvent requestEvent) {
        final Collection<PositionedTableChange> tableSchemas =
                splitAssigner instanceof MySqlHybridSplitAssigner
                        ? ((MySqlHybridSplitAssigner) splitAssigner).getPositionedTableSchemas()
                        : Collections.emptyList();
        final String lastTable = requestEvent.getLastTable();
        final List<byte[]> group = new ArrayList<>();
        int groupBytes = 0;
        boolean isLastGroup = true;
        try {
            for (PositionedTableChange tableSchema : tableSchemas) {
                final TableId tableId = tableSchema.getId();
                if (lastTable != null && tableId.identifier().compareTo(lastTable) <= 0) {
                    continue;
                }
                if (groupBytes >= TABLE_SCHEMAS_GROUP_BYTES) {
                    isLastGroup = false;
                    break;
                }
                final byte[] serialized =
                        MySqlSplitSerializer.serializeTableSchemas(
                                Collections.singletonMap(tableId, tableSchema));
                group.add(serialized);
                groupBytes += serialized.length;
            }
        } catch (IOException e) {
            throw new FlinkRuntimeException("Failed to serialize the table schemas.", e);
        }
        context.sendEventToSourceReader(
                subTask,
                new BinlogSplitTableSchemasEvent(
                        requestEvent.getSplitId(),
                        lastTable,
                        group,
                        isLastGroup,
                        currentBinlogAssignmentGeneration()));
    }

    private void sendBinlogMeta(int subTask, BinlogSplitMetaRequestEvent requestEvent) {
        // After the snapshot metadata has been released, the finished-split infos are gone. A meta
        // request arriving now can only come from a failed reader attempt: a live reader that has
        // assembled the binlog split recovers it from its own checkpointed state and never
        // re-requests. Ignore it instead of rebuilding from an emptied assigner, which would throw
        // FlinkRuntimeException and fail the job.
        if (splitAssigner instanceof MySqlHybridSplitAssigner
                && ((MySqlHybridSplitAssigner) splitAssigner).isSnapshotMetaReleased()) {
            LOG.info(
                    "Ignoring a stale binlog split meta request from subtask {} received after the "
                            + "snapshot metadata was released.",
                    subTask);
            return;
        }
        // initialize once
        if (binlogSplitMeta == null) {
            final List<FinishedSnapshotSplitInfo> finishedSnapshotSplitInfos =
                    splitAssigner.getFinishedSplitInfos();
            if (finishedSnapshotSplitInfos.isEmpty()) {
                LOG.error(
                        "The assigner offers empty finished split information, this should not happen");
                throw new FlinkRuntimeException(
                        "The assigner offers empty finished split information, this should not happen");
            }
            binlogSplitMeta =
                    Lists.partition(
                            finishedSnapshotSplitInfos, sourceConfig.getSplitMetaGroupSize());
        }
        final int requestMetaGroupId = requestEvent.getRequestMetaGroupId();
        final int totalFinishedSplitSizeOfReader = requestEvent.getTotalFinishedSplitSize();
        final int totalFinishedSplitSizeOfEnumerator = splitAssigner.getFinishedSplitInfos().size();
        if (totalFinishedSplitSizeOfReader > totalFinishedSplitSizeOfEnumerator) {
            LOG.warn(
                    "Total finished split size of subtask {} is {}, while total finished split size of Enumerator is only {}. Try to truncate it",
                    subTask,
                    totalFinishedSplitSizeOfReader,
                    totalFinishedSplitSizeOfEnumerator);
            BinlogSplitMetaEvent metadataEvent =
                    new BinlogSplitMetaEvent(
                            requestEvent.getSplitId(),
                            requestMetaGroupId,
                            null,
                            totalFinishedSplitSizeOfEnumerator,
                            currentBinlogAssignmentGeneration());
            context.sendEventToSourceReader(subTask, metadataEvent);
        } else if (binlogSplitMeta.size() > requestMetaGroupId) {
            List<FinishedSnapshotSplitInfo> metaToSend = binlogSplitMeta.get(requestMetaGroupId);
            BinlogSplitMetaEvent metadataEvent =
                    new BinlogSplitMetaEvent(
                            requestEvent.getSplitId(),
                            requestMetaGroupId,
                            metaToSend.stream()
                                    .map(FinishedSnapshotSplitInfo::serialize)
                                    .collect(Collectors.toList()),
                            totalFinishedSplitSizeOfEnumerator,
                            currentBinlogAssignmentGeneration());
            context.sendEventToSourceReader(subTask, metadataEvent);
        } else {
            throw new FlinkRuntimeException(
                    String.format(
                            "The enumerator received invalid request meta group id %s, the valid meta group id range is [0, %s]. Total finished split size of reader is %s, while the total finished split size of enumerator is %s.",
                            requestMetaGroupId,
                            binlogSplitMeta.size() - 1,
                            totalFinishedSplitSizeOfReader,
                            totalFinishedSplitSizeOfEnumerator));
        }
    }

    /**
     * The current binlog split assignment generation, or 0 when not in hybrid mode. Stamped onto
     * the meta groups and table schemas served to a reader so a stale assembled event can be
     * filtered out.
     */
    private long currentBinlogAssignmentGeneration() {
        return splitAssigner instanceof MySqlHybridSplitAssigner
                ? ((MySqlHybridSplitAssigner) splitAssigner).getBinlogAssignmentGeneration()
                : 0L;
    }

    private void handleLatestFinishedSplitNumberRequest(int subTask) {
        if (splitAssigner instanceof MySqlHybridSplitAssigner) {
            context.sendEventToSourceReader(
                    subTask,
                    new LatestFinishedSplitsNumberEvent(
                            splitAssigner.getFinishedSplitInfos().size()));
        }
    }
}
