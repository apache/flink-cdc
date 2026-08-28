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

package org.apache.flink.cdc.connectors.mysql.debezium.task.context;

import org.apache.flink.cdc.common.annotation.VisibleForTesting;
import org.apache.flink.cdc.connectors.mysql.debezium.DebeziumUtils;
import org.apache.flink.cdc.connectors.mysql.debezium.EmbeddedFlinkDatabaseHistory;
import org.apache.flink.cdc.connectors.mysql.debezium.dispatcher.EventDispatcherImpl;
import org.apache.flink.cdc.connectors.mysql.debezium.dispatcher.SignalEventDispatcher;
import org.apache.flink.cdc.connectors.mysql.source.config.MySqlSourceConfig;
import org.apache.flink.cdc.connectors.mysql.source.offset.BinlogOffset;
import org.apache.flink.cdc.connectors.mysql.source.split.MySqlSplit;
import org.apache.flink.util.TemporaryClassLoaderContext;

import com.github.shyiko.mysql.binlog.BinaryLogClient;
import io.debezium.config.CommonConnectorConfig;
import io.debezium.connector.AbstractSourceInfo;
import io.debezium.connector.base.ChangeEventQueue;
import io.debezium.connector.mysql.GtidSet;
import io.debezium.connector.mysql.MySqlChangeEventSourceMetricsFactory;
import io.debezium.connector.mysql.MySqlConnectorConfig;
import io.debezium.connector.mysql.MySqlDatabaseSchema;
import io.debezium.connector.mysql.MySqlOffsetContext;
import io.debezium.connector.mysql.MySqlPartition;
import io.debezium.connector.mysql.MySqlStreamingChangeEventSourceMetrics;
import io.debezium.connector.mysql.strategy.mysql.GtidUtils;
import io.debezium.connector.mysql.strategy.mysql.MySqlConnection;
import io.debezium.connector.mysql.strategy.mysql.MySqlGtidSet;
import io.debezium.data.Envelope;
import io.debezium.pipeline.DataChangeEvent;
import io.debezium.pipeline.ErrorHandler;
import io.debezium.pipeline.EventDispatcher;
import io.debezium.pipeline.metrics.SnapshotChangeEventSourceMetrics;
import io.debezium.pipeline.metrics.StreamingChangeEventSourceMetrics;
import io.debezium.pipeline.source.spi.EventMetadataProvider;
import io.debezium.pipeline.spi.OffsetContext;
import io.debezium.pipeline.spi.Offsets;
import io.debezium.relational.TableId;
import io.debezium.schema.SchemaNameAdjuster;
import io.debezium.spi.schema.DataCollectionId;
import io.debezium.spi.topic.TopicNamingStrategy;
import io.debezium.util.Clock;
import io.debezium.util.Collect;
import org.apache.kafka.connect.data.Struct;
import org.apache.kafka.connect.errors.ConnectException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.LockSupport;

import static org.apache.flink.cdc.connectors.mysql.source.offset.BinlogOffset.BINLOG_FILENAME_OFFSET_KEY;
import static org.apache.flink.cdc.connectors.mysql.source.offset.BinlogOffsetUtils.initializeEffectiveOffset;

/**
 * A stateful task context that contains entries the debezium mysql connector task required.
 *
 * <p>The offset change and schema change should record to MySqlSplitState when emit the record,
 * thus the Flink's state mechanism can help to store/restore when failover happens.
 */
public class StatefulTaskContext implements AutoCloseable {

    private static final Logger LOG = LoggerFactory.getLogger(StatefulTaskContext.class);
    private static final int DEFAULT_BINLOG_QUEUE_SIZE_IN_SNAPSHOT_SCAN = 1024;
    private static final long QUEUE_DRAINER_JOIN_TIMEOUT_MS = 5_000L;
    private static final long PRODUCER_FAILURE_BACKOFF_NANOS = TimeUnit.MILLISECONDS.toNanos(10);
    private static final Clock clock = Clock.SYSTEM;

    private final MySqlSourceConfig sourceConfig;
    private final MySqlConnectorConfig connectorConfig;
    private final MySqlEventMetadataProvider metadataProvider;
    private final SchemaNameAdjuster schemaNameAdjuster;
    private final MySqlConnection connection;
    private final BinaryLogClient binaryLogClient;

    private MySqlDatabaseSchema databaseSchema;
    private MySqlTaskContextImpl taskContext;
    private MySqlOffsetContext offsetContext;
    private MySqlPartition mySqlPartition;
    private TopicNamingStrategy<TableId> topicNamingStrategy;
    private SnapshotChangeEventSourceMetrics<MySqlPartition> snapshotChangeEventSourceMetrics;
    private StreamingChangeEventSourceMetrics<MySqlPartition> streamingChangeEventSourceMetrics;
    private EventDispatcherImpl<TableId> dispatcher;
    private EventDispatcher.SnapshotReceiver<MySqlPartition> snapshotReceiver;
    private SignalEventDispatcher signalEventDispatcher;
    private ChangeEventQueue<DataChangeEvent> queue;
    private ErrorHandler errorHandler;

    public StatefulTaskContext(
            MySqlSourceConfig sourceConfig,
            BinaryLogClient binaryLogClient,
            MySqlConnection connection) {
        this.sourceConfig = sourceConfig;
        this.connectorConfig = sourceConfig.getMySqlConnectorConfig();
        this.schemaNameAdjuster = SchemaNameAdjuster.create();
        this.metadataProvider = new MySqlEventMetadataProvider();
        this.binaryLogClient = binaryLogClient;
        this.connection = connection;
    }

    @VisibleForTesting
    StatefulTaskContext(
            MySqlSourceConfig sourceConfig,
            BinaryLogClient binaryLogClient,
            MySqlConnection connection,
            ChangeEventQueue<DataChangeEvent> queue) {
        this(sourceConfig, binaryLogClient, connection);
        this.queue = queue;
    }

    @VisibleForTesting
    StatefulTaskContext(
            MySqlSourceConfig sourceConfig,
            BinaryLogClient binaryLogClient,
            MySqlConnection connection,
            ChangeEventQueue<DataChangeEvent> queue,
            MySqlDatabaseSchema databaseSchema,
            EventDispatcherImpl<TableId> dispatcher) {
        this(sourceConfig, binaryLogClient, connection, queue);
        this.databaseSchema = databaseSchema;
        this.dispatcher = dispatcher;
    }

    public void configure(MySqlSplit mySqlSplit) {
        // Debezium 2.0 changed io.debezium.config.Instantiator to resolve classes through the
        // thread context class loader. On a Flink task thread that loader can be a user code
        // class loader left over from a previous job attempt, which is already closed, so
        // Debezium fails with "Trying to access closed classloader" while building its own
        // objects. Pin the context class loader to the one that loaded Debezium.
        try (TemporaryClassLoaderContext ignored =
                TemporaryClassLoaderContext.of(CommonConnectorConfig.class.getClassLoader())) {
            // initial stateful objects
            final boolean tableIdCaseInsensitive = connection.isTableIdCaseSensitive();
            this.topicNamingStrategy =
                    connectorConfig.getTopicNamingStrategy(
                            MySqlConnectorConfig.TOPIC_NAMING_STRATEGY);
            EmbeddedFlinkDatabaseHistory.registerHistory(
                    sourceConfig
                            .getDbzConfiguration()
                            .getString(EmbeddedFlinkDatabaseHistory.DATABASE_HISTORY_INSTANCE_NAME),
                    mySqlSplit.getTableSchemas().values());

            Optional.ofNullable(databaseSchema).ifPresent(MySqlDatabaseSchema::close);
            this.databaseSchema =
                    DebeziumUtils.createMySqlDatabaseSchema(
                            connectorConfig, tableIdCaseInsensitive);

            this.mySqlPartition =
                    new MySqlPartition(
                            connectorConfig.getLogicalName(),
                            connectorConfig
                                    .getConfig()
                                    .getString(
                                            io.debezium.relational.RelationalDatabaseConnectorConfig
                                                    .DATABASE_NAME));

            this.offsetContext =
                    loadStartingOffsetState(
                            new MySqlOffsetContext.Loader(connectorConfig), mySqlSplit);
            validateAndLoadDatabaseHistory(offsetContext, databaseSchema);

            this.taskContext =
                    new MySqlTaskContextImpl(connectorConfig, databaseSchema, binaryLogClient);

            final int queueSize =
                    mySqlSplit.isSnapshotSplit()
                            ? sourceConfig.getSplitSize()
                                    + DEFAULT_BINLOG_QUEUE_SIZE_IN_SNAPSHOT_SCAN
                            : connectorConfig.getMaxQueueSize();
            this.queue =
                    new ChangeEventQueue.Builder<DataChangeEvent>()
                            .pollInterval(connectorConfig.getPollInterval())
                            .maxBatchSize(connectorConfig.getMaxBatchSize())
                            .maxQueueSize(queueSize)
                            .maxQueueSizeInBytes(connectorConfig.getMaxQueueSizeInBytes())
                            .loggingContextSupplier(
                                    () ->
                                            taskContext.configureLoggingContext(
                                                    "mysql-cdc-connector-task"))
                            // do not buffer any element, we use signal event
                            // .buffering()
                            .build();
            this.dispatcher =
                    new EventDispatcherImpl<>(
                            connectorConfig,
                            topicNamingStrategy,
                            databaseSchema,
                            queue,
                            connectorConfig.getTableFilters().dataCollectionFilter(),
                            DataChangeEvent::new,
                            metadataProvider,
                            schemaNameAdjuster);

            this.snapshotReceiver = dispatcher.getSnapshotChangeEventReceiver();

            this.signalEventDispatcher =
                    new SignalEventDispatcher(
                            offsetContext.getOffset(), connectorConfig.getLogicalName(), queue);

            final MySqlChangeEventSourceMetricsFactory changeEventSourceMetricsFactory =
                    new MySqlChangeEventSourceMetricsFactory(
                            new MySqlStreamingChangeEventSourceMetrics(
                                    taskContext, queue, metadataProvider));
            this.snapshotChangeEventSourceMetrics =
                    changeEventSourceMetricsFactory.getSnapshotMetrics(
                            taskContext, queue, metadataProvider);
            this.streamingChangeEventSourceMetrics =
                    changeEventSourceMetricsFactory.getStreamingMetrics(
                            taskContext, queue, metadataProvider);
            this.errorHandler =
                    new MySqlErrorHandler(connectorConfig, queue, taskContext, sourceConfig);
        }
    }

    private void validateAndLoadDatabaseHistory(
            MySqlOffsetContext offset, MySqlDatabaseSchema schema) {
        schema.initializeStorage();
        schema.recover(Offsets.of(mySqlPartition, offset));
    }

    /** Loads the connector's persistent offset (if present) via the given loader. */
    protected MySqlOffsetContext loadStartingOffsetState(
            OffsetContext.Loader<MySqlOffsetContext> loader, MySqlSplit mySqlSplit) {
        BinlogOffset offset =
                mySqlSplit.isSnapshotSplit()
                        ? BinlogOffset.ofEarliest()
                        : initializeEffectiveOffset(
                                mySqlSplit.asBinlogSplit().getStartingOffset(),
                                connection,
                                sourceConfig);

        LOG.info("Starting offset is initialized to {}", offset);

        MySqlOffsetContext mySqlOffsetContext = loader.load(offset.getOffset());

        if (!isBinlogAvailable(mySqlOffsetContext)) {
            throw new IllegalStateException(
                    "The connector is trying to read binlog starting at "
                            + mySqlOffsetContext.getSourceInfo()
                            + ", but this is no longer "
                            + "available on the server. Reconfigure the connector to use a snapshot when needed.");
        }
        return mySqlOffsetContext;
    }

    private boolean isBinlogAvailable(MySqlOffsetContext offset) {
        String gtidStr = offset.gtidSet();
        if (gtidStr != null) {
            return checkGtidSet(offset);
        }

        return checkBinlogFilename(offset);
    }

    private boolean checkGtidSet(MySqlOffsetContext offset) {
        String gtidStr = offset.gtidSet();

        if (gtidStr.trim().isEmpty()) {
            return true; // start at beginning ...
        }

        // Debezium 2.5 changed knownGtidSet() to return a GtidSet rather than its string form.
        GtidSet availableGtidSetFromServer = connection.knownGtidSet();
        String availableGtidStr =
                availableGtidSetFromServer == null ? null : availableGtidSetFromServer.toString();
        if (availableGtidStr == null || availableGtidStr.trim().isEmpty()) {
            // Last offsets had GTIDs but the server does not use them ...
            LOG.warn(
                    "Connector used GTIDs previously, but MySQL does not know of any GTIDs or they are not enabled");
            return false;
        }

        // Get the GTID set that is available in the server ...
        MySqlGtidSet availableGtidSet = new MySqlGtidSet(availableGtidStr);

        // GTIDs are enabled
        LOG.info("Merging server GTID set {} with restored GTID set {}", availableGtidSet, gtidStr);

        // Based on the current server's GTID, the GTID in MySqlOffsetContext is adjusted to ensure
        // the completeness of
        // the GTID. This is done to address the issue of being unable to recover from a checkpoint
        // in certain startup
        // modes.
        GtidSet gtidSet = GtidUtils.fixRestoredGtidSet(availableGtidSet, new MySqlGtidSet(gtidStr));
        LOG.info("Merged GTID set is {}", gtidSet);

        if (gtidSet.isContainedWithin(availableGtidSet)) {
            LOG.info(
                    "MySQL current GTID set {} does contain the GTID set {} required by the connector.",
                    availableGtidSet,
                    gtidSet);
            // The replication is concept of mysql master-slave replication protocol ...
            final GtidSet gtidSetToReplicate =
                    connection.subtractGtidSet(availableGtidSet, gtidSet);
            final GtidSet purgedGtidSet = connection.purgedGtidSet();
            LOG.info("Server has already purged {} GTIDs", purgedGtidSet);
            final GtidSet nonPurgedGtidSetToReplicate =
                    connection.subtractGtidSet(gtidSetToReplicate, purgedGtidSet);
            LOG.info(
                    "GTID set {} known by the server but not processed yet, for replication are available only GTID set {}",
                    gtidSetToReplicate,
                    nonPurgedGtidSetToReplicate);
            if (!gtidSetToReplicate.equals(nonPurgedGtidSetToReplicate)) {
                LOG.warn("Some of the GTIDs needed to replicate have been already purged");
                return false;
            }
            return true;
        }
        LOG.info("Connector last known GTIDs are {}, but MySQL has {}", gtidSet, availableGtidSet);
        return false;
    }

    private boolean checkBinlogFilename(MySqlOffsetContext offset) {
        String binlogFilename = offset.getSourceInfo().getString(BINLOG_FILENAME_OFFSET_KEY);
        if (binlogFilename == null) {
            return true; // start at current position
        }
        if (binlogFilename.equals("")) {
            return true; // start at beginning
        }

        // Accumulate the available binlog filenames ...
        List<String> logNames = connection.availableBinlogFiles();

        // And compare with the one we're supposed to use ...
        boolean found = logNames.stream().anyMatch(binlogFilename::equals);
        if (!found) {
            LOG.info(
                    "Connector requires binlog file '{}', but MySQL only has {}",
                    binlogFilename,
                    String.join(", ", logNames));
        } else {
            LOG.info("MySQL has the binlog file '{}' required by the connector", binlogFilename);
        }
        return found;
    }

    @Override
    public void close() throws Exception {
        // BinaryLogClient keeps enqueueing records until it is disconnected. Drain the queue
        // concurrently while disconnecting, otherwise the producer blocks in enqueue() and
        // BinaryLogClient#disconnect() waits for it forever.
        Thread queueDrainer = startQueueDrainer();
        try {
            try {
                if (connection != null) {
                    connection.close();
                }
            } finally {
                if (binaryLogClient != null) {
                    binaryLogClient.disconnect();
                }
            }
        } finally {
            try {
                stopQueueDrainer(queueDrainer);
            } finally {
                if (databaseSchema != null) {
                    databaseSchema.close();
                }
                if (dispatcher != null) {
                    dispatcher.close();
                }
            }
        }
    }

    private Thread startQueueDrainer() {
        if (queue == null) {
            return null;
        }
        Thread queueDrainer =
                new Thread(
                        () -> {
                            while (!Thread.currentThread().isInterrupted()) {
                                try {
                                    queue.poll();
                                } catch (InterruptedException e) {
                                    Thread.currentThread().interrupt();
                                } catch (ConnectException e) {
                                    // A failed producer can report the same error again while we
                                    // drain the queue.
                                    LOG.debug(
                                            "Producer failure while draining the queue on close",
                                            e);
                                    LockSupport.parkNanos(PRODUCER_FAILURE_BACKOFF_NANOS);
                                }
                            }
                        },
                        "mysql-cdc-queue-drainer");
        queueDrainer.setDaemon(true);
        queueDrainer.start();
        return queueDrainer;
    }

    private void stopQueueDrainer(Thread queueDrainer) throws InterruptedException {
        if (queueDrainer == null) {
            return;
        }
        queueDrainer.interrupt();
        queueDrainer.join(QUEUE_DRAINER_JOIN_TIMEOUT_MS);
        if (queueDrainer.isAlive()) {
            LOG.warn(
                    "Failed to stop queue drainer thread in {} ms.", QUEUE_DRAINER_JOIN_TIMEOUT_MS);
        }
    }

    /** Copied from debezium for accessing here. */
    public static class MySqlEventMetadataProvider implements EventMetadataProvider {
        public static final String SERVER_ID_KEY = "server_id";

        public static final String GTID_KEY = "gtid";
        public static final String BINLOG_FILENAME_OFFSET_KEY = "file";
        public static final String BINLOG_POSITION_OFFSET_KEY = "pos";
        public static final String BINLOG_ROW_IN_EVENT_OFFSET_KEY = "row";
        public static final String THREAD_KEY = "thread";
        public static final String QUERY_KEY = "query";

        @Override
        public Instant getEventTimestamp(
                DataCollectionId source, OffsetContext offset, Object key, Struct value) {
            if (value == null) {
                return null;
            }
            final Struct sourceInfo = value.getStruct(Envelope.FieldName.SOURCE);
            if (source == null) {
                return null;
            }
            final Long timestamp = sourceInfo.getInt64(AbstractSourceInfo.TIMESTAMP_KEY);
            return timestamp == null ? null : Instant.ofEpochMilli(timestamp);
        }

        @Override
        public Map<String, String> getEventSourcePosition(
                DataCollectionId source, OffsetContext offset, Object key, Struct value) {
            if (value == null) {
                return null;
            }
            final Struct sourceInfo = value.getStruct(Envelope.FieldName.SOURCE);
            if (source == null) {
                return null;
            }
            return Collect.hashMapOf(
                    BINLOG_FILENAME_OFFSET_KEY,
                    sourceInfo.getString(BINLOG_FILENAME_OFFSET_KEY),
                    BINLOG_POSITION_OFFSET_KEY,
                    Long.toString(sourceInfo.getInt64(BINLOG_POSITION_OFFSET_KEY)),
                    BINLOG_ROW_IN_EVENT_OFFSET_KEY,
                    Integer.toString(sourceInfo.getInt32(BINLOG_ROW_IN_EVENT_OFFSET_KEY)));
        }

        @Override
        public String getTransactionId(
                DataCollectionId source, OffsetContext offset, Object key, Struct value) {
            return ((MySqlOffsetContext) offset).getTransactionId();
        }
    }

    public static Clock getClock() {
        return clock;
    }

    public MySqlSourceConfig getSourceConfig() {
        return sourceConfig;
    }

    public MySqlConnectorConfig getConnectorConfig() {
        return connectorConfig;
    }

    public MySqlConnection getConnection() {
        return connection;
    }

    public BinaryLogClient getBinaryLogClient() {
        return binaryLogClient;
    }

    public MySqlDatabaseSchema getDatabaseSchema() {
        return databaseSchema;
    }

    public MySqlTaskContextImpl getTaskContext() {
        return taskContext;
    }

    public EventDispatcherImpl<TableId> getDispatcher() {
        return dispatcher;
    }

    public EventDispatcher.SnapshotReceiver<MySqlPartition> getSnapshotReceiver() {
        return snapshotReceiver;
    }

    public SignalEventDispatcher getSignalEventDispatcher() {
        return signalEventDispatcher;
    }

    public ChangeEventQueue<DataChangeEvent> getQueue() {
        return queue;
    }

    public ErrorHandler getErrorHandler() {
        return errorHandler;
    }

    public MySqlOffsetContext getOffsetContext() {
        return offsetContext;
    }

    public MySqlPartition getMySqlPartition() {
        return mySqlPartition;
    }

    public TopicNamingStrategy<TableId> getTopicNamingStrategy() {
        return topicNamingStrategy;
    }

    public SnapshotChangeEventSourceMetrics<MySqlPartition> getSnapshotChangeEventSourceMetrics() {
        return snapshotChangeEventSourceMetrics;
    }

    public StreamingChangeEventSourceMetrics<MySqlPartition>
            getStreamingChangeEventSourceMetrics() {
        return streamingChangeEventSourceMetrics;
    }

    public SchemaNameAdjuster getSchemaNameAdjuster() {
        return schemaNameAdjuster;
    }
}
