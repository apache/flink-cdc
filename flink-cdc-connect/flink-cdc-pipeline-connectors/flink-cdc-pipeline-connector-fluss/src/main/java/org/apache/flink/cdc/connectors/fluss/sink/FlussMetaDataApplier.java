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

package org.apache.flink.cdc.connectors.fluss.sink;

import org.apache.flink.cdc.common.annotation.VisibleForTesting;
import org.apache.flink.cdc.common.event.AddColumnEvent;
import org.apache.flink.cdc.common.event.CreateTableEvent;
import org.apache.flink.cdc.common.event.DropTableEvent;
import org.apache.flink.cdc.common.event.SchemaChangeEvent;
import org.apache.flink.cdc.common.event.SchemaChangeEventType;
import org.apache.flink.cdc.common.event.SchemaChangeEventTypeFamily;
import org.apache.flink.cdc.common.event.TableId;
import org.apache.flink.cdc.common.schema.Column;
import org.apache.flink.cdc.common.schema.Schema;
import org.apache.flink.cdc.common.sink.ExistingTableSchemaExpansionSupport;
import org.apache.flink.cdc.common.sink.MetadataApplier;
import org.apache.flink.cdc.common.types.DataType;
import org.apache.flink.table.api.ValidationException;
import org.apache.flink.util.IOUtils;

import org.apache.fluss.client.Connection;
import org.apache.fluss.client.ConnectionFactory;
import org.apache.fluss.client.admin.Admin;
import org.apache.fluss.config.Configuration;
import org.apache.fluss.exception.InvalidAlterTableException;
import org.apache.fluss.exception.InvalidServerTypeException;
import org.apache.fluss.exception.NotCoordinatorLeaderException;
import org.apache.fluss.exception.RetriableException;
import org.apache.fluss.metadata.DatabaseDescriptor;
import org.apache.fluss.metadata.TableChange;
import org.apache.fluss.metadata.TableDescriptor;
import org.apache.fluss.metadata.TableInfo;
import org.apache.fluss.metadata.TablePath;
import org.apache.fluss.types.RowType;
import org.apache.fluss.utils.ExceptionUtils;
import org.apache.fluss.utils.ExponentialBackoff;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.function.Predicate;
import java.util.function.Supplier;
import java.util.stream.Collectors;

import static org.apache.flink.cdc.common.event.SchemaChangeEventType.CREATE_TABLE;
import static org.apache.flink.cdc.common.event.SchemaChangeEventType.DROP_TABLE;
import static org.apache.flink.cdc.common.utils.Preconditions.checkState;
import static org.apache.flink.cdc.connectors.fluss.utils.FlussConversions.toCdcSchema;
import static org.apache.flink.cdc.connectors.fluss.utils.FlussConversions.toCdcType;
import static org.apache.flink.cdc.connectors.fluss.utils.FlussConversions.toFlussTable;
import static org.apache.flink.cdc.connectors.fluss.utils.FlussConversions.toFlussType;

/** {@link MetadataApplier} for fluss. */
public class FlussMetaDataApplier implements MetadataApplier, ExistingTableSchemaExpansionSupport {
    private static final Logger LOG = LoggerFactory.getLogger(FlussMetaDataApplier.class);
    private static final int MAX_SCHEMA_READ_RETRIES = 3;

    // Zero jitter keeps the backoff sequence deterministic for tests.
    private static final ExponentialBackoff SCHEMA_READ_BACKOFF =
            new ExponentialBackoff(100L, 2, 400L, 0.0);
    private static final int MAX_RPC_RETRIES = 2;
    private static final ExponentialBackoff RPC_BACKOFF =
            new ExponentialBackoff(250L, 2, 1000L, 0.2);

    private transient Connection connection;
    private transient Admin admin;
    private boolean closed;

    private final Configuration flussClientConfig;
    private final Map<String, String> tableProperties;
    private final Map<String, List<String>> bucketKeysMap;
    private final Map<String, Integer> bucketNumMap;
    private Set<SchemaChangeEventType> enabledEventTypes =
            new HashSet<>(Arrays.asList(CREATE_TABLE, DROP_TABLE));

    public FlussMetaDataApplier(
            Configuration flussClientConfig,
            Map<String, String> tableProperties,
            Map<String, List<String>> bucketKeysMap,
            Map<String, Integer> bucketNumMap) {
        this.flussClientConfig = flussClientConfig;
        this.tableProperties = tableProperties;
        this.bucketKeysMap = bucketKeysMap;
        this.bucketNumMap = bucketNumMap;
    }

    @Override
    public MetadataApplier setAcceptedSchemaEvolutionTypes(
            Set<SchemaChangeEventType> schemaEvolutionTypes) {
        enabledEventTypes = schemaEvolutionTypes;
        return this;
    }

    @Override
    public boolean acceptsSchemaEvolutionType(SchemaChangeEventType schemaChangeEventType) {
        return enabledEventTypes.contains(schemaChangeEventType);
    }

    @Override
    public Set<SchemaChangeEventType> getSupportedSchemaEvolutionTypes() {
        Set<SchemaChangeEventType> supportedEventTypes =
                Arrays.stream(SchemaChangeEventTypeFamily.TABLE).collect(Collectors.toSet());
        supportedEventTypes.add(SchemaChangeEventType.ADD_COLUMN);
        return supportedEventTypes;
    }

    @Override
    public Optional<ExistingTableSchemaExpansionSupport> getExistingTableSchemaExpansionSupport() {
        return Optional.of(this);
    }

    @Override
    public synchronized Optional<Schema> getExistingTableSchema(TableId tableId) {
        checkOpen();
        TablePath tablePath = new TablePath(tableId.getSchemaName(), tableId.getTableName());
        try {
            Admin admin = getOrCreateAdmin();
            if (!read(() -> admin.tableExists(tablePath))) {
                return Optional.empty();
            }
            TableInfo tableInfo = read(() -> admin.getTableInfo(tablePath));
            return Optional.of(toCdcSchema(tableInfo.getSchema(), tableInfo.getPartitionKeys()));
        } catch (Exception e) {
            throw new RuntimeException("Failed to get Fluss table schema for " + tableId, e);
        }
    }

    @Override
    public DataType normalizeToTargetDataType(
            TableId tableId,
            String columnName,
            DataType pipelineDataType,
            Schema existingTargetSchema) {
        return toCdcType(toFlussType(pipelineDataType));
    }

    @Override
    public boolean isColumnNameCaseSensitive() {
        return true;
    }

    @Override
    public synchronized void applySchemaChange(SchemaChangeEvent schemaChangeEvent) {
        checkOpen();
        LOG.info("fluss metadata applier receive schemaChangeEvent {}", schemaChangeEvent);
        if (schemaChangeEvent instanceof CreateTableEvent) {
            CreateTableEvent createTableEvent = (CreateTableEvent) schemaChangeEvent;
            applyCreateTable(createTableEvent);
        } else if (schemaChangeEvent instanceof DropTableEvent) {
            DropTableEvent dropTableEvent = (DropTableEvent) schemaChangeEvent;
            applyDropTable(dropTableEvent);
        } else if (schemaChangeEvent instanceof AddColumnEvent) {
            AddColumnEvent addColumnEvent = (AddColumnEvent) schemaChangeEvent;
            applyAddColumnTable(addColumnEvent);
        } else {
            throw new IllegalArgumentException(
                    "fluss metadata applier only supports CreateTableEvent and AddColumnEvent now but receives "
                            + schemaChangeEvent);
        }
    }

    private void applyCreateTable(CreateTableEvent event) {
        try {
            Admin admin = getOrCreateAdmin();
            TableId tableId = event.tableId();
            TablePath tablePath = new TablePath(tableId.getSchemaName(), tableId.getTableName());
            String tableIdentifier = tablePath.getDatabaseName() + "." + tablePath.getTableName();
            List<String> bucketKeys = bucketKeysMap.get(tableIdentifier);
            Integer bucketNum = bucketNumMap.get(tableIdentifier);
            Map<String, String> fullTableProperties = new HashMap<>(tableProperties);
            fullTableProperties.putAll(event.getSchema().options());
            TableDescriptor inferredFlussTable =
                    toFlussTable(event.getSchema(), bucketKeys, bucketNum, fullTableProperties);
            if (!read(() -> admin.tableExists(tablePath))) {
                String database = tablePath.getDatabaseName();
                if (!read(() -> admin.databaseExists(database))) {
                    write(() -> admin.createDatabase(database, DatabaseDescriptor.EMPTY, true));
                }
                write(() -> admin.createTable(tablePath, inferredFlussTable, false));
            } else {
                TableInfo currentTableInfo = read(() -> admin.getTableInfo(tablePath));
                // sanity check to prevent unexpected table schema evolution.
                sanityCheck(
                        inferredFlussTable,
                        currentTableInfo,
                        bucketKeysMap.containsKey(tableIdentifier));
            }
        } catch (Exception e) {
            LOG.error("Failed to apply schema change {}", event, e);
            throw new RuntimeException(e);
        }
    }

    private void applyDropTable(DropTableEvent event) {
        try {
            Admin admin = getOrCreateAdmin();
            TableId tableId = event.tableId();
            TablePath tablePath = new TablePath(tableId.getSchemaName(), tableId.getTableName());
            write(() -> admin.dropTable(tablePath, true));
        } catch (Exception e) {
            LOG.error("Failed to apply schema change {}", event, e);
            throw new RuntimeException(e);
        }
    }

    private void applyAddColumnTable(AddColumnEvent event) {
        List<TableChange> tableChanges = new ArrayList<>();
        event.getAddedColumns()
                .forEach(
                        columnWithPosition -> {
                            if (columnWithPosition.getPosition()
                                    != AddColumnEvent.ColumnPosition.LAST) {
                                throw new IllegalArgumentException(
                                        "Fluss metadata applier only supports LAST position for adding columns now but receives "
                                                + columnWithPosition.getPosition()
                                                + ". Consider using 'schema.change.behavior' configuration with 'LENIENT' mode to handle schema changes more flexibly.");
                            }

                            Column column = columnWithPosition.getAddColumn();
                            tableChanges.add(
                                    TableChange.addColumn(
                                            column.getName(),
                                            toFlussType(column.getType()),
                                            column.getComment(),
                                            TableChange.ColumnPosition.last()));
                        });

        try {
            Admin admin = getOrCreateAdmin();
            TableId tableId = event.tableId();
            TablePath tablePath = new TablePath(tableId.getSchemaName(), tableId.getTableName());
            applyAddColumnChanges(admin, tablePath, tableChanges);
        } catch (InterruptedException e) {
            // Wrapping loses the exception type, so keep the cancellation signal alive.
            Thread.currentThread().interrupt();
            throw new RuntimeException(e);
        } catch (Exception e) {
            LOG.error("Failed to apply schema change {}", event, e);
            throw new RuntimeException(e);
        }
    }

    private <T> T read(Supplier<CompletableFuture<T>> request)
            throws ExecutionException, InterruptedException {
        return executeWithRetry(request, RetriableException.class::isInstance);
    }

    private void write(Supplier<CompletableFuture<Void>> request)
            throws ExecutionException, InterruptedException {
        // These failures occur before execution. A timeout or disconnect can hide a committed DDL.
        executeWithRetry(
                request,
                cause ->
                        cause instanceof NotCoordinatorLeaderException
                                || cause instanceof InvalidServerTypeException);
    }

    private <T> T executeWithRetry(
            Supplier<CompletableFuture<T>> request, Predicate<Throwable> retryable)
            throws ExecutionException, InterruptedException {
        for (int attempt = 0; ; attempt++) {
            try {
                if (attempt > 0) {
                    awaitRetry(RPC_BACKOFF.backoff(attempt - 1));
                }
                return request.get().get();
            } catch (ExecutionException | RuntimeException e) {
                Throwable cause = ExceptionUtils.stripFutureException(e);
                if (attempt >= MAX_RPC_RETRIES || !retryable.test(cause)) {
                    throw e;
                }
                LOG.warn(
                        "Retrying Fluss metadata request (retry {}/{}): {}",
                        attempt + 1,
                        MAX_RPC_RETRIES,
                        cause.toString());
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw e;
            }
        }
    }

    private void awaitRetry(long delayMillis) throws InterruptedException {
        // Release the applier monitor so close() can cancel a pending retry.
        long remaining = TimeUnit.MILLISECONDS.toNanos(delayMillis);
        long deadline = System.nanoTime() + remaining;
        while (!closed && remaining > 0) {
            TimeUnit.NANOSECONDS.timedWait(this, remaining);
            remaining = deadline - System.nanoTime();
        }
        checkOpen();
    }

    private void checkOpen() {
        checkState(!closed, "Fluss metadata applier is closed.");
    }

    private Admin getOrCreateAdmin() throws Exception {
        if (admin == null) {
            Connection newConnection = ConnectionFactory.createConnection(flussClientConfig);
            try {
                admin = newConnection.getAdmin();
                connection = newConnection;
            } catch (Exception e) {
                try {
                    newConnection.close();
                } catch (Exception closeException) {
                    e.addSuppressed(closeException);
                }
                throw e;
            }
        }
        return admin;
    }

    @Override
    public synchronized void close() throws Exception {
        closed = true;
        notifyAll();
        Connection connectionToClose = connection;
        Admin adminToClose = admin;
        connection = null;
        admin = null;
        IOUtils.closeAll(adminToClose, connectionToClose);
    }

    @VisibleForTesting
    synchronized void applyAddColumnChanges(
            Admin admin, TablePath tablePath, List<TableChange> tableChanges) throws Exception {
        checkOpen();
        if (tableChanges.isEmpty()) {
            return;
        }
        List<TableChange> missing =
                getRemainingChanges(read(() -> admin.getTableInfo(tablePath)), tableChanges);
        if (missing.isEmpty()) {
            return;
        }
        try {
            write(() -> admin.alterTable(tablePath, missing, false));
        } catch (Exception e) {
            List<TableChange> remainingChanges =
                    reconcileWithTargetSchema(admin, tablePath, missing, e);
            if (!remainingChanges.isEmpty()) {
                // Reconcile once; concurrent changes or further stale reads must fail normally.
                write(() -> admin.alterTable(tablePath, remainingChanges, false));
            }
        }
    }

    /**
     * Returns the changes the target schema still needs, or rethrows {@code cause} when the failed
     * ADD is not a replay of an already applied one.
     */
    private List<TableChange> reconcileWithTargetSchema(
            Admin admin, TablePath tablePath, List<TableChange> tableChanges, Exception cause)
            throws Exception {
        if (!(ExceptionUtils.stripExecutionException(cause)
                instanceof InvalidAlterTableException)) {
            throw cause;
        }
        List<TableChange> remainingChanges =
                getRemainingChanges(read(() -> admin.getTableInfo(tablePath)), tableChanges);
        // alterTable is served by the CoordinatorServer while getTableInfo is served by a random
        // TabletServer reading ZooKeeper without sync(), so the read can lag behind the write that
        // made this ADD fail. Retry before concluding the failure is unrelated to a replay.
        for (int attempt = 0;
                remainingChanges.size() == tableChanges.size() && attempt < MAX_SCHEMA_READ_RETRIES;
                attempt++) {
            awaitRetry(SCHEMA_READ_BACKOFF.backoff(attempt));
            remainingChanges =
                    getRemainingChanges(read(() -> admin.getTableInfo(tablePath)), tableChanges);
        }
        if (remainingChanges.size() == tableChanges.size()) {
            // Nothing was already applied, so the failure cannot be a replay.
            throw cause;
        }
        return remainingChanges;
    }

    /**
     * Filters out the changes already reflected in {@code tableInfo}. Field ids are deliberately
     * ignored: {@code toFlussType} derives them as -1 while the server assigns real ones.
     */
    private List<TableChange> getRemainingChanges(
            TableInfo tableInfo, List<TableChange> tableChanges) {
        RowType rowType = tableInfo.getRowType();
        List<TableChange> remainingChanges = new ArrayList<>();
        Set<String> requestedNames = new HashSet<>();
        for (TableChange change : tableChanges) {
            TableChange.AddColumn addition = (TableChange.AddColumn) change;
            if (!requestedNames.add(addition.getName())) {
                throw new InvalidAlterTableException(
                        "Column " + addition.getName() + " already exists.");
            }
            int index = rowType.getFieldIndex(addition.getName());
            if (index < 0) {
                remainingChanges.add(change);
            } else if (!rowType.getTypeAt(index).equals(addition.getDataType())) {
                throw new IllegalArgumentException(
                        "Column "
                                + addition.getName()
                                + " already exists in table "
                                + tableInfo.getTablePath()
                                + " with type "
                                + rowType.getTypeAt(index)
                                + ", but ADD COLUMN requests "
                                + addition.getDataType());
            }
        }
        return remainingChanges;
    }

    private void sanityCheck(
            TableDescriptor inferredFlussTable,
            TableInfo currentTableInfo,
            boolean hasExplicitBucketKeys) {
        List<String> inferredPrimaryKeyColumnNames =
                inferredFlussTable.getSchema().getPrimaryKeyColumnNames().stream()
                        .sorted()
                        .collect(Collectors.toList());
        List<String> currentPrimaryKeyColumnNames =
                currentTableInfo.getSchema().getPrimaryKeyColumnNames().stream()
                        .sorted()
                        .collect(Collectors.toList());
        if (!inferredPrimaryKeyColumnNames.equals(currentPrimaryKeyColumnNames)) {
            throw new ValidationException(
                    "The table schema inferred by Flink CDC is not matched with current Fluss table schema. "
                            + "\n New Fluss table's primary keys : "
                            + inferredPrimaryKeyColumnNames
                            + "\n Current Fluss's primary keys: "
                            + currentPrimaryKeyColumnNames);
        }

        List<String> inferredBucketKeys = inferredFlussTable.getBucketKeys();
        List<String> currentBucketKeys = currentTableInfo.getBucketKeys();
        boolean bucketKeysMatch =
                !hasExplicitBucketKeys && !inferredPrimaryKeyColumnNames.isEmpty()
                        ? inferredBucketKeys.containsAll(currentBucketKeys)
                        : inferredBucketKeys.equals(currentBucketKeys);
        if (!bucketKeysMatch) {
            throw new ValidationException(
                    "The table schema inferred by Flink CDC is not matched with current Fluss table schema. "
                            + "\n New Fluss table's bucket keys : "
                            + inferredBucketKeys
                            + "\n Current Fluss's bucket keys: "
                            + currentBucketKeys);
        }

        List<String> inferredPartitionKeys = inferredFlussTable.getPartitionKeys();
        List<String> currentPartitionKeys = currentTableInfo.getPartitionKeys();
        if (!inferredPartitionKeys.equals(currentPartitionKeys)) {
            throw new ValidationException(
                    "The table schema inferred by Flink CDC is not matched with current Fluss table schema. "
                            + "\n New Fluss table's partition keys : "
                            + inferredPartitionKeys
                            + "\n Current Fluss's partition keys: "
                            + currentPartitionKeys);
        }
    }
}
