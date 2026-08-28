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

package org.apache.flink.cdc.connectors.mysql.source.config;

import org.apache.flink.cdc.connectors.mysql.schema.Selectors;
import org.apache.flink.cdc.connectors.mysql.source.MySqlSource;
import org.apache.flink.cdc.connectors.mysql.table.StartupOptions;
import org.apache.flink.cdc.debezium.table.DebeziumOptions;
import org.apache.flink.table.catalog.ObjectPath;
import org.apache.flink.util.TemporaryClassLoaderContext;

import io.debezium.config.Configuration;
import io.debezium.connector.mysql.MySqlConnectorConfig;
import io.debezium.relational.CachedTableFilter;
import io.debezium.relational.RelationalTableFilters;
import io.debezium.relational.TableId;
import io.debezium.relational.Tables;

import javax.annotation.Nullable;

import java.io.Serializable;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.function.Predicate;

import static org.apache.flink.util.Preconditions.checkNotNull;

/** A MySql Source configuration which is used by {@link MySqlSource}. */
public class MySqlSourceConfig implements Serializable {
    private static final long serialVersionUID = 1L;

    private final String hostname;
    private final int port;
    private final String username;
    private final String password;
    private final List<String> databaseList;
    private final List<String> tableList;
    private final String excludeTableList;
    @Nullable private final ServerIdRange serverIdRange;
    private final StartupOptions startupOptions;
    private final int splitSize;
    private final int splitMetaGroupSize;
    private final int fetchSize;
    private final String serverTimeZone;
    private final Duration connectTimeout;
    private final int connectMaxRetries;
    private final int connectionPoolSize;
    private final double distributionFactorUpper;
    private final double distributionFactorLower;
    private final boolean includeSchemaChanges;
    private final boolean includeHeartbeatEvents;
    private final boolean includeTransactionMetadataEvents;
    private final boolean scanNewlyAddedTableEnabled;
    private final boolean closeIdleReaders;
    private final Properties jdbcProperties;
    private final Map<ObjectPath, String> chunkKeyColumns;
    private final boolean skipSnapshotBackfill;
    private final boolean parseOnLineSchemaChanges;
    public static boolean useLegacyJsonFormat = true;
    private final boolean assignUnboundedChunkFirst;
    private final boolean releaseSnapshotMetadataEnabled;

    // --------------------------------------------------------------------------------------------
    // Debezium Configurations
    // --------------------------------------------------------------------------------------------
    private final Properties dbzProperties;
    private final Configuration dbzConfiguration;
    private final MySqlConnectorConfig dbzMySqlConfig;
    private final boolean treatTinyInt1AsBoolean;

    private final double scanRateLimitRecordsPerSecond;

    MySqlSourceConfig(
            String hostname,
            int port,
            String username,
            String password,
            List<String> databaseList,
            List<String> tableList,
            @Nullable String excludeTableList,
            @Nullable ServerIdRange serverIdRange,
            StartupOptions startupOptions,
            int splitSize,
            int splitMetaGroupSize,
            int fetchSize,
            String serverTimeZone,
            Duration connectTimeout,
            int connectMaxRetries,
            int connectionPoolSize,
            double distributionFactorUpper,
            double distributionFactorLower,
            boolean includeSchemaChanges,
            boolean includeHeartbeatEvents,
            boolean includeTransactionMetadataEvents,
            boolean scanNewlyAddedTableEnabled,
            boolean closeIdleReaders,
            Properties dbzProperties,
            Properties jdbcProperties,
            Map<ObjectPath, String> chunkKeyColumns,
            boolean skipSnapshotBackfill,
            boolean parseOnLineSchemaChanges,
            boolean treatTinyInt1AsBoolean,
            boolean useLegacyJsonFormat,
            boolean assignUnboundedChunkFirst,
            boolean releaseSnapshotMetadataEnabled,
            double scanRateLimitRecordsPerSecond) {
        this.hostname = checkNotNull(hostname);
        this.port = port;
        this.username = checkNotNull(username);
        this.password = password;
        this.databaseList = checkNotNull(databaseList);
        this.tableList = checkNotNull(tableList);
        this.excludeTableList = excludeTableList;
        this.serverIdRange = serverIdRange;
        this.startupOptions = checkNotNull(startupOptions);
        this.splitSize = splitSize;
        this.splitMetaGroupSize = splitMetaGroupSize;
        this.fetchSize = fetchSize;
        this.serverTimeZone = checkNotNull(serverTimeZone);
        this.connectTimeout = checkNotNull(connectTimeout);
        this.connectMaxRetries = connectMaxRetries;
        this.connectionPoolSize = connectionPoolSize;
        this.distributionFactorUpper = distributionFactorUpper;
        this.distributionFactorLower = distributionFactorLower;
        this.includeSchemaChanges = includeSchemaChanges;
        this.includeHeartbeatEvents = includeHeartbeatEvents;
        this.includeTransactionMetadataEvents = includeTransactionMetadataEvents;
        this.scanNewlyAddedTableEnabled = scanNewlyAddedTableEnabled;
        this.closeIdleReaders = closeIdleReaders;
        this.dbzProperties = DebeziumOptions.translateLegacyProperties(checkNotNull(dbzProperties));
        this.dbzConfiguration = Configuration.from(this.dbzProperties);
        // Debezium 2.0 changed io.debezium.config.Instantiator to resolve classes through the
        // thread context class loader instead of its own. Unlike the other connectors, this
        // config is built eagerly here, which happens during job planning (e.g. in the SQL
        // client) where the context class loader does not contain the shaded connector jar, so
        // Debezium fails to find its own MySqlSourceInfoStructMaker. Pin the context class
        // loader to the one that loaded Debezium for the duration of the call.
        this.dbzMySqlConfig = createConnectorConfig(dbzConfiguration);
        Selectors excludeTableFilter =
                (excludeTableList == null
                        ? null
                        : new Selectors.SelectorsBuilder().includeTables(excludeTableList).build());
        if (excludeTableFilter != null) {
            Tables.TableFilter tableFilter =
                    dbzMySqlConfig.getTableFilters().dataCollectionFilter();
            dbzMySqlConfig
                    .getTableFilters()
                    .setDataCollectionFilters(
                            CachedTableFilter.from(tableFilter)
                                    .withAdditionalFilter(
                                            tableId -> !excludeTableFilter.isMatch(tableId)));
        }
        this.jdbcProperties = jdbcProperties;
        this.chunkKeyColumns = chunkKeyColumns;
        this.skipSnapshotBackfill = skipSnapshotBackfill;
        this.parseOnLineSchemaChanges = parseOnLineSchemaChanges;
        this.treatTinyInt1AsBoolean = treatTinyInt1AsBoolean;
        this.useLegacyJsonFormat = useLegacyJsonFormat;
        this.assignUnboundedChunkFirst = assignUnboundedChunkFirst;
        this.releaseSnapshotMetadataEnabled = releaseSnapshotMetadataEnabled;
        this.scanRateLimitRecordsPerSecond = scanRateLimitRecordsPerSecond;
    }

    public String getHostname() {
        return hostname;
    }

    public int getPort() {
        return port;
    }

    public String getUsername() {
        return username;
    }

    public String getPassword() {
        return password;
    }

    public List<String> getDatabaseList() {
        return databaseList;
    }

    public List<String> getTableList() {
        return tableList;
    }

    @Nullable
    public ServerIdRange getServerIdRange() {
        return serverIdRange;
    }

    public StartupOptions getStartupOptions() {
        return startupOptions;
    }

    public int getSplitSize() {
        return splitSize;
    }

    public int getSplitMetaGroupSize() {
        return splitMetaGroupSize;
    }

    public double getDistributionFactorUpper() {
        return distributionFactorUpper;
    }

    public double getDistributionFactorLower() {
        return distributionFactorLower;
    }

    public int getFetchSize() {
        return fetchSize;
    }

    public String getServerTimeZone() {
        return serverTimeZone;
    }

    public Duration getConnectTimeout() {
        return connectTimeout;
    }

    public int getConnectMaxRetries() {
        return connectMaxRetries;
    }

    public int getConnectionPoolSize() {
        return connectionPoolSize;
    }

    public boolean isIncludeSchemaChanges() {
        return includeSchemaChanges;
    }

    public boolean isIncludeHeartbeatEvents() {
        return includeHeartbeatEvents;
    }

    public boolean isIncludeTransactionMetadataEvents() {
        return includeTransactionMetadataEvents;
    }

    public boolean isScanNewlyAddedTableEnabled() {
        return scanNewlyAddedTableEnabled;
    }

    public boolean isReleaseSnapshotMetadataEnabled() {
        return releaseSnapshotMetadataEnabled;
    }

    public boolean isCloseIdleReaders() {
        return closeIdleReaders;
    }

    public boolean isParseOnLineSchemaChanges() {
        return parseOnLineSchemaChanges;
    }

    public boolean isAssignUnboundedChunkFirst() {
        return assignUnboundedChunkFirst;
    }

    public Properties getDbzProperties() {
        return dbzProperties;
    }

    public Configuration getDbzConfiguration() {
        return dbzConfiguration;
    }

    private static MySqlConnectorConfig createConnectorConfig(Configuration dbzConfiguration) {
        // Debezium 2.0 resolves classes through the thread context class loader
        // (io.debezium.config.Instantiator, and the ServiceLoader based SPIs). On a Flink
        // thread that loader may be a user code class loader from a previous job attempt,
        // which is already closed. Pin it to the loader that loaded Debezium.
        try (TemporaryClassLoaderContext ignored =
                TemporaryClassLoaderContext.of(MySqlConnectorConfig.class.getClassLoader())) {
            return new MySqlConnectorConfig(dbzConfiguration);
        }
    }

    public MySqlConnectorConfig getMySqlConnectorConfig() {
        return dbzMySqlConfig;
    }

    @Deprecated
    public RelationalTableFilters getTableFilters() {
        return dbzMySqlConfig.getTableFilters();
    }

    public Predicate<String> getDatabaseFilter() {
        RelationalTableFilters tableFilters = dbzMySqlConfig.getTableFilters();
        return (String databaseName) -> tableFilters.databaseFilter().test(databaseName);
    }

    public Predicate<TableId> getTableFilter() {
        RelationalTableFilters tableFilters = dbzMySqlConfig.getTableFilters();
        return tableId -> tableFilters.dataCollectionFilter().isIncluded(tableId);
    }

    public Properties getJdbcProperties() {
        return jdbcProperties;
    }

    public Map<ObjectPath, String> getChunkKeyColumns() {
        return chunkKeyColumns;
    }

    public boolean isSkipSnapshotBackfill() {
        return skipSnapshotBackfill;
    }

    public boolean isTreatTinyInt1AsBoolean() {
        return treatTinyInt1AsBoolean;
    }

    public double getScanRateLimitRecordsPerSecond() {
        return scanRateLimitRecordsPerSecond;
    }
}
