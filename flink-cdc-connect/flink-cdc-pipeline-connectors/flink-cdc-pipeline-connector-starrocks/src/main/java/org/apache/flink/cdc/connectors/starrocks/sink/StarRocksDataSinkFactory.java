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

package org.apache.flink.cdc.connectors.starrocks.sink;

import org.apache.flink.cdc.common.configuration.ConfigOption;
import org.apache.flink.cdc.common.configuration.Configuration;
import org.apache.flink.cdc.common.factories.DataSinkFactory;
import org.apache.flink.cdc.common.factories.FactoryHelper;
import org.apache.flink.cdc.common.sink.DataSink;
import org.apache.flink.table.api.ValidationException;

import com.starrocks.connector.flink.table.sink.StarRocksSinkOptions;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.ZoneId;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Collectors;

import static org.apache.flink.cdc.common.pipeline.PipelineOptions.PIPELINE_LOCAL_TIME_ZONE;
import static org.apache.flink.cdc.connectors.starrocks.sink.StarRocksDataSinkOptions.SINK_PROPERTIES_PREFIX;
import static org.apache.flink.cdc.connectors.starrocks.sink.StarRocksDataSinkOptions.TABLE_CREATE_PROPERTIES_PREFIX;

/** A {@link DataSinkFactory} to create {@link StarRocksDataSink}. */
public class StarRocksDataSinkFactory implements DataSinkFactory {

    public static final String IDENTIFIER = "starrocks";

    /** Multi-table transaction stream load requires StarRocks server >= 4.0. */
    private static final int MIN_MULTI_TABLE_TRANSACTION_MAJOR_VERSION = 4;

    /**
     * StarRocks 4.0.x before 4.0.17 and 4.1.x before 4.1.7 report a failed multi-table commit as
     * successful, so the connector would drop the rolled-back data silently. StarRocks 4.2 and
     * later are not affected.
     */
    private static final Map<Integer, Integer> MIN_MULTI_TABLE_TRANSACTION_PATCH_VERSIONS =
            Map.of(0, 17, 1, 7);

    private static final int FIRST_UNAFFECTED_MINOR_VERSION = 2;

    private static final String MULTI_TABLE_TRANSACTION_VERSION_REQUIREMENT =
            ">= 4.0.17 for 4.0.x, >= 4.1.7 for 4.1.x or >= 4.2.0";

    private static final Pattern VERSION_PATTERN = Pattern.compile("^\\s*(\\d+)\\.(\\d+)\\.(\\d+)");

    @Override
    public DataSink createDataSink(Context context) {
        FactoryHelper.createFactoryHelper(this, context)
                .validateExcept(TABLE_CREATE_PROPERTIES_PREFIX, SINK_PROPERTIES_PREFIX);

        StarRocksSinkOptions sinkOptions =
                buildSinkConnectorOptions(context.getFactoryConfiguration());
        checkMultiTableTransactionOptions(sinkOptions);
        checkStarRocksVersionForMultiTableTransaction(sinkOptions);
        TableCreateConfig tableCreateConfig =
                TableCreateConfig.from(context.getFactoryConfiguration());
        SchemaChangeConfig schemaChangeConfig =
                SchemaChangeConfig.from(context.getFactoryConfiguration());
        String zoneStr = context.getPipelineConfiguration().get(PIPELINE_LOCAL_TIME_ZONE);
        ZoneId zoneId =
                PIPELINE_LOCAL_TIME_ZONE.defaultValue().equals(zoneStr)
                        ? ZoneId.systemDefault()
                        : ZoneId.of(zoneStr);
        return new StarRocksDataSink(sinkOptions, tableCreateConfig, schemaChangeConfig, zoneId);
    }

    /**
     * Fails fast when multi-table transaction stream load is enabled while transaction stream load
     * is explicitly disabled, since multi-table transactions always rely on transaction stream
     * load.
     */
    private void checkMultiTableTransactionOptions(StarRocksSinkOptions sinkOptions) {
        if (sinkOptions.isMultiTableTransactionEnabled()
                && !sinkOptions.getSinkAtLeastOnceUseTransactionStreamLoad()) {
            throw new ValidationException(
                    String.format(
                            "Option '%s' requires transaction stream load, so it cannot be used with option "
                                    + "'%s' set to false. Please remove '%s' or set it to true, or disable "
                                    + "'%s'.",
                            StarRocksDataSinkOptions.SINK_MULTI_TABLE_TRANSACTION_ENABLED.key(),
                            StarRocksDataSinkOptions.SINK_AT_LEAST_ONCE_USE_TRANSACTION_LOAD.key(),
                            StarRocksDataSinkOptions.SINK_AT_LEAST_ONCE_USE_TRANSACTION_LOAD.key(),
                            StarRocksDataSinkOptions.SINK_MULTI_TABLE_TRANSACTION_ENABLED.key()));
        }
    }

    /**
     * Fails fast when multi-table transaction stream load is enabled but the connected StarRocks
     * server does not support it or cannot be reached.
     */
    private void checkStarRocksVersionForMultiTableTransaction(StarRocksSinkOptions sinkOptions) {
        if (!sinkOptions.isMultiTableTransactionEnabled()) {
            return;
        }
        String version = queryStarRocksVersion(sinkOptions);
        if (!isMultiTableTransactionSupported(version)) {
            throw new ValidationException(
                    String.format(
                            "Multi-table transaction stream load requires StarRocks server version %s, because "
                                    + "earlier versions may report a failed multi-table commit as successful and "
                                    + "lose data silently, but the connected server is version '%s'. Please upgrade "
                                    + "the StarRocks server or disable option '%s'.",
                            MULTI_TABLE_TRANSACTION_VERSION_REQUIREMENT,
                            version,
                            StarRocksDataSinkOptions.SINK_MULTI_TABLE_TRANSACTION_ENABLED.key()));
        }
    }

    private String queryStarRocksVersion(StarRocksSinkOptions sinkOptions) {
        try (Connection connection =
                        DriverManager.getConnection(
                                sinkOptions.getJdbcUrl(),
                                sinkOptions.getUsername(),
                                sinkOptions.getPassword());
                Statement statement = connection.createStatement();
                ResultSet resultSet = statement.executeQuery("SELECT CURRENT_VERSION()")) {
            return resultSet.next() ? resultSet.getString(1) : null;
        } catch (SQLException e) {
            throw new ValidationException(
                    String.format(
                            "Failed to check the StarRocks server version for multi-table transaction stream load "
                                    + "via JDBC url '%s'. Please ensure the StarRocks server is reachable and its "
                                    + "version is %s.",
                            sinkOptions.getJdbcUrl(), MULTI_TABLE_TRANSACTION_VERSION_REQUIREMENT),
                    e);
        }
    }

    /**
     * Checks whether the given StarRocks version string (e.g. {@code "4.0.17"} or {@code "4.0.17
     * abc123"}) supports multi-table transaction stream load. It requires at least 4.0, and 4.0.x
     * and 4.1.x are only supported from 4.0.17 and 4.1.7 respectively. Malformed versions are
     * treated as unsupported.
     */
    static boolean isMultiTableTransactionSupported(String version) {
        Matcher matcher = VERSION_PATTERN.matcher(version == null ? "" : version);
        if (!matcher.find()) {
            return false;
        }
        try {
            int major = Integer.parseInt(matcher.group(1));
            int minor = Integer.parseInt(matcher.group(2));
            int patch = Integer.parseInt(matcher.group(3));
            if (major != MIN_MULTI_TABLE_TRANSACTION_MAJOR_VERSION) {
                return major > MIN_MULTI_TABLE_TRANSACTION_MAJOR_VERSION;
            }
            if (minor >= FIRST_UNAFFECTED_MINOR_VERSION) {
                return true;
            }
            Integer minPatch = MIN_MULTI_TABLE_TRANSACTION_PATCH_VERSIONS.get(minor);
            return minPatch != null && patch >= minPatch;
        } catch (NumberFormatException e) {
            return false;
        }
    }

    private StarRocksSinkOptions buildSinkConnectorOptions(Configuration cdcConfig) {
        org.apache.flink.configuration.Configuration sinkConfig =
                new org.apache.flink.configuration.Configuration();
        // required sink configurations
        sinkConfig.set(
                StarRocksSinkOptions.JDBC_URL, cdcConfig.get(StarRocksDataSinkOptions.JDBC_URL));
        sinkConfig.set(
                StarRocksSinkOptions.LOAD_URL, cdcConfig.get(StarRocksDataSinkOptions.LOAD_URL));
        sinkConfig.set(
                StarRocksSinkOptions.USERNAME, cdcConfig.get(StarRocksDataSinkOptions.USERNAME));
        sinkConfig.set(
                StarRocksSinkOptions.PASSWORD, cdcConfig.get(StarRocksDataSinkOptions.PASSWORD));
        // optional sink configurations
        cdcConfig
                .getOptional(StarRocksDataSinkOptions.SINK_LABEL_PREFIX)
                .ifPresent(
                        config -> sinkConfig.set(StarRocksSinkOptions.SINK_LABEL_PREFIX, config));
        cdcConfig
                .getOptional(StarRocksDataSinkOptions.SINK_CONNECT_TIMEOUT)
                .ifPresent(
                        config ->
                                sinkConfig.set(StarRocksSinkOptions.SINK_CONNECT_TIMEOUT, config));

        cdcConfig
                .getOptional(StarRocksDataSinkOptions.SINK_SOCKET_TIMEOUT)
                .ifPresent(
                        config -> sinkConfig.set(StarRocksSinkOptions.SINK_SOCKET_TIMEOUT, config));
        cdcConfig
                .getOptional(StarRocksDataSinkOptions.SINK_WAIT_FOR_CONTINUE_TIMEOUT)
                .ifPresent(
                        config ->
                                sinkConfig.set(
                                        StarRocksSinkOptions.SINK_WAIT_FOR_CONTINUE_TIMEOUT,
                                        config));
        cdcConfig
                .getOptional(StarRocksDataSinkOptions.SINK_BATCH_MAX_SIZE)
                .ifPresent(
                        config -> sinkConfig.set(StarRocksSinkOptions.SINK_BATCH_MAX_SIZE, config));
        cdcConfig
                .getOptional(StarRocksDataSinkOptions.SINK_BATCH_FLUSH_INTERVAL)
                .ifPresent(
                        config ->
                                sinkConfig.set(
                                        StarRocksSinkOptions.SINK_BATCH_FLUSH_INTERVAL, config));
        cdcConfig
                .getOptional(StarRocksDataSinkOptions.SINK_SCAN_FREQUENCY)
                .ifPresent(
                        config -> sinkConfig.set(StarRocksSinkOptions.SINK_SCAN_FREQUENCY, config));
        cdcConfig
                .getOptional(StarRocksDataSinkOptions.SINK_IO_THREAD_COUNT)
                .ifPresent(
                        config ->
                                sinkConfig.set(StarRocksSinkOptions.SINK_IO_THREAD_COUNT, config));
        cdcConfig
                .getOptional(StarRocksDataSinkOptions.SINK_AT_LEAST_ONCE_USE_TRANSACTION_LOAD)
                .ifPresent(
                        config ->
                                sinkConfig.set(
                                        StarRocksSinkOptions
                                                .SINK_AT_LEAST_ONCE_USE_TRANSACTION_LOAD,
                                        config));
        cdcConfig
                .getOptional(StarRocksDataSinkOptions.SINK_MULTI_TABLE_TRANSACTION_ENABLED)
                .ifPresent(
                        config ->
                                sinkConfig.set(
                                        StarRocksSinkOptions.SINK_MULTI_TABLE_TXN_ENABLED, config));
        cdcConfig
                .getOptional(StarRocksDataSinkOptions.SINK_MULTI_TABLE_TRANSACTION_BUFFER_SIZE)
                .ifPresent(
                        config ->
                                sinkConfig.set(
                                        StarRocksSinkOptions.SINK_MULTI_TABLE_TXN_BUFFER_SIZE,
                                        config));
        cdcConfig
                .getOptional(StarRocksDataSinkOptions.SINK_METRIC_HISTOGRAM_WINDOW_SIZE)
                .ifPresent(
                        config ->
                                sinkConfig.set(
                                        StarRocksSinkOptions.SINK_METRIC_HISTOGRAM_WINDOW_SIZE,
                                        config));
        // specified sink configurations for cdc scenario
        sinkConfig.set(StarRocksSinkOptions.DATABASE_NAME, "*");
        sinkConfig.set(StarRocksSinkOptions.TABLE_NAME, "*");
        sinkConfig.set(StarRocksSinkOptions.SINK_USE_NEW_SINK_API, true);
        // currently cdc framework only supports at-least-once
        sinkConfig.set(StarRocksSinkOptions.SINK_SEMANTIC, "at-least-once");

        Map<String, String> streamProperties =
                getPrefixConfigs(cdcConfig.toMap(), SINK_PROPERTIES_PREFIX);
        // force to use json format for stream load to simplify the configuration,
        // such as there is no need to reconfigure the "columns" property after
        // schema change. csv format can be supported in the future if needed
        streamProperties.put("sink.properties.format", "json");
        streamProperties.put("sink.properties.strip_outer_array", "true");
        streamProperties.put("sink.properties.ignore_json_size", "true");

        return new StarRocksSinkOptions(sinkConfig, streamProperties);
    }

    private Map<String, String> getPrefixConfigs(Map<String, String> config, String prefix) {
        return config.entrySet().stream()
                .filter(entry -> entry.getKey().startsWith(prefix))
                .collect(Collectors.toMap(Map.Entry::getKey, Map.Entry::getValue));
    }

    @Override
    public String identifier() {
        return IDENTIFIER;
    }

    @Override
    public Set<ConfigOption<?>> requiredOptions() {
        Set<ConfigOption<?>> requiredOptions = new HashSet<>();
        requiredOptions.add(StarRocksDataSinkOptions.JDBC_URL);
        requiredOptions.add(StarRocksDataSinkOptions.LOAD_URL);
        requiredOptions.add(StarRocksDataSinkOptions.USERNAME);
        requiredOptions.add(StarRocksDataSinkOptions.PASSWORD);
        return requiredOptions;
    }

    @Override
    public Set<ConfigOption<?>> optionalOptions() {
        Set<ConfigOption<?>> optionalOptions = new HashSet<>();
        optionalOptions.add(StarRocksDataSinkOptions.SINK_LABEL_PREFIX);
        optionalOptions.add(StarRocksDataSinkOptions.SINK_CONNECT_TIMEOUT);
        optionalOptions.add(StarRocksDataSinkOptions.SINK_SOCKET_TIMEOUT);
        optionalOptions.add(StarRocksDataSinkOptions.SINK_WAIT_FOR_CONTINUE_TIMEOUT);
        optionalOptions.add(StarRocksDataSinkOptions.SINK_BATCH_MAX_SIZE);
        optionalOptions.add(StarRocksDataSinkOptions.SINK_BATCH_FLUSH_INTERVAL);
        optionalOptions.add(StarRocksDataSinkOptions.SINK_SCAN_FREQUENCY);
        optionalOptions.add(StarRocksDataSinkOptions.SINK_IO_THREAD_COUNT);
        optionalOptions.add(StarRocksDataSinkOptions.SINK_AT_LEAST_ONCE_USE_TRANSACTION_LOAD);
        optionalOptions.add(StarRocksDataSinkOptions.SINK_MULTI_TABLE_TRANSACTION_ENABLED);
        optionalOptions.add(StarRocksDataSinkOptions.SINK_MULTI_TABLE_TRANSACTION_BUFFER_SIZE);
        optionalOptions.add(StarRocksDataSinkOptions.SINK_METRIC_HISTOGRAM_WINDOW_SIZE);
        optionalOptions.add(StarRocksDataSinkOptions.TABLE_CREATE_NUM_BUCKETS);
        optionalOptions.add(StarRocksDataSinkOptions.TABLE_SCHEMA_CHANGE_TIMEOUT);
        optionalOptions.add(StarRocksDataSinkOptions.UNICODE_CHAR_MAX_BYTES);
        return optionalOptions;
    }
}
