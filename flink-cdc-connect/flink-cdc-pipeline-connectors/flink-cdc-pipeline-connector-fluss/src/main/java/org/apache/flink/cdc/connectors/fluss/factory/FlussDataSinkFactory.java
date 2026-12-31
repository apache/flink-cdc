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

package org.apache.flink.cdc.connectors.fluss.factory;

import org.apache.flink.cdc.common.configuration.ConfigOption;
import org.apache.flink.cdc.common.factories.DataSinkFactory;
import org.apache.flink.cdc.common.factories.FactoryHelper;
import org.apache.flink.cdc.common.sink.DataSink;
import org.apache.flink.cdc.connectors.fluss.sink.FlussDataSink;

import org.apache.fluss.config.ConfigOptions;
import org.apache.fluss.config.Configuration;
import org.apache.fluss.metadata.DataLakeFormat;

import java.util.Arrays;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Stream;

import static org.apache.flink.cdc.common.utils.Preconditions.checkArgument;
import static org.apache.flink.cdc.connectors.fluss.sink.FlussDataSinkOptions.BOOTSTRAP_SERVERS;
import static org.apache.flink.cdc.connectors.fluss.sink.FlussDataSinkOptions.BUCKET_KEY;
import static org.apache.flink.cdc.connectors.fluss.sink.FlussDataSinkOptions.BUCKET_NUMBER;
import static org.apache.flink.cdc.connectors.fluss.sink.FlussDataSinkOptions.CLIENT_PROPERTIES_PREFIX;
import static org.apache.flink.cdc.connectors.fluss.sink.FlussDataSinkOptions.DEFAULT_BUCKET_NUMBER;
import static org.apache.flink.cdc.connectors.fluss.sink.FlussDataSinkOptions.SECONDARY_INDEX_PREFIX;
import static org.apache.flink.cdc.connectors.fluss.sink.FlussDataSinkOptions.SINK_PARTITIONING_STRATEGY;
import static org.apache.flink.cdc.connectors.fluss.sink.FlussDataSinkOptions.TABLE_PROPERTIES_PREFIX;
import static org.apache.flink.cdc.connectors.fluss.utils.FlussConfigUtils.parseBucketKeys;
import static org.apache.flink.cdc.connectors.fluss.utils.FlussConfigUtils.parseBucketNumber;

/** Factory for creating configured instances of {@link FlussDataSink}. */
public class FlussDataSinkFactory implements DataSinkFactory {
    public static final String IDENTIFIER = "fluss";

    private static final String PROPERTIES_PREFIX = "properties.";
    private static final String[] TABLE_PROPERTIES_PREFIXES =
            Stream.concat(
                            Stream.of(TABLE_PROPERTIES_PREFIX),
                            Arrays.stream(DataLakeFormat.values())
                                    .map(format -> PROPERTIES_PREFIX + format + "."))
                    .toArray(String[]::new);

    @Override
    public DataSink createDataSink(Context context) {
        FactoryHelper.createFactoryHelper(this, context)
                .validateExcept(
                        Stream.concat(
                                        Stream.of(CLIENT_PROPERTIES_PREFIX, SECONDARY_INDEX_PREFIX),
                                        Arrays.stream(TABLE_PROPERTIES_PREFIXES))
                                .toArray(String[]::new));
        org.apache.flink.cdc.common.configuration.Configuration factoryConfiguration =
                context.getFactoryConfiguration();

        Map<String, String> options = factoryConfiguration.toMap();
        Configuration flussClientConfig = toFlussClientConfig(options);
        Map<String, String> tableProperties = toFlussTableOptions(options);
        Map<String, List<String>> bucketKeysMap =
                parseBucketKeys(factoryConfiguration.get(BUCKET_KEY));
        Map<String, Integer> bucketNumMap =
                parseBucketNumber(factoryConfiguration.get(BUCKET_NUMBER));
        Integer defaultBucketNum = factoryConfiguration.get(DEFAULT_BUCKET_NUMBER);
        if (defaultBucketNum != null) {
            checkArgument(
                    defaultBucketNum > 0,
                    "Option '%s' must be positive.",
                    DEFAULT_BUCKET_NUMBER.key());
            tableProperties.put(BUCKET_NUMBER.key(), defaultBucketNum.toString());
        }
        return new FlussDataSink(
                flussClientConfig,
                tableProperties,
                bucketKeysMap,
                bucketNumMap,
                factoryConfiguration.get(SINK_PARTITIONING_STRATEGY));
    }

    @Override
    public String identifier() {
        return IDENTIFIER;
    }

    @Override
    public Set<ConfigOption<?>> requiredOptions() {
        Set<ConfigOption<?>> options = new HashSet<>();
        options.add(BOOTSTRAP_SERVERS);
        return options;
    }

    @Override
    public Set<ConfigOption<?>> optionalOptions() {
        Set<ConfigOption<?>> options = new HashSet<>();
        options.add(BUCKET_KEY);
        options.add(BUCKET_NUMBER);
        options.add(DEFAULT_BUCKET_NUMBER);
        options.add(SINK_PARTITIONING_STRATEGY);
        return options;
    }

    private static Configuration toFlussClientConfig(Map<String, String> tableOptions) {
        Configuration flussConfig = new Configuration();
        flussConfig.setString(
                ConfigOptions.BOOTSTRAP_SERVERS.key(), tableOptions.get(BOOTSTRAP_SERVERS.key()));

        // forward all client configs
        tableOptions.forEach(
                (key, value) -> {
                    if (key.startsWith(CLIENT_PROPERTIES_PREFIX)) {
                        flussConfig.setString(key.substring(PROPERTIES_PREFIX.length()), value);
                    }
                });
        return flussConfig;
    }

    private static Map<String, String> toFlussTableOptions(Map<String, String> tableOptions) {
        Map<String, String> flussTableConfig = new HashMap<>();
        // Forward Fluss and data lake table properties without validating individual options.
        tableOptions.forEach(
                (key, value) -> {
                    if (key.startsWith(SECONDARY_INDEX_PREFIX)) {
                        flussTableConfig.put(key, value);
                    } else if (Arrays.stream(TABLE_PROPERTIES_PREFIXES).anyMatch(key::startsWith)) {
                        flussTableConfig.put(key.substring(PROPERTIES_PREFIX.length()), value);
                    }
                });
        return flussTableConfig;
    }
}
