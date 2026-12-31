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

package org.apache.flink.cdc.connectors.fluss.utils;

import org.apache.fluss.metadata.IndexType;
import org.apache.fluss.metadata.IndexVisibility;
import org.apache.fluss.metadata.Schema;

import javax.annotation.Nullable;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;
import java.util.function.Function;

import static org.apache.flink.cdc.common.utils.Preconditions.checkArgument;
import static org.apache.flink.cdc.connectors.fluss.sink.FlussDataSinkOptions.BUCKET_KEY;
import static org.apache.flink.cdc.connectors.fluss.sink.FlussDataSinkOptions.BUCKET_NUMBER;
import static org.apache.flink.cdc.connectors.fluss.sink.FlussDataSinkOptions.SECONDARY_INDEX_PREFIX;

/** Parses Fluss sink and table options. */
public class FlussConfigUtils {
    private static final Set<String> INDEX_FIELDS =
            Set.of("columns", "visibility", BUCKET_NUMBER.key());

    public static Map<String, List<String>> parseBucketKeys(@Nullable String rawValue) {
        return parseTableMappings(
                rawValue, "bucket key", value -> parseColumnNames(BUCKET_KEY.key(), value));
    }

    public static Map<String, Integer> parseBucketNumber(@Nullable String rawValue) {
        return parseTableMappings(
                rawValue, "bucket number", value -> parseBucketCount(BUCKET_NUMBER.key(), value));
    }

    private static <T> Map<String, T> parseTableMappings(
            @Nullable String rawValue, String label, Function<String, T> parser) {
        Map<String, T> result = new HashMap<>();
        if (rawValue == null) {
            return result;
        }
        for (String mapping : rawValue.split(";")) {
            if (mapping.trim().isEmpty()) {
                continue;
            }
            String[] parts = mapping.split(":", 2);
            checkArgument(parts.length == 2, "Invalid %s configuration: %s", label, rawValue);
            try {
                result.put(parts[0].trim(), parser.apply(parts[1].trim()));
            } catch (IllegalArgumentException e) {
                throw new IllegalArgumentException(
                        "Invalid " + label + " configuration: " + rawValue, e);
            }
        }
        return result;
    }

    static List<String> parseColumnNames(String key, @Nullable String value) {
        String error = "Expected a non-empty list of column names for '%s'.";
        checkArgument(value != null, error, key);
        List<String> columns = new ArrayList<>();
        for (String column : value.split(",", -1)) {
            String name = column.trim();
            checkArgument(!name.isEmpty(), error, key);
            columns.add(name);
        }
        return columns;
    }

    @Nullable
    static Integer parseBucketCount(String key, @Nullable String value) {
        if (value == null) {
            return null;
        }
        try {
            int count = Integer.parseInt(value.trim());
            checkArgument(count > 0, "Option '%s' must be positive.", key);
            return count;
        } catch (NumberFormatException e) {
            throw new IllegalArgumentException("Expected an integer for '" + key + "'.", e);
        }
    }

    /** Fluss SQL orders indexes by name and preserves the declared column order. */
    static void extractSecondaryIndexes(Map<String, String> options, Schema.Builder builder) {
        Set<String> names = new TreeSet<>();
        for (String key : options.keySet()) {
            if (key.startsWith(SECONDARY_INDEX_PREFIX)) {
                String[] parts = key.split("\\.", 3);
                checkArgument(
                        parts.length == 3 && !parts[1].isEmpty() && INDEX_FIELDS.contains(parts[2]),
                        "Invalid secondary index option '%s'. Expected columns, visibility or bucket.num.",
                        key);
                names.add(parts[1]);
            }
        }
        for (String name : names) {
            String prefix = SECONDARY_INDEX_PREFIX + name + ".";
            String columns = prefix + "columns";
            String buckets = prefix + BUCKET_NUMBER.key();
            builder.index(
                    name,
                    IndexType.SECONDARY,
                    parseColumnNames(columns, options.remove(columns)),
                    parseVisibility(prefix, options.remove(prefix + "visibility")),
                    parseBucketCount(buckets, options.remove(buckets)));
        }
    }

    private static IndexVisibility parseVisibility(String prefix, @Nullable String value) {
        try {
            return value == null
                    ? IndexVisibility.SYNC
                    : IndexVisibility.valueOf(value.trim().toUpperCase(Locale.ROOT));
        } catch (IllegalArgumentException e) {
            throw new IllegalArgumentException(
                    "Expected sync or async for '" + prefix + "visibility'.", e);
        }
    }

    private FlussConfigUtils() {}
}
