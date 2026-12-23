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

package org.apache.flink.cdc.debezium.table;

import java.util.Map;
import java.util.Properties;

/** Option utils for Debezium options. */
public class DebeziumOptions {
    public static final String DEBEZIUM_OPTIONS_PREFIX = "debezium.";

    private static final String LEGACY_COLUMN_BLACKLIST = "column.blacklist";
    private static final String COLUMN_EXCLUDE_LIST = "column.exclude.list";
    private static final String LEGACY_SANITIZE_FIELD_NAMES = "sanitize.field.names";
    private static final String FIELD_NAME_ADJUSTMENT_MODE = "field.name.adjustment.mode";

    public static Properties getDebeziumProperties(Map<String, String> properties) {
        final Properties debeziumProperties = new Properties();

        if (hasDebeziumProperties(properties)) {
            properties.keySet().stream()
                    .filter(key -> key.startsWith(DEBEZIUM_OPTIONS_PREFIX))
                    .forEach(
                            key -> {
                                final String value = properties.get(key);
                                final String subKey =
                                        key.substring((DEBEZIUM_OPTIONS_PREFIX).length());
                                debeziumProperties.put(subKey, value);
                            });
        }
        if (properties.containsKey("table.include.list")
                || properties.containsKey("table.exclude.list")) {
            throw new IllegalArgumentException(
                    "table.include.list and table.exclude.list are not supported to set manually, please remove these options.");
        }
        return translateLegacyProperties(debeziumProperties);
    }

    /**
     * Translates Debezium 1.x options that were renamed or removed in Debezium 2.x, preserving the
     * previous behavior for existing Flink CDC configurations. Explicit newer options take
     * precedence over the translated legacy ones.
     */
    public static Properties translateLegacyProperties(Properties properties) {
        Properties translated = new Properties();
        if (properties != null) {
            translated.putAll(properties);
        }

        translateLegacyColumnBlacklist(translated);
        translateLegacySanitizeFieldNames(translated);
        return translated;
    }

    private static void translateLegacyColumnBlacklist(Properties properties) {
        String legacyValue = properties.getProperty(LEGACY_COLUMN_BLACKLIST);
        if (legacyValue != null) {
            if (!properties.containsKey(COLUMN_EXCLUDE_LIST)) {
                properties.setProperty(COLUMN_EXCLUDE_LIST, legacyValue);
            }
            properties.remove(LEGACY_COLUMN_BLACKLIST);
        }
    }

    private static void translateLegacySanitizeFieldNames(Properties properties) {
        String legacyValue = properties.getProperty(LEGACY_SANITIZE_FIELD_NAMES);
        if (legacyValue != null) {
            if (Boolean.parseBoolean(legacyValue)
                    && !properties.containsKey(FIELD_NAME_ADJUSTMENT_MODE)) {
                properties.setProperty(FIELD_NAME_ADJUSTMENT_MODE, "avro");
            }
            properties.remove(LEGACY_SANITIZE_FIELD_NAMES);
        }
    }

    /**
     * Decides if the table options contains Debezium client properties that start with prefix
     * 'debezium'.
     */
    private static boolean hasDebeziumProperties(Map<String, String> debeziumOptions) {
        return debeziumOptions.keySet().stream()
                .anyMatch(k -> k.startsWith(DEBEZIUM_OPTIONS_PREFIX));
    }
}
