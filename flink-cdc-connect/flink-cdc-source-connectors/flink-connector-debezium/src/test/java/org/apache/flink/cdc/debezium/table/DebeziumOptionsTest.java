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

import org.junit.jupiter.api.Test;

import java.util.HashMap;
import java.util.Map;
import java.util.Properties;

import static org.assertj.core.api.Assertions.assertThat;

class DebeziumOptionsTest {

    @Test
    void testTranslatesLegacyColumnBlacklist() {
        Properties properties =
                DebeziumOptions.getDebeziumProperties(
                        options("debezium.column.blacklist", "inventory\\.orders\\.secret"));

        assertThat(properties.getProperty("column.exclude.list"))
                .isEqualTo("inventory\\.orders\\.secret");
        assertThat(properties).doesNotContainKey("column.blacklist");
    }

    @Test
    void testModernColumnExcludeListTakesPrecedence() {
        Map<String, String> options = new HashMap<>();
        options.put("debezium.column.blacklist", "legacy");
        options.put("debezium.column.exclude.list", "modern");
        Properties properties = DebeziumOptions.getDebeziumProperties(options);

        assertThat(properties.getProperty("column.exclude.list")).isEqualTo("modern");
        assertThat(properties).doesNotContainKey("column.blacklist");
    }

    @Test
    void testTranslatesLegacySanitizeFieldNames() {
        Properties properties =
                DebeziumOptions.getDebeziumProperties(
                        options("debezium.sanitize.field.names", "true"));

        assertThat(properties.getProperty("field.name.adjustment.mode")).isEqualTo("avro");
        assertThat(properties).doesNotContainKey("sanitize.field.names");
    }

    @Test
    void testModernFieldNameAdjustmentModeTakesPrecedence() {
        Map<String, String> options = new HashMap<>();
        options.put("debezium.sanitize.field.names", "true");
        options.put("debezium.field.name.adjustment.mode", "avro_unicode");
        Properties properties = DebeziumOptions.getDebeziumProperties(options);

        assertThat(properties.getProperty("field.name.adjustment.mode")).isEqualTo("avro_unicode");
        assertThat(properties).doesNotContainKey("sanitize.field.names");
    }

    private static Map<String, String> options(String key, String value) {
        Map<String, String> options = new HashMap<>();
        options.put(key, value);
        return options;
    }
}
