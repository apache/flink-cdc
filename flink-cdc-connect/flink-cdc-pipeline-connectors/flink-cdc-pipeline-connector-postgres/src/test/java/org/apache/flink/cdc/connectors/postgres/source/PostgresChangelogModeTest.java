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

package org.apache.flink.cdc.connectors.postgres.source;

import org.apache.flink.cdc.common.configuration.Configuration;
import org.apache.flink.cdc.common.factories.FactoryHelper;
import org.apache.flink.cdc.connectors.postgres.factory.PostgresDataSourceFactory;
import org.apache.flink.cdc.debezium.table.DebeziumChangelogMode;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import java.util.HashMap;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Tests for the PostgreSQL pipeline changelog option. */
class PostgresChangelogModeTest {

    @ParameterizedTest
    @CsvSource({"all,ALL", "upsert,UPSERT", "UPSERT,UPSERT"})
    void testParsesChangelogMode(String value, DebeziumChangelogMode expected) {
        Map<String, String> options = options();
        options.put("changelog-mode", value);
        assertThat(Configuration.fromMap(options).get(PostgresDataSourceOptions.CHANGELOG_MODE))
                .isEqualTo(expected);
        assertThat(new PostgresDataSourceFactory().optionalOptions())
                .contains(PostgresDataSourceOptions.CHANGELOG_MODE);
    }

    @Test
    void testDeletePlaceholderOptionDefaultsToDisabled() {
        assertThat(
                        new Configuration()
                                .get(
                                        PostgresDataSourceOptions
                                                .SCAN_DELETE_NON_KEY_NULL_AS_DEFAULT_ENABLED))
                .isFalse();
        assertThat(new PostgresDataSourceFactory().optionalOptions())
                .contains(PostgresDataSourceOptions.SCAN_DELETE_NON_KEY_NULL_AS_DEFAULT_ENABLED);
    }

    @Test
    void testDeletePlaceholderRequiresUpsertBeforeConnecting() {
        Map<String, String> options = options();
        options.put("scan.delete.non-key-null-as-default.enabled", "true");
        assertThatThrownBy(
                        () ->
                                new PostgresDataSourceFactory()
                                        .createDataSource(
                                                new FactoryHelper.DefaultContext(
                                                        Configuration.fromMap(options),
                                                        new Configuration(),
                                                        getClass().getClassLoader())))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContainingAll(
                        "scan.delete.non-key-null-as-default.enabled", "changelog-mode='upsert'");
    }

    @Test
    void testDefaultIsAll() {
        assertThat(new Configuration().get(PostgresDataSourceOptions.CHANGELOG_MODE))
                .isEqualTo(DebeziumChangelogMode.ALL);
    }

    @Test
    void testInvalidModeFailsBeforeConnecting() {
        Map<String, String> options = options();
        options.put("changelog-mode", "retract");
        assertThatThrownBy(
                        () ->
                                new PostgresDataSourceFactory()
                                        .createDataSource(
                                                new FactoryHelper.DefaultContext(
                                                        Configuration.fromMap(options),
                                                        new Configuration(),
                                                        getClass().getClassLoader())))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("changelog-mode");
    }

    private static Map<String, String> options() {
        Map<String, String> options = new HashMap<>();
        options.put("hostname", "localhost");
        options.put("username", "user");
        options.put("password", "password");
        options.put("tables", "db.public.orders");
        options.put("slot.name", "test_slot");
        return options;
    }
}
