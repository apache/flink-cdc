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

package org.apache.flink.cdc.connectors.gbase8c.table;

import org.apache.flink.cdc.connectors.base.options.StartupOptions;
import org.apache.flink.cdc.connectors.gbase8c.source.config.Gbase8cSourceOptions;
import org.apache.flink.cdc.debezium.table.DebeziumChangelogMode;
import org.apache.flink.table.api.DataTypes;
import org.apache.flink.table.catalog.Column;
import org.apache.flink.table.catalog.ResolvedSchema;
import org.apache.flink.table.connector.ChangelogMode;
import org.apache.flink.types.RowKind;

import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.Arrays;
import java.util.Collections;
import java.util.Properties;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class Gbase8cTableSourceTest {

    private static final ResolvedSchema SCHEMA =
            new ResolvedSchema(
                    Arrays.asList(
                            Column.physical("id", DataTypes.INT().notNull()),
                            Column.physical("name", DataTypes.STRING())),
                    Collections.emptyList(),
                    null);

    @Test
    void testChangelogMode() {
        Gbase8cTableSource source = createTableSource();

        ChangelogMode changelogMode = source.getChangelogMode();
        assertThat(changelogMode.getContainedKinds())
                .containsExactlyInAnyOrder(
                        RowKind.INSERT,
                        RowKind.UPDATE_BEFORE,
                        RowKind.UPDATE_AFTER,
                        RowKind.DELETE);
    }

    @Test
    void testMetadata() {
        Gbase8cTableSource source = createTableSource();

        assertThat(source.listReadableMetadata())
                .containsKeys("table_name", "schema_name", "database_name", "op_ts", "row_kind");
    }

    @Test
    void testCopy() {
        Gbase8cTableSource source = createTableSource();

        assertThat(source.copy()).isEqualTo(source).hasSameHashCodeAs(source);
    }

    @Test
    void testSummaryString() {
        assertThat(createTableSource().asSummaryString()).isEqualTo("GBase8c-CDC");
    }

    @Test
    void testEqualityIncludesLsnCommitCheckpointsDelay() {
        assertThat(createTableSource()).isNotEqualTo(createTableSource(4));
    }

    @Test
    void testNullSlotNameIsRejected() {
        assertThatThrownBy(
                        () ->
                                new Gbase8cTableSource(
                                        SCHEMA,
                                        5432,
                                        "localhost",
                                        "test_db",
                                        "public",
                                        "orders",
                                        "user",
                                        "password",
                                        "decoderbufs",
                                        null,
                                        DebeziumChangelogMode.ALL,
                                        new Properties(),
                                        false,
                                        8096,
                                        1024,
                                        1024,
                                        Duration.ofSeconds(30),
                                        3,
                                        30,
                                        1.0,
                                        0.0,
                                        Duration.ofSeconds(30),
                                        StartupOptions.initial(),
                                        null,
                                        true,
                                        false,
                                        false,
                                        3,
                                        false,
                                        false,
                                        false,
                                        false,
                                        Gbase8cSourceOptions.SCAN_RATE_LIMIT_RECORDS_PER_SECOND
                                                .defaultValue()))
                .isInstanceOf(NullPointerException.class);
    }

    private Gbase8cTableSource createTableSource() {
        return createTableSource(3);
    }

    private Gbase8cTableSource createTableSource(int lsnCommitCheckpointsDelay) {
        return new Gbase8cTableSource(
                SCHEMA,
                5432,
                "localhost",
                "test_db",
                "public",
                "orders",
                "user",
                "password",
                "decoderbufs",
                "flink",
                DebeziumChangelogMode.ALL,
                new Properties(),
                false,
                8096,
                1024,
                1024,
                Duration.ofSeconds(30),
                3,
                30,
                1.0,
                0.0,
                Duration.ofSeconds(30),
                StartupOptions.initial(),
                null,
                true,
                false,
                false,
                lsnCommitCheckpointsDelay,
                false,
                false,
                false,
                false,
                Gbase8cSourceOptions.SCAN_RATE_LIMIT_RECORDS_PER_SECOND.defaultValue());
    }
}
