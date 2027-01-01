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

import org.apache.flink.cdc.connectors.starrocks.sink.utils.StarRocksContainer;

import com.starrocks.connector.flink.catalog.StarRocksColumn;
import org.junit.jupiter.api.Test;

import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

/** Integration tests for batched column modifications against StarRocks. */
class StarRocksEnrichedCatalogITCase {

    @Test
    void testReplayAndBatchOnStarRocks33() throws SQLException {
        assertReplayAndBatchImmediatelyVisible("3.3.2");
    }

    @Test
    void testReplayAndBatchOnStarRocks35() throws SQLException {
        assertReplayAndBatchImmediatelyVisible("3.5.10");
    }

    private void assertReplayAndBatchImmediatelyVisible(String version) throws SQLException {
        try (StarRocksContainer server = new StarRocksContainer(version)) {
            if ("3.3.2".equals(version)) {
                // The 3.3 image configures an 8 GiB FE heap even on smaller Docker hosts.
                server.withEnv("_JAVA_OPTIONS", "-Xmx768m");
            }
            server.start();
            AtomicInteger submissions = new AtomicInteger();
            StarRocksEnrichedCatalog catalog =
                    new StarRocksEnrichedCatalog(
                            server.getJdbcUrl(), server.getUsername(), server.getPassword()) {
                        @Override
                        void executeUpdateStatement(String sql) {
                            submissions.incrementAndGet();
                            super.executeUpdateStatement(sql);
                        }
                    };
            await().atMost(Duration.ofMinutes(2))
                    .ignoreExceptions()
                    .until(() -> backendReady(catalog));

            try (Connection connection = catalog.getConnection();
                    Statement statement = connection.createStatement()) {
                statement.executeUpdate("CREATE DATABASE cdc_catalog");
                statement.executeUpdate(
                        "CREATE TABLE cdc_catalog.test_alter (id INT NOT NULL, flag BOOLEAN NULL, "
                                + "tiny TINYINT NULL, small SMALLINT NULL, ratio FLOAT NULL, "
                                + "business_date DATE NULL, event_time DATETIME NULL, code CHAR(8) NULL, "
                                + "amount DECIMAL(12,2) NULL, large_amount DECIMAL(30,8) NULL, "
                                + "payload VARBINARY(32) NULL, "
                                + "default_payload VARBINARY NULL, "
                                + "c1 VARCHAR(20) NULL DEFAULT \"\" COMMENT \"note\", "
                                + "c2 VARCHAR(20) NULL) DUPLICATE KEY (id) DISTRIBUTED BY HASH (id) "
                                + "BUCKETS 1 PROPERTIES (\"replication_num\" = \"1\")");

                StarRocksColumn id =
                        new StarRocksColumn.Builder()
                                .setColumnName("id")
                                .setDataType("INT")
                                .setNullable(false)
                                .build();
                StarRocksColumn flag =
                        new StarRocksColumn.Builder()
                                .setColumnName("flag")
                                .setDataType("BOOLEAN")
                                .build();
                StarRocksColumn amount =
                        new StarRocksColumn.Builder()
                                .setColumnName("amount")
                                .setDataType("DECIMAL")
                                .setColumnSize(12)
                                .setDecimalDigits(2)
                                .build();
                StarRocksColumn payload =
                        new StarRocksColumn.Builder()
                                .setColumnName("payload")
                                .setDataType("VARBINARY")
                                .setColumnSize(32)
                                .build();
                StarRocksColumn defaultPayload =
                        new StarRocksColumn.Builder()
                                .setColumnName("default_payload")
                                .setDataType("VARBINARY")
                                .build();
                catalog.alterColumnTypes(
                        "cdc_catalog",
                        "test_alter",
                        List.of(
                                id,
                                flag,
                                nullableColumn("tiny", "TINYINT").build(),
                                nullableColumn("small", "SMALLINT").build(),
                                nullableColumn("ratio", "FLOAT").build(),
                                nullableColumn("business_date", "DATE").build(),
                                nullableColumn("event_time", "DATETIME").build(),
                                nullableColumn("code", "CHAR").setColumnSize(8).build(),
                                amount,
                                nullableColumn("large_amount", "DECIMAL")
                                        .setColumnSize(30)
                                        .setDecimalDigits(8)
                                        .build(),
                                payload,
                                defaultPayload,
                                varchar("c1", 20),
                                varchar("c2", 20)),
                        60L);
                assertThat(submissions).hasValue(0);

                List<StarRocksColumn> widened =
                        List.of(
                                varchar("c1", 40),
                                varchar("c2", 40),
                                nullableColumn("default_payload", "VARBINARY")
                                        .setColumnSize(32)
                                        .build());
                catalog.alterColumnTypes("cdc_catalog", "test_alter", widened, 60L);
                assertThat(queryColumnDefinitions(statement))
                        .containsExactly(
                                "c1:varchar(40)::note",
                                "c2:varchar(40):null:",
                                "default_payload:varbinary:null:");
                assertThat(submissions).hasValue(1);

                catalog.alterColumnTypes("cdc_catalog", "test_alter", widened, 60L);
                assertThat(submissions).hasValue(1);
            }
        }
    }

    private static boolean backendReady(StarRocksEnrichedCatalog catalog) throws SQLException {
        try (Connection connection = catalog.getConnection();
                Statement statement = connection.createStatement()) {
            // The first heartbeat can arrive before the first disk report.
            try (ResultSet rows = statement.executeQuery("SHOW BACKENDS")) {
                if (!rows.next()
                        || !"true".equalsIgnoreCase(rows.getString("Alive"))
                        || rows.getString("TotalCapacity").startsWith("0")) {
                    return false;
                }
            }
            // Metadata queries also require the backend to accept queries.
            try (ResultSet rows =
                    statement.executeQuery(
                            "SELECT COLUMN_NAME FROM information_schema.COLUMNS "
                                    + "WHERE TABLE_SCHEMA = 'information_schema' LIMIT 1")) {
                return rows.next();
            }
        }
    }

    private static List<String> queryColumnDefinitions(Statement statement) throws SQLException {
        List<String> definitions = new ArrayList<>();
        try (ResultSet rows =
                statement.executeQuery(
                        "SELECT COLUMN_NAME, COLUMN_TYPE, COLUMN_DEFAULT, COLUMN_COMMENT "
                                + "FROM information_schema.COLUMNS WHERE TABLE_SCHEMA = 'cdc_catalog' "
                                + "AND TABLE_NAME = 'test_alter' AND COLUMN_NAME IN ('c1','c2','default_payload') "
                                + "ORDER BY COLUMN_NAME")) {
            while (rows.next()) {
                definitions.add(
                        rows.getString("COLUMN_NAME")
                                + ":"
                                + rows.getString("COLUMN_TYPE")
                                + ":"
                                + rows.getString("COLUMN_DEFAULT")
                                + ":"
                                + rows.getString("COLUMN_COMMENT"));
            }
        }
        return definitions;
    }

    private static StarRocksColumn varchar(String name, int length) {
        return nullableColumn(name, "VARCHAR").setColumnSize(length).build();
    }

    private static StarRocksColumn.Builder nullableColumn(String name, String type) {
        return new StarRocksColumn.Builder()
                .setColumnName(name)
                .setDataType(type)
                .setNullable(true);
    }
}
