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

import org.apache.flink.cdc.common.configuration.Configuration;
import org.apache.flink.cdc.connectors.starrocks.sink.utils.StarRocksContainer;
import org.apache.flink.cdc.connectors.starrocks.sink.utils.StarRocksSinkTestBase;
import org.apache.flink.table.api.ValidationException;

import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.testcontainers.lifecycle.Startables;

import java.sql.Connection;
import java.sql.SQLException;
import java.util.stream.Stream;

import static org.apache.flink.cdc.connectors.starrocks.sink.StarRocksDataSinkOptions.JDBC_URL;
import static org.apache.flink.cdc.connectors.starrocks.sink.StarRocksDataSinkOptions.LOAD_URL;
import static org.apache.flink.cdc.connectors.starrocks.sink.StarRocksDataSinkOptions.PASSWORD;
import static org.apache.flink.cdc.connectors.starrocks.sink.StarRocksDataSinkOptions.SINK_MULTI_TABLE_TRANSACTION_ENABLED;
import static org.apache.flink.cdc.connectors.starrocks.sink.StarRocksDataSinkOptions.USERNAME;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * IT tests for the StarRocks server version check of multi-table transaction stream load. StarRocks
 * 4.0.16 reports a failed multi-table commit as successful, so it must be rejected at pipeline
 * submission.
 */
class StarRocksMultiTableTransactionVersionCheckITCase {

    private static final String UNPATCHED_STARROCKS_IMAGE = "4.0.16";

    private static final int DEFAULT_STARTUP_TIMEOUT_SECONDS = 240;

    private static final StarRocksContainer STARROCKS_CONTAINER =
            new StarRocksContainer(UNPATCHED_STARROCKS_IMAGE);

    @BeforeAll
    public static void startContainer() throws InterruptedException {
        Startables.deepStart(Stream.of(STARROCKS_CONTAINER)).join();
        STARROCKS_CONTAINER.waitForLog(
                ".*Enjoy the journey to StarRocks blazing-fast lake-house engine!.*\\s",
                1,
                DEFAULT_STARTUP_TIMEOUT_SECONDS);
        waitForFrontend();
    }

    @AfterAll
    public static void stopContainer() {
        STARROCKS_CONTAINER.stop();
    }

    @Test
    void testUnpatchedStarRocksIsRejected() {
        Configuration config =
                new Configuration()
                        .set(LOAD_URL, STARROCKS_CONTAINER.getLoadUrl())
                        .set(JDBC_URL, STARROCKS_CONTAINER.getJdbcUrl())
                        .set(USERNAME, StarRocksContainer.STARROCKS_USERNAME)
                        .set(PASSWORD, StarRocksContainer.STARROCKS_PASSWORD)
                        .set(SINK_MULTI_TABLE_TRANSACTION_ENABLED, true);

        assertThatThrownBy(() -> StarRocksSinkTestBase.createStarRocksDataSink(config))
                .isInstanceOf(ValidationException.class)
                .hasMessageContaining("requires StarRocks server version >= 4.0.17 for 4.0.x")
                .hasMessageContaining("connected server is version '4.0.16");
    }

    private static void waitForFrontend() throws InterruptedException {
        long deadline = System.currentTimeMillis() + DEFAULT_STARTUP_TIMEOUT_SECONDS * 1000L;
        while (System.currentTimeMillis() < deadline) {
            try (Connection ignored = STARROCKS_CONTAINER.createConnection("")) {
                return;
            } catch (SQLException e) {
                Thread.sleep(1000L);
            }
        }
        throw new RuntimeException("StarRocks frontend startup timed out.");
    }
}
