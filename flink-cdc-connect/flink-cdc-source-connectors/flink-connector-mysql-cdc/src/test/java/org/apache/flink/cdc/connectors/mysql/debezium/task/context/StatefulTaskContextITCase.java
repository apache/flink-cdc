/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *      http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.flink.cdc.connectors.mysql.debezium.task.context;

import org.apache.flink.cdc.connectors.mysql.debezium.DebeziumUtils;
import org.apache.flink.cdc.connectors.mysql.debezium.reader.BinlogSplitReader;
import org.apache.flink.cdc.connectors.mysql.source.MySqlSourceTestBase;
import org.apache.flink.cdc.connectors.mysql.source.assigners.MySqlBinlogSplitAssigner;
import org.apache.flink.cdc.connectors.mysql.source.config.MySqlSourceConfig;
import org.apache.flink.cdc.connectors.mysql.source.config.MySqlSourceConfigFactory;
import org.apache.flink.cdc.connectors.mysql.source.split.MySqlBinlogSplit;
import org.apache.flink.cdc.connectors.mysql.source.utils.TableDiscoveryUtils;
import org.apache.flink.cdc.connectors.mysql.table.StartupOptions;
import org.apache.flink.cdc.connectors.mysql.testutils.UniqueDatabase;

import com.github.shyiko.mysql.binlog.BinaryLogClient;
import io.debezium.connector.base.ChangeEventQueue;
import io.debezium.connector.mysql.MySqlPartition;
import io.debezium.connector.mysql.jdbc.MySqlConnection;
import io.debezium.pipeline.DataChangeEvent;
import io.debezium.relational.TableId;
import io.debezium.relational.history.TableChanges;
import org.apache.kafka.connect.errors.ConnectException;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

import java.sql.Connection;
import java.sql.Statement;
import java.util.Map;
import java.util.Properties;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;

class StatefulTaskContextITCase extends MySqlSourceTestBase {

    private static final String TEST_USER = "mysqluser";
    private static final String TEST_PASSWORD = "mysqlpw";
    private static final long CLOSE_TIMEOUT_SECONDS = 15L;
    private static final int ROWS_TO_INSERT = 3000;

    private final UniqueDatabase customerDatabase =
            new UniqueDatabase(MYSQL_CONTAINER, "customer", TEST_USER, TEST_PASSWORD);

    @AfterEach
    void after() {
        customerDatabase.dropDatabase();
    }

    @Test
    void testCloseDoesNotDeadlockWhenQueueFullWithFastWrites() throws Exception {
        customerDatabase.createAndInitialize();
        Properties dbzProps = new Properties();
        dbzProps.setProperty("max.queue.size", "4");
        dbzProps.setProperty("max.batch.size", "1");
        dbzProps.setProperty("poll.interval.ms", "100");

        MySqlSourceConfig sourceConfig =
                new MySqlSourceConfigFactory()
                        .databaseList(customerDatabase.getDatabaseName())
                        .tableList(customerDatabase.getDatabaseName() + ".customers")
                        .hostname(MYSQL_CONTAINER.getHost())
                        .port(MYSQL_CONTAINER.getDatabasePort())
                        .username(TEST_USER)
                        .password(TEST_PASSWORD)
                        .serverId("5401-5404")
                        .splitSize(4)
                        .fetchSize(2)
                        .startupOptions(StartupOptions.latest())
                        .debeziumProperties(dbzProps)
                        .createConfig(0);

        BinaryLogClient binaryLogClient =
                DebeziumUtils.createBinaryClient(sourceConfig.getDbzConfiguration());
        MySqlConnection mySqlConnection = DebeziumUtils.createMySqlConnection(sourceConfig);
        StatefulTaskContext statefulTaskContext =
                new StatefulTaskContext(sourceConfig, binaryLogClient, mySqlConnection);
        BinlogSplitReader reader = new BinlogSplitReader(statefulTaskContext, 0);

        ExecutorService closeExecutor = Executors.newSingleThreadExecutor();
        try {
            reader.submitSplit(createBinlogSplit(sourceConfig));
            insertRows();
            ChangeEventQueue<DataChangeEvent> queue = statefulTaskContext.getQueue();
            waitUntilQueueFull(queue);
            // Give the binlog client listener thread time to block in enqueue().
            Thread.sleep(200L);

            Future<?> closeFuture =
                    closeExecutor.submit(
                            () -> {
                                reader.close();
                                return null;
                            });
            try {
                closeFuture.get(CLOSE_TIMEOUT_SECONDS, TimeUnit.SECONDS);
            } finally {
                if (!closeFuture.isDone()) {
                    unblockProducer(queue, closeFuture);
                }
            }
            assertThat(reader.getExecutorService().awaitTermination(10L, TimeUnit.SECONDS))
                    .isTrue();
            assertThat(reader.getExecutorService().isTerminated()).isTrue();
        } finally {
            closeExecutor.shutdownNow();
        }
    }

    private MySqlBinlogSplit createBinlogSplit(MySqlSourceConfig sourceConfig) throws Exception {
        MySqlBinlogSplitAssigner assigner = new MySqlBinlogSplitAssigner(sourceConfig);
        assigner.open();
        try (MySqlConnection jdbc = DebeziumUtils.createMySqlConnection(sourceConfig)) {
            Map<TableId, TableChanges.TableChange> tableSchemas =
                    TableDiscoveryUtils.discoverSchemaForCapturedTables(
                            new MySqlPartition(
                                    sourceConfig.getMySqlConnectorConfig().getLogicalName(),
                                    sourceConfig
                                            .getMySqlConnectorConfig()
                                            .getConfig()
                                            .getString(
                                                    io.debezium.relational
                                                            .RelationalDatabaseConnectorConfig
                                                            .DATABASE_NAME)),
                            sourceConfig,
                            jdbc);
            return MySqlBinlogSplit.fillTableSchemas(
                    assigner.getNext().get().asBinlogSplit(), tableSchemas);
        }
    }

    private void insertRows() throws Exception {
        StringBuilder sql =
                new StringBuilder(
                        "INSERT INTO "
                                + customerDatabase.qualifiedTableName("customers")
                                + " (id, name, address, phone_number) VALUES ");
        for (int i = 0; i < ROWS_TO_INSERT; i++) {
            if (i > 0) {
                sql.append(',');
            }
            sql.append("(")
                    .append(10000 + i)
                    .append(",'user_")
                    .append(i)
                    .append("','Shanghai','123567891234')");
        }
        try (Connection connection = customerDatabase.getJdbcConnection();
                Statement statement = connection.createStatement()) {
            statement.executeUpdate(sql.toString());
        }
    }

    private void waitUntilQueueFull(ChangeEventQueue<DataChangeEvent> queue)
            throws InterruptedException {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(30L);
        while (queue.remainingCapacity() > 0 && System.nanoTime() < deadline) {
            Thread.sleep(10L);
        }
        assertThat(queue.remainingCapacity()).isZero();
    }

    private void unblockProducer(ChangeEventQueue<DataChangeEvent> queue, Future<?> closeFuture) {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10L);
        while (!closeFuture.isDone() && System.nanoTime() < deadline) {
            try {
                queue.poll();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return;
            } catch (ConnectException e) {
                // Ignore producer failures while unblocking a stuck close.
            }
        }
    }
}
