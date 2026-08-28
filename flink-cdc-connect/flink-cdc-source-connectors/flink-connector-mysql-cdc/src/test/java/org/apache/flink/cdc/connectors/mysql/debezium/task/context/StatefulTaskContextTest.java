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

import org.apache.flink.cdc.connectors.mysql.debezium.dispatcher.EventDispatcherImpl;
import org.apache.flink.cdc.connectors.mysql.source.config.MySqlSourceConfig;

import com.github.shyiko.mysql.binlog.BinaryLogClient;
import io.debezium.connector.base.ChangeEventQueue;
import io.debezium.connector.mysql.MySqlConnectorConfig;
import io.debezium.connector.mysql.MySqlDatabaseSchema;
import io.debezium.connector.mysql.jdbc.MySqlConnection;
import io.debezium.pipeline.DataChangeEvent;
import io.debezium.relational.TableId;
import io.debezium.util.LoggingContext;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.time.Duration;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class StatefulTaskContextTest {

    @Test
    void testCloseDrainsQueueWhileProducerIsEnqueueing() throws Exception {
        final int totalRecords = 1000;
        ChangeEventQueue<DataChangeEvent> queue =
                new ChangeEventQueue.Builder<DataChangeEvent>()
                        .pollInterval(Duration.ofMillis(10))
                        .maxQueueSize(4)
                        .maxBatchSize(1)
                        .loggingContextSupplier(
                                () -> LoggingContext.forConnector("mysql", "test", "test"))
                        .build();

        Thread producer =
                new Thread(
                        () -> {
                            try {
                                for (int i = 0; i < totalRecords; i++) {
                                    queue.enqueue(new DataChangeEvent(null));
                                }
                            } catch (InterruptedException e) {
                                Thread.currentThread().interrupt();
                            }
                        },
                        "test-binlog-producer");
        producer.setDaemon(true);

        BinaryLogClient binaryLogClient =
                new BinaryLogClient("localhost", 3306, "user", "password") {
                    @Override
                    public void disconnect() throws IOException {
                        try {
                            producer.join();
                        } catch (InterruptedException e) {
                            Thread.currentThread().interrupt();
                        }
                    }
                };

        MySqlSourceConfig sourceConfig = mock(MySqlSourceConfig.class);
        when(sourceConfig.getMySqlConnectorConfig()).thenReturn(mock(MySqlConnectorConfig.class));
        StatefulTaskContext taskContext =
                new StatefulTaskContext(
                        sourceConfig, binaryLogClient, mock(MySqlConnection.class), queue);

        producer.start();
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
        while (queue.remainingCapacity() > 0 && System.nanoTime() < deadline) {
            Thread.sleep(1);
        }
        assertThat(queue.remainingCapacity()).isZero();

        ExecutorService closer = Executors.newSingleThreadExecutor();
        try {
            Future<?> closeFuture =
                    closer.submit(
                            () -> {
                                taskContext.close();
                                return null;
                            });
            closeFuture.get(10, TimeUnit.SECONDS);
        } finally {
            closer.shutdownNow();
        }
        assertThat(producer.isAlive()).isFalse();
    }

    @Test
    void testClosePropagatesDisconnectFailureAndCleansUpResources() throws Exception {
        ChangeEventQueue<DataChangeEvent> queue =
                new ChangeEventQueue.Builder<DataChangeEvent>()
                        .pollInterval(Duration.ofMillis(10))
                        .maxQueueSize(4)
                        .maxBatchSize(1)
                        .loggingContextSupplier(
                                () -> LoggingContext.forConnector("mysql", "test", "test"))
                        .build();
        BinaryLogClient binaryLogClient =
                new BinaryLogClient("localhost", 3306, "user", "password") {
                    @Override
                    public void disconnect() throws IOException {
                        throw new IOException("disconnect failed");
                    }
                };

        MySqlSourceConfig sourceConfig = mock(MySqlSourceConfig.class);
        when(sourceConfig.getMySqlConnectorConfig()).thenReturn(mock(MySqlConnectorConfig.class));
        MySqlConnection connection = mock(MySqlConnection.class);
        MySqlDatabaseSchema databaseSchema = mock(MySqlDatabaseSchema.class);
        EventDispatcherImpl<TableId> dispatcher = mock(EventDispatcherImpl.class);
        StatefulTaskContext taskContext =
                new StatefulTaskContext(
                        sourceConfig,
                        binaryLogClient,
                        connection,
                        queue,
                        databaseSchema,
                        dispatcher);

        assertThatThrownBy(taskContext::close)
                .isInstanceOf(IOException.class)
                .hasMessage("disconnect failed");
        verify(connection).close();
        verify(databaseSchema).close();
        verify(dispatcher).close();
    }
}
