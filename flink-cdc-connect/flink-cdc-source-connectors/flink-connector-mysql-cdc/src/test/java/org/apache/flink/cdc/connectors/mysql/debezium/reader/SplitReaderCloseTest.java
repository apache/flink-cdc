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

package org.apache.flink.cdc.connectors.mysql.debezium.reader;

import org.apache.flink.cdc.connectors.mysql.debezium.task.context.StatefulTaskContext;
import org.apache.flink.cdc.connectors.mysql.source.config.MySqlSourceConfig;

import org.junit.jupiter.api.Test;

import java.io.IOException;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

class SplitReaderCloseTest {

    @Test
    void testBinlogSplitReaderShutsDownExecutorWhenContextCloseThrows() throws Exception {
        StatefulTaskContext context = mockContextThrowing(new IOException("close failed"));

        BinlogSplitReader reader = new BinlogSplitReader(context, 0);
        reader.close();

        assertThat(reader.getExecutorService().isShutdown()).isTrue();
    }

    @Test
    void testBinlogSplitReaderRestoresInterruptWhenContextCloseIsInterrupted() throws Exception {
        StatefulTaskContext context =
                mockContextThrowing(new InterruptedException("close interrupted"));

        BinlogSplitReader reader = new BinlogSplitReader(context, 0);
        try {
            reader.close();

            assertThat(Thread.currentThread().isInterrupted()).isTrue();
            assertThat(reader.getExecutorService().isShutdown()).isTrue();
        } finally {
            Thread.interrupted();
        }
    }

    @Test
    void testSnapshotSplitReaderShutsDownExecutorWhenContextCloseThrows() throws Exception {
        StatefulTaskContext context = mockContextThrowing(new IOException("close failed"));

        SnapshotSplitReader reader = new SnapshotSplitReader(context, 0);
        reader.close();

        assertThat(reader.getExecutorService().isShutdown()).isTrue();
    }

    @Test
    void testSnapshotSplitReaderRestoresInterruptWhenContextCloseIsInterrupted() throws Exception {
        StatefulTaskContext context =
                mockContextThrowing(new InterruptedException("close interrupted"));

        SnapshotSplitReader reader = new SnapshotSplitReader(context, 0);
        try {
            reader.close();

            assertThat(Thread.currentThread().isInterrupted()).isTrue();
            assertThat(reader.getExecutorService().isShutdown()).isTrue();
        } finally {
            Thread.interrupted();
        }
    }

    private StatefulTaskContext mockContextThrowing(Exception exception) throws Exception {
        StatefulTaskContext context = mock(StatefulTaskContext.class);
        when(context.getSourceConfig()).thenReturn(mock(MySqlSourceConfig.class));
        doThrow(exception).when(context).close();
        return context;
    }
}
