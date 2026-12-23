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

package org.apache.flink.cdc.connectors.db2.source.utils;

import org.apache.flink.cdc.connectors.base.options.StartupOptions;
import org.apache.flink.cdc.connectors.base.source.meta.offset.Offset;
import org.apache.flink.cdc.connectors.db2.source.config.Db2SourceConfigFactory;

import io.debezium.connector.db2.Db2ConnectorConfig;
import io.debezium.connector.db2.Db2OffsetContext;
import io.debezium.connector.db2.Lsn;
import org.junit.jupiter.api.Test;

import java.util.HashMap;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

/** Tests for {@link Db2Utils}. */
class Db2UtilsTest {

    @Test
    void testDebeziumOffsetRoundTripKeepsEventSerialNo() {
        Db2SourceConfigFactory factory = new Db2SourceConfigFactory();
        factory.hostname("localhost");
        factory.port(50000);
        factory.username("db2inst1");
        factory.password("flinkpw");
        factory.databaseList("testdb");
        factory.tableList("testdb.DB2INST1.PRODUCTS");
        factory.startupOptions(StartupOptions.initial());
        Db2ConnectorConfig connectorConfig =
                new Db2ConnectorConfig(factory.create(0).getDbzConfiguration());
        Db2OffsetContext.Loader loader = new Db2OffsetContext.Loader(connectorConfig);

        Lsn lsn = Lsn.valueOf(new byte[] {1, 2, 3, 4, 5, 6});
        Map<String, Object> sourceOffset = new HashMap<>();
        sourceOffset.put("commit_lsn", lsn.toString());
        sourceOffset.put("change_lsn", lsn.toString());
        sourceOffset.put("event_serial_no", 3L);
        Db2OffsetContext offsetContext = loader.load(sourceOffset);

        Offset flinkOffset = Db2Utils.getLsnPosition(offsetContext.getOffset());
        Db2OffsetContext restored = loader.load(Db2Utils.toDebeziumOffset(flinkOffset));

        assertThat(restored.getEventSerialNo()).isEqualTo(3L);
    }
}
