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

package org.apache.flink.cdc.connectors.oracle.source;

import org.apache.flink.cdc.connectors.base.options.StartupOptions;
import org.apache.flink.cdc.connectors.base.source.meta.split.StreamSplit;
import org.apache.flink.cdc.connectors.base.source.meta.wartermark.WatermarkEvent;
import org.apache.flink.cdc.connectors.base.utils.SourceRecordUtils;
import org.apache.flink.cdc.connectors.oracle.source.config.OracleSourceConfig;
import org.apache.flink.cdc.connectors.oracle.source.config.OracleSourceConfigFactory;
import org.apache.flink.cdc.connectors.oracle.source.meta.offset.RedoLogOffset;
import org.apache.flink.cdc.connectors.oracle.source.reader.fetch.OracleSourceFetchTaskContext;
import org.apache.flink.cdc.connectors.oracle.source.reader.fetch.OracleStreamFetchTask;

import io.debezium.data.Envelope;
import io.debezium.pipeline.DataChangeEvent;
import org.apache.kafka.connect.data.Struct;
import org.apache.kafka.connect.source.SourceRecord;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Savepoint;
import java.sql.Statement;
import java.time.ZoneId;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.concurrent.TimeUnit;

import static java.lang.String.format;
import static org.assertj.core.api.Assertions.assertThat;

/** Tests delayed LogMiner replay of full and partial rollbacks for FLINK-42067. */
@Timeout(value = 300, unit = TimeUnit.SECONDS)
class OracleSourceLogMinerNoSequenceXidITCase extends OracleSourceTestBase {

    private static final String CAPTURED_TABLE = "CUSTOMERS";

    @Test
    void replayFinalizesFullRollbackAndEmitsOnlyRowsAfterSavepointRollback() throws Exception {
        createAndInitialize("customer.sql");
        long startScn = queryCurrentScn();
        long rolledBackDmlScn;
        long endScn;
        try (Connection connection = getJdbcConnection();
                Statement statement = connection.createStatement()) {
            connection.setAutoCommit(false);
            // A commit advances the SCN beyond the exclusive lower bound before the first insert.
            statement.executeUpdate("UPDATE CUSTOMERS_1 SET NAME = 'before_split' WHERE ID = 101");
            connection.commit();
            insert(statement, 9100, "rolled_back");
            rolledBackDmlScn = queryCurrentScn();
            connection.rollback();

            Savepoint savepoint = connection.setSavepoint();
            insert(statement, 9101, "undone");
            connection.rollback(savepoint);
            insert(statement, 9102, "committed");
            connection.commit();

            // START can share the current SCN. Use an uncaptured table so only the control
            // rows of this transaction can reach the exclusive end of the split.
            endScn = queryCurrentScn() + 1;
            statement.executeUpdate("UPDATE CUSTOMERS_1 SET NAME = 'end_marker' WHERE ID = 101");
            connection.commit();
        }

        Map<String, String> startOffset =
                Collections.singletonMap(RedoLogOffset.SCN_KEY, String.valueOf(startScn));
        OracleSourceConfig sourceConfig = createSourceConfig(startOffset);
        OracleDialect dialect = new OracleDialect();
        StreamSplit split =
                new StreamSplit(
                        StreamSplit.STREAM_SPLIT_ID,
                        new RedoLogOffset(startOffset),
                        new RedoLogOffset(endScn),
                        Collections.emptyList(),
                        dialect.discoverDataCollectionSchemas(sourceConfig),
                        0);

        OracleSourceFetchTaskContext context =
                new OracleSourceFetchTaskContext(sourceConfig, dialect);
        try {
            context.configure(split);
            new OracleStreamFetchTask(split).execute(context);

            assertThat(readInserts(context)).containsExactly("committed");
            assertThat(context.getStreamingChangeEventSourceMetrics().getRegisteredDmlCount())
                    .as("Both undone inserts and the surviving insert must have been mined")
                    .isEqualTo(3);
            assertThat(
                            context.getStreamingChangeEventSourceMetrics()
                                    .getNumberOfRolledBackTransactions())
                    .as("The ROLLBACK control row must finalize the transaction")
                    .isPositive();
            assertThat(context.getOffsetContext().getScn().longValue())
                    .as("The rolled-back transaction must not pin the offset")
                    .isGreaterThan(rolledBackDmlScn);
        } finally {
            context.close();
        }
    }

    private static List<String> readInserts(OracleSourceFetchTaskContext context)
            throws InterruptedException {
        List<String> names = new ArrayList<>();
        boolean reachedEnd = false;
        while (context.getQueue().remainingCapacity() < context.getQueue().totalCapacity()) {
            for (DataChangeEvent event : context.getQueue().poll()) {
                SourceRecord record = event.getRecord();
                if (WatermarkEvent.isEndWatermarkEvent(record)) {
                    reachedEnd = true;
                } else if (SourceRecordUtils.isDataChangeRecord(record)) {
                    assertThat(Envelope.operationFor(record)).isEqualTo(Envelope.Operation.CREATE);
                    Struct value = (Struct) record.value();
                    names.add(value.getStruct(Envelope.FieldName.AFTER).getString("NAME"));
                }
            }
        }
        assertThat(reachedEnd).as("Bounded split reached its end watermark").isTrue();
        return names;
    }

    private static void insert(Statement statement, int id, String name) throws SQLException {
        statement.executeUpdate(
                format(
                        "INSERT INTO %s.%s (ID, NAME) VALUES (%d, '%s')",
                        ORACLE_SCHEMA, CAPTURED_TABLE, id, name));
    }

    private static OracleSourceConfig createSourceConfig(Map<String, String> startingOffsetMap) {
        Properties debeziumProperties = new Properties();
        debeziumProperties.setProperty("log.mining.strategy", "online_catalog");
        debeziumProperties.setProperty("database.history.store.only.captured.tables.ddl", "true");
        debeziumProperties.setProperty("log.mining.transaction.retention.hours", "0");
        return (OracleSourceConfig)
                new OracleSourceConfigFactory()
                        .startupOptions(StartupOptions.specificOffset(startingOffsetMap))
                        .databaseList(ORACLE_DATABASE)
                        .tableList(ORACLE_SCHEMA + "." + CAPTURED_TABLE)
                        .includeSchemaChanges(false)
                        .hostname(ORACLE_CONTAINER.getHost())
                        .port(ORACLE_CONTAINER.getOraclePort())
                        .splitSize(10)
                        .fetchSize(2)
                        .username(ORACLE_CONTAINER.getUsername())
                        .password(ORACLE_CONTAINER.getPassword())
                        .serverTimeZone(ZoneId.of("UTC").toString())
                        .debeziumProperties(debeziumProperties)
                        .create(0);
    }

    private static long queryCurrentScn() throws SQLException {
        try (Connection connection = getJdbcConnectionAsDBA();
                Statement statement = connection.createStatement();
                ResultSet resultSet =
                        statement.executeQuery("SELECT CURRENT_SCN FROM V$DATABASE")) {
            if (!resultSet.next()) {
                throw new SQLException("Cannot read CURRENT_SCN from V$DATABASE");
            }
            return resultSet.getLong(1);
        }
    }
}
