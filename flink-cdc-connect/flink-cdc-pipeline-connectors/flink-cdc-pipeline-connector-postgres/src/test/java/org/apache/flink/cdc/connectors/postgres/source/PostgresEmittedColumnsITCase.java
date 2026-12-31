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

import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.cdc.common.configuration.ConfigOptions;
import org.apache.flink.cdc.common.configuration.Configuration;
import org.apache.flink.cdc.common.data.RecordData;
import org.apache.flink.cdc.common.event.AddColumnEvent;
import org.apache.flink.cdc.common.event.CreateTableEvent;
import org.apache.flink.cdc.common.event.DataChangeEvent;
import org.apache.flink.cdc.common.event.Event;
import org.apache.flink.cdc.common.event.OperationType;
import org.apache.flink.cdc.common.factories.Factory;
import org.apache.flink.cdc.common.factories.FactoryHelper;
import org.apache.flink.cdc.common.schema.Column;
import org.apache.flink.cdc.common.schema.Schema;
import org.apache.flink.cdc.common.source.FlinkSourceProvider;
import org.apache.flink.cdc.common.types.DataTypes;
import org.apache.flink.cdc.connectors.postgres.PostgresTestBase;
import org.apache.flink.cdc.connectors.postgres.factory.PostgresDataSourceFactory;
import org.apache.flink.cdc.runtime.typeutils.EventTypeInfo;
import org.apache.flink.core.execution.JobClient;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.util.RestartStrategyUtils;
import org.apache.flink.util.CloseableIterator;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.testcontainers.containers.PostgreSQLContainer.POSTGRESQL_PORT;

/**
 * Tests that the table schema sent downstream lists exactly the columns Debezium puts into the
 * change records.
 */
class PostgresEmittedColumnsITCase extends PostgresTestBase {

    private static final Duration EVENT_TIMEOUT = Duration.ofSeconds(60);

    private String slotName;
    private String dbName;
    private CloseableIterator<Event> events;
    private JobClient jobClient;

    @BeforeEach
    void before() {
        slotName = getSlotName();
        dbName = "emitted_columns_" + slotName;
    }

    @AfterEach
    void after() throws Exception {
        // Wait until the job is gone: a job that is still shutting down closes the JDBC
        // connection pools shared with the next test.
        if (jobClient != null) {
            try {
                jobClient.cancel().get();
            } catch (ExecutionException e) {
                // the job has already failed
            }
            try {
                jobClient.getJobExecutionResult().get();
            } catch (ExecutionException e) {
                // cancelled or failed
            }
        }
        if (events != null) {
            events.close();
        }
        // The slot stays active until the job has released its replication connection.
        for (int attempt = 0; ; attempt++) {
            try (Connection connection = getJdbcConnection(POSTGRES_CONTAINER);
                    Statement statement = connection.createStatement()) {
                statement.execute(
                        "SELECT pg_terminate_backend(active_pid) FROM pg_replication_slots"
                                + " WHERE database = '"
                                + dbName
                                + "' AND active");
                statement.execute(
                        "SELECT pg_drop_replication_slot(slot_name) FROM pg_replication_slots"
                                + " WHERE database = '"
                                + dbName
                                + "' AND NOT active");
                statement.execute("DROP DATABASE IF EXISTS \"" + dbName + "\" WITH (FORCE)");
                return;
            } catch (SQLException e) {
                if (attempt == 30) {
                    throw e;
                }
                Thread.sleep(1000);
            }
        }
    }

    @ParameterizedTest
    @CsvSource({
        "debezium.column.exclude.list, public\\.products\\.secret",
        "debezium.column.include.list, public\\.products\\.(id|name)"
    })
    void testFilteredColumnIsAbsentFromSchemaAndRows(String option, String value) throws Exception {
        execute(
                "CREATE TABLE products (id INT PRIMARY KEY, secret TEXT, name TEXT)",
                "ALTER TABLE products REPLICA IDENTITY FULL",
                "INSERT INTO products VALUES (1, 's1', 'n1')");
        startSource(Collections.singletonMap(option, value));

        Schema schema = nextCreateTableEvent().getSchema();
        assertThat(schema.getColumns())
                .containsExactly(
                        Column.physicalColumn("id", DataTypes.INT().notNull()),
                        Column.physicalColumn("name", DataTypes.STRING()));
        assertThat(after(schema, nextDataChangeEvent(OperationType.INSERT)))
                .containsExactly(1, "n1");

        execute(
                "INSERT INTO products VALUES (2, 's2', 'n2')",
                "UPDATE products SET secret = 's2b', name = 'n2b' WHERE id = 2",
                "DELETE FROM products WHERE id = 2");
        assertThat(after(schema, nextDataChangeEvent(OperationType.INSERT)))
                .containsExactly(2, "n2");
        DataChangeEvent update = nextDataChangeEvent(OperationType.UPDATE);
        assertThat(before(schema, update)).containsExactly(2, "n2");
        assertThat(after(schema, update)).containsExactly(2, "n2b");
        assertThat(before(schema, nextDataChangeEvent(OperationType.DELETE)))
                .containsExactly(2, "n2b");
    }

    @Test
    void testExcludedColumnOfUnsupportedTypeDoesNotFailTheJob() throws Exception {
        execute(
                "CREATE TABLE products (id INT PRIMARY KEY, doc TSVECTOR, name TEXT)",
                "ALTER TABLE products REPLICA IDENTITY FULL",
                "INSERT INTO products VALUES (1, 'hello world', 'n1')");
        startSource(
                Collections.singletonMap(
                        "debezium.column.exclude.list", "public\\.products\\.doc"));

        Schema schema = nextCreateTableEvent().getSchema();
        assertThat(schema.getColumnNames()).containsExactly("id", "name");
        assertThat(after(schema, nextDataChangeEvent(OperationType.INSERT)))
                .containsExactly(1, "n1");

        execute("INSERT INTO products VALUES (2, 'foo bar', 'n2')");
        assertThat(after(schema, nextDataChangeEvent(OperationType.INSERT)))
                .containsExactly(2, "n2");
    }

    @ParameterizedTest
    @ValueSource(strings = {"BYTEA[]", "INTERVAL[]", "TSVECTOR"})
    void testColumnThatDebeziumDoesNotEmitFailsWithHint(String type) throws Exception {
        execute(
                "CREATE TABLE products (id INT PRIMARY KEY, payload " + type + ", name TEXT)",
                "ALTER TABLE products REPLICA IDENTITY FULL",
                "INSERT INTO products (id, name) VALUES (1, 'n1')");
        startSource(Collections.emptyMap());

        assertThatThrownBy(this::drain)
                .hasStackTraceContaining("payload")
                .hasStackTraceContaining("public.products")
                .hasStackTraceContaining("debezium.column.exclude.list");
    }

    @Test
    void testExcludingPrimaryKeyColumnIsRejected() throws Exception {
        execute(
                "CREATE TABLE products (id INT, region INT, name TEXT, PRIMARY KEY (id, region))",
                "ALTER TABLE products REPLICA IDENTITY FULL",
                "INSERT INTO products VALUES (1, 10, 'n1')");
        startSource(
                Collections.singletonMap(
                        "debezium.column.exclude.list", "public\\.products\\.region"));

        assertThatThrownBy(this::drain)
                .hasStackTraceContaining("region")
                .hasStackTraceContaining("public.products")
                .hasStackTraceContaining("primary key");
    }

    @Test
    void testSchemaChangesSkipFilteredColumns() throws Exception {
        execute(
                "CREATE TABLE products (id INT PRIMARY KEY, secret TEXT, name TEXT)",
                "ALTER TABLE products REPLICA IDENTITY FULL",
                "INSERT INTO products VALUES (1, 's1', 'n1')");
        Map<String, String> options = new HashMap<>();
        options.put("debezium.column.exclude.list", "public\\.products\\.(secret|hidden)");
        options.put(PostgresDataSourceOptions.SCHEMA_CHANGE_ENABLED.key(), "true");
        startSource(options);

        Schema schema = nextCreateTableEvent().getSchema();
        assertThat(schema.getColumnNames()).containsExactly("id", "name");
        assertThat(after(schema, nextDataChangeEvent(OperationType.INSERT)))
                .containsExactly(1, "n1");

        execute(
                "ALTER TABLE products ADD COLUMN hidden INT",
                "INSERT INTO products VALUES (2, 's2', 'n2', 20)",
                "ALTER TABLE products ADD COLUMN quantity INT",
                "INSERT INTO products VALUES (3, 's3', 'n3', 30, 300)",
                "ALTER TABLE products DROP COLUMN secret",
                "INSERT INTO products VALUES (4, 'n4', 40, 400)");

        // Adding the filtered column 'hidden' and dropping the filtered column 'secret' are not
        // visible downstream; only 'quantity' is announced.
        assertThat(after(schema, nextDataChangeEvent(OperationType.INSERT)))
                .containsExactly(2, "n2");
        Event event = nextEvent();
        assertThat(event).isInstanceOf(AddColumnEvent.class);
        assertThat(((AddColumnEvent) event).getAddedColumns())
                .extracting(added -> added.getAddColumn().getName())
                .containsExactly("quantity");
        Schema evolved =
                Schema.newBuilder()
                        .physicalColumn("id", DataTypes.INT().notNull())
                        .physicalColumn("name", DataTypes.STRING())
                        .physicalColumn("quantity", DataTypes.INT())
                        .primaryKey("id")
                        .build();
        assertThat(after(evolved, nextDataChangeEvent(OperationType.INSERT)))
                .containsExactly(3, "n3", 300);
        assertThat(after(evolved, nextDataChangeEvent(OperationType.INSERT)))
                .containsExactly(4, "n4", 400);
    }

    private void execute(String... statements) throws SQLException {
        try (Connection connection = getJdbcConnection(POSTGRES_CONTAINER);
                Statement statement = connection.createStatement()) {
            statement.execute("CREATE DATABASE \"" + dbName + "\"");
        } catch (SQLException e) {
            // the database already exists
        }
        String jdbcUrl =
                String.format(
                        "jdbc:postgresql://%s:%d/%s",
                        POSTGRES_CONTAINER.getHost(),
                        POSTGRES_CONTAINER.getMappedPort(POSTGRESQL_PORT),
                        dbName);
        try (Connection connection =
                        DriverManager.getConnection(jdbcUrl, TEST_USER, TEST_PASSWORD);
                Statement statement = connection.createStatement()) {
            for (String sql : statements) {
                statement.execute(sql);
            }
        }
    }

    private void startSource(Map<String, String> options) throws Exception {
        Configuration sourceConfiguration = new Configuration();
        sourceConfiguration.set(PostgresDataSourceOptions.HOSTNAME, POSTGRES_CONTAINER.getHost());
        sourceConfiguration.set(
                PostgresDataSourceOptions.PG_PORT,
                POSTGRES_CONTAINER.getMappedPort(POSTGRESQL_PORT));
        sourceConfiguration.set(PostgresDataSourceOptions.USERNAME, TEST_USER);
        sourceConfiguration.set(PostgresDataSourceOptions.PASSWORD, TEST_PASSWORD);
        sourceConfiguration.set(PostgresDataSourceOptions.SLOT_NAME, slotName);
        sourceConfiguration.set(PostgresDataSourceOptions.DECODING_PLUGIN_NAME, "pgoutput");
        sourceConfiguration.set(PostgresDataSourceOptions.TABLES, dbName + ".public.products");
        sourceConfiguration.set(PostgresDataSourceOptions.SERVER_TIME_ZONE, "UTC");
        options.forEach(
                (key, value) ->
                        sourceConfiguration.set(
                                ConfigOptions.key(key).stringType().noDefaultValue(), value));

        Factory.Context context =
                new FactoryHelper.DefaultContext(
                        sourceConfiguration, new Configuration(), this.getClass().getClassLoader());
        FlinkSourceProvider sourceProvider =
                (FlinkSourceProvider)
                        new PostgresDataSourceFactory()
                                .createDataSource(context)
                                .getEventSourceProvider();

        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.setParallelism(1);
        env.enableCheckpointing(1000);
        RestartStrategyUtils.configureNoRestartStrategy(env);
        events =
                env.fromSource(
                                sourceProvider.getSource(),
                                WatermarkStrategy.noWatermarks(),
                                PostgresDataSourceFactory.IDENTIFIER,
                                new EventTypeInfo())
                        .collectAsync();
        jobClient = env.executeAsync();
    }

    private CreateTableEvent nextCreateTableEvent() throws Exception {
        Event event = nextEvent();
        assertThat(event).isInstanceOf(CreateTableEvent.class);
        return (CreateTableEvent) event;
    }

    private DataChangeEvent nextDataChangeEvent(OperationType op) throws Exception {
        Event event = nextEvent();
        assertThat(event).isInstanceOf(DataChangeEvent.class);
        assertThat(((DataChangeEvent) event).op()).isEqualTo(op);
        return (DataChangeEvent) event;
    }

    private void drain() throws Exception {
        while (true) {
            nextEvent();
        }
    }

    /** Fails instead of blocking forever when the expected event or failure never shows up. */
    private Event nextEvent() throws Exception {
        try {
            return CompletableFuture.supplyAsync(events::next)
                    .get(EVENT_TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
        } catch (ExecutionException e) {
            throw new IllegalStateException(e.getCause());
        }
    }

    private static List<Object> before(Schema schema, DataChangeEvent event) {
        return fields(schema, event.before());
    }

    private static List<Object> after(Schema schema, DataChangeEvent event) {
        return fields(schema, event.after());
    }

    /** Reads the row the way downstream operators do: by position, using the declared schema. */
    private static List<Object> fields(Schema schema, RecordData record) {
        assertThat(record.getArity()).isEqualTo(schema.getColumnCount());
        List<Object> values = new ArrayList<>();
        for (int i = 0; i < schema.getColumnCount(); i++) {
            Object value =
                    RecordData.createFieldGetter(schema.getColumns().get(i).getType(), i)
                            .getFieldOrNull(record);
            values.add(value instanceof Integer ? value : String.valueOf(value));
        }
        return Arrays.asList(values.toArray());
    }
}
