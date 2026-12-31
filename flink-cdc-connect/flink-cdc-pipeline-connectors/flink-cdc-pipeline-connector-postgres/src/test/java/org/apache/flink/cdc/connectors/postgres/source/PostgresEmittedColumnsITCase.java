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
import org.apache.flink.cdc.common.data.ArrayData;
import org.apache.flink.cdc.common.data.RecordData;
import org.apache.flink.cdc.common.event.AddColumnEvent;
import org.apache.flink.cdc.common.event.CreateTableEvent;
import org.apache.flink.cdc.common.event.DataChangeEvent;
import org.apache.flink.cdc.common.event.Event;
import org.apache.flink.cdc.common.event.OperationType;
import org.apache.flink.cdc.common.event.TableId;
import org.apache.flink.cdc.common.factories.Factory;
import org.apache.flink.cdc.common.factories.FactoryHelper;
import org.apache.flink.cdc.common.schema.Column;
import org.apache.flink.cdc.common.schema.Schema;
import org.apache.flink.cdc.common.source.DataSource;
import org.apache.flink.cdc.common.source.FlinkSourceProvider;
import org.apache.flink.cdc.common.types.ArrayType;
import org.apache.flink.cdc.common.types.DataType;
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

import java.nio.charset.StandardCharsets;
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
    void testFilteredColumnInUpsertMode() throws Exception {
        execute(
                "CREATE TABLE products (id INT PRIMARY KEY, secret TEXT, name TEXT)",
                "INSERT INTO products VALUES (1, 's1', 'n1')");
        Map<String, String> options = new HashMap<>();
        options.put("debezium.column.exclude.list", "public\\.products\\.secret");
        options.put(PostgresDataSourceOptions.CHANGELOG_MODE.key(), "upsert");
        startSource(options);

        Schema schema = nextCreateTableEvent().getSchema();
        assertThat(schema.getColumnNames()).containsExactly("id", "name");
        assertThat(after(schema, nextDataChangeEvent(OperationType.INSERT)))
                .containsExactly(1, "n1");

        execute(
                "INSERT INTO products VALUES (2, 's2', 'n2')",
                "UPDATE products SET secret = 's2b', name = 'n2b' WHERE id = 2",
                "DELETE FROM products WHERE id = 2");
        assertThat(after(schema, nextDataChangeEvent(OperationType.INSERT)))
                .containsExactly(2, "n2");
        assertThat(after(schema, nextDataChangeEvent(OperationType.REPLACE)))
                .containsExactly(2, "n2b");
        assertThat(before(schema, nextDataChangeEvent(OperationType.DELETE)))
                .containsExactly(2, "null");
    }

    @Test
    void testMetadataAccessorFollowsColumnFilter() throws Exception {
        execute("CREATE TABLE products (id INT PRIMARY KEY, secret TEXT, doc TSVECTOR, name TEXT)");

        Schema schema =
                createDataSource(
                                Collections.singletonMap(
                                        "debezium.column.exclude.list",
                                        "public\\.products\\.(secret|doc)"))
                        .getMetadataAccessor()
                        .getTableSchema(TableId.tableId("public", "products"));

        assertThat(schema.getColumnNames()).containsExactly("id", "name");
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
    void testUnknownTypeIsCapturedAsBinaryWhenDebeziumIncludesUnknownDatatypes() throws Exception {
        execute(
                "CREATE TABLE products (id INT PRIMARY KEY, doc TSVECTOR, docs TSVECTOR[], name TEXT)",
                "ALTER TABLE products REPLICA IDENTITY FULL",
                "INSERT INTO products VALUES (1, 'hello', ARRAY['a'::tsvector, 'b'::tsvector], 'n1')");
        startSource(Collections.singletonMap("debezium.include.unknown.datatypes", "true"));

        Schema schema = nextCreateTableEvent().getSchema();
        assertThat(schema.getColumns())
                .containsExactly(
                        Column.physicalColumn("id", DataTypes.INT().notNull()),
                        Column.physicalColumn("doc", DataTypes.BYTES()),
                        Column.physicalColumn("docs", DataTypes.ARRAY(DataTypes.BYTES().notNull())),
                        Column.physicalColumn("name", DataTypes.STRING()));
        assertThat(after(schema, nextDataChangeEvent(OperationType.INSERT)))
                .containsExactly(1, "'hello'", "['a', 'b']", "n1");

        execute(
                "INSERT INTO products VALUES (2, 'foo', ARRAY['c'::tsvector], 'n2')",
                "UPDATE products SET doc = 'bar' WHERE id = 2");
        assertThat(after(schema, nextDataChangeEvent(OperationType.INSERT)))
                .containsExactly(2, "'foo'", "['c']", "n2");
        DataChangeEvent update = nextDataChangeEvent(OperationType.UPDATE);
        assertThat(before(schema, update)).containsExactly(2, "'foo'", "['c']", "n2");
        assertThat(after(schema, update)).containsExactly(2, "'bar'", "['c']", "n2");
    }

    @ParameterizedTest
    @ValueSource(strings = {"TIMETZ", "NAME", "BYTEA[]"})
    void testIncludingUnknownDatatypesDoesNotOpenOtherUnsupportedTypes(String type)
            throws Exception {
        execute(
                "CREATE TABLE products (id INT PRIMARY KEY, payload " + type + ", name TEXT)",
                "ALTER TABLE products REPLICA IDENTITY FULL",
                "INSERT INTO products (id, name) VALUES (1, 'n1')");
        startSource(Collections.singletonMap("debezium.include.unknown.datatypes", "true"));

        assertThatThrownBy(this::drain)
                .hasStackTraceContaining("payload")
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

    @Test
    void testTypeChangeAndRenameOfFilteredColumnEmitNoSchemaChange() throws Exception {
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
                "ALTER TABLE products ALTER COLUMN secret TYPE VARCHAR(50)",
                "INSERT INTO products VALUES (2, 's2', 'n2')",
                "ALTER TABLE products RENAME COLUMN secret TO hidden",
                "INSERT INTO products VALUES (3, 's3', 'n3')");

        // Both events are data changes: the changes to the filtered column are not announced.
        assertThat(after(schema, nextDataChangeEvent(OperationType.INSERT)))
                .containsExactly(2, "n2");
        assertThat(after(schema, nextDataChangeEvent(OperationType.INSERT)))
                .containsExactly(3, "n3");
    }

    @ParameterizedTest
    @CsvSource({"hex, 2768656c6c6f27", "base64, J2hlbGxvJw=="})
    void testUnknownTypeFollowsBinaryHandlingMode(String mode, String expected) throws Exception {
        execute(
                "CREATE TABLE products (id INT PRIMARY KEY, doc TSVECTOR, name TEXT)",
                "ALTER TABLE products REPLICA IDENTITY FULL",
                "INSERT INTO products VALUES (1, 'hello', 'n1')");
        Map<String, String> options = new HashMap<>();
        options.put("debezium.include.unknown.datatypes", "true");
        options.put("debezium.binary.handling.mode", mode);
        startSource(options);

        Schema schema = nextCreateTableEvent().getSchema();
        assertThat(schema.getColumn("doc").get().getType()).isEqualTo(DataTypes.STRING());
        assertThat(after(schema, nextDataChangeEvent(OperationType.INSERT)))
                .containsExactly(1, expected, "n1");

        execute("INSERT INTO products VALUES (2, 'hello', 'n2')");
        assertThat(after(schema, nextDataChangeEvent(OperationType.INSERT)))
                .containsExactly(2, expected, "n2");
    }

    @Test
    void testUnknownTypesHaveTheSameValuesInSnapshotAndStreaming() throws Exception {
        String values =
                "'a & b', '((0,0),(1,1))', '((0,0),(1,1),(2,0))', '<(0,0),1>', '{[1,3),[5,7)}',"
                        + " ROW(1,'a'), '0/16B3748', '42', 'pg_class', ARRAY[1,2]";
        execute(
                "CREATE TYPE pair AS (x INT, y TEXT)",
                "CREATE DOMAIN positive AS INT CHECK (VALUE > 0)",
                "CREATE TABLE products (id INT PRIMARY KEY, c_tsquery TSQUERY, c_box BOX,"
                        + " c_path PATH, c_circle CIRCLE, c_multirange INT4MULTIRANGE, c_composite pair,"
                        + " c_lsn PG_LSN, c_xid XID, c_regclass REGCLASS, c_domain_array positive[])",
                "ALTER TABLE products REPLICA IDENTITY FULL",
                "INSERT INTO products VALUES (1, " + values + ")");
        startSource(Collections.singletonMap("debezium.include.unknown.datatypes", "true"));

        Schema schema = nextCreateTableEvent().getSchema();
        assertThat(schema.getColumnDataTypes().subList(1, 10)).containsOnly(DataTypes.BYTES());
        assertThat(schema.getColumn("c_domain_array").get().getType())
                .isEqualTo(DataTypes.ARRAY(DataTypes.BYTES().notNull()));
        List<Object> snapshot = after(schema, nextDataChangeEvent(OperationType.INSERT));
        assertThat(snapshot)
                .containsExactly(
                        1,
                        "'a' & 'b'",
                        "(1.0,1.0),(0.0,0.0)",
                        "((0.0,0.0),(1.0,1.0),(2.0,0.0))",
                        "<(0.0,0.0),1.0>",
                        "{[1,3),[5,7)}",
                        "(1,a)",
                        "0/16B3748",
                        "42",
                        "pg_class",
                        "[1, 2]");

        execute(
                "INSERT INTO products VALUES (2, " + values + ")",
                "UPDATE products SET c_xid = '43' WHERE id = 2");
        List<Object> streaming = after(schema, nextDataChangeEvent(OperationType.INSERT));
        assertThat(streaming.subList(1, streaming.size()))
                .isEqualTo(snapshot.subList(1, snapshot.size()));
        DataChangeEvent update = nextDataChangeEvent(OperationType.UPDATE);
        assertThat(before(schema, update)).isEqualTo(streaming);
        assertThat(after(schema, update).get(8)).isEqualTo("43");
    }

    @Test
    void testUnknownTypeColumnCanStillBeExcluded() throws Exception {
        execute(
                "CREATE TABLE products (id INT PRIMARY KEY, doc TSVECTOR, query TSQUERY, name TEXT)",
                "ALTER TABLE products REPLICA IDENTITY FULL",
                "INSERT INTO products VALUES (1, 'hello', 'a & b', 'n1')");
        Map<String, String> options = new HashMap<>();
        options.put("debezium.include.unknown.datatypes", "true");
        options.put("debezium.column.exclude.list", "public\\.products\\.query");
        startSource(options);

        Schema schema = nextCreateTableEvent().getSchema();
        assertThat(schema.getColumnNames()).containsExactly("id", "doc", "name");
        assertThat(after(schema, nextDataChangeEvent(OperationType.INSERT)))
                .containsExactly(1, "'hello'", "n1");
    }

    @Test
    void testAddedColumnOfUnknownTypeIsCapturedAsBinary() throws Exception {
        execute(
                "CREATE TABLE products (id INT PRIMARY KEY, name TEXT)",
                "ALTER TABLE products REPLICA IDENTITY FULL",
                "INSERT INTO products VALUES (1, 'n1')");
        Map<String, String> options = new HashMap<>();
        options.put("debezium.include.unknown.datatypes", "true");
        options.put(PostgresDataSourceOptions.SCHEMA_CHANGE_ENABLED.key(), "true");
        startSource(options);

        Schema schema = nextCreateTableEvent().getSchema();
        assertThat(after(schema, nextDataChangeEvent(OperationType.INSERT)))
                .containsExactly(1, "n1");

        execute(
                "ALTER TABLE products ADD COLUMN doc TSVECTOR",
                "INSERT INTO products VALUES (2, 'n2', 'hello')");
        Event event = nextEvent();
        assertThat(event).isInstanceOf(AddColumnEvent.class);
        assertThat(((AddColumnEvent) event).getAddedColumns())
                .extracting(AddColumnEvent.ColumnWithPosition::getAddColumn)
                .containsExactly(Column.physicalColumn("doc", DataTypes.BYTES()));
        Schema evolved =
                Schema.newBuilder()
                        .physicalColumn("id", DataTypes.INT().notNull())
                        .physicalColumn("name", DataTypes.STRING())
                        .physicalColumn("doc", DataTypes.BYTES())
                        .primaryKey("id")
                        .build();
        assertThat(after(evolved, nextDataChangeEvent(OperationType.INSERT)))
                .containsExactly(2, "n2", "'hello'");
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

    private DataSource createDataSource(Map<String, String> options) {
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
        return new PostgresDataSourceFactory().createDataSource(context);
    }

    private void startSource(Map<String, String> options) throws Exception {
        FlinkSourceProvider sourceProvider =
                (FlinkSourceProvider) createDataSource(options).getEventSourceProvider();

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
            values.add(describe(value, schema.getColumns().get(i).getType()));
        }
        return Arrays.asList(values.toArray());
    }

    private static Object describe(Object value, DataType type) {
        if (value instanceof Integer) {
            return value;
        }
        if (value instanceof byte[]) {
            return new String((byte[]) value, StandardCharsets.UTF_8);
        }
        if (value instanceof ArrayData) {
            ArrayData array = (ArrayData) value;
            DataType elementType = ((ArrayType) type).getElementType();
            List<Object> elements = new ArrayList<>();
            for (int i = 0; i < array.size(); i++) {
                elements.add(
                        describe(
                                ArrayData.createElementGetter(elementType)
                                        .getElementOrNull(array, i),
                                elementType));
            }
            return elements.toString();
        }
        return String.valueOf(value);
    }
}
