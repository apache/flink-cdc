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
import org.apache.flink.cdc.common.configuration.Configuration;
import org.apache.flink.cdc.common.event.AddColumnEvent;
import org.apache.flink.cdc.common.event.CreateTableEvent;
import org.apache.flink.cdc.common.event.DataChangeEvent;
import org.apache.flink.cdc.common.event.Event;
import org.apache.flink.cdc.common.event.OperationType;
import org.apache.flink.cdc.common.event.TableId;
import org.apache.flink.cdc.common.factories.FactoryHelper;
import org.apache.flink.cdc.common.source.FlinkSourceProvider;
import org.apache.flink.cdc.common.types.DataTypes;
import org.apache.flink.cdc.connectors.base.relational.connection.JdbcConnectionPools;
import org.apache.flink.cdc.connectors.postgres.PostgresTestBase;
import org.apache.flink.cdc.connectors.postgres.factory.PostgresDataSourceFactory;
import org.apache.flink.cdc.connectors.postgres.utils.PostgresSchemaUtils;
import org.apache.flink.cdc.debezium.table.DebeziumChangelogMode;
import org.apache.flink.cdc.runtime.typeutils.EventTypeInfo;
import org.apache.flink.core.execution.JobClient;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.util.RestartStrategyUtils;
import org.apache.flink.util.CloseableIterator;

import io.debezium.connector.postgresql.connection.PostgresConnection;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.sql.Connection;
import java.sql.Statement;
import java.time.Duration;
import java.util.Arrays;
import java.util.HashMap;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.awaitility.Awaitility.await;

/** Tests PostgreSQL pipeline changelog modes against pgoutput. */
@Timeout(120)
class PostgresChangelogITCase extends PostgresTestBase {
    private String tableName;
    private String slotName;

    @BeforeEach
    void createTable() throws Exception {
        tableName = "changelog_" + UUID.randomUUID().toString().replace("-", "");
        slotName = getSlotName();
        execute(
                "CREATE TABLE public."
                        + tableName
                        + " (id INT NOT NULL, tenant INT NOT NULL, amount INT NOT NULL DEFAULT 42, PRIMARY KEY(id, tenant))");
        execute("INSERT INTO public." + tableName + " VALUES (1, 10, 100)");
    }

    @AfterEach
    void dropTable() throws Exception {
        await().atMost(Duration.ofSeconds(30))
                .ignoreExceptions()
                .untilAsserted(
                        () ->
                                execute(
                                        "SELECT pg_drop_replication_slot(slot_name) FROM pg_replication_slots WHERE slot_name = '"
                                                + slotName
                                                + "'"));
        execute("DROP TABLE IF EXISTS public." + tableName);
        JdbcConnectionPools.getInstance(new PostgresConnectionPoolFactory("test")).clear();
    }

    @Test
    void testDefaultIdentityUpsertAndPrimaryKeyChange() throws Exception {
        PostgresDataSource source = source("upsert", 20, true, true);
        assertThat(source.getChangelogMode()).isEqualTo(DebeziumChangelogMode.UPSERT);
        assertThat(
                        source.getMetadataAccessor()
                                .getTableSchema(TableId.tableId("public", tableName))
                                .getColumnDataTypes())
                .containsExactly(
                        DataTypes.INT().notNull(),
                        DataTypes.INT().notNull(),
                        DataTypes.INT().notNull());
        FlinkSourceProvider provider = (FlinkSourceProvider) source.getEventSourceProvider();
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.setParallelism(1);
        env.enableCheckpointing(200);
        RestartStrategyUtils.configureNoRestartStrategy(env);
        JobClient jobClient = null;
        try (CloseableIterator<Event> events =
                env.fromSource(
                                provider.getSource(),
                                WatermarkStrategy.noWatermarks(),
                                "postgres",
                                new EventTypeInfo())
                        .collectAsync()) {
            jobClient = env.executeAsync();
            Event create = events.next();
            assertThat(create).isInstanceOf(CreateTableEvent.class);
            assertThat(((CreateTableEvent) create).getSchema().getColumnDataTypes())
                    .containsExactly(
                            DataTypes.INT().notNull(),
                            DataTypes.INT().notNull(),
                            DataTypes.INT().notNull());
            assertThat(nextData(events).op()).isEqualTo(OperationType.INSERT);
            execute("UPDATE public." + tableName + " SET amount = 200 WHERE id = 1");
            DataChangeEvent update = nextData(events);
            assertThat(update.op()).isEqualTo(OperationType.REPLACE);
            assertThat(update.before()).isNull();
            assertThat(update.after().getInt(2)).isEqualTo(200);

            execute("ALTER TABLE public." + tableName + " ADD COLUMN extra INT NOT NULL DEFAULT 7");
            execute("UPDATE public." + tableName + " SET amount = 300 WHERE id = 1");
            Event addColumn = events.next();
            assertThat(addColumn).isInstanceOf(AddColumnEvent.class);
            assertThat(
                            ((AddColumnEvent) addColumn)
                                    .getAddedColumns()
                                    .get(0)
                                    .getAddColumn()
                                    .getType())
                    .isEqualTo(DataTypes.INT().notNull());
            DataChangeEvent evolved = nextData(events);
            assertThat(evolved.after().getArity()).isEqualTo(4);
            assertThat(evolved.after().getInt(3)).isEqualTo(7);

            execute("UPDATE public." + tableName + " SET id = 2 WHERE id = 1");
            assertDelete(nextData(events), 1);
            DataChangeEvent insert = nextData(events);
            assertThat(insert.op()).isEqualTo(OperationType.INSERT);
            assertThat(insert.after().getInt(0)).isEqualTo(2);
            execute("DELETE FROM public." + tableName + " WHERE id = 2");
            assertDelete(nextData(events), 2);
        } finally {
            if (jobClient != null) {
                jobClient.cancel().get(30, TimeUnit.SECONDS);
                jobClient
                        .getJobExecutionResult()
                        .handle((result, error) -> null)
                        .get(30, TimeUnit.SECONDS);
            }
        }
    }

    @Test
    void testUniqueIndexIsNotADatabasePrimaryKey() throws Exception {
        execute("ALTER TABLE public." + tableName + " DROP CONSTRAINT " + tableName + "_pkey");
        execute(
                "CREATE UNIQUE INDEX "
                        + tableName
                        + "_unique ON public."
                        + tableName
                        + " (id, tenant)");
        assertThatThrownBy(() -> source("upsert").getEventSourceProvider())
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContainingAll(tableName, "database primary key", "UNIQUE");
    }

    @Test
    void testDefaultIdentityDeleteFailsWithoutPlaceholders() throws Exception {
        afterSnapshot(
                source("upsert"),
                events -> {
                    execute("DELETE FROM public." + tableName + " WHERE id = 1");
                    assertThatThrownBy(() -> nextData(events))
                            .hasStackTraceContaining("NOT NULL")
                            .hasStackTraceContaining("amount")
                            .hasStackTraceContaining("scan.delete.non-key-null-as-default.enabled");
                });
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void testFullIdentityPreservesDeleteValues(boolean fill) throws Exception {
        execute("ALTER TABLE public." + tableName + " REPLICA IDENTITY FULL");
        execute("ALTER TABLE public." + tableName + " ADD COLUMN note TEXT");
        afterSnapshot(
                source("upsert", 20, fill, false),
                events -> {
                    execute("DELETE FROM public." + tableName + " WHERE id = 1");
                    DataChangeEvent delete = nextData(events);
                    assertThat(delete.op()).isEqualTo(OperationType.DELETE);
                    assertThat(delete.before().getInt(0)).isEqualTo(1);
                    assertThat(delete.before().getInt(2)).isEqualTo(100);
                    assertThat(delete.before().isNullAt(3)).isTrue();
                });
    }

    @Test
    void testIndexIdentityPreservesCoveredNonKeyValues() throws Exception {
        execute(
                "CREATE UNIQUE INDEX "
                        + tableName
                        + "_identity ON public."
                        + tableName
                        + " (id, tenant, amount)");
        execute(
                "ALTER TABLE public."
                        + tableName
                        + " REPLICA IDENTITY USING INDEX "
                        + tableName
                        + "_identity");
        afterSnapshot(
                source("upsert"),
                events -> {
                    execute("DELETE FROM public." + tableName + " WHERE id = 1");
                    DataChangeEvent delete = nextData(events);
                    assertThat(delete.op()).isEqualTo(OperationType.DELETE);
                    assertThat(delete.before().getInt(0)).isEqualTo(1);
                    assertThat(delete.before().getInt(2)).isEqualTo(100);
                });
    }

    @Test
    void testIdentityChangeIsValidatedWithSchemaChangesDisabled() throws Exception {
        execute("ALTER TABLE public." + tableName + " REPLICA IDENTITY FULL");
        execute("ALTER TABLE public." + tableName + " ALTER COLUMN amount DROP NOT NULL");
        afterSnapshot(
                source("all", 20, false, false),
                events -> {
                    execute("ALTER TABLE public." + tableName + " REPLICA IDENTITY DEFAULT");
                    execute("DELETE FROM public." + tableName + " WHERE id = 1");
                    assertThatThrownBy(() -> nextData(events))
                            .hasStackTraceContaining("REPLICA IDENTITY DEFAULT")
                            .hasStackTraceContaining("changelog-mode='all'");
                });
    }

    private void afterSnapshot(PostgresDataSource source, StreamingAction action) throws Exception {
        FlinkSourceProvider provider = (FlinkSourceProvider) source.getEventSourceProvider();
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.setParallelism(1);
        env.enableCheckpointing(200);
        RestartStrategyUtils.configureNoRestartStrategy(env);
        JobClient job = null;
        try (CloseableIterator<Event> events =
                env.fromSource(
                                provider.getSource(),
                                WatermarkStrategy.noWatermarks(),
                                "postgres",
                                new EventTypeInfo())
                        .collectAsync()) {
            job = env.executeAsync();
            assertThat(nextData(events).op()).isEqualTo(OperationType.INSERT);
            action.run(events);
        } finally {
            if (job != null) {
                job.cancel().handle((result, error) -> null).get(30, TimeUnit.SECONDS);
                job.getJobExecutionResult()
                        .handle((result, error) -> null)
                        .get(30, TimeUnit.SECONDS);
            }
        }
    }

    @FunctionalInterface
    private interface StreamingAction {
        void run(CloseableIterator<Event> events) throws Exception;
    }

    @Test
    void testAllRejectsDefaultAndAcceptsFull() throws Exception {
        assertThatThrownBy(() -> source("all", 2).getEventSourceProvider())
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContainingAll(
                        tableName, "REPLICA IDENTITY DEFAULT", "changelog-mode='all'");
        execute("ALTER TABLE public." + tableName + " REPLICA IDENTITY FULL");
        assertThatCode(() -> source("all", 2).getEventSourceProvider()).doesNotThrowAnyException();
    }

    @Test
    void testReplicaIdentityIndexMustCoverPrimaryKey() throws Exception {
        PostgresDataSource source = source("upsert");
        try (PostgresConnection jdbc =
                new PostgresDialect(source.getPostgresSourceConfig()).openJdbcConnection()) {
            io.debezium.relational.TableId id =
                    new io.debezium.relational.TableId(null, "public", tableName);
            execute(
                    "CREATE UNIQUE INDEX "
                            + tableName
                            + "_partial_key ON public."
                            + tableName
                            + " (tenant) INCLUDE (id)");
            execute(
                    "ALTER TABLE public."
                            + tableName
                            + " REPLICA IDENTITY USING INDEX "
                            + tableName
                            + "_partial_key");
            assertThatThrownBy(
                            () ->
                                    PostgresSchemaUtils.validateChangelogMode(
                                            jdbc,
                                            id,
                                            Arrays.asList("id", "tenant"),
                                            DebeziumChangelogMode.UPSERT))
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessageContainingAll("complete primary key", "INDEX");
            execute(
                    "CREATE UNIQUE INDEX "
                            + tableName
                            + "_full_key ON public."
                            + tableName
                            + " (tenant, id)");
            execute(
                    "ALTER TABLE public."
                            + tableName
                            + " REPLICA IDENTITY USING INDEX "
                            + tableName
                            + "_full_key");
            assertThatCode(
                            () ->
                                    PostgresSchemaUtils.validateChangelogMode(
                                            jdbc,
                                            id,
                                            Arrays.asList("id", "tenant"),
                                            DebeziumChangelogMode.UPSERT))
                    .doesNotThrowAnyException();
        }
    }

    private PostgresDataSource source(String mode) {
        return source(mode, 20);
    }

    private PostgresDataSource source(String mode, int connectionPoolSize) {
        return source(mode, connectionPoolSize, false, true);
    }

    private PostgresDataSource source(
            String mode, int connectionPoolSize, boolean fill, boolean schemaChanges) {
        Map<String, String> options = new HashMap<>();
        options.put("hostname", POSTGRES_CONTAINER.getHost());
        options.put("port", String.valueOf(POSTGRES_CONTAINER.getMappedPort(5432)));
        options.put("username", TEST_USER);
        options.put("password", TEST_PASSWORD);
        options.put("tables", DEFAULT_DB + ".public." + tableName);
        options.put("slot.name", slotName);
        options.put("changelog-mode", mode);
        options.put("connection.pool.size", String.valueOf(connectionPoolSize));
        options.put("schema-change.enabled", String.valueOf(schemaChanges));
        options.put("scan.delete.non-key-null-as-default.enabled", String.valueOf(fill));
        return (PostgresDataSource)
                new PostgresDataSourceFactory()
                        .createDataSource(
                                new FactoryHelper.DefaultContext(
                                        Configuration.fromMap(options),
                                        new Configuration(),
                                        getClass().getClassLoader()));
    }

    private static DataChangeEvent nextData(CloseableIterator<Event> events) {
        while (events.hasNext()) {
            Event event = events.next();
            if (event instanceof DataChangeEvent) {
                return (DataChangeEvent) event;
            }
        }
        throw new AssertionError("Expected a data change event.");
    }

    private static void assertDelete(DataChangeEvent event, int id) {
        assertThat(event.op()).isEqualTo(OperationType.DELETE);
        assertThat(event.before().getInt(0)).isEqualTo(id);
        assertThat(event.before().getInt(1)).isEqualTo(10);
        assertThat(event.before().isNullAt(2)).isFalse();
        assertThat(event.before().getInt(2)).isZero();
        assertThat(event.before().getArity()).isEqualTo(4);
        assertThat(event.before().isNullAt(3)).isFalse();
        assertThat(event.before().getInt(3)).isZero();
    }

    private static void execute(String sql) throws Exception {
        try (Connection connection = getJdbcConnection(POSTGRES_CONTAINER, DEFAULT_DB);
                Statement statement = connection.createStatement()) {
            statement.execute(sql);
        }
    }
}
