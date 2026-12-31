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

package org.apache.flink.cdc.connectors.mysql.source;

import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.cdc.common.data.RecordData;
import org.apache.flink.cdc.common.event.DataChangeEvent;
import org.apache.flink.cdc.common.event.Event;
import org.apache.flink.cdc.common.source.FlinkSourceProvider;
import org.apache.flink.cdc.connectors.mysql.source.MySqlEventDeserializer.GeometryCorruptedHandlingMode;
import org.apache.flink.cdc.connectors.mysql.source.config.MySqlSourceConfigFactory;
import org.apache.flink.cdc.connectors.mysql.table.StartupOptions;
import org.apache.flink.cdc.connectors.mysql.testutils.MySqSourceTestUtils;
import org.apache.flink.cdc.connectors.mysql.testutils.UniqueDatabase;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.util.RestartStrategyUtils;
import org.apache.flink.util.CloseableIterator;
import org.apache.flink.util.ExceptionUtils;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.sql.Connection;
import java.sql.Statement;
import java.time.ZoneId;
import java.util.ArrayList;
import java.util.Base64;
import java.util.HashMap;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Integration tests for {@code scan.geometry.corrupted.handling-mode} against a real MySQL, in both
 * the snapshot and the binlog phase, see FLINK-41300.
 */
class MySqlCorruptedGeometryITCase extends MySqlSourceTestBase {

    private static final String TABLE_NAME = "geo_shapes";
    private static final String NOT_NULL_TABLE_NAME = "geo_shapes_not_null";
    private static final String BOW_TIE = "POLYGON((0 0, 10 10, 10 0, 0 10, 0 0))";

    private final UniqueDatabase geometryDatabase =
            new UniqueDatabase(MYSQL_CONTAINER, "corrupted_geometry", "mysqluser", "mysqlpw");

    private final StreamExecutionEnvironment env =
            StreamExecutionEnvironment.getExecutionEnvironment();

    @BeforeEach
    void before() {
        env.setParallelism(1);
        env.enableCheckpointing(200);
        RestartStrategyUtils.configureNoRestartStrategy(env);
        geometryDatabase.createAndInitialize();
    }

    @AfterEach
    void after() {
        geometryDatabase.dropDatabase();
    }

    @Test
    void testFailModeFailsJobNamingTableAndColumn() throws Exception {
        assertJobFails(GeometryCorruptedHandlingMode.FAIL, TABLE_NAME, "column 'shape' in table");
    }

    @Test
    void testNullModeFailsJobForNotNullColumn() throws Exception {
        assertJobFails(
                GeometryCorruptedHandlingMode.NULL,
                NOT_NULL_TABLE_NAME,
                "The column is NOT NULL, so it cannot be emitted as NULL");
    }

    private void assertJobFails(
            GeometryCorruptedHandlingMode mode, String tableName, String expectedMessage)
            throws Exception {
        try (CloseableIterator<Event> iterator = collect(mode, tableName)) {
            assertThatThrownBy(
                            () -> {
                                while (iterator.hasNext()) {
                                    iterator.next();
                                }
                            })
                    .satisfies(
                            t ->
                                    assertThat(
                                                    ExceptionUtils.findThrowableWithMessage(
                                                            t, expectedMessage))
                                            .hasValueSatisfying(
                                                    cause ->
                                                            assertThat(cause.getMessage())
                                                                    .contains(tableName)));
        }
    }

    @Test
    void testNullModeEmitsNullInSnapshotAndBinlog() throws Exception {
        try (CloseableIterator<Event> iterator =
                collect(GeometryCorruptedHandlingMode.NULL, TABLE_NAME)) {
            Map<Integer, RecordData> snapshot = fetchRows(iterator, 2);
            assertThat(snapshot.get(1).getString(1).toString()).contains("\"type\":\"Polygon\"");
            assertThat(snapshot.get(2).isNullAt(1)).isTrue();

            insertBowTie(3);
            Map<Integer, RecordData> binlog = fetchRows(iterator, 1);
            assertThat(binlog.get(3).isNullAt(1)).isTrue();
        }
    }

    @Test
    void testRawModeEmitsOriginalWkbInSnapshotAndBinlog() throws Exception {
        try (CloseableIterator<Event> iterator =
                collect(GeometryCorruptedHandlingMode.RAW, TABLE_NAME)) {
            Map<Integer, RecordData> snapshot = fetchRows(iterator, 2);
            assertThat(snapshot.get(1).getString(1).toString()).contains("\"type\":\"Polygon\"");
            assertRawBowTie(snapshot.get(2));

            insertBowTie(3);
            Map<Integer, RecordData> binlog = fetchRows(iterator, 1);
            assertRawBowTie(binlog.get(3));
        }
    }

    private static void assertRawBowTie(RecordData row) {
        String rawValue = row.getString(1).toString();
        assertThat(rawValue).startsWith("{\"wkb\":\"").endsWith(",\"srid\":0}");
        int wkbStart = rawValue.indexOf("\"wkb\":\"") + 7;
        String wkb = rawValue.substring(wkbStart, rawValue.indexOf('"', wkbStart));
        assertThat(Base64.getDecoder().decode(wkb)).isEqualTo(bowTieWkb());
    }

    /** The little-endian WKB that MySQL returns for {@link #BOW_TIE}. */
    private static byte[] bowTieWkb() {
        double[][] points = {{0, 0}, {10, 10}, {10, 0}, {0, 10}, {0, 0}};
        ByteBuffer buffer =
                ByteBuffer.allocate(1 + 4 + 4 + 4 + points.length * 16)
                        .order(ByteOrder.LITTLE_ENDIAN);
        buffer.put((byte) 1);
        buffer.putInt(3);
        buffer.putInt(1);
        buffer.putInt(points.length);
        for (double[] point : points) {
            buffer.putDouble(point[0]);
            buffer.putDouble(point[1]);
        }
        return buffer.array();
    }

    private void insertBowTie(int id) throws Exception {
        try (Connection connection = geometryDatabase.getJdbcConnection();
                Statement statement = connection.createStatement()) {
            statement.execute(
                    String.format(
                            "INSERT INTO %s VALUES (%d, ST_GeomFromText('%s'))",
                            TABLE_NAME, id, BOW_TIE));
        }
    }

    private static Map<Integer, RecordData> fetchRows(CloseableIterator<Event> iterator, int size) {
        Map<Integer, RecordData> rows = new HashMap<>();
        while (rows.size() < size && iterator.hasNext()) {
            Event event = iterator.next();
            if (event instanceof DataChangeEvent) {
                RecordData after = ((DataChangeEvent) event).after();
                rows.put(after.getInt(0), after);
            }
        }
        return rows;
    }

    private CloseableIterator<Event> collect(GeometryCorruptedHandlingMode mode, String tableName)
            throws Exception {
        MySqlSourceConfigFactory configFactory =
                new MySqlSourceConfigFactory()
                        .startupOptions(StartupOptions.initial())
                        .databaseList(geometryDatabase.getDatabaseName())
                        .tableList(geometryDatabase.getDatabaseName() + "." + tableName)
                        .includeSchemaChanges(false)
                        .hostname(geometryDatabase.getHost())
                        .port(geometryDatabase.getDatabasePort())
                        .username(geometryDatabase.getUsername())
                        .password(geometryDatabase.getPassword())
                        .serverTimeZone(ZoneId.of("UTC").toString())
                        .serverId(MySqSourceTestUtils.getServerId(env.getParallelism()));
        FlinkSourceProvider sourceProvider =
                (FlinkSourceProvider)
                        new MySqlDataSource(configFactory, new ArrayList<>(), mode)
                                .getEventSourceProvider();
        return env.fromSource(
                        sourceProvider.getSource(),
                        WatermarkStrategy.noWatermarks(),
                        "Event-Source")
                .executeAndCollect();
    }
}
