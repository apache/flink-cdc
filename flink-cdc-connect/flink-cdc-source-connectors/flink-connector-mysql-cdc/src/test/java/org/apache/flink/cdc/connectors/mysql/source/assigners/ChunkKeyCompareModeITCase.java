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

package org.apache.flink.cdc.connectors.mysql.source.assigners;

import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.cdc.connectors.mysql.source.MySqlSource;
import org.apache.flink.cdc.connectors.mysql.source.config.ChunkKeyCompareMode;
import org.apache.flink.cdc.connectors.mysql.source.config.MySqlSourceConfig;
import org.apache.flink.cdc.connectors.mysql.source.config.MySqlSourceConfigFactory;
import org.apache.flink.cdc.connectors.mysql.source.offset.BinlogOffset;
import org.apache.flink.cdc.connectors.mysql.source.split.FinishedSnapshotSplitInfo;
import org.apache.flink.cdc.connectors.mysql.source.utils.ObjectUtils;
import org.apache.flink.cdc.connectors.mysql.source.utils.SplitKeyUtils;
import org.apache.flink.cdc.connectors.mysql.source.utils.StatementUtils;
import org.apache.flink.cdc.connectors.mysql.source.utils.hooks.SnapshotPhaseHooks;
import org.apache.flink.cdc.connectors.mysql.table.StartupOptions;
import org.apache.flink.cdc.connectors.mysql.testutils.MySqlContainer;
import org.apache.flink.cdc.connectors.mysql.testutils.MySqlVersion;
import org.apache.flink.cdc.debezium.table.RowDataDebeziumDeserializeSchema;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.runtime.typeutils.InternalTypeInfo;
import org.apache.flink.table.types.logical.BigIntType;
import org.apache.flink.table.types.logical.IntType;
import org.apache.flink.table.types.logical.LogicalType;
import org.apache.flink.table.types.logical.RowType;
import org.apache.flink.table.types.logical.VarCharType;
import org.apache.flink.util.CloseableIterator;

import io.debezium.config.Configuration;
import io.debezium.jdbc.JdbcConfiguration;
import io.debezium.jdbc.JdbcConnection;
import io.debezium.relational.TableId;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.ZoneId;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Real MySQL tests for the string chunk key compare modes. */
class ChunkKeyCompareModeITCase {

    private static final String DATABASE = "chunk_compare";
    private static final RowType INT_KEY =
            RowType.of(new LogicalType[] {new IntType()}, new String[] {"id"});
    private static final RowType BIGINT_KEY =
            RowType.of(new LogicalType[] {new BigIntType()}, new String[] {"id"});
    private static final RowType VARCHAR_KEY =
            RowType.of(new LogicalType[] {new VarCharType(32)}, new String[] {"id"});

    private static MySqlContainer container;
    private static JdbcConnection jdbc;

    @BeforeAll
    static void setUp() throws Exception {
        container =
                new MySqlContainer(MySqlVersion.V8_4)
                        .withDatabaseName(DATABASE)
                        .withUsername("testuser")
                        .withPassword("testpw");
        container.start();
        jdbc =
                new JdbcConnection(
                        JdbcConfiguration.adapt(Configuration.from(Collections.emptyMap())),
                        config -> DriverManager.getConnection(jdbcUrl(), "testuser", "testpw"),
                        "`",
                        "`");
        jdbc.connect();
        jdbc.connection().setAutoCommit(true);
        createTables();
    }

    @AfterAll
    static void tearDown() throws Exception {
        if (jdbc != null) {
            jdbc.close();
        }
        if (container != null) {
            container.stop();
        }
    }

    @Test
    void testBinaryModeDoesNotChangeNumericChunkKeys() throws Exception {
        TableId intTable = table("int_key");
        assertThat(
                        StatementUtils.queryMinMax(
                                jdbc, intTable, "id", INT_KEY, ChunkKeyCompareMode.BINARY))
                .containsExactly(2, 10);
        assertThat(
                        StatementUtils.queryNextChunkMax(
                                jdbc, intTable, "id", 2, 2, INT_KEY, ChunkKeyCompareMode.BINARY))
                .isEqualTo(3);
        assertThat(
                        StatementUtils.queryMin(
                                jdbc, intTable, "id", 4, INT_KEY, ChunkKeyCompareMode.BINARY))
                .isEqualTo(10);
        assertThat(scan(intTable, INT_KEY, null, new Object[] {4}, ChunkKeyCompareMode.BINARY))
                .containsExactly(2, 3);
        assertThat(scan(intTable, INT_KEY, new Object[] {4}, null, ChunkKeyCompareMode.BINARY))
                .containsExactly(4, 10);

        TableId bigintTable = table("bigint_key");
        assertThat(
                        StatementUtils.queryMinMax(
                                jdbc, bigintTable, "id", BIGINT_KEY, ChunkKeyCompareMode.BINARY))
                .containsExactly(2L, 9007199254740993L);
        assertThat(
                        StatementUtils.queryNextChunkMax(
                                jdbc,
                                bigintTable,
                                "id",
                                2,
                                2L,
                                BIGINT_KEY,
                                ChunkKeyCompareMode.BINARY))
                .isEqualTo(10L);
    }

    @Test
    void testBinaryModeStringBoundariesAndScanMatchJavaOrdering() throws Exception {
        TableId tableId = table("varchar_bin");
        assertThat(
                        StatementUtils.queryMinMax(
                                jdbc, tableId, "id", VARCHAR_KEY, ChunkKeyCompareMode.BINARY))
                .containsExactly("10", "é");
        assertThat(
                        StatementUtils.queryNextChunkMax(
                                jdbc,
                                tableId,
                                "id",
                                3,
                                "10",
                                VARCHAR_KEY,
                                ChunkKeyCompareMode.BINARY))
                .isEqualTo("A");
        assertThat(
                        StatementUtils.queryMin(
                                jdbc, tableId, "id", "A", VARCHAR_KEY, ChunkKeyCompareMode.BINARY))
                .isEqualTo("B");
        assertThat(
                        StatementUtils.queryMin(
                                jdbc, tableId, "id", "é", VARCHAR_KEY, ChunkKeyCompareMode.BINARY))
                .isNull();

        List<Object> expected =
                new ArrayList<>(Arrays.asList("10", "2", "A", "B", "a", "b", "f", "é"));
        expected.sort(
                (left, right) -> ObjectUtils.compare(left, right, ChunkKeyCompareMode.BINARY));
        assertThat(queryColumn("SELECT id FROM varchar_bin ORDER BY BINARY id"))
                .containsExactlyElementsOf(expected);
        assertThat(scan(tableId, VARCHAR_KEY, null, new Object[] {"A"}, ChunkKeyCompareMode.BINARY))
                .containsExactly("10", "2");
        assertThat(scan(tableId, VARCHAR_KEY, new Object[] {"A"}, null, ChunkKeyCompareMode.BINARY))
                .containsExactly("A", "B", "a", "b", "f", "é");

        TableId spaceTable = table("varchar_bin_spaces");
        assertThat(
                        StatementUtils.queryMin(
                                jdbc,
                                spaceTable,
                                "id",
                                "a",
                                VARCHAR_KEY,
                                ChunkKeyCompareMode.BINARY))
                .isEqualTo("a ");
        assertThat(
                        StatementUtils.queryMin(
                                jdbc,
                                spaceTable,
                                "id",
                                "a ",
                                VARCHAR_KEY,
                                ChunkKeyCompareMode.BINARY))
                .isEqualTo("a  ");
        assertThat(
                        StatementUtils.queryMin(
                                jdbc,
                                spaceTable,
                                "id",
                                "a  ",
                                VARCHAR_KEY,
                                ChunkKeyCompareMode.BINARY))
                .isEqualTo("b");
    }

    @Test
    void testCaseInsensitiveModeUsesMySqlGeneralCiBoundaries() throws Exception {
        TableId tableId = table("general_boundary");
        assertThat(
                        StatementUtils.queryMinMax(
                                jdbc,
                                tableId,
                                "id",
                                VARCHAR_KEY,
                                ChunkKeyCompareMode.CASE_INSENSITIVE))
                .containsExactly("é", "f");
        assertThat(ObjectUtils.compare("é", "f", ChunkKeyCompareMode.CASE_INSENSITIVE))
                .isLessThan(0);
        assertThat(ObjectUtils.compare("é", "e", ChunkKeyCompareMode.CASE_INSENSITIVE)).isZero();
        assertThat(ObjectUtils.compare("a", "a ", ChunkKeyCompareMode.CASE_INSENSITIVE)).isZero();
        assertThat(
                        StatementUtils.queryMin(
                                jdbc,
                                tableId,
                                "id",
                                "é",
                                VARCHAR_KEY,
                                ChunkKeyCompareMode.CASE_INSENSITIVE))
                .isEqualTo("f");
        assertThat(
                        scan(
                                tableId,
                                VARCHAR_KEY,
                                null,
                                new Object[] {"f"},
                                ChunkKeyCompareMode.CASE_INSENSITIVE))
                .containsExactly("é");
        assertThat(
                        scan(
                                tableId,
                                VARCHAR_KEY,
                                new Object[] {"f"},
                                null,
                                ChunkKeyCompareMode.CASE_INSENSITIVE))
                .containsExactly("f");

        BinlogOffset low = BinlogOffset.ofBinlogFilePosition("mysql-bin.000001", 100);
        BinlogOffset high = BinlogOffset.ofBinlogFilePosition("mysql-bin.000001", 300);
        BinlogOffset event = BinlogOffset.ofBinlogFilePosition("mysql-bin.000001", 200);
        List<FinishedSnapshotSplitInfo> splits =
                new ArrayList<>(
                        Arrays.asList(
                                new FinishedSnapshotSplitInfo(
                                        tableId, "right", new Object[] {"f"}, null, high),
                                new FinishedSnapshotSplitInfo(
                                        tableId, "left", null, new Object[] {"f"}, low)));
        SplitKeyUtils.sortFinishedSplitInfos(splits, ChunkKeyCompareMode.CASE_INSENSITIVE);
        assertThat(splits)
                .extracting(FinishedSnapshotSplitInfo::getSplitId)
                .containsExactly("left", "right");
        assertThat(
                        SplitKeyUtils.isAfterSplitHighWatermark(
                                splits,
                                new Object[] {"é"},
                                ChunkKeyCompareMode.CASE_INSENSITIVE,
                                event))
                .isTrue();
        assertThat(
                        SplitKeyUtils.isAfterSplitHighWatermark(
                                splits,
                                new Object[] {"F"},
                                ChunkKeyCompareMode.CASE_INSENSITIVE,
                                event))
                .isFalse();
        assertThat(
                        SplitKeyUtils.isAfterSplitHighWatermark(
                                splits,
                                new Object[] {"é"},
                                ChunkKeyCompareMode.CASE_INSENSITIVE,
                                low))
                .isFalse();
    }

    @Test
    void testCaseInsensitiveModeSkipsEquivalentBoundaryValues() throws Exception {
        TableId tableId = table("general_spaces");
        Object[] minMax =
                StatementUtils.queryMinMax(
                        jdbc, tableId, "id", VARCHAR_KEY, ChunkKeyCompareMode.CASE_INSENSITIVE);
        assertThat(ObjectUtils.compare(minMax[0], "a", ChunkKeyCompareMode.CASE_INSENSITIVE))
                .isZero();
        assertThat(minMax[1]).isEqualTo("b");
        assertThat(
                        StatementUtils.queryMin(
                                jdbc,
                                tableId,
                                "id",
                                "a",
                                VARCHAR_KEY,
                                ChunkKeyCompareMode.CASE_INSENSITIVE))
                .isEqualTo("b");
        Object chunkEnd =
                StatementUtils.queryNextChunkMax(
                        jdbc,
                        tableId,
                        "id",
                        1,
                        "a",
                        VARCHAR_KEY,
                        ChunkKeyCompareMode.CASE_INSENSITIVE);
        assertThat(chunkEnd).isNotNull();
        assertThat(ObjectUtils.compare(chunkEnd, "a", ChunkKeyCompareMode.CASE_INSENSITIVE))
                .isZero();

        MySqlSourceConfig config =
                new MySqlSourceConfigFactory()
                        .startupOptions(StartupOptions.initial())
                        .databaseList("")
                        .tableList("")
                        .hostname("")
                        .username("")
                        .password("")
                        .serverTimeZone(ZoneId.of("UTC").toString())
                        .assignUnboundedChunkFirst(false)
                        .chunkKeyCompareMode(ChunkKeyCompareMode.CASE_INSENSITIVE)
                        .createConfig(0);
        MySqlChunkSplitter splitter = new MySqlChunkSplitter(null, config);
        assertThat(splitter.nextChunkEnd(jdbc, "A ", tableId, "id", "b", 1, VARCHAR_KEY)).isNull();
    }

    @Test
    void testCaseInsensitiveComparatorMatchesMySqlForLatin1Characters() throws Exception {
        try (PreparedStatement ps =
                        jdbc.connection()
                                .prepareStatement(
                                        "SELECT a.cp, b.cp, STRCMP(a.ch, b.ch)"
                                                + " FROM general_ci_chars a CROSS JOIN general_ci_chars b");
                ResultSet rs = ps.executeQuery()) {
            int checked = 0;
            while (rs.next()) {
                String left = String.valueOf((char) rs.getInt(1));
                String right = String.valueOf((char) rs.getInt(2));
                assertThat(
                                Integer.signum(
                                        ObjectUtils.compare(
                                                left, right, ChunkKeyCompareMode.CASE_INSENSITIVE)))
                        .as("U+%04X vs U+%04X", rs.getInt(1), rs.getInt(2))
                        .isEqualTo(Integer.signum(rs.getInt(3)));
                checked++;
            }
            assertThat(checked).isEqualTo(256 * 256);
        }

        List<String> samples =
                Arrays.asList(
                        "", "A", "a", "a ", "a  ", "ab", "ae", "aé", "aF", "a b", "10", "2", "É",
                        "é", "é1", "f", "F", "e", "E", "é ");
        try (PreparedStatement ps =
                jdbc.connection()
                        .prepareStatement(
                                "SELECT STRCMP("
                                        + "CONVERT(? USING utf8mb4) COLLATE utf8mb4_general_ci,"
                                        + "CONVERT(? USING utf8mb4) COLLATE utf8mb4_general_ci)")) {
            for (String left : samples) {
                for (String right : samples) {
                    ps.setString(1, left);
                    ps.setString(2, right);
                    try (ResultSet rs = ps.executeQuery()) {
                        assertThat(rs.next()).isTrue();
                        assertThat(
                                        Integer.signum(
                                                ObjectUtils.compare(
                                                        left,
                                                        right,
                                                        ChunkKeyCompareMode.CASE_INSENSITIVE)))
                                .as("MySQL vs Java: '%s' vs '%s'", left, right)
                                .isEqualTo(Integer.signum(rs.getInt(1)));
                    }
                }
            }
        }
    }

    @Test
    void testUnsupportedCollationsCharacterSetsAndCharactersAreRejected() throws Exception {
        assertThatThrownBy(
                        () ->
                                StatementUtils.queryMinMax(
                                        jdbc,
                                        table("varchar_bin"),
                                        "id",
                                        VARCHAR_KEY,
                                        ChunkKeyCompareMode.CASE_INSENSITIVE))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("utf8mb4_general_ci");
        assertThatThrownBy(
                        () ->
                                StatementUtils.queryMinMax(
                                        jdbc,
                                        table("general_unicode"),
                                        "id",
                                        VARCHAR_KEY,
                                        ChunkKeyCompareMode.CASE_INSENSITIVE))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("utf8mb4_unicode_ci");
        assertThatThrownBy(
                        () ->
                                StatementUtils.queryMinMax(
                                        jdbc,
                                        table("latin1_bin"),
                                        "id",
                                        VARCHAR_KEY,
                                        ChunkKeyCompareMode.BINARY))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("latin1");
        assertThatThrownBy(
                        () -> ObjectUtils.compare("a", "中", ChunkKeyCompareMode.CASE_INSENSITIVE))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("U+4E2D");
        assertThatThrownBy(
                        () -> ObjectUtils.compare("a中", "b", ChunkKeyCompareMode.CASE_INSENSITIVE))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("U+4E2D");

        assertThat(
                        StatementUtils.queryMinMax(
                                jdbc,
                                table("latin1_bin"),
                                "id",
                                VARCHAR_KEY,
                                ChunkKeyCompareMode.DEFAULT))
                .containsExactly("a", "z");
    }

    @Test
    @Timeout(value = 180, unit = TimeUnit.SECONDS)
    void testFullSourceJobSnapshotBackfillAndBinlogReplay() throws Exception {
        String tableName = "source_general_ci";
        String tableId = DATABASE + "." + tableName;
        execute(
                "DROP TABLE IF EXISTS " + tableName,
                "CREATE TABLE "
                        + tableName
                        + " (id VARCHAR(16) CHARACTER SET utf8mb4 COLLATE utf8mb4_general_ci"
                        + " PRIMARY KEY, val VARCHAR(32)) ENGINE=InnoDB",
                "INSERT INTO "
                        + tableName
                        + " VALUES ('a','v-a'),('é','v-eacute'),('f','v-f'),('g','v-g'),"
                        + "('h','v-h'),('i','v-i'),('j','v-j'),('k','v-k')");

        RowType rowType =
                RowType.of(
                        new LogicalType[] {new VarCharType(16), new VarCharType(32)},
                        new String[] {"id", "val"});
        RowDataDebeziumDeserializeSchema deserializer =
                RowDataDebeziumDeserializeSchema.newBuilder()
                        .setPhysicalRowType(rowType)
                        .setResultTypeInfo(InternalTypeInfo.of(rowType))
                        .build();
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.setParallelism(1);
        MySqlSource<RowData> source =
                MySqlSource.<RowData>builder()
                        .hostname(container.getHost())
                        .port(container.getDatabasePort())
                        .databaseList(DATABASE)
                        .tableList(tableId)
                        .username("root")
                        .password("testpw")
                        .serverTimeZone("UTC")
                        .serverId("5601-5604")
                        .deserializer(deserializer)
                        .startupOptions(StartupOptions.initial())
                        .splitSize(2)
                        .fetchSize(1)
                        .chunkKeyCompareMode(ChunkKeyCompareMode.CASE_INSENSITIVE)
                        .build();
        SnapshotPhaseHooks hooks = new SnapshotPhaseHooks();
        hooks.setPreHighWatermarkAction(
                (connection, split) -> {
                    if (split.splitId().endsWith(":0")) {
                        connection.setAutoCommit(false);
                        connection.execute(
                                "UPDATE "
                                        + tableId
                                        + " SET val = 'v-eacute-concurrent' WHERE id = 'é'",
                                "UPDATE " + tableId + " SET val = 'v-f-concurrent' WHERE id = 'f'");
                        connection.commit();
                    }
                });
        source.setSnapshotHooks(hooks);

        try (CloseableIterator<RowData> iterator =
                env.fromSource(source, WatermarkStrategy.noWatermarks(), "ChunkCompareSource")
                        .executeAndCollect()) {
            List<String> snapshotRows = new ArrayList<>();
            while (snapshotRows.size() < 8) {
                assertThat(iterator.hasNext()).isTrue();
                snapshotRows.add(formatRow(iterator.next()));
            }
            assertThat(snapshotRows)
                    .containsExactlyInAnyOrderElementsOf(
                            Arrays.asList(
                                    "+I[a, v-a]",
                                    "+I[é, v-eacute-concurrent]",
                                    "+I[f, v-f-concurrent]",
                                    "+I[g, v-g]",
                                    "+I[h, v-h]",
                                    "+I[i, v-i]",
                                    "+I[j, v-j]",
                                    "+I[k, v-k]"));

            execute(
                    "UPDATE " + tableId + " SET val = 'binlog-e' WHERE id = 'é'",
                    "INSERT INTO " + tableId + " VALUES ('l', 'v-l')",
                    "DELETE FROM " + tableId + " WHERE id = 'g'");

            List<String> binlogRows = new ArrayList<>();
            while (binlogRows.size() < 4) {
                assertThat(iterator.hasNext()).isTrue();
                binlogRows.add(formatRow(iterator.next()));
            }
            assertThat(binlogRows)
                    .containsExactlyInAnyOrderElementsOf(
                            Arrays.asList(
                                    "-U[é, v-eacute-concurrent]",
                                    "+U[é, binlog-e]",
                                    "+I[l, v-l]",
                                    "-D[g, v-g]"));
        }
    }

    private static String formatRow(RowData row) {
        return row.getRowKind().shortString()
                + "["
                + row.getString(0)
                + ", "
                + row.getString(1)
                + "]";
    }

    private static void createTables() throws SQLException {
        execute(
                "DROP TABLE IF EXISTS int_key, bigint_key, varchar_bin, varchar_bin_spaces,"
                        + " general_boundary, general_spaces, general_unicode, latin1_bin, general_ci_chars");
        execute("CREATE TABLE int_key (id INT PRIMARY KEY) ENGINE=InnoDB");
        execute("INSERT INTO int_key VALUES (2), (3), (4), (10)");
        execute("CREATE TABLE bigint_key (id BIGINT PRIMARY KEY) ENGINE=InnoDB");
        execute("INSERT INTO bigint_key VALUES (2), (10), (9007199254740993)");
        execute(
                "CREATE TABLE varchar_bin (id VARCHAR(32) CHARACTER SET utf8mb4"
                        + " COLLATE utf8mb4_bin PRIMARY KEY) ENGINE=InnoDB");
        execute(
                "INSERT INTO varchar_bin VALUES ('10'), ('2'), ('A'), ('B'), ('a'), ('b'), ('f'), ('é')");
        execute(
                "CREATE TABLE varchar_bin_spaces (id VARCHAR(32) CHARACTER SET utf8mb4"
                        + " COLLATE utf8mb4_bin) ENGINE=InnoDB");
        execute("INSERT INTO varchar_bin_spaces VALUES ('a'), ('a '), ('a  '), ('b')");
        execute(
                "CREATE TABLE general_boundary (id VARCHAR(32) CHARACTER SET utf8mb4"
                        + " COLLATE utf8mb4_general_ci NOT NULL) ENGINE=InnoDB");
        execute("INSERT INTO general_boundary VALUES ('é'), ('f')");
        execute(
                "CREATE TABLE general_spaces (id VARCHAR(32) CHARACTER SET utf8mb4"
                        + " COLLATE utf8mb4_general_ci NOT NULL) ENGINE=InnoDB");
        execute("INSERT INTO general_spaces VALUES ('a'), ('a '), ('a  '), ('A'), ('b')");
        execute(
                "CREATE TABLE general_unicode (id VARCHAR(32) CHARACTER SET utf8mb4"
                        + " COLLATE utf8mb4_unicode_ci NOT NULL) ENGINE=InnoDB");
        execute(
                "CREATE TABLE latin1_bin (id VARCHAR(32) CHARACTER SET latin1 COLLATE latin1_bin NOT NULL) ENGINE=InnoDB");
        execute("INSERT INTO latin1_bin VALUES ('a'), ('z')");
        execute(
                "CREATE TABLE general_ci_chars (cp INT PRIMARY KEY, ch VARCHAR(1)"
                        + " CHARACTER SET utf8mb4 COLLATE utf8mb4_general_ci NOT NULL) ENGINE=InnoDB");
        try (PreparedStatement ps =
                jdbc.connection().prepareStatement("INSERT INTO general_ci_chars VALUES (?, ?)")) {
            for (int cp = 0; cp < 256; cp++) {
                ps.setInt(1, cp);
                ps.setString(2, String.valueOf((char) cp));
                ps.addBatch();
            }
            ps.executeBatch();
        }
    }

    private static void execute(String... sql) throws SQLException {
        try (Statement statement = jdbc.connection().createStatement()) {
            for (String statementSql : sql) {
                statement.execute(statementSql);
            }
        }
    }

    private static List<Object> queryColumn(String sql) throws SQLException {
        List<Object> values = new ArrayList<>();
        try (Statement statement = jdbc.connection().createStatement();
                ResultSet rs = statement.executeQuery(sql)) {
            while (rs.next()) {
                values.add(rs.getObject(1));
            }
        }
        return values;
    }

    private static List<Object> scan(
            TableId tableId,
            RowType splitKeyType,
            Object[] splitStart,
            Object[] splitEnd,
            ChunkKeyCompareMode compareMode)
            throws Exception {
        String query =
                StatementUtils.buildSplitScanQuery(
                        tableId, splitKeyType, splitStart == null, splitEnd == null, compareMode);
        List<Object> values = new ArrayList<>();
        try (PreparedStatement statement =
                        StatementUtils.readTableSplitDataStatement(
                                jdbc,
                                query,
                                splitStart == null,
                                splitEnd == null,
                                splitStart,
                                splitEnd,
                                splitKeyType.getFieldCount(),
                                16);
                ResultSet rs = statement.executeQuery()) {
            while (rs.next()) {
                values.add(rs.getObject(1));
            }
        }
        return values;
    }

    private static TableId table(String tableName) {
        return new TableId(DATABASE, null, tableName);
    }

    private static String jdbcUrl() {
        String url = container.getJdbcUrl();
        String separator = url.contains("?") ? "&" : "?";
        String additional =
                "useSSL=false&allowPublicKeyRetrieval=true&characterEncoding=UTF-8&serverTimezone=UTC";
        for (String parameter : additional.split("&")) {
            String key = parameter.substring(0, parameter.indexOf('='));
            if (!url.contains(key + "=")) {
                url = url + separator + parameter;
                separator = "&";
            }
        }
        return url;
    }
}
