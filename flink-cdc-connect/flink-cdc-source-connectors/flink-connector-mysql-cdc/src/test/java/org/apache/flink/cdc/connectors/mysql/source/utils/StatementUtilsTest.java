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

package org.apache.flink.cdc.connectors.mysql.source.utils;

import org.apache.flink.cdc.connectors.mysql.source.config.ChunkKeyCompareMode;
import org.apache.flink.table.types.logical.IntType;
import org.apache.flink.table.types.logical.LogicalType;
import org.apache.flink.table.types.logical.RowType;
import org.apache.flink.table.types.logical.VarCharType;

import io.debezium.relational.TableId;
import org.junit.jupiter.api.Test;

import java.lang.reflect.Proxy;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.util.HashMap;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

/** Unit test for {@link org.apache.flink.cdc.connectors.mysql.source.utils.StatementUtils}. */
class StatementUtilsTest {

    @Test
    void testSetSafeObjectConvertsBigIntegerToBigDecimal() throws SQLException {
        Map<String, Object> invocationDetails = new HashMap<>();
        PreparedStatement psProxy = createPreparedStatementProxy(invocationDetails);

        // Create a BigInteger value that exceeds Long.MAX_VALUE
        BigInteger bigIntValue = new BigInteger("9223372036854775808"); // Long.MAX_VALUE + 1
        BigDecimal expectedBigDecimal = new BigDecimal(bigIntValue);

        // Use the safe method
        StatementUtils.setSafeObject(psProxy, 1, bigIntValue);

        // Assert that it correctly used setBigDecimal with the converted BigDecimal value
        assertThat(invocationDetails.get("methodName")).isEqualTo("setBigDecimal");
        assertThat(invocationDetails.get("value")).isInstanceOf(BigDecimal.class);
        assertThat(invocationDetails.get("value")).isEqualTo(expectedBigDecimal);
    }

    @Test
    void testSetSafeObjectHandlesLargeBigIntegerValues() throws SQLException {
        Map<String, Object> invocationDetails = new HashMap<>();
        PreparedStatement psProxy = createPreparedStatementProxy(invocationDetails);

        // Test with BIGINT UNSIGNED max value
        BigInteger maxUnsignedBigInt = new BigInteger("18446744073709551615"); // 2^64 - 1
        BigDecimal expectedBigDecimal = new BigDecimal(maxUnsignedBigInt);

        StatementUtils.setSafeObject(psProxy, 1, maxUnsignedBigInt);

        assertThat(invocationDetails.get("methodName")).isEqualTo("setBigDecimal");
        assertThat(invocationDetails.get("value")).isEqualTo(expectedBigDecimal);
    }

    @Test
    void testSetSafeObjectHandlesRegularValues() throws SQLException {
        Map<String, Object> invocationDetails = new HashMap<>();
        PreparedStatement psProxy = createPreparedStatementProxy(invocationDetails);

        // Test with a common Long
        StatementUtils.setSafeObject(psProxy, 1, 123L);
        assertThat(invocationDetails.get("methodName")).isEqualTo("setObject");
        assertThat(invocationDetails.get("value")).isEqualTo(123L);
        invocationDetails.clear();

        // Test with a String
        StatementUtils.setSafeObject(psProxy, 2, "test");
        assertThat(invocationDetails.get("methodName")).isEqualTo("setObject");
        assertThat(invocationDetails.get("value")).isEqualTo("test");
        invocationDetails.clear();

        // Test with an Integer
        StatementUtils.setSafeObject(psProxy, 3, 456);
        assertThat(invocationDetails.get("methodName")).isEqualTo("setObject");
        assertThat(invocationDetails.get("value")).isEqualTo(456);
        invocationDetails.clear();

        // Test with null
        StatementUtils.setSafeObject(psProxy, 4, null);
        assertThat(invocationDetails.get("methodName")).isEqualTo("setObject");
        assertThat(invocationDetails.get("value")).isNull();
    }

    @Test
    void testBuildSplitScanQueryAppliesBinaryOnlyToStringChunkKey() {
        TableId tableId = new TableId("db", null, "tbl");
        RowType intKey = rowType(new IntType());
        RowType stringKey = rowType(new VarCharType(32));
        String intSql =
                StatementUtils.buildSplitScanQuery(
                        tableId, intKey, false, false, ChunkKeyCompareMode.BINARY);
        String stringSql =
                StatementUtils.buildSplitScanQuery(
                        tableId, stringKey, false, false, ChunkKeyCompareMode.BINARY);
        String defaultStringSql =
                StatementUtils.buildSplitScanQuery(
                        tableId, stringKey, false, false, ChunkKeyCompareMode.DEFAULT);

        assertThat(intSql)
                .doesNotContain("BINARY")
                .contains("`id` >= ? AND NOT (`id` = ?) AND `id` <= ?");
        assertThat(stringSql)
                .contains(
                        "BINARY `id` >= BINARY ?",
                        "AND NOT (BINARY `id` = BINARY ?)",
                        "BINARY `id` <= BINARY ?");
        assertThat(defaultStringSql).doesNotContain("BINARY");
        assertThat(
                        StatementUtils.buildSplitScanQuery(
                                tableId,
                                stringKey,
                                false,
                                false,
                                ChunkKeyCompareMode.CASE_INSENSITIVE))
                .isEqualTo(defaultStringSql);
    }

    @Test
    void testBuildSplitScanQueryAppliesBinaryPerCharacterField() {
        TableId tableId = new TableId("db", null, "tbl");
        RowType mixedKey =
                RowType.of(
                        new LogicalType[] {new IntType(), new VarCharType(32)},
                        new String[] {"id", "name"});

        String sql =
                StatementUtils.buildSplitScanQuery(
                        tableId, mixedKey, false, false, ChunkKeyCompareMode.BINARY);

        assertThat(sql).contains("`id` >= ? AND BINARY `name` >= BINARY ?");
        assertThat(sql).doesNotContain("BINARY `id`");
    }

    private static RowType rowType(LogicalType type) {
        return RowType.of(new LogicalType[] {type}, new String[] {"id"});
    }

    private PreparedStatement createPreparedStatementProxy(Map<String, Object> invocationDetails) {
        return (PreparedStatement)
                Proxy.newProxyInstance(
                        StatementUtilsTest.class.getClassLoader(),
                        new Class<?>[] {PreparedStatement.class},
                        (proxy, method, args) -> {
                            String methodName = method.getName();
                            if (methodName.equals("setObject")
                                    || methodName.equals("setBigDecimal")) {
                                invocationDetails.put("methodName", methodName);
                                invocationDetails.put("parameterIndex", args[0]);
                                invocationDetails.put("value", args[1]);
                            }
                            return null;
                        });
    }
}
