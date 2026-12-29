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
import org.apache.flink.table.types.logical.LogicalType;
import org.apache.flink.table.types.logical.LogicalTypeRoot;
import org.apache.flink.table.types.logical.RowType;

import io.debezium.jdbc.JdbcConnection;
import io.debezium.relational.TableId;

import java.math.BigDecimal;
import java.math.BigInteger;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.util.Iterator;
import java.util.Optional;
import java.util.stream.Collectors;

import static org.apache.flink.cdc.connectors.mysql.source.utils.RecordUtils.rowToArray;

/** Utils to prepare SQL statement. */
public class StatementUtils {

    private StatementUtils() {}

    public static Object[] queryMinMax(
            JdbcConnection jdbc,
            TableId tableId,
            String columnName,
            RowType splitKeyType,
            ChunkKeyCompareMode compareMode)
            throws SQLException {
        validateChunkKeyCompareMode(jdbc, tableId, columnName, splitKeyType, compareMode);
        final String minMaxQuery;
        if (isBinaryComparison(splitKeyType, compareMode)) {
            minMaxQuery =
                    String.format(
                            "SELECT CAST(MIN(BINARY %s) AS CHAR), CAST(MAX(BINARY %s) AS CHAR) FROM %s",
                            quote(columnName), quote(columnName), quote(tableId));
        } else {
            minMaxQuery =
                    String.format(
                            "SELECT MIN(%s), MAX(%s) FROM %s",
                            quote(columnName), quote(columnName), quote(tableId));
        }
        return jdbc.queryAndMap(
                minMaxQuery,
                rs -> {
                    if (!rs.next()) {
                        // this should never happen
                        throw new SQLException(
                                String.format(
                                        "No result returned after running query [%s]",
                                        minMaxQuery));
                    }
                    return rowToArray(rs, 2);
                });
    }

    public static long queryApproximateRowCnt(JdbcConnection jdbc, TableId tableId)
            throws SQLException {
        // The statement used to get approximate row count which is less
        // accurate than COUNT(*), but is more efficient for large table.
        final String useDatabaseStatement = String.format("USE %s;", quote(tableId.catalog()));
        final String rowCountQuery = String.format("SHOW TABLE STATUS LIKE '%s';", tableId.table());
        jdbc.execute(useDatabaseStatement);
        return jdbc.queryAndMap(
                rowCountQuery,
                rs -> {
                    if (!rs.next() || rs.getMetaData().getColumnCount() < 5) {
                        throw new SQLException(
                                String.format(
                                        "No result returned after running query [%s]",
                                        rowCountQuery));
                    }
                    return rs.getLong(5);
                });
    }

    // PreparedStatement#setObject method will be converted to long type when handling bigint
    // unsigned, which poses a data overflow issue for values exceeding Long.MAX_VALUE.
    // Therefore, we need to convert to BigDecimal when the value is outside the long range
    public static void setSafeObject(PreparedStatement ps, int parameterIndex, Object value)
            throws SQLException {
        if (value instanceof BigInteger) {
            BigInteger bigIntValue = (BigInteger) value;
            if (bigIntValue.compareTo(BigInteger.valueOf(Long.MAX_VALUE)) > 0
                    || bigIntValue.compareTo(BigInteger.valueOf(Long.MIN_VALUE)) < 0) {
                ps.setBigDecimal(parameterIndex, new BigDecimal(bigIntValue));
            } else {
                ps.setObject(parameterIndex, bigIntValue.longValueExact());
            }
        } else {
            ps.setObject(parameterIndex, value);
        }
    }

    public static Object queryMin(
            JdbcConnection jdbc,
            TableId tableId,
            String columnName,
            Object excludedLowerBound,
            RowType splitKeyType,
            ChunkKeyCompareMode compareMode)
            throws SQLException {
        final String minQuery;
        if (isBinaryComparison(splitKeyType, compareMode)) {
            minQuery =
                    String.format(
                            "SELECT CAST(MIN(BINARY %s) AS CHAR) FROM %s WHERE BINARY %s > BINARY ?",
                            quote(columnName), quote(tableId), quote(columnName));
        } else {
            minQuery =
                    String.format(
                            "SELECT MIN(%s) FROM %s WHERE %s > ?",
                            quote(columnName), quote(tableId), quote(columnName));
        }
        return jdbc.prepareQueryAndMap(
                minQuery,
                ps -> setSafeObject(ps, 1, excludedLowerBound),
                rs -> {
                    if (!rs.next()) {
                        // this should never happen
                        throw new SQLException(
                                String.format(
                                        "No result returned after running query [%s]", minQuery));
                    }
                    return rs.getObject(1);
                });
    }

    public static Object queryNextChunkMax(
            JdbcConnection jdbc,
            TableId tableId,
            String splitColumnName,
            int chunkSize,
            Object includedLowerBound,
            RowType splitKeyType,
            ChunkKeyCompareMode compareMode)
            throws SQLException {
        String quotedColumn = quote(splitColumnName);
        String query;
        if (isBinaryComparison(splitKeyType, compareMode)) {
            query =
                    String.format(
                            "SELECT CAST(MAX(BINARY %s) AS CHAR) FROM ("
                                    + "SELECT %s FROM %s WHERE BINARY %s >= BINARY ? ORDER BY BINARY %s ASC LIMIT %s"
                                    + ") AS T",
                            quotedColumn,
                            quotedColumn,
                            quote(tableId),
                            quotedColumn,
                            quotedColumn,
                            chunkSize);
        } else {
            query =
                    String.format(
                            "SELECT MAX(%s) FROM ("
                                    + "SELECT %s FROM %s WHERE %s >= ? ORDER BY %s ASC LIMIT %s"
                                    + ") AS T",
                            quotedColumn,
                            quotedColumn,
                            quote(tableId),
                            quotedColumn,
                            quotedColumn,
                            chunkSize);
        }
        return jdbc.prepareQueryAndMap(
                query,
                ps -> setSafeObject(ps, 1, includedLowerBound),
                rs -> {
                    if (!rs.next()) {
                        // this should never happen
                        throw new SQLException(
                                String.format(
                                        "No result returned after running query [%s]", query));
                    }
                    return rs.getObject(1);
                });
    }

    public static String buildSplitScanQuery(
            TableId tableId,
            RowType pkRowType,
            boolean isFirstSplit,
            boolean isLastSplit,
            ChunkKeyCompareMode compareMode) {
        return buildSplitQuery(
                tableId, pkRowType, isFirstSplit, isLastSplit, -1, true, compareMode);
    }

    private static String buildSplitQuery(
            TableId tableId,
            RowType pkRowType,
            boolean isFirstSplit,
            boolean isLastSplit,
            int limitSize,
            boolean isScanningData,
            ChunkKeyCompareMode compareMode) {
        final String condition;

        if (isFirstSplit && isLastSplit) {
            condition = null;
        } else if (isFirstSplit) {
            final StringBuilder sql = new StringBuilder();
            addPrimaryKeyColumnsToCondition(pkRowType, sql, " <= ?", compareMode);
            if (isScanningData) {
                sql.append(" AND NOT (");
                addPrimaryKeyColumnsToCondition(pkRowType, sql, " = ?", compareMode);
                sql.append(")");
            }
            condition = sql.toString();
        } else if (isLastSplit) {
            final StringBuilder sql = new StringBuilder();
            addPrimaryKeyColumnsToCondition(pkRowType, sql, " >= ?", compareMode);
            condition = sql.toString();
        } else {
            final StringBuilder sql = new StringBuilder();
            addPrimaryKeyColumnsToCondition(pkRowType, sql, " >= ?", compareMode);
            if (isScanningData) {
                sql.append(" AND NOT (");
                addPrimaryKeyColumnsToCondition(pkRowType, sql, " = ?", compareMode);
                sql.append(")");
            }
            sql.append(" AND ");
            addPrimaryKeyColumnsToCondition(pkRowType, sql, " <= ?", compareMode);
            condition = sql.toString();
        }

        if (isScanningData) {
            return buildSelectWithRowLimits(
                    tableId, limitSize, "*", Optional.ofNullable(condition), Optional.empty());
        } else {
            final String orderBy =
                    pkRowType.getFieldNames().stream().collect(Collectors.joining(", "));
            return buildSelectWithBoundaryRowLimits(
                    tableId,
                    limitSize,
                    getPrimaryKeyColumnsProjection(pkRowType),
                    getMaxPrimaryKeyColumnsProjection(pkRowType),
                    Optional.ofNullable(condition),
                    orderBy);
        }
    }

    public static PreparedStatement readTableSplitDataStatement(
            JdbcConnection jdbc,
            String sql,
            boolean isFirstSplit,
            boolean isLastSplit,
            Object[] splitStart,
            Object[] splitEnd,
            int primaryKeyNum,
            int fetchSize) {
        try {
            final PreparedStatement statement = initStatement(jdbc, sql, fetchSize);
            if (isFirstSplit && isLastSplit) {
                return statement;
            }
            if (isFirstSplit) {
                for (int i = 0; i < primaryKeyNum; i++) {
                    setSafeObject(statement, i + 1, splitEnd[i]);
                    setSafeObject(statement, i + 1 + primaryKeyNum, splitEnd[i]);
                }
            } else if (isLastSplit) {
                for (int i = 0; i < primaryKeyNum; i++) {
                    setSafeObject(statement, i + 1, splitStart[i]);
                }
            } else {
                for (int i = 0; i < primaryKeyNum; i++) {
                    setSafeObject(statement, i + 1, splitStart[i]);
                    setSafeObject(statement, i + 1 + primaryKeyNum, splitEnd[i]);
                    setSafeObject(statement, i + 1 + 2 * primaryKeyNum, splitEnd[i]);
                }
            }
            return statement;
        } catch (Exception e) {
            throw new RuntimeException("Failed to build the split data read statement.", e);
        }
    }

    public static String quote(String dbOrTableName) {
        return "`" + dbOrTableName.replace("`", "``") + "`";
    }

    /**
     * Validates that the chunk key column can be compared with the requested string comparison
     * mode. Non-character chunk keys are not affected by the string comparison mode.
     */
    public static void validateChunkKeyCompareMode(
            JdbcConnection jdbc,
            TableId tableId,
            String columnName,
            RowType splitKeyType,
            ChunkKeyCompareMode compareMode)
            throws SQLException {
        if (!isCharacterKey(splitKeyType)
                || compareMode == null
                || compareMode == ChunkKeyCompareMode.DEFAULT) {
            return;
        }
        String[] metadata =
                jdbc.prepareQueryAndMap(
                        "SELECT CHARACTER_SET_NAME, COLLATION_NAME FROM information_schema.COLUMNS"
                                + " WHERE TABLE_SCHEMA = ? AND TABLE_NAME = ? AND COLUMN_NAME = ?",
                        ps -> {
                            ps.setString(1, tableId.catalog());
                            ps.setString(2, tableId.table());
                            ps.setString(3, columnName);
                        },
                        rs -> {
                            if (!rs.next()) {
                                return null;
                            }
                            return new String[] {rs.getString(1), rs.getString(2)};
                        });
        if (metadata == null) {
            throw new IllegalArgumentException(
                    String.format(
                            "Cannot determine character set and collation for chunk key column %s.%s.%s.",
                            tableId.catalog(), tableId.table(), columnName));
        }
        String characterSet = metadata[0];
        String collation = metadata[1];
        if (compareMode == ChunkKeyCompareMode.CASE_INSENSITIVE
                && !"utf8mb4_general_ci".equalsIgnoreCase(collation)) {
            throw new IllegalArgumentException(
                    String.format(
                            "ChunkKeyCompareMode.CASE_INSENSITIVE only supports utf8mb4_general_ci for string chunk key columns, but %s.%s.%s uses collation %s.",
                            tableId.catalog(), tableId.table(), columnName, collation));
        }
        if (compareMode == ChunkKeyCompareMode.BINARY
                && !isUtf8CompatibleCharacterSet(characterSet)) {
            throw new IllegalArgumentException(
                    String.format(
                            "ChunkKeyCompareMode.BINARY compares string chunk keys by UTF-8 bytes and only supports utf8mb4, utf8mb3, utf8 and ascii character sets, but %s.%s.%s uses character set %s.",
                            tableId.catalog(), tableId.table(), columnName, characterSet));
        }
    }

    private static boolean isBinaryComparison(
            RowType splitKeyType, ChunkKeyCompareMode compareMode) {
        return compareMode == ChunkKeyCompareMode.BINARY && isCharacterKey(splitKeyType);
    }

    private static boolean isCharacterKey(RowType splitKeyType) {
        return splitKeyType.getFieldCount() == 1 && isCharacterType(splitKeyType.getTypeAt(0));
    }

    private static boolean isCharacterType(LogicalType logicalType) {
        LogicalTypeRoot typeRoot = logicalType.getTypeRoot();
        return typeRoot == LogicalTypeRoot.CHAR || typeRoot == LogicalTypeRoot.VARCHAR;
    }

    private static boolean isUtf8CompatibleCharacterSet(String characterSet) {
        return "utf8mb4".equalsIgnoreCase(characterSet)
                || "utf8mb3".equalsIgnoreCase(characterSet)
                || "utf8".equalsIgnoreCase(characterSet)
                || "ascii".equalsIgnoreCase(characterSet);
    }

    public static String quote(TableId tableId) {
        return tableId.toQuotedString('`');
    }

    private static PreparedStatement initStatement(JdbcConnection jdbc, String sql, int fetchSize)
            throws SQLException {
        final Connection connection = jdbc.connection();
        final PreparedStatement statement = connection.prepareStatement(sql);
        statement.setFetchSize(fetchSize);
        return statement;
    }

    private static void addPrimaryKeyColumnsToCondition(
            RowType pkRowType,
            StringBuilder sql,
            String predicate,
            ChunkKeyCompareMode compareMode) {
        for (int i = 0; i < pkRowType.getFieldCount(); i++) {
            boolean isBinaryMode =
                    compareMode == ChunkKeyCompareMode.BINARY
                            && isCharacterType(pkRowType.getTypeAt(i));
            if (isBinaryMode) {
                sql.append("BINARY ");
            }
            sql.append(quote(pkRowType.getFieldNames().get(i)));
            if (isBinaryMode) {
                sql.append(predicate.replace("?", "BINARY ?"));
            } else {
                sql.append(predicate);
            }
            if (i + 1 < pkRowType.getFieldCount()) {
                sql.append(" AND ");
            }
        }
    }

    private static String getPrimaryKeyColumnsProjection(RowType pkRowType) {
        StringBuilder sql = new StringBuilder();
        for (Iterator<String> fieldNamesIt = pkRowType.getFieldNames().iterator();
                fieldNamesIt.hasNext(); ) {
            sql.append(quote(fieldNamesIt.next()));
            if (fieldNamesIt.hasNext()) {
                sql.append(" , ");
            }
        }
        return sql.toString();
    }

    private static String getMaxPrimaryKeyColumnsProjection(RowType pkRowType) {
        StringBuilder sql = new StringBuilder();
        for (Iterator<String> fieldNamesIt = pkRowType.getFieldNames().iterator();
                fieldNamesIt.hasNext(); ) {
            sql.append("MAX(" + quote(fieldNamesIt.next()) + ")");
            if (fieldNamesIt.hasNext()) {
                sql.append(" , ");
            }
        }
        return sql.toString();
    }

    private static String buildSelectWithRowLimits(
            TableId tableId,
            int limit,
            String projection,
            Optional<String> condition,
            Optional<String> orderBy) {
        final StringBuilder sql = new StringBuilder("SELECT ");
        sql.append(projection).append(" FROM ");
        sql.append(quotedTableIdString(tableId));
        if (condition.isPresent()) {
            sql.append(" WHERE ").append(condition.get());
        }
        if (orderBy.isPresent()) {
            sql.append(" ORDER BY ").append(orderBy.get());
        }
        if (limit > 0) {
            sql.append(" LIMIT ").append(limit);
        }
        return sql.toString();
    }

    private static String buildSelectWithBoundaryRowLimits(
            TableId tableId,
            int limit,
            String projection,
            String maxColumnProjection,
            Optional<String> condition,
            String orderBy) {
        final StringBuilder sql = new StringBuilder("SELECT ");
        sql.append(maxColumnProjection);
        sql.append(" FROM (");
        sql.append("SELECT ");
        sql.append(projection);
        sql.append(" FROM ");
        sql.append(quotedTableIdString(tableId));
        if (condition.isPresent()) {
            sql.append(" WHERE ").append(condition.get());
        }
        sql.append(" ORDER BY ").append(orderBy).append(" LIMIT ").append(limit);
        sql.append(") T");
        return sql.toString();
    }

    private static String quotedTableIdString(TableId tableId) {
        return tableId.toQuotedString('`');
    }
}
