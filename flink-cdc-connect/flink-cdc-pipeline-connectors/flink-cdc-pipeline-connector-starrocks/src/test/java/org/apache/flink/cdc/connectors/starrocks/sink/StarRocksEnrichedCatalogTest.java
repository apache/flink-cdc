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

package org.apache.flink.cdc.connectors.starrocks.sink;

import com.starrocks.connector.flink.catalog.StarRocksCatalogException;
import com.starrocks.connector.flink.catalog.StarRocksColumn;
import org.assertj.core.api.Assertions;
import org.junit.jupiter.api.Test;

import java.lang.reflect.Proxy;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

/** Unit tests for {@link StarRocksEnrichedCatalog}. */
class StarRocksEnrichedCatalogTest {

    @Test
    void testGetColumnDefaultValueThrowsWhenColumnMissing() {
        StarRocksEnrichedCatalog catalog = catalogWithConnection(connectionReturning(false, null));

        Assertions.assertThatThrownBy(
                        () -> catalog.getColumnDefaultValue("db", "tbl", "missing_col"))
                .isInstanceOf(StarRocksCatalogException.class)
                .hasMessageContaining("Column `db`.`tbl`.`missing_col` does not exist.");
    }

    @Test
    void testGetColumnDefaultValueReturnsEmptyForSqlNullDefault() throws Exception {
        StarRocksEnrichedCatalog catalog = catalogWithConnection(connectionReturning(true, null));

        Assertions.assertThat(catalog.getColumnDefaultValue("db", "tbl", "name")).isEmpty();
    }

    @Test
    void testGetColumnDefaultValueReturnsEmptyStringDefault() throws Exception {
        StarRocksEnrichedCatalog catalog = catalogWithConnection(connectionReturning(true, ""));

        Assertions.assertThat(catalog.getColumnDefaultValue("db", "tbl", "name")).contains("");
    }

    @Test
    void testAlterColumnTypePropagatesLookupFailureWithoutExecutingAlter() {
        AtomicBoolean alterExecuted = new AtomicBoolean(false);
        StarRocksEnrichedCatalog catalog =
                new StarRocksEnrichedCatalog("jdbc:mysql://127.0.0.1:9030", "root", "") {
                    @Override
                    Connection getConnection() {
                        return connectionThrowing();
                    }

                    @Override
                    void executeUpdateStatement(String sql) {
                        alterExecuted.set(true);
                    }
                };

        Assertions.assertThatThrownBy(
                        () -> catalog.alterColumnType("db", "tbl", varcharColumn("name")))
                .isInstanceOf(StarRocksCatalogException.class)
                .hasMessageContaining("Failed to get column default value for `db`.`tbl`.`name`.")
                .cause()
                .isInstanceOf(SQLException.class)
                .hasMessageContaining("simulated metadata lookup failure");
        Assertions.assertThat(alterExecuted).isFalse();
    }

    @Test
    void testAlterColumnTypeEscapesRetrievedDefaultValueAtSetSite() throws Exception {
        AtomicReference<String> executedSql = new AtomicReference<>();
        StarRocksEnrichedCatalog catalog =
                new StarRocksEnrichedCatalog("jdbc:mysql://127.0.0.1:9030", "root", "") {
                    @Override
                    Connection getConnection() {
                        return connectionReturning(true, "a\"b\\c");
                    }

                    @Override
                    void executeUpdateStatement(String sql) {
                        executedSql.set(sql);
                    }
                };

        catalog.alterColumnType("db", "tbl", varcharColumn("name"));

        // Raw information_schema value is escaped once when set on StarRocksColumn;
        // buildColumnStmt must not escape again (#4308 contract).
        Assertions.assertThat(executedSql.get())
                .isEqualTo(
                        "ALTER TABLE `db`.`tbl` MODIFY COLUMN `name` VARCHAR(20) NULL DEFAULT \"a\\\"b\\\\c\"");
    }

    @Test
    void testAlterColumnTypeDoesNotDoubleEscapePreEscapedDefault() throws Exception {
        AtomicReference<String> executedSql = new AtomicReference<>();
        StarRocksEnrichedCatalog catalog =
                new StarRocksEnrichedCatalog("jdbc:mysql://127.0.0.1:9030", "root", "") {
                    @Override
                    void executeUpdateStatement(String sql) {
                        executedSql.set(sql);
                    }
                };

        StarRocksColumn preEscaped =
                new StarRocksColumn.Builder()
                        .setColumnName("name")
                        .setOrdinalPosition(0)
                        .setDataType("varchar")
                        .setColumnSize(20)
                        .setNullable(true)
                        .setDefaultValue("a\\\"b\\\\c")
                        .build();

        catalog.alterColumnType("db", "tbl", preEscaped);

        Assertions.assertThat(executedSql.get())
                .isEqualTo(
                        "ALTER TABLE `db`.`tbl` MODIFY COLUMN `name` VARCHAR(20) NULL DEFAULT \"a\\\"b\\\\c\"");
    }

    @Test
    void testAlterColumnTypeOmitsDefaultWhenLookupReturnsNull() throws Exception {
        AtomicReference<String> executedSql = new AtomicReference<>();
        StarRocksEnrichedCatalog catalog =
                new StarRocksEnrichedCatalog("jdbc:mysql://127.0.0.1:9030", "root", "") {
                    @Override
                    Connection getConnection() {
                        return connectionReturning(true, null);
                    }

                    @Override
                    void executeUpdateStatement(String sql) {
                        executedSql.set(sql);
                    }
                };

        catalog.alterColumnType("db", "tbl", varcharColumn("name"));

        Assertions.assertThat(executedSql.get())
                .isEqualTo("ALTER TABLE `db`.`tbl` MODIFY COLUMN `name` VARCHAR(20) NULL");
    }

    @Test
    void testAlterColumnTypePreservesEmptyStringDefault() throws Exception {
        AtomicReference<String> executedSql = new AtomicReference<>();
        StarRocksEnrichedCatalog catalog =
                new StarRocksEnrichedCatalog("jdbc:mysql://127.0.0.1:9030", "root", "") {
                    @Override
                    Connection getConnection() {
                        return connectionReturning(true, "");
                    }

                    @Override
                    void executeUpdateStatement(String sql) {
                        executedSql.set(sql);
                    }
                };

        catalog.alterColumnType("db", "tbl", varcharColumn("name"));

        Assertions.assertThat(executedSql.get())
                .isEqualTo(
                        "ALTER TABLE `db`.`tbl` MODIFY COLUMN `name` VARCHAR(20) NULL DEFAULT \"\"");
    }

    private static StarRocksEnrichedCatalog catalogWithConnection(Connection connection) {
        return new StarRocksEnrichedCatalog("jdbc:mysql://127.0.0.1:9030", "root", "") {
            @Override
            Connection getConnection() {
                return connection;
            }
        };
    }

    /** Builds a JDBC stub whose {@code prepareStatement} fails with a {@link SQLException}. */
    private static Connection connectionThrowing() {
        return proxy(
                Connection.class,
                (proxy, method, args) -> {
                    Object objectResult = handleObjectMethod(proxy, method, args);
                    if (objectResult != null || isObjectMethod(method)) {
                        return objectResult;
                    }
                    switch (method.getName()) {
                        case "prepareStatement":
                            throw new SQLException("simulated metadata lookup failure");
                        case "close":
                            return null;
                        default:
                            throw unsupported(method.getName());
                    }
                });
    }

    /**
     * Builds a JDBC stub whose query either returns no row ({@code rowPresent == false}) or a
     * single {@code COLUMN_DEFAULT} value.
     */
    private static Connection connectionReturning(boolean rowPresent, String columnDefault) {
        AtomicBoolean consumed = new AtomicBoolean(false);
        ResultSet resultSet =
                proxy(
                        ResultSet.class,
                        (proxy, method, args) -> {
                            Object objectResult = handleObjectMethod(proxy, method, args);
                            if (objectResult != null || isObjectMethod(method)) {
                                return objectResult;
                            }
                            switch (method.getName()) {
                                case "next":
                                    return rowPresent && consumed.compareAndSet(false, true);
                                case "getString":
                                    return columnDefault;
                                case "close":
                                    return null;
                                default:
                                    throw unsupported(method.getName());
                            }
                        });
        PreparedStatement statement =
                proxy(
                        PreparedStatement.class,
                        (proxy, method, args) -> {
                            Object objectResult = handleObjectMethod(proxy, method, args);
                            if (objectResult != null || isObjectMethod(method)) {
                                return objectResult;
                            }
                            switch (method.getName()) {
                                case "setObject":
                                case "close":
                                    return null;
                                case "executeQuery":
                                    return resultSet;
                                default:
                                    throw unsupported(method.getName());
                            }
                        });
        return proxy(
                Connection.class,
                (proxy, method, args) -> {
                    Object objectResult = handleObjectMethod(proxy, method, args);
                    if (objectResult != null || isObjectMethod(method)) {
                        return objectResult;
                    }
                    switch (method.getName()) {
                        case "prepareStatement":
                            return statement;
                        case "close":
                            return null;
                        case "isClosed":
                            return false;
                        default:
                            throw unsupported(method.getName());
                    }
                });
    }

    private static boolean isObjectMethod(java.lang.reflect.Method method) {
        return method.getDeclaringClass() == Object.class;
    }

    private static Object handleObjectMethod(
            Object proxy, java.lang.reflect.Method method, Object[] args) {
        if (!isObjectMethod(method)) {
            return null;
        }
        switch (method.getName()) {
            case "toString":
                return proxy.getClass().getName() + "@" + System.identityHashCode(proxy);
            case "hashCode":
                return System.identityHashCode(proxy);
            case "equals":
                return proxy == args[0];
            default:
                throw unsupported(method.getName());
        }
    }

    @SuppressWarnings("unchecked")
    private static <T> T proxy(Class<T> type, java.lang.reflect.InvocationHandler handler) {
        return (T) Proxy.newProxyInstance(type.getClassLoader(), new Class<?>[] {type}, handler);
    }

    private static UnsupportedOperationException unsupported(String methodName) {
        return new UnsupportedOperationException("Unexpected JDBC call: " + methodName);
    }

    private static StarRocksColumn varcharColumn(String name) {
        return new StarRocksColumn.Builder()
                .setColumnName(name)
                .setOrdinalPosition(0)
                .setDataType("varchar")
                .setColumnSize(20)
                .setNullable(true)
                .build();
    }
}
