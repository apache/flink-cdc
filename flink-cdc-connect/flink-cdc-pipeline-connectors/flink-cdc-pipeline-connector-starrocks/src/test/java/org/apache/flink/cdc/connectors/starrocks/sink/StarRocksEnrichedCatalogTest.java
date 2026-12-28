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

import java.sql.Connection;
import java.sql.SQLException;
import java.util.Collections;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

/** Unit tests for {@link StarRocksEnrichedCatalog}. */
class StarRocksEnrichedCatalogTest {

    @Test
    void testGetColumnAttributesThrowsWhenColumnMissing() {
        StarRocksEnrichedCatalog catalog = catalogWithAttributes(Collections.emptyMap());

        Assertions.assertThatThrownBy(() -> catalog.getColumnAttributes("db", "tbl", "missing_col"))
                .isInstanceOf(StarRocksCatalogException.class)
                .hasMessageContaining("Column `db`.`tbl`.`missing_col` does not exist.");
    }

    @Test
    void testGetColumnAttributesReturnsEmptyForSqlNullDefaultAndComment() throws Exception {
        StarRocksEnrichedCatalog catalog =
                catalogWithAttributes(
                        Collections.singletonMap(
                                "name",
                                new StarRocksEnrichedCatalog.ExistingColumnAttributes(
                                        Optional.empty(), Optional.empty())));

        StarRocksEnrichedCatalog.ExistingColumnAttributes attributes =
                catalog.getColumnAttributes("db", "tbl", "name");
        Assertions.assertThat(attributes.getDefaultValue()).isEmpty();
        Assertions.assertThat(attributes.getComment()).isEmpty();
    }

    @Test
    void testGetColumnAttributesWrapsSqlException() {
        StarRocksEnrichedCatalog catalog =
                new StarRocksEnrichedCatalog("jdbc:mysql://127.0.0.1:9030", "root", "") {
                    @Override
                    Connection getConnection() {
                        throw new RuntimeException(
                                new SQLException("simulated metadata lookup failure"));
                    }
                };

        Assertions.assertThatThrownBy(() -> catalog.getColumnAttributes("db", "tbl", "name"))
                .isInstanceOf(StarRocksCatalogException.class)
                .hasMessageContaining("Failed to get column attributes for `db`.`tbl`.`name`.")
                .rootCause()
                .isInstanceOf(SQLException.class)
                .hasMessageContaining("simulated metadata lookup failure");
    }

    @Test
    void testAlterColumnTypePropagatesLookupFailureWithoutExecutingAlter() {
        AtomicBoolean alterExecuted = new AtomicBoolean(false);
        StarRocksEnrichedCatalog catalog =
                new StarRocksEnrichedCatalog("jdbc:mysql://127.0.0.1:9030", "root", "") {
                    @Override
                    StarRocksEnrichedCatalog.ExistingColumnAttributes getColumnAttributes(
                            String databaseName, String tableName, String columnName) {
                        throw new StarRocksCatalogException(
                                "Failed to get column attributes for `db`.`tbl`.`name`.",
                                new SQLException("simulated metadata lookup failure"));
                    }

                    @Override
                    void executeUpdateStatement(String sql) {
                        alterExecuted.set(true);
                    }
                };

        Assertions.assertThatThrownBy(
                        () -> catalog.alterColumnType("db", "tbl", varcharColumn("name")))
                .isInstanceOf(StarRocksCatalogException.class)
                .hasMessageContaining("Failed to get column attributes for `db`.`tbl`.`name`.");
        Assertions.assertThat(alterExecuted).isFalse();
    }

    @Test
    void testAlterColumnTypeEscapesRetrievedDefaultAndComment() throws Exception {
        AtomicReference<String> executedSql = new AtomicReference<>();
        StarRocksEnrichedCatalog catalog =
                catalogForAlter(
                        Collections.singletonMap(
                                "name",
                                new StarRocksEnrichedCatalog.ExistingColumnAttributes(
                                        Optional.of("a\"b\\c"), Optional.of("c\"d\\e"))),
                        executedSql);

        catalog.alterColumnType("db", "tbl", varcharColumn("name"));

        Assertions.assertThat(executedSql.get())
                .isEqualTo(
                        "ALTER TABLE `db`.`tbl` MODIFY COLUMN `name` VARCHAR(20) NULL"
                                + " DEFAULT \"a\\\"b\\\\c\" COMMENT \"c\\\"d\\\\e\"");
    }

    @Test
    void testAlterColumnTypeDoesNotDoubleEscapePreEscapedAttributes() throws Exception {
        AtomicReference<String> executedSql = new AtomicReference<>();
        StarRocksEnrichedCatalog catalog =
                catalogForAlter(
                        Collections.singletonMap(
                                "name",
                                new StarRocksEnrichedCatalog.ExistingColumnAttributes(
                                        Optional.of("raw-default"), Optional.of("raw-comment"))),
                        executedSql);

        StarRocksColumn preEscaped =
                new StarRocksColumn.Builder()
                        .setColumnName("name")
                        .setOrdinalPosition(0)
                        .setDataType("varchar")
                        .setColumnSize(20)
                        .setNullable(true)
                        .setDefaultValue("a\\\"b\\\\c")
                        .setColumnComment("c\\\"d\\\\e")
                        .build();

        catalog.alterColumnType("db", "tbl", preEscaped);

        Assertions.assertThat(executedSql.get())
                .isEqualTo(
                        "ALTER TABLE `db`.`tbl` MODIFY COLUMN `name` VARCHAR(20) NULL"
                                + " DEFAULT \"a\\\"b\\\\c\" COMMENT \"c\\\"d\\\\e\"");
    }

    @Test
    void testAlterColumnTypeOmitsDefaultAndCommentWhenLookupReturnsNull() throws Exception {
        AtomicReference<String> executedSql = new AtomicReference<>();
        StarRocksEnrichedCatalog catalog =
                catalogForAlter(
                        Collections.singletonMap(
                                "name",
                                new StarRocksEnrichedCatalog.ExistingColumnAttributes(
                                        Optional.empty(), Optional.empty())),
                        executedSql);

        catalog.alterColumnType("db", "tbl", varcharColumn("name"));

        Assertions.assertThat(executedSql.get())
                .isEqualTo("ALTER TABLE `db`.`tbl` MODIFY COLUMN `name` VARCHAR(20) NULL");
    }

    @Test
    void testAlterColumnTypePreservesEmptyStringDefault() throws Exception {
        AtomicReference<String> executedSql = new AtomicReference<>();
        StarRocksEnrichedCatalog catalog =
                catalogForAlter(
                        Collections.singletonMap(
                                "name",
                                new StarRocksEnrichedCatalog.ExistingColumnAttributes(
                                        Optional.of(""), Optional.empty())),
                        executedSql);

        catalog.alterColumnType("db", "tbl", varcharColumn("name"));

        Assertions.assertThat(executedSql.get())
                .isEqualTo(
                        "ALTER TABLE `db`.`tbl` MODIFY COLUMN `name` VARCHAR(20) NULL DEFAULT \"\"");
    }

    @Test
    void testAlterColumnTypeMatchesExistingColumnCaseInsensitively() throws Exception {
        AtomicReference<String> executedSql = new AtomicReference<>();
        StarRocksEnrichedCatalog catalog =
                catalogForAlter(
                        Collections.singletonMap(
                                "b",
                                new StarRocksEnrichedCatalog.ExistingColumnAttributes(
                                        Optional.of("xyz"), Optional.of("abc"))),
                        executedSql);

        catalog.alterColumnType("db", "tbl", varcharColumn("B"));

        Assertions.assertThat(executedSql.get())
                .isEqualTo(
                        "ALTER TABLE `db`.`tbl` MODIFY COLUMN `B` VARCHAR(20) NULL"
                                + " DEFAULT \"xyz\" COMMENT \"abc\"");
    }

    private static StarRocksEnrichedCatalog.ExistingColumnAttributes attributesFor(
            Map<String, StarRocksEnrichedCatalog.ExistingColumnAttributes> attributes,
            String databaseName,
            String tableName,
            String columnName) {
        StarRocksEnrichedCatalog.ExistingColumnAttributes result =
                attributes.get(columnName.toLowerCase(Locale.ROOT));
        if (result == null) {
            throw new StarRocksCatalogException(
                    String.format(
                            "Column `%s`.`%s`.`%s` does not exist.",
                            databaseName, tableName, columnName));
        }
        return result;
    }

    private static StarRocksEnrichedCatalog catalogWithAttributes(
            Map<String, StarRocksEnrichedCatalog.ExistingColumnAttributes> attributes) {
        return new StarRocksEnrichedCatalog("jdbc:mysql://127.0.0.1:9030", "root", "") {
            @Override
            StarRocksEnrichedCatalog.ExistingColumnAttributes getColumnAttributes(
                    String databaseName, String tableName, String columnName) {
                return attributesFor(attributes, databaseName, tableName, columnName);
            }
        };
    }

    private static StarRocksEnrichedCatalog catalogForAlter(
            Map<String, StarRocksEnrichedCatalog.ExistingColumnAttributes> attributes,
            AtomicReference<String> executedSql) {
        return new StarRocksEnrichedCatalog("jdbc:mysql://127.0.0.1:9030", "root", "") {
            @Override
            StarRocksEnrichedCatalog.ExistingColumnAttributes getColumnAttributes(
                    String databaseName, String tableName, String columnName) {
                return attributesFor(attributes, databaseName, tableName, columnName);
            }

            @Override
            void executeUpdateStatement(String sql) {
                executedSql.set(sql);
            }
        };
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
