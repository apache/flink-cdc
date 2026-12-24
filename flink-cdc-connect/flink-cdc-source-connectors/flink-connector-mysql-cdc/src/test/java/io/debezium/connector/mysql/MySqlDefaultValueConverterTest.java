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

package io.debezium.connector.mysql;

import io.debezium.config.CommonConnectorConfig.BinaryHandlingMode;
import io.debezium.connector.mysql.antlr.MySqlAntlrDdlParser;
import io.debezium.jdbc.JdbcValueConverters.BigIntUnsignedMode;
import io.debezium.jdbc.JdbcValueConverters.DecimalMode;
import io.debezium.jdbc.TemporalPrecisionMode;
import io.debezium.relational.Column;
import io.debezium.relational.Tables;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.math.BigDecimal;
import java.sql.Types;
import java.time.LocalDate;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;

/** Tests the default values produced from MySQL DDL. */
class MySqlDefaultValueConverterTest {

    private final MySqlValueConverters converters =
            new MySqlValueConverters(
                    DecimalMode.PRECISE,
                    TemporalPrecisionMode.ADAPTIVE_TIME_MICROSECONDS,
                    BigIntUnsignedMode.LONG,
                    BinaryHandlingMode.BYTES);
    private final MySqlDefaultValueConverter defaultConverter =
            new MySqlDefaultValueConverter(converters);

    @ParameterizedTest
    @MethodSource("defaultValues")
    void testConvertedDefault(String definition, Object expected) {
        MySqlAntlrDdlParser parser = new MySqlAntlrDdlParser(converters);
        Tables tables = new Tables();
        parser.setCurrentDatabase("test_db");
        parser.parse("CREATE TABLE t (c " + definition + ")", tables);
        Column column = tables.forTable("test_db", null, "t").columnWithName("c");

        assertThat(
                        column.defaultValueExpression()
                                .flatMap(
                                        value -> defaultConverter.parseDefaultValue(column, value)))
                .contains(expected);
    }

    @ParameterizedTest
    @ValueSource(strings = {"_utf8mb4' 42 '", "_UTF8MB4\" 42 \""})
    void testRawIntegerDefaultFromOlderSchema(String expression) {
        Column column = Column.editor().name("c").type("INT").jdbcType(Types.INTEGER).create();
        assertThat(defaultConverter.parseDefaultValue(column, expression)).contains(42);
    }

    private static Stream<Arguments> defaultValues() {
        return Stream.of(
                Arguments.of("VARCHAR(64) DEFAULT '_utf8mb4\"hello\"'", "_utf8mb4\"hello\""),
                Arguments.of("VARCHAR(64) DEFAULT '_prefix\"abc\"'", "_prefix\"abc\""),
                Arguments.of("VARCHAR(64) DEFAULT \"_utf8mb4'abc'\"", "_utf8mb4'abc'"),
                Arguments.of("VARCHAR(64) DEFAULT _utf8mb4\"hello\"", "hello"),
                Arguments.of("VARCHAR(64) DEFAULT _utf8mb4' hello '", " hello "),
                Arguments.of("VARCHAR(64) DEFAULT _utf8mb4''", ""),
                Arguments.of("VARCHAR(64) DEFAULT _utf8mb4'hello' ' world'", "hello world"),
                Arguments.of(
                        "VARCHAR(64) DEFAULT _utf8mb4'_prefix\"abc\"' COLLATE utf8mb4_bin",
                        "_prefix\"abc\""),
                Arguments.of("INT DEFAULT _UTF8MB4\" 42 \"", 42),
                Arguments.of("DECIMAL(8,2) DEFAULT _utf8mb4' 3.14 '", new BigDecimal("3.14")),
                Arguments.of(
                        "DATE DEFAULT _utf8mb4\" 2024-01-02 \"",
                        (int) LocalDate.of(2024, 1, 2).toEpochDay()));
    }
}
