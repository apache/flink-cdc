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

package org.apache.flink.cdc.connectors.postgres.utils;

import org.apache.flink.cdc.common.types.DataTypes;
import org.apache.flink.cdc.connectors.postgres.source.config.PostgresSourceConfigFactory;

import io.debezium.connector.postgresql.PgOid;
import io.debezium.connector.postgresql.PostgresConnectorConfig;
import io.debezium.connector.postgresql.PostgresType;
import io.debezium.connector.postgresql.TypeRegistry;
import io.debezium.relational.Column;
import io.debezium.relational.TableId;
import io.debezium.spi.converter.CustomConverter;
import io.debezium.spi.converter.RelationalColumn;
import org.apache.kafka.connect.data.SchemaBuilder;
import org.junit.jupiter.api.Test;

import java.sql.Types;
import java.util.Arrays;
import java.util.List;
import java.util.Properties;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/**
 * Unit tests for the column and type decisions that depend on what Debezium emits, see {@link
 * PostgresSchemaUtils#emittedColumns} and {@link PostgresTypeUtils#fromDbzColumn}.
 */
class PostgresEmittedColumnsTest {

    private static final TableId TABLE_ID = new TableId(null, "public", "products");
    private static final int UNKNOWN_OID = 99999;

    private static final Column ID =
            Column.editor()
                    .name("id")
                    .type("int4")
                    .nativeType(PgOid.INT4)
                    .jdbcType(Types.INTEGER)
                    .optional(false)
                    .create();
    private static final Column UNKNOWN = column("doc", "tsvector", UNKNOWN_OID, Types.OTHER);
    private static final Column TIMETZ = column("tz", "timetz", PgOid.TIMETZ, Types.TIME);
    private static final Column MONEY_ARRAY =
            column("prices", "_money", PgOid.MONEY_ARRAY, Types.ARRAY);

    @Test
    void testColumnWithCustomConverterIsEmitted() {
        Properties properties = new Properties();
        properties.setProperty("converters", "doc");
        properties.setProperty("doc.type", DocConverter.class.getName());

        List<Column> emitted =
                PostgresSchemaUtils.emittedColumns(
                        TABLE_ID, Arrays.asList(ID, UNKNOWN), config(properties), typeRegistry());

        assertThat(emitted).containsExactly(ID, UNKNOWN);
    }

    @Test
    void testColumnWithoutConverterIsRejected() {
        assertThatThrownBy(
                        () ->
                                PostgresSchemaUtils.emittedColumns(
                                        TABLE_ID,
                                        Arrays.asList(ID, UNKNOWN),
                                        config(new Properties()),
                                        typeRegistry()))
                .isInstanceOf(UnsupportedOperationException.class)
                .hasMessageContaining("Column 'doc' of PostgreSQL table 'public.products'")
                .hasMessageContaining("'public\\.products\\.doc'");
    }

    @Test
    void testExcludeColumnHintUsesDefaultSchemaWhenTableHasNone() {
        assertThat(
                        PostgresSchemaUtils.excludeColumnHint(
                                new TableId(null, null, "products"), "doc"))
                .contains("'public\\.products\\.doc'");
        assertThat(
                        PostgresSchemaUtils.excludeColumnHint(
                                new TableId(null, "inventory", "products"), "doc"))
                .contains("'inventory\\.products\\.doc'");
    }

    @Test
    void testUnknownTypeIsUnsupportedByDefault() {
        assertUnsupported(UNKNOWN, new Properties());
    }

    @Test
    void testUnknownTypeIsBinaryWhenDebeziumIncludesUnknownDatatypes() {
        assertThat(
                        PostgresTypeUtils.fromDbzColumn(
                                UNKNOWN, config(includeUnknown()), typeRegistry()))
                .isEqualTo(DataTypes.BYTES());
    }

    @Test
    void testUnknownTypeFollowsBinaryHandlingMode() {
        Properties properties = includeUnknown();
        properties.setProperty("binary.handling.mode", "hex");

        assertThat(PostgresTypeUtils.fromDbzColumn(UNKNOWN, config(properties), typeRegistry()))
                .isEqualTo(DataTypes.STRING());
    }

    @Test
    void testTypeKnownToDebeziumStaysUnsupportedWhenIncludingUnknownDatatypes() {
        assertUnsupported(TIMETZ, includeUnknown());
    }

    @Test
    void testTypeDebeziumNeverEmitsStaysUnsupportedWhenIncludingUnknownDatatypes() {
        assertUnsupported(MONEY_ARRAY, includeUnknown());
    }

    private static void assertUnsupported(Column column, Properties properties) {
        assertThatThrownBy(
                        () ->
                                PostgresTypeUtils.fromDbzColumn(
                                        column, config(properties), typeRegistry()))
                .isInstanceOf(UnsupportedOperationException.class)
                .hasMessageContaining("Doesn't support Postgres type '" + column.typeName() + "'")
                .hasMessageContaining("column '" + column.name() + "'")
                .hasMessageContaining("debezium.column.exclude.list");
    }

    private static Column column(String name, String typeName, int oid, int jdbcType) {
        return Column.editor()
                .name(name)
                .type(typeName)
                .nativeType(oid)
                .jdbcType(jdbcType)
                .optional(true)
                .create();
    }

    private static Properties includeUnknown() {
        Properties properties = new Properties();
        properties.setProperty("include.unknown.datatypes", "true");
        return properties;
    }

    private static PostgresConnectorConfig config(Properties debeziumProperties) {
        PostgresSourceConfigFactory factory = new PostgresSourceConfigFactory();
        factory.hostname("localhost");
        factory.username("user");
        factory.password("password");
        factory.database("db");
        factory.debeziumProperties(debeziumProperties);
        return factory.create(0).getDbzConnectorConfig();
    }

    private static TypeRegistry typeRegistry() {
        TypeRegistry typeRegistry = mock(TypeRegistry.class);
        when(typeRegistry.get(anyInt())).thenReturn(PostgresType.UNKNOWN);
        return typeRegistry;
    }

    /** Converts the 'doc' column to a string. */
    public static class DocConverter implements CustomConverter<SchemaBuilder, RelationalColumn> {

        @Override
        public void configure(Properties properties) {}

        @Override
        public void converterFor(
                RelationalColumn column, ConverterRegistration<SchemaBuilder> registration) {
            if ("doc".equals(column.name())) {
                registration.register(SchemaBuilder.string().optional(), String::valueOf);
            }
        }
    }
}
