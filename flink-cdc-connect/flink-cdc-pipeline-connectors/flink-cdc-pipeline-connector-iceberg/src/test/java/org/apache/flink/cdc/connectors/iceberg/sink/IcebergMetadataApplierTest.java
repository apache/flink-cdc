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

package org.apache.flink.cdc.connectors.iceberg.sink;

import org.apache.flink.cdc.common.event.AddColumnEvent;
import org.apache.flink.cdc.common.event.AlterColumnTypeEvent;
import org.apache.flink.cdc.common.event.CreateTableEvent;
import org.apache.flink.cdc.common.event.DropColumnEvent;
import org.apache.flink.cdc.common.event.RenameColumnEvent;
import org.apache.flink.cdc.common.event.TableId;
import org.apache.flink.cdc.common.exceptions.UnsupportedSchemaChangeEventException;
import org.apache.flink.cdc.common.schema.Column;
import org.apache.flink.cdc.common.schema.PhysicalColumn;
import org.apache.flink.cdc.common.schema.Schema;
import org.apache.flink.cdc.common.types.DataType;
import org.apache.flink.cdc.common.types.DataTypes;
import org.apache.flink.cdc.connectors.iceberg.sink.utils.HiveContainer;
import org.apache.flink.cdc.shaded.guava33.com.google.common.collect.ImmutableMap;

import org.apache.hadoop.conf.Configuration;
import org.apache.iceberg.CatalogUtil;
import org.apache.iceberg.Table;
import org.apache.iceberg.catalog.Catalog;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.expressions.Literal;
import org.apache.iceberg.types.TypeUtil;
import org.apache.iceberg.types.Types;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.testcontainers.lifecycle.Startables;

import java.io.File;
import java.math.BigDecimal;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** A test for {@link IcebergMetadataApplier}. */
public class IcebergMetadataApplierTest {

    @TempDir public static java.nio.file.Path temporaryFolder;

    @Test
    public void testApplySchemaChangeHiveCatalog() throws InterruptedException {
        File warehouse = new File(temporaryFolder.toFile(), UUID.randomUUID().toString());
        if (!warehouse.exists()) {
            warehouse.mkdirs();
        }
        warehouse.setExecutable(true, false);
        HiveContainer hiveContainer = new HiveContainer(warehouse.getAbsolutePath());
        Startables.deepStart(Stream.of(hiveContainer)).join();
        Thread.sleep(20000);
        Map<String, String> catalogOptions = new HashMap<>();
        catalogOptions.put("type", "hive");
        catalogOptions.put("warehouse", warehouse.toString());
        catalogOptions.put("cache-enabled", "false");
        catalogOptions.put("uri", hiveContainer.getMetastoreUri());
        runSchemaChangeTest(catalogOptions);
    }

    @Test
    public void testApplySchemaChangeHadoopCatalog() throws InterruptedException {
        Map<String, String> catalogOptions = new HashMap<>();
        String warehouse =
                new File(temporaryFolder.toFile(), UUID.randomUUID().toString()).toString();
        catalogOptions.put("type", "hadoop");
        catalogOptions.put("warehouse", warehouse);
        catalogOptions.put("cache-enabled", "false");
        runSchemaChangeTest(catalogOptions);
    }

    public void runSchemaChangeTest(Map<String, String> catalogOptions) {
        Catalog catalog =
                CatalogUtil.buildIcebergCatalog(
                        "cdc-iceberg-catalog", catalogOptions, new Configuration());

        IcebergMetadataApplier icebergMetadataApplier = new IcebergMetadataApplier(catalogOptions);
        String defaultTableId = "test.iceberg_table";
        TableId tableId = TableId.parse(defaultTableId);

        // Create Table.
        CreateTableEvent createTableEvent =
                new CreateTableEvent(
                        tableId,
                        Schema.newBuilder()
                                .physicalColumn(
                                        "id",
                                        DataTypes.BIGINT().notNull(),
                                        "column for id",
                                        "AUTO_DECREMENT()")
                                .physicalColumn(
                                        "name",
                                        DataTypes.VARCHAR(255).notNull(),
                                        "column for name",
                                        "John Smith")
                                .physicalColumn(
                                        "tinyIntCol",
                                        DataTypes.TINYINT(),
                                        "column for tinyIntCol",
                                        "1")
                                .physicalColumn(
                                        "description",
                                        DataTypes.STRING(),
                                        "column for descriptions",
                                        "not important")
                                .physicalColumn(
                                        "bool_column",
                                        DataTypes.BOOLEAN(),
                                        "column for bool",
                                        "false")
                                .physicalColumn(
                                        "float_column",
                                        DataTypes.FLOAT(),
                                        "column for float",
                                        "1.0")
                                .physicalColumn(
                                        "double_column",
                                        DataTypes.DOUBLE(),
                                        "column for double",
                                        "1.0")
                                .physicalColumn(
                                        "decimal_column",
                                        DataTypes.DECIMAL(10, 2),
                                        "column for decimal",
                                        "1.0")
                                .primaryKey("id")
                                .partitionKey("id", "name")
                                .build());
        icebergMetadataApplier.applySchemaChange(createTableEvent);
        Table table = catalog.loadTable(TableIdentifier.parse(defaultTableId));
        org.apache.iceberg.Schema schema =
                new org.apache.iceberg.Schema(
                        0,
                        Arrays.asList(
                                Types.NestedField.of(
                                        1, false, "id", Types.LongType.get(), "column for id"),
                                Types.NestedField.of(
                                        2,
                                        false,
                                        "name",
                                        Types.StringType.get(),
                                        "column for name"),
                                Types.NestedField.of(
                                        3,
                                        true,
                                        "tinyIntCol",
                                        Types.IntegerType.get(),
                                        "column for tinyIntCol"),
                                Types.NestedField.of(
                                        4,
                                        true,
                                        "description",
                                        Types.StringType.get(),
                                        "column for descriptions"),
                                Types.NestedField.of(
                                        5,
                                        true,
                                        "bool_column",
                                        Types.BooleanType.get(),
                                        "column for bool"),
                                Types.NestedField.of(
                                        6,
                                        true,
                                        "float_column",
                                        Types.FloatType.get(),
                                        "column for float"),
                                Types.NestedField.of(
                                        7,
                                        true,
                                        "double_column",
                                        Types.DoubleType.get(),
                                        "column for double"),
                                Types.NestedField.of(
                                        8,
                                        true,
                                        "decimal_column",
                                        Types.DecimalType.of(10, 2),
                                        "column for decimal")),
                        new HashSet<>(Collections.singletonList(1)));
        assertThat(table.schema().sameSchema(schema)).isTrue();

        // Add column.
        AddColumnEvent addColumnEvent =
                new AddColumnEvent(
                        tableId,
                        Collections.singletonList(
                                AddColumnEvent.last(
                                        new PhysicalColumn(
                                                "newIntColumn",
                                                DataTypes.INT(),
                                                "comment for newIntColumn",
                                                "not important"))));
        icebergMetadataApplier.applySchemaChange(addColumnEvent);
        table = catalog.loadTable(TableIdentifier.parse(defaultTableId));
        schema =
                new org.apache.iceberg.Schema(
                        0,
                        Arrays.asList(
                                Types.NestedField.of(
                                        1, false, "id", Types.LongType.get(), "column for id"),
                                Types.NestedField.of(
                                        2,
                                        false,
                                        "name",
                                        Types.StringType.get(),
                                        "column for name"),
                                Types.NestedField.of(
                                        3,
                                        true,
                                        "tinyIntCol",
                                        Types.IntegerType.get(),
                                        "column for tinyIntCol"),
                                Types.NestedField.of(
                                        4,
                                        true,
                                        "description",
                                        Types.StringType.get(),
                                        "column for descriptions"),
                                Types.NestedField.of(
                                        5,
                                        true,
                                        "bool_column",
                                        Types.BooleanType.get(),
                                        "column for bool"),
                                Types.NestedField.of(
                                        6,
                                        true,
                                        "float_column",
                                        Types.FloatType.get(),
                                        "column for float"),
                                Types.NestedField.of(
                                        7,
                                        true,
                                        "double_column",
                                        Types.DoubleType.get(),
                                        "column for double"),
                                Types.NestedField.of(
                                        8,
                                        true,
                                        "decimal_column",
                                        Types.DecimalType.of(10, 2),
                                        "column for decimal"),
                                Types.NestedField.of(
                                        9,
                                        true,
                                        "newIntColumn",
                                        Types.IntegerType.get(),
                                        "comment for newIntColumn")),
                        new HashSet<>(Collections.singletonList(1)));
        assertThat(table.schema().sameSchema(schema)).isTrue();

        // Drop Column.
        DropColumnEvent dropColumnEvent =
                new DropColumnEvent(tableId, Collections.singletonList("description"));
        icebergMetadataApplier.applySchemaChange(dropColumnEvent);
        table = catalog.loadTable(TableIdentifier.parse(defaultTableId));
        schema =
                new org.apache.iceberg.Schema(
                        0,
                        Arrays.asList(
                                Types.NestedField.of(
                                        1, false, "id", Types.LongType.get(), "column for id"),
                                Types.NestedField.of(
                                        2,
                                        false,
                                        "name",
                                        Types.StringType.get(),
                                        "column for name"),
                                Types.NestedField.of(
                                        3,
                                        true,
                                        "tinyIntCol",
                                        Types.IntegerType.get(),
                                        "column for tinyIntCol"),
                                Types.NestedField.of(
                                        5,
                                        true,
                                        "bool_column",
                                        Types.BooleanType.get(),
                                        "column for bool"),
                                Types.NestedField.of(
                                        6,
                                        true,
                                        "float_column",
                                        Types.FloatType.get(),
                                        "column for float"),
                                Types.NestedField.of(
                                        7,
                                        true,
                                        "double_column",
                                        Types.DoubleType.get(),
                                        "column for double"),
                                Types.NestedField.of(
                                        8,
                                        true,
                                        "decimal_column",
                                        Types.DecimalType.of(10, 2),
                                        "column for decimal"),
                                Types.NestedField.of(
                                        9,
                                        true,
                                        "newIntColumn",
                                        Types.IntegerType.get(),
                                        "comment for newIntColumn")),
                        new HashSet<>(Collections.singletonList(1)));
        assertThat(table.schema().sameSchema(schema)).isTrue();

        // Rename Column.
        RenameColumnEvent renameColumnEvent =
                new RenameColumnEvent(tableId, ImmutableMap.of("newIntColumn", "renamedIntColumn"));
        icebergMetadataApplier.applySchemaChange(renameColumnEvent);
        table = catalog.loadTable(TableIdentifier.parse(defaultTableId));
        schema =
                new org.apache.iceberg.Schema(
                        0,
                        Arrays.asList(
                                Types.NestedField.of(
                                        1, false, "id", Types.LongType.get(), "column for id"),
                                Types.NestedField.of(
                                        2,
                                        false,
                                        "name",
                                        Types.StringType.get(),
                                        "column for name"),
                                Types.NestedField.of(
                                        3,
                                        true,
                                        "tinyIntCol",
                                        Types.IntegerType.get(),
                                        "column for tinyIntCol"),
                                Types.NestedField.of(
                                        5,
                                        true,
                                        "bool_column",
                                        Types.BooleanType.get(),
                                        "column for bool"),
                                Types.NestedField.of(
                                        6,
                                        true,
                                        "float_column",
                                        Types.FloatType.get(),
                                        "column for float"),
                                Types.NestedField.of(
                                        7,
                                        true,
                                        "double_column",
                                        Types.DoubleType.get(),
                                        "column for double"),
                                Types.NestedField.of(
                                        8,
                                        true,
                                        "decimal_column",
                                        Types.DecimalType.of(10, 2),
                                        "column for decimal"),
                                Types.NestedField.of(
                                        9,
                                        true,
                                        "renamedIntColumn",
                                        Types.IntegerType.get(),
                                        "comment for newIntColumn")),
                        new HashSet<>(Collections.singletonList(1)));
        assertThat(table.schema().sameSchema(schema)).isTrue();

        // Alter Column Type.
        AlterColumnTypeEvent alterColumnTypeEvent =
                new AlterColumnTypeEvent(
                        tableId, ImmutableMap.of("renamedIntColumn", DataTypes.BIGINT()));
        icebergMetadataApplier.applySchemaChange(alterColumnTypeEvent);
        table = catalog.loadTable(TableIdentifier.parse(defaultTableId));
        schema =
                new org.apache.iceberg.Schema(
                        0,
                        Arrays.asList(
                                Types.NestedField.of(
                                        1, false, "id", Types.LongType.get(), "column for id"),
                                Types.NestedField.of(
                                        2,
                                        false,
                                        "name",
                                        Types.StringType.get(),
                                        "column for name"),
                                Types.NestedField.of(
                                        3,
                                        true,
                                        "tinyIntCol",
                                        Types.IntegerType.get(),
                                        "column for tinyIntCol"),
                                Types.NestedField.of(
                                        5,
                                        true,
                                        "bool_column",
                                        Types.BooleanType.get(),
                                        "column for bool"),
                                Types.NestedField.of(
                                        6,
                                        true,
                                        "float_column",
                                        Types.FloatType.get(),
                                        "column for float"),
                                Types.NestedField.of(
                                        7,
                                        true,
                                        "double_column",
                                        Types.DoubleType.get(),
                                        "column for double"),
                                Types.NestedField.of(
                                        8,
                                        true,
                                        "decimal_column",
                                        Types.DecimalType.of(10, 2),
                                        "column for decimal"),
                                Types.NestedField.of(
                                        9,
                                        true,
                                        "renamedIntColumn",
                                        Types.LongType.get(),
                                        "comment for newIntColumn")),
                        new HashSet<>(Collections.singletonList(1)));
        assertThat(table.schema().sameSchema(schema)).isTrue();
    }

    @Test
    public void testApplySchemaChangeWithDefaultValuesFormatV3() {
        Map<String, String> catalogOptions = new HashMap<>();
        String warehouse =
                new File(temporaryFolder.toFile(), UUID.randomUUID().toString()).toString();
        catalogOptions.put("type", "hadoop");
        catalogOptions.put("warehouse", warehouse);
        catalogOptions.put("cache-enabled", "false");

        Map<String, String> tableOptions = new HashMap<>();
        tableOptions.put("format-version", "3");

        Catalog catalog =
                CatalogUtil.buildIcebergCatalog(
                        "cdc-iceberg-catalog", catalogOptions, new Configuration());

        IcebergMetadataApplier icebergMetadataApplier =
                new IcebergMetadataApplier(catalogOptions, tableOptions, new HashMap<>());
        String defaultTableId = "test.iceberg_table";
        TableId tableId = TableId.parse(defaultTableId);

        // Create Table with default values.
        CreateTableEvent createTableEvent =
                new CreateTableEvent(
                        tableId,
                        Schema.newBuilder()
                                .physicalColumn(
                                        "id",
                                        DataTypes.BIGINT().notNull(),
                                        "column for id",
                                        "AUTO_DECREMENT()")
                                .physicalColumn(
                                        "name",
                                        DataTypes.VARCHAR(255).notNull(),
                                        "column for name",
                                        "John Smith")
                                .physicalColumn(
                                        "tinyIntCol",
                                        DataTypes.TINYINT(),
                                        "column for tinyIntCol",
                                        "1")
                                .physicalColumn(
                                        "description",
                                        DataTypes.STRING(),
                                        "column for descriptions",
                                        "not important")
                                .physicalColumn(
                                        "bool_column",
                                        DataTypes.BOOLEAN(),
                                        "column for bool",
                                        "false")
                                .physicalColumn(
                                        "float_column",
                                        DataTypes.FLOAT(),
                                        "column for float",
                                        "1.0")
                                .physicalColumn(
                                        "double_column",
                                        DataTypes.DOUBLE(),
                                        "column for double",
                                        "1.0")
                                .physicalColumn(
                                        "decimal_column",
                                        DataTypes.DECIMAL(10, 2),
                                        "column for decimal",
                                        "1.0")
                                .primaryKey("id")
                                .partitionKey("id", "name")
                                .build());
        icebergMetadataApplier.applySchemaChange(createTableEvent);
        Table table = catalog.loadTable(TableIdentifier.parse(defaultTableId));

        // Verify default values are applied on format v3.
        org.apache.iceberg.Schema schemaWithDefaults =
                new org.apache.iceberg.Schema(
                        0,
                        Arrays.asList(
                                Types.NestedField.builder()
                                        .withId(1)
                                        .asRequired()
                                        .withName("id")
                                        .ofType(Types.LongType.get())
                                        .withDoc("column for id")
                                        .build(),
                                Types.NestedField.builder()
                                        .withId(2)
                                        .asRequired()
                                        .withName("name")
                                        .ofType(Types.StringType.get())
                                        .withDoc("column for name")
                                        .withWriteDefault(Literal.of("John Smith"))
                                        .build(),
                                Types.NestedField.builder()
                                        .withId(3)
                                        .asOptional()
                                        .withName("tinyIntCol")
                                        .ofType(Types.IntegerType.get())
                                        .withDoc("column for tinyIntCol")
                                        .withWriteDefault(Literal.of(1))
                                        .build(),
                                Types.NestedField.builder()
                                        .withId(4)
                                        .asOptional()
                                        .withName("description")
                                        .ofType(Types.StringType.get())
                                        .withDoc("column for descriptions")
                                        .withWriteDefault(Literal.of("not important"))
                                        .build(),
                                Types.NestedField.builder()
                                        .withId(5)
                                        .asOptional()
                                        .withName("bool_column")
                                        .ofType(Types.BooleanType.get())
                                        .withDoc("column for bool")
                                        .withWriteDefault(Literal.of(false))
                                        .build(),
                                Types.NestedField.builder()
                                        .withId(6)
                                        .asOptional()
                                        .withName("float_column")
                                        .ofType(Types.FloatType.get())
                                        .withDoc("column for float")
                                        .withWriteDefault(Literal.of(1.0f))
                                        .build(),
                                Types.NestedField.builder()
                                        .withId(7)
                                        .asOptional()
                                        .withName("double_column")
                                        .ofType(Types.DoubleType.get())
                                        .withDoc("column for double")
                                        .withWriteDefault(Literal.of(1.0d))
                                        .build(),
                                Types.NestedField.builder()
                                        .withId(8)
                                        .asOptional()
                                        .withName("decimal_column")
                                        .ofType(Types.DecimalType.of(10, 2))
                                        .withDoc("column for decimal")
                                        .withWriteDefault(Literal.of(new BigDecimal("1.00")))
                                        .build()),
                        new HashSet<>(Collections.singletonList(1)));
        assertThat(table.schema().sameSchema(schemaWithDefaults)).isTrue();

        // Verify that schema without default values is NOT the same.
        org.apache.iceberg.Schema schemaWithoutDefaults =
                new org.apache.iceberg.Schema(
                        0,
                        Arrays.asList(
                                Types.NestedField.of(
                                        1, false, "id", Types.LongType.get(), "column for id"),
                                Types.NestedField.of(
                                        2,
                                        false,
                                        "name",
                                        Types.StringType.get(),
                                        "column for name"),
                                Types.NestedField.of(
                                        3,
                                        true,
                                        "tinyIntCol",
                                        Types.IntegerType.get(),
                                        "column for tinyIntCol"),
                                Types.NestedField.of(
                                        4,
                                        true,
                                        "description",
                                        Types.StringType.get(),
                                        "column for descriptions"),
                                Types.NestedField.of(
                                        5,
                                        true,
                                        "bool_column",
                                        Types.BooleanType.get(),
                                        "column for bool"),
                                Types.NestedField.of(
                                        6,
                                        true,
                                        "float_column",
                                        Types.FloatType.get(),
                                        "column for float"),
                                Types.NestedField.of(
                                        7,
                                        true,
                                        "double_column",
                                        Types.DoubleType.get(),
                                        "column for double"),
                                Types.NestedField.of(
                                        8,
                                        true,
                                        "decimal_column",
                                        Types.DecimalType.of(10, 2),
                                        "column for decimal")),
                        new HashSet<>(Collections.singletonList(1)));
        assertThat(table.schema().sameSchema(schemaWithoutDefaults)).isFalse();

        // Add column with default value on format v3.
        AddColumnEvent addColumnEvent =
                new AddColumnEvent(
                        tableId,
                        Collections.singletonList(
                                AddColumnEvent.last(
                                        new PhysicalColumn(
                                                "newIntColumn",
                                                DataTypes.INT(),
                                                "comment for newIntColumn",
                                                "42"))));
        icebergMetadataApplier.applySchemaChange(addColumnEvent);
        table = catalog.loadTable(TableIdentifier.parse(defaultTableId));
        org.apache.iceberg.Schema schemaAfterAddColumn =
                new org.apache.iceberg.Schema(
                        0,
                        Arrays.asList(
                                Types.NestedField.builder()
                                        .withId(1)
                                        .asRequired()
                                        .withName("id")
                                        .ofType(Types.LongType.get())
                                        .withDoc("column for id")
                                        .build(),
                                Types.NestedField.builder()
                                        .withId(2)
                                        .asRequired()
                                        .withName("name")
                                        .ofType(Types.StringType.get())
                                        .withDoc("column for name")
                                        .withWriteDefault(Literal.of("John Smith"))
                                        .build(),
                                Types.NestedField.builder()
                                        .withId(3)
                                        .asOptional()
                                        .withName("tinyIntCol")
                                        .ofType(Types.IntegerType.get())
                                        .withDoc("column for tinyIntCol")
                                        .withWriteDefault(Literal.of(1))
                                        .build(),
                                Types.NestedField.builder()
                                        .withId(4)
                                        .asOptional()
                                        .withName("description")
                                        .ofType(Types.StringType.get())
                                        .withDoc("column for descriptions")
                                        .withWriteDefault(Literal.of("not important"))
                                        .build(),
                                Types.NestedField.builder()
                                        .withId(5)
                                        .asOptional()
                                        .withName("bool_column")
                                        .ofType(Types.BooleanType.get())
                                        .withDoc("column for bool")
                                        .withWriteDefault(Literal.of(false))
                                        .build(),
                                Types.NestedField.builder()
                                        .withId(6)
                                        .asOptional()
                                        .withName("float_column")
                                        .ofType(Types.FloatType.get())
                                        .withDoc("column for float")
                                        .withWriteDefault(Literal.of(1.0f))
                                        .build(),
                                Types.NestedField.builder()
                                        .withId(7)
                                        .asOptional()
                                        .withName("double_column")
                                        .ofType(Types.DoubleType.get())
                                        .withDoc("column for double")
                                        .withWriteDefault(Literal.of(1.0d))
                                        .build(),
                                Types.NestedField.builder()
                                        .withId(8)
                                        .asOptional()
                                        .withName("decimal_column")
                                        .ofType(Types.DecimalType.of(10, 2))
                                        .withDoc("column for decimal")
                                        .withWriteDefault(Literal.of(new BigDecimal("1.00")))
                                        .build(),
                                Types.NestedField.builder()
                                        .withId(9)
                                        .asOptional()
                                        .withName("newIntColumn")
                                        .ofType(Types.IntegerType.get())
                                        .withDoc("comment for newIntColumn")
                                        .withInitialDefault(Literal.of(42))
                                        .withWriteDefault(Literal.of(42))
                                        .build()),
                        new HashSet<>(Collections.singletonList(1)));
        assertThat(table.schema().sameSchema(schemaAfterAddColumn)).isTrue();
    }

    @Test
    void testAlterArrayColumnToSameType() {
        Map<String, String> catalogOptions = createHadoopCatalogOptions();
        Catalog catalog =
                CatalogUtil.buildIcebergCatalog(
                        "cdc-iceberg-catalog", catalogOptions, new Configuration());
        IcebergMetadataApplier icebergMetadataApplier = new IcebergMetadataApplier(catalogOptions);
        TableId tableId = TableId.parse("test.items");
        icebergMetadataApplier.applySchemaChange(
                new CreateTableEvent(
                        tableId,
                        Schema.newBuilder()
                                .physicalColumn("id", DataTypes.BIGINT().notNull())
                                .physicalColumn("tags", DataTypes.ARRAY(DataTypes.STRING()))
                                .physicalColumn(
                                        "matrix",
                                        DataTypes.ARRAY(DataTypes.ARRAY(DataTypes.INT().notNull())))
                                .primaryKey("id")
                                .build()));
        org.apache.iceberg.Schema schemaBefore = loadSchema(catalog, tableId);

        // ALTER TABLE items MODIFY tags SET('a', 'b', 'c') changes members but not the CDC type.
        Map<String, DataType> typeMapping = new LinkedHashMap<>();
        typeMapping.put("tags", DataTypes.ARRAY(DataTypes.STRING()));
        typeMapping.put("matrix", DataTypes.ARRAY(DataTypes.ARRAY(DataTypes.INT().notNull())));
        icebergMetadataApplier.applySchemaChange(new AlterColumnTypeEvent(tableId, typeMapping));

        org.apache.iceberg.Schema schemaAfter = loadSchema(catalog, tableId);
        assertThat(schemaAfter.asStruct()).isEqualTo(schemaBefore.asStruct());
        assertThat(schemaAfter.identifierFieldIds()).isEqualTo(schemaBefore.identifierFieldIds());
    }

    @Test
    void testAlterArrayColumnNullabilityWithPrimitiveColumn() {
        Map<String, String> catalogOptions = createHadoopCatalogOptions();
        Catalog catalog =
                CatalogUtil.buildIcebergCatalog(
                        "cdc-iceberg-catalog", catalogOptions, new Configuration());
        IcebergMetadataApplier icebergMetadataApplier = new IcebergMetadataApplier(catalogOptions);
        TableId tableId = TableId.parse("test.items");
        icebergMetadataApplier.applySchemaChange(
                new CreateTableEvent(
                        tableId,
                        Schema.newBuilder()
                                .physicalColumn("id", DataTypes.BIGINT().notNull())
                                .physicalColumn(
                                        "tags", DataTypes.ARRAY(DataTypes.STRING()).notNull())
                                .physicalColumn("cnt", DataTypes.INT())
                                .primaryKey("id")
                                .build()));
        Types.NestedField tagsBefore = loadSchema(catalog, tableId).findField("tags");
        assertThat(tagsBefore.isRequired()).isTrue();

        Map<String, DataType> typeMapping = new LinkedHashMap<>();
        typeMapping.put("tags", DataTypes.ARRAY(DataTypes.STRING()));
        typeMapping.put("cnt", DataTypes.BIGINT());
        icebergMetadataApplier.applySchemaChange(new AlterColumnTypeEvent(tableId, typeMapping));

        org.apache.iceberg.Schema schemaAfter = loadSchema(catalog, tableId);
        Types.NestedField tagsAfter = schemaAfter.findField("tags");
        assertThat(tagsAfter.isOptional()).isTrue();
        assertThat(tagsAfter.fieldId()).isEqualTo(tagsBefore.fieldId());
        assertThat(tagsAfter.type()).isEqualTo(tagsBefore.type());
        assertThat(schemaAfter.findField("cnt").type()).isEqualTo(Types.LongType.get());
    }

    static Stream<Arguments> incompatibleArrayTypeChanges() {
        return Stream.of(
                Arguments.of(
                        "tags", DataTypes.ARRAY(DataTypes.INT()), "list<string>", "ARRAY<INT>"),
                Arguments.of(
                        "tags",
                        DataTypes.ARRAY(DataTypes.STRING().notNull()),
                        "list<string>",
                        "ARRAY<STRING NOT NULL>"),
                Arguments.of("longs", DataTypes.ARRAY(DataTypes.INT()), "list<long>", "ARRAY<INT>"),
                Arguments.of(
                        "ints",
                        DataTypes.ARRAY(DataTypes.MAP(DataTypes.STRING(), DataTypes.INT())),
                        "list<int>",
                        "ARRAY<MAP<"),
                Arguments.of(
                        "ints",
                        DataTypes.ARRAY(DataTypes.ROW(DataTypes.FIELD("a", DataTypes.INT()))),
                        "list<int>",
                        "ARRAY<ROW<"),
                Arguments.of(
                        "matrix",
                        DataTypes.ARRAY(DataTypes.ARRAY(DataTypes.STRING().notNull())),
                        "list<list<string>>",
                        "ARRAY<ARRAY<STRING NOT NULL>>"),
                Arguments.of("tags", DataTypes.STRING(), "list<string>", "STRING"),
                Arguments.of(
                        "name", DataTypes.ARRAY(DataTypes.STRING()), "string", "ARRAY<STRING>"));
    }

    @ParameterizedTest
    @MethodSource("incompatibleArrayTypeChanges")
    void testAlterArrayColumnToIncompatibleType(
            String columnName, DataType newType, String currentType, String requestedType) {
        Map<String, String> catalogOptions = createHadoopCatalogOptions();
        Catalog catalog =
                CatalogUtil.buildIcebergCatalog(
                        "cdc-iceberg-catalog", catalogOptions, new Configuration());
        IcebergMetadataApplier icebergMetadataApplier = new IcebergMetadataApplier(catalogOptions);
        TableId tableId = TableId.parse("test.items");
        icebergMetadataApplier.applySchemaChange(
                new CreateTableEvent(
                        tableId,
                        Schema.newBuilder()
                                .physicalColumn("id", DataTypes.BIGINT().notNull())
                                .physicalColumn("cnt", DataTypes.INT())
                                .physicalColumn("name", DataTypes.STRING())
                                .physicalColumn("tags", DataTypes.ARRAY(DataTypes.STRING()))
                                .physicalColumn("longs", DataTypes.ARRAY(DataTypes.BIGINT()))
                                .physicalColumn("ints", DataTypes.ARRAY(DataTypes.INT()))
                                .physicalColumn(
                                        "matrix",
                                        DataTypes.ARRAY(DataTypes.ARRAY(DataTypes.STRING())))
                                .primaryKey("id")
                                .build()));
        org.apache.iceberg.Schema schemaBefore = loadSchema(catalog, tableId);

        // The primitive change comes first so that a partially applied event would be visible.
        Map<String, DataType> typeMapping = new LinkedHashMap<>();
        typeMapping.put("cnt", DataTypes.BIGINT());
        typeMapping.put(columnName, newType);
        AlterColumnTypeEvent event = new AlterColumnTypeEvent(tableId, typeMapping);

        assertThatThrownBy(() -> icebergMetadataApplier.applySchemaChange(event))
                .isInstanceOfSatisfying(
                        UnsupportedSchemaChangeEventException.class,
                        e ->
                                assertThat(e.getExceptionMessage())
                                        .contains(columnName, currentType, requestedType));
        assertThat(loadSchema(catalog, tableId).asStruct()).isEqualTo(schemaBefore.asStruct());
    }

    @Test
    void testAlterArrayElementTypeAndNullability() {
        Map<String, String> catalogOptions = createHadoopCatalogOptions();
        Catalog catalog =
                CatalogUtil.buildIcebergCatalog(
                        "cdc-iceberg-catalog", catalogOptions, new Configuration());
        IcebergMetadataApplier icebergMetadataApplier = new IcebergMetadataApplier(catalogOptions);
        TableId tableId = TableId.parse("test.items");
        icebergMetadataApplier.applySchemaChange(
                new CreateTableEvent(
                        tableId,
                        Schema.newBuilder()
                                .physicalColumn("id", DataTypes.BIGINT().notNull())
                                .physicalColumn(
                                        "scores", DataTypes.ARRAY(DataTypes.INT().notNull()))
                                .physicalColumn("ratios", DataTypes.ARRAY(DataTypes.FLOAT()))
                                .physicalColumn("prices", DataTypes.ARRAY(DataTypes.DECIMAL(10, 2)))
                                .physicalColumn(
                                        "tags", DataTypes.ARRAY(DataTypes.STRING().notNull()))
                                .physicalColumn(
                                        "matrix",
                                        DataTypes.ARRAY(DataTypes.ARRAY(DataTypes.INT().notNull()))
                                                .notNull())
                                .physicalColumn("cnt", DataTypes.INT())
                                .primaryKey("id")
                                .build()));
        org.apache.iceberg.Schema schemaBefore = loadSchema(catalog, tableId);

        Map<String, DataType> typeMapping = new LinkedHashMap<>();
        typeMapping.put("scores", DataTypes.ARRAY(DataTypes.BIGINT()));
        typeMapping.put("ratios", DataTypes.ARRAY(DataTypes.DOUBLE()));
        typeMapping.put("prices", DataTypes.ARRAY(DataTypes.DECIMAL(12, 2)));
        typeMapping.put("tags", DataTypes.ARRAY(DataTypes.STRING()));
        typeMapping.put("matrix", DataTypes.ARRAY(DataTypes.ARRAY(DataTypes.BIGINT())));
        typeMapping.put("cnt", DataTypes.BIGINT());
        icebergMetadataApplier.applySchemaChange(new AlterColumnTypeEvent(tableId, typeMapping));

        org.apache.iceberg.Schema schemaAfter = loadSchema(catalog, tableId);
        assertThat(TypeUtil.indexById(schemaAfter.asStruct()).keySet())
                .isEqualTo(TypeUtil.indexById(schemaBefore.asStruct()).keySet());
        assertThat(schemaAfter.findField("scores").type())
                .isEqualTo(
                        Types.ListType.ofOptional(
                                schemaBefore.findField("scores.element").fieldId(),
                                Types.LongType.get()));
        assertThat(schemaAfter.findField("ratios").type().asListType().elementType())
                .isEqualTo(Types.DoubleType.get());
        assertThat(schemaAfter.findField("prices").type().asListType().elementType())
                .isEqualTo(Types.DecimalType.of(12, 2));
        assertThat(schemaAfter.findField("tags").type().asListType().isElementOptional()).isTrue();
        Types.NestedField matrix = schemaAfter.findField("matrix");
        assertThat(matrix.isOptional()).isTrue();
        assertThat(matrix.type())
                .isEqualTo(
                        Types.ListType.ofOptional(
                                schemaBefore.findField("matrix.element").fieldId(),
                                Types.ListType.ofOptional(
                                        schemaBefore.findField("matrix.element.element").fieldId(),
                                        Types.LongType.get())));
        assertThat(schemaAfter.findField("cnt").type()).isEqualTo(Types.LongType.get());
    }

    @Test
    void testRenameArrayColumn() {
        Map<String, String> catalogOptions = createHadoopCatalogOptions();
        Catalog catalog =
                CatalogUtil.buildIcebergCatalog(
                        "cdc-iceberg-catalog", catalogOptions, new Configuration());
        IcebergMetadataApplier icebergMetadataApplier = new IcebergMetadataApplier(catalogOptions);
        TableId tableId = TableId.parse("test.items");
        icebergMetadataApplier.applySchemaChange(
                new CreateTableEvent(
                        tableId,
                        Schema.newBuilder()
                                .physicalColumn("id", DataTypes.BIGINT().notNull())
                                .physicalColumn("tags", DataTypes.ARRAY(DataTypes.STRING()))
                                .primaryKey("id")
                                .build()));
        Types.NestedField tagsBefore = loadSchema(catalog, tableId).findField("tags");

        icebergMetadataApplier.applySchemaChange(
                new RenameColumnEvent(tableId, Collections.singletonMap("tags", "labels")));

        org.apache.iceberg.Schema schemaAfter = loadSchema(catalog, tableId);
        assertThat(schemaAfter.findField("tags")).isNull();
        Types.NestedField labels = schemaAfter.findField("labels");
        assertThat(labels.fieldId()).isEqualTo(tagsBefore.fieldId());
        assertThat(labels.type()).isEqualTo(tagsBefore.type());
    }

    @Test
    void testDropAndReAddArrayColumn() {
        Map<String, String> catalogOptions = createHadoopCatalogOptions();
        Catalog catalog =
                CatalogUtil.buildIcebergCatalog(
                        "cdc-iceberg-catalog", catalogOptions, new Configuration());
        IcebergMetadataApplier icebergMetadataApplier = new IcebergMetadataApplier(catalogOptions);
        TableId tableId = TableId.parse("test.items");
        icebergMetadataApplier.applySchemaChange(
                new CreateTableEvent(
                        tableId,
                        Schema.newBuilder()
                                .physicalColumn("id", DataTypes.BIGINT().notNull())
                                .physicalColumn("tags", DataTypes.ARRAY(DataTypes.STRING()))
                                .primaryKey("id")
                                .build()));
        org.apache.iceberg.Schema schemaBefore = loadSchema(catalog, tableId);
        Set<Integer> idsBefore = TypeUtil.indexById(schemaBefore.asStruct()).keySet();

        icebergMetadataApplier.applySchemaChange(
                new DropColumnEvent(tableId, Collections.singletonList("tags")));
        assertThat(loadSchema(catalog, tableId).findField("tags")).isNull();
        icebergMetadataApplier.applySchemaChange(
                new AddColumnEvent(
                        tableId,
                        Collections.singletonList(
                                AddColumnEvent.last(
                                        Column.physicalColumn(
                                                "tags", DataTypes.ARRAY(DataTypes.STRING()))))));

        Types.NestedField tagsAfter = loadSchema(catalog, tableId).findField("tags");
        Types.ListType listAfter = tagsAfter.type().asListType();
        assertThat(listAfter.elementType()).isEqualTo(Types.StringType.get());
        assertThat(listAfter.isElementOptional()).isTrue();
        assertThat(idsBefore).doesNotContain(tagsAfter.fieldId(), listAfter.elementId());
    }

    private static Map<String, String> createHadoopCatalogOptions() {
        Map<String, String> catalogOptions = new HashMap<>();
        catalogOptions.put("type", "hadoop");
        catalogOptions.put(
                "warehouse",
                new File(temporaryFolder.toFile(), UUID.randomUUID().toString()).toString());
        catalogOptions.put("cache-enabled", "false");
        return catalogOptions;
    }

    private static org.apache.iceberg.Schema loadSchema(Catalog catalog, TableId tableId) {
        return catalog.loadTable(TableIdentifier.parse(tableId.identifier())).schema();
    }
}
