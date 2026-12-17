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
import org.apache.flink.cdc.common.event.SchemaChangeEvent;
import org.apache.flink.cdc.common.event.SchemaChangeEventType;
import org.apache.flink.cdc.common.event.TableId;
import org.apache.flink.cdc.common.event.visitor.SchemaChangeEventVisitor;
import org.apache.flink.cdc.common.exceptions.SchemaEvolveException;
import org.apache.flink.cdc.common.exceptions.UnsupportedSchemaChangeEventException;
import org.apache.flink.cdc.common.schema.Column;
import org.apache.flink.cdc.common.schema.PhysicalColumn;
import org.apache.flink.cdc.common.sink.MetadataApplier;
import org.apache.flink.cdc.common.types.utils.DataTypeUtils;
import org.apache.flink.cdc.connectors.iceberg.sink.utils.HadoopConfUtils;
import org.apache.flink.cdc.connectors.iceberg.sink.utils.IcebergTypeUtils;
import org.apache.flink.cdc.shaded.guava33.com.google.common.collect.Sets;

import org.apache.hadoop.conf.Configuration;
import org.apache.iceberg.CatalogUtil;
import org.apache.iceberg.HasTableOperations;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Table;
import org.apache.iceberg.UpdateSchema;
import org.apache.iceberg.catalog.Catalog;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.SupportsNamespaces;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.expressions.Literal;
import org.apache.iceberg.flink.FlinkSchemaUtil;
import org.apache.iceberg.types.Type;
import org.apache.iceberg.types.TypeUtil;
import org.apache.iceberg.types.Types;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import static org.apache.flink.cdc.common.utils.Preconditions.checkNotNull;

/** A {@link MetadataApplier} for Apache Iceberg. */
public class IcebergMetadataApplier implements MetadataApplier {
    private static final Pattern PARTITION_YEAR_PATTERN = Pattern.compile("^year\\((.*)\\)$");

    private static final Pattern PARTITION_MONTH_PATTERN = Pattern.compile("^month\\((.*)\\)$");

    private static final Pattern PARTITION_DAY_PATTERN = Pattern.compile("^day\\((.*)\\)$");

    private static final Pattern PARTITION_HOUR_PATTERN = Pattern.compile("^hour\\((.*)\\)$");

    private static final Pattern PARTITION_BUCKET_PATTERN =
            Pattern.compile("^bucket\\[(\\d+)]\\((.*)\\)$");

    private static final Pattern PARTITION_TRUNCATE_PATTERN =
            Pattern.compile("^truncate\\[(\\d+)]\\((.*)\\)$");

    private static final Logger LOG = LoggerFactory.getLogger(IcebergMetadataApplier.class);

    private transient Catalog catalog;

    private final Map<String, String> catalogOptions;

    // currently, we set table options for all tables using the same options.
    private final Map<String, String> tableOptions;

    private final Map<TableId, List<String>> partitionMaps;

    private final Map<String, String> hadoopConfOptions;

    private Set<SchemaChangeEventType> enabledSchemaEvolutionTypes;

    public IcebergMetadataApplier(Map<String, String> catalogOptions) {
        this(catalogOptions, new HashMap<>(), new HashMap<>(), null);
    }

    public IcebergMetadataApplier(
            Map<String, String> catalogOptions,
            Map<String, String> tableOptions,
            Map<TableId, List<String>> partitionMaps) {
        this(catalogOptions, tableOptions, partitionMaps, null);
    }

    public IcebergMetadataApplier(
            Map<String, String> catalogOptions,
            Map<String, String> tableOptions,
            Map<TableId, List<String>> partitionMaps,
            Map<String, String> hadoopConfOptions) {
        this.catalogOptions = catalogOptions;
        this.tableOptions = tableOptions;
        this.partitionMaps = partitionMaps;
        this.hadoopConfOptions = hadoopConfOptions;
        this.enabledSchemaEvolutionTypes = getSupportedSchemaEvolutionTypes();
    }

    @Override
    public void applySchemaChange(SchemaChangeEvent schemaChangeEvent)
            throws SchemaEvolveException {
        if (catalog == null) {
            Configuration configuration = HadoopConfUtils.createConfiguration(hadoopConfOptions);
            catalog =
                    CatalogUtil.buildIcebergCatalog(
                            this.getClass().getSimpleName(), catalogOptions, configuration);
        }
        SchemaChangeEventVisitor.visit(
                schemaChangeEvent,
                addColumnEvent -> {
                    applyAddColumn(addColumnEvent);
                    return null;
                },
                alterColumnTypeEvent -> {
                    applyAlterColumnType(alterColumnTypeEvent);
                    return null;
                },
                createTableEvent -> {
                    applyCreateTable(createTableEvent);
                    return null;
                },
                dropColumnEvent -> {
                    applyDropColumn(dropColumnEvent);
                    return null;
                },
                dropTableEvent -> {
                    throw new UnsupportedSchemaChangeEventException(dropTableEvent);
                },
                renameColumnEvent -> {
                    applyRenameColumn(renameColumnEvent);
                    return null;
                },
                truncateTableEvent -> {
                    throw new UnsupportedSchemaChangeEventException(truncateTableEvent);
                },
                alterTableEvent -> {
                    throw new UnsupportedSchemaChangeEventException(alterTableEvent);
                });
    }

    private void applyCreateTable(CreateTableEvent event) {
        try {
            long startTimestamp = System.currentTimeMillis();
            TableIdentifier tableIdentifier = TableIdentifier.parse(event.tableId().identifier());
            // Step 0: Create namespace if not exists.
            if (catalog instanceof SupportsNamespaces) {
                SupportsNamespaces namespaceCatalog = (SupportsNamespaces) catalog;
                Namespace namespace = Namespace.of(tableIdentifier.namespace().levels());
                if (!namespaceCatalog.namespaceExists(namespace)) {
                    namespaceCatalog.createNamespace(namespace);
                }
            }

            // Step1: Build Schema.
            org.apache.flink.cdc.common.schema.Schema cdcSchema = event.getSchema();
            List<Types.NestedField> columns = new ArrayList<>();
            Set<Integer> identifierFieldIds = new HashSet<>();
            // Top-level columns use ids [0, columnCount); nested fields continue from there.
            AtomicInteger nextNestedFieldId = new AtomicInteger(cdcSchema.getColumnCount());
            for (int index = 0; index < event.getSchema().getColumnCount(); index++) {
                columns.add(
                        IcebergTypeUtils.convertCdcColumnToIcebergField(
                                index,
                                (PhysicalColumn) cdcSchema.getColumns().get(index),
                                nextNestedFieldId::getAndIncrement));
                if (cdcSchema.primaryKeys().contains(cdcSchema.getColumns().get(index).getName())) {
                    identifierFieldIds.add(index);
                }
            }

            // Step2: Build partition spec.
            Schema icebergSchema = new Schema(columns, identifierFieldIds);
            List<String> partitionColumns = cdcSchema.partitionKeys();
            if (partitionMaps.containsKey(event.tableId())) {
                partitionColumns = partitionMaps.get(event.tableId());
            }
            PartitionSpec partitionSpec = generatePartitionSpec(icebergSchema, partitionColumns);
            if (!catalog.tableExists(tableIdentifier)) {
                Table table =
                        catalog.createTable(
                                tableIdentifier, icebergSchema, partitionSpec, tableOptions);

                applyDefaultValues(table, cdcSchema);

                LOG.info(
                        "Spend {} ms to create iceberg table {}",
                        System.currentTimeMillis() - startTimestamp,
                        tableIdentifier);
            }
        } catch (Exception e) {
            throw new SchemaEvolveException(event, e.getMessage(), e);
        }
    }

    private void applyDefaultValues(
            Table table, org.apache.flink.cdc.common.schema.Schema cdcSchema) {
        if (getFormatVersion(table) < 3) {
            return;
        }
        UpdateSchema updateSchema = null;
        for (Column column : cdcSchema.getColumns()) {
            Literal<?> defaultValue =
                    IcebergTypeUtils.parseDefaultValue(
                            column.getDefaultValueExpression(), column.getType());
            if (defaultValue != null) {
                if (updateSchema == null) {
                    updateSchema = table.updateSchema();
                }
                updateSchema.updateColumnDefault(column.getName(), defaultValue);
            }
        }
        if (updateSchema != null) {
            updateSchema.commit();
        }
    }

    private void applyAddColumn(AddColumnEvent event) {
        TableIdentifier tableIdentifier = TableIdentifier.parse(event.tableId().identifier());
        try {
            Table table = catalog.loadTable(tableIdentifier);
            applyAddColumnEventWithPosition(table, event);
        } catch (Exception e) {
            throw new SchemaEvolveException(event, e.getMessage(), e);
        }
    }

    private void applyAddColumnEventWithPosition(Table table, AddColumnEvent event)
            throws SchemaEvolveException {

        try {
            UpdateSchema updateSchema = table.updateSchema();
            for (AddColumnEvent.ColumnWithPosition columnWithPosition : event.getAddedColumns()) {
                Column addColumn = columnWithPosition.getAddColumn();
                String columnName = addColumn.getName();
                String columnComment = addColumn.getComment();
                Type icebergType =
                        FlinkSchemaUtil.convert(
                                DataTypeUtils.toFlinkDataType(addColumn.getType())
                                        .getLogicalType());
                Literal<?> defaultValue =
                        IcebergTypeUtils.parseDefaultValue(
                                addColumn.getDefaultValueExpression(), addColumn.getType());
                if (defaultValue != null && getFormatVersion(table) >= 3) {
                    updateSchema.addColumn(columnName, icebergType, columnComment, defaultValue);
                    updateSchema.updateColumnDefault(columnName, defaultValue);
                } else {
                    updateSchema.addColumn(columnName, icebergType, columnComment);
                }
                switch (columnWithPosition.getPosition()) {
                    case FIRST:
                        updateSchema.moveFirst(columnName);
                        break;
                    case LAST:
                        break;
                    case BEFORE:
                        checkNotNull(
                                columnWithPosition.getExistedColumnName(),
                                "Existing column name must be provided for BEFORE position");
                        updateSchema.moveBefore(
                                columnName, columnWithPosition.getExistedColumnName());
                        break;
                    case AFTER:
                        checkNotNull(
                                columnWithPosition.getExistedColumnName(),
                                "Existing column name must be provided for AFTER position");
                        updateSchema.moveAfter(
                                columnName, columnWithPosition.getExistedColumnName());
                        break;
                    default:
                        throw new SchemaEvolveException(
                                event,
                                "Unknown column position: " + columnWithPosition.getPosition());
                }
            }
            updateSchema.commit();
        } catch (Exception e) {
            throw new SchemaEvolveException(event, e.getMessage(), e);
        }
    }

    private void applyDropColumn(DropColumnEvent event) {
        try {
            UpdateSchema updateSchema =
                    catalog.loadTable(TableIdentifier.parse(event.tableId().identifier()))
                            .updateSchema();
            event.getDroppedColumnNames().forEach(updateSchema::deleteColumn);
            updateSchema.commit();
        } catch (Exception e) {
            throw new SchemaEvolveException(event, e.getMessage(), e);
        }
    }

    private void applyRenameColumn(RenameColumnEvent event) {
        try {
            UpdateSchema updateSchema =
                    catalog.loadTable(TableIdentifier.parse(event.tableId().identifier()))
                            .updateSchema();
            event.getNameMapping().forEach(updateSchema::renameColumn);
            updateSchema.commit();
        } catch (Exception e) {
            throw new SchemaEvolveException(event, e.getMessage(), e);
        }
    }

    private void applyAlterColumnType(AlterColumnTypeEvent event) {
        try {
            Table table = catalog.loadTable(TableIdentifier.parse(event.tableId().identifier()));
            Schema currentSchema = table.schema();
            UpdateSchema updateSchema = table.updateSchema();
            event.getTypeMapping()
                    .forEach(
                            (name, newType) -> {
                                Type type =
                                        FlinkSchemaUtil.convert(
                                                DataTypeUtils.toFlinkDataType(newType)
                                                        .getLogicalType());
                                Types.NestedField field = currentSchema.findField(name);
                                if (field != null
                                        && !(type.isPrimitiveType()
                                                && field.type().isPrimitiveType())) {
                                    if (!updateNestedType(updateSchema, name, field.type(), type)) {
                                        throw new UnsupportedSchemaChangeEventException(
                                                event,
                                                String.format(
                                                        "Unsupported schema change: cannot change the type of column %s from %s to %s",
                                                        name, field.type(), newType));
                                    }
                                } else {
                                    updateSchema.updateColumn(name, type.asPrimitiveType());
                                }
                                if (newType.isNullable()
                                        && field != null
                                        && field.isRequired()
                                        && !currentSchema
                                                .identifierFieldIds()
                                                .contains(field.fieldId())) {
                                    updateSchema.makeColumnOptional(name);
                                }
                            });
            updateSchema.commit();
        } catch (SchemaEvolveException e) {
            throw e;
        } catch (Exception e) {
            throw new SchemaEvolveException(event, e.getMessage(), e);
        }
    }

    /**
     * Stages the changes from {@code current} to {@code requested} for list elements at any depth:
     * primitive promotions allowed by Iceberg and making elements optional. Returns false if any
     * other change is needed, in which case the caller must not commit {@code updateSchema}.
     */
    private static boolean updateNestedType(
            UpdateSchema updateSchema, String path, Type current, Type requested) {
        if (current.isPrimitiveType() && requested.isPrimitiveType()) {
            if (current.equals(requested)) {
                return true;
            }
            if (!TypeUtil.isPromotionAllowed(current, requested.asPrimitiveType())) {
                return false;
            }
            updateSchema.updateColumn(path, requested.asPrimitiveType());
            return true;
        }
        if (current.isListType() && requested.isListType()) {
            Types.ListType currentList = current.asListType();
            Types.ListType requestedList = requested.asListType();
            String elementPath = path + "." + currentList.field(currentList.elementId()).name();
            if (currentList.isElementOptional() && requestedList.isElementRequired()) {
                return false;
            }
            if (currentList.isElementRequired() && requestedList.isElementOptional()) {
                updateSchema.makeColumnOptional(elementPath);
            }
            return updateNestedType(
                    updateSchema,
                    elementPath,
                    currentList.elementType(),
                    requestedList.elementType());
        }
        return IcebergTypeUtils.sameTypeIgnoringFieldIds(current, requested);
    }

    private PartitionSpec generatePartitionSpec(Schema schema, List<String> partitionColumns) {
        PartitionSpec.Builder builder = PartitionSpec.builderFor(schema);
        for (String name : partitionColumns) {
            Matcher matcherYear = PARTITION_YEAR_PATTERN.matcher(name);
            if (matcherYear.matches()) {
                String matchedName = matcherYear.group(1);
                builder.year(matchedName);
                continue;
            }

            Matcher matcherMonth = PARTITION_MONTH_PATTERN.matcher(name);
            if (matcherMonth.matches()) {
                String matchedName = matcherMonth.group(1);
                builder.month(matchedName);
                continue;
            }

            Matcher matcherDay = PARTITION_DAY_PATTERN.matcher(name);
            if (matcherDay.matches()) {
                String matchedName = matcherDay.group(1);
                builder.day(matchedName);
                continue;
            }

            Matcher matcherHour = PARTITION_HOUR_PATTERN.matcher(name);
            if (matcherHour.matches()) {
                String matchedName = matcherHour.group(1);
                builder.hour(matchedName);
                continue;
            }

            Matcher matcherBucket = PARTITION_BUCKET_PATTERN.matcher(name);
            if (matcherBucket.matches()) {
                String matchedName = matcherBucket.group(2);
                int numBuckets = Integer.parseInt(matcherBucket.group(1));
                builder.bucket(matchedName, numBuckets);
                continue;
            }

            Matcher matcherTruncate = PARTITION_TRUNCATE_PATTERN.matcher(name);
            if (matcherTruncate.matches()) {
                String matchedName = matcherTruncate.group(2);
                int width = Integer.parseInt(matcherTruncate.group(1));
                builder.truncate(matchedName, width);
                continue;
            }

            builder.identity(name);
        }
        return builder.build();
    }

    @Override
    public MetadataApplier setAcceptedSchemaEvolutionTypes(
            Set<SchemaChangeEventType> schemaEvolutionTypes) {
        this.enabledSchemaEvolutionTypes = schemaEvolutionTypes;
        return this;
    }

    @Override
    public boolean acceptsSchemaEvolutionType(SchemaChangeEventType schemaChangeEventType) {
        return enabledSchemaEvolutionTypes.contains(schemaChangeEventType);
    }

    @Override
    public Set<SchemaChangeEventType> getSupportedSchemaEvolutionTypes() {
        return Sets.newHashSet(
                SchemaChangeEventType.CREATE_TABLE,
                SchemaChangeEventType.ADD_COLUMN,
                SchemaChangeEventType.DROP_COLUMN,
                SchemaChangeEventType.RENAME_COLUMN,
                SchemaChangeEventType.ALTER_COLUMN_TYPE);
    }

    private int getFormatVersion(Table table) {
        if (table instanceof HasTableOperations) {
            return ((HasTableOperations) table).operations().current().formatVersion();
        }
        return 2;
    }

    @Override
    public void close() {
        catalog = null;
    }
}
