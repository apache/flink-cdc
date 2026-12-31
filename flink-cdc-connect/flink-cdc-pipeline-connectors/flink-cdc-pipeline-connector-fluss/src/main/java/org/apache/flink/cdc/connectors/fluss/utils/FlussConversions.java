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

package org.apache.flink.cdc.connectors.fluss.utils;

import org.apache.flink.cdc.common.types.ArrayType;
import org.apache.flink.cdc.common.types.BigIntType;
import org.apache.flink.cdc.common.types.BinaryType;
import org.apache.flink.cdc.common.types.BooleanType;
import org.apache.flink.cdc.common.types.CharType;
import org.apache.flink.cdc.common.types.DataField;
import org.apache.flink.cdc.common.types.DataType;
import org.apache.flink.cdc.common.types.DateType;
import org.apache.flink.cdc.common.types.DecimalType;
import org.apache.flink.cdc.common.types.DoubleType;
import org.apache.flink.cdc.common.types.FloatType;
import org.apache.flink.cdc.common.types.IntType;
import org.apache.flink.cdc.common.types.LocalZonedTimestampType;
import org.apache.flink.cdc.common.types.MapType;
import org.apache.flink.cdc.common.types.RowType;
import org.apache.flink.cdc.common.types.SmallIntType;
import org.apache.flink.cdc.common.types.TimeType;
import org.apache.flink.cdc.common.types.TimestampType;
import org.apache.flink.cdc.common.types.TinyIntType;
import org.apache.flink.cdc.common.types.VarBinaryType;
import org.apache.flink.cdc.common.types.VarCharType;
import org.apache.flink.cdc.common.types.ZonedTimestampType;
import org.apache.flink.cdc.common.utils.Preconditions;
import org.apache.flink.util.CollectionUtil;

import org.apache.fluss.metadata.Schema;
import org.apache.fluss.metadata.TableDescriptor;

import javax.annotation.Nullable;

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;

import static org.apache.flink.cdc.connectors.fluss.sink.FlussDataSinkOptions.BUCKET_KEY;
import static org.apache.flink.cdc.connectors.fluss.sink.FlussDataSinkOptions.BUCKET_NUMBER;
import static org.apache.fluss.config.FlussConfigUtils.isTableStorageConfig;

/** Converter between Flink CDC types and Fluss types. */
public class FlussConversions {
    private static final CdcTypeToFlussType TO_FLUSS_TYPE_INSTANCE = new CdcTypeToFlussType();

    // ======================== Fluss -> CDC Conversions ========================

    /** Converts a Fluss schema to a Flink CDC schema. */
    public static org.apache.flink.cdc.common.schema.Schema toCdcSchema(
            org.apache.fluss.metadata.Schema flussSchema) {
        return toCdcSchema(flussSchema, Collections.emptyList());
    }

    /** Converts a Fluss schema to a Flink CDC schema with table partition keys. */
    public static org.apache.flink.cdc.common.schema.Schema toCdcSchema(
            org.apache.fluss.metadata.Schema flussSchema, List<String> partitionKeys) {
        org.apache.flink.cdc.common.schema.Schema.Builder builder =
                org.apache.flink.cdc.common.schema.Schema.newBuilder();

        for (org.apache.fluss.metadata.Schema.Column column : flussSchema.getColumns()) {
            DataType cdcType = toCdcType(column.getDataType());
            builder.physicalColumn(column.getName(), cdcType);
        }

        List<String> primaryKeys = flussSchema.getPrimaryKeyColumnNames();
        if (primaryKeys != null && !primaryKeys.isEmpty()) {
            builder.primaryKey(primaryKeys);
        }
        if (partitionKeys != null && !partitionKeys.isEmpty()) {
            builder.partitionKey(partitionKeys);
        }

        return builder.build();
    }

    /** Converts a Fluss data type to a Flink CDC data type. */
    public static DataType toCdcType(org.apache.fluss.types.DataType flussType) {
        boolean nullable = flussType.isNullable();
        if (flussType instanceof org.apache.fluss.types.CharType) {
            return new CharType(
                    nullable, ((org.apache.fluss.types.CharType) flussType).getLength());
        } else if (flussType instanceof org.apache.fluss.types.StringType) {
            return new VarCharType(nullable, VarCharType.MAX_LENGTH);
        } else if (flussType instanceof org.apache.fluss.types.BooleanType) {
            return new BooleanType(nullable);
        } else if (flussType instanceof org.apache.fluss.types.BinaryType) {
            return new BinaryType(
                    nullable, ((org.apache.fluss.types.BinaryType) flussType).getLength());
        } else if (flussType instanceof org.apache.fluss.types.BytesType) {
            return new VarBinaryType(nullable, VarBinaryType.MAX_LENGTH);
        } else if (flussType instanceof org.apache.fluss.types.DecimalType) {
            org.apache.fluss.types.DecimalType decimalType =
                    (org.apache.fluss.types.DecimalType) flussType;
            return new DecimalType(nullable, decimalType.getPrecision(), decimalType.getScale());
        } else if (flussType instanceof org.apache.fluss.types.TinyIntType) {
            return new TinyIntType(nullable);
        } else if (flussType instanceof org.apache.fluss.types.SmallIntType) {
            return new SmallIntType(nullable);
        } else if (flussType instanceof org.apache.fluss.types.IntType) {
            return new IntType(nullable);
        } else if (flussType instanceof org.apache.fluss.types.BigIntType) {
            return new BigIntType(nullable);
        } else if (flussType instanceof org.apache.fluss.types.FloatType) {
            return new FloatType(nullable);
        } else if (flussType instanceof org.apache.fluss.types.DoubleType) {
            return new DoubleType(nullable);
        } else if (flussType instanceof org.apache.fluss.types.DateType) {
            return new DateType(nullable);
        } else if (flussType instanceof org.apache.fluss.types.TimeType) {
            return new TimeType(
                    nullable, ((org.apache.fluss.types.TimeType) flussType).getPrecision());
        } else if (flussType instanceof org.apache.fluss.types.TimestampType) {
            return new TimestampType(
                    nullable, ((org.apache.fluss.types.TimestampType) flussType).getPrecision());
        } else if (flussType instanceof org.apache.fluss.types.LocalZonedTimestampType) {
            return new LocalZonedTimestampType(
                    nullable,
                    ((org.apache.fluss.types.LocalZonedTimestampType) flussType).getPrecision());
        } else if (flussType instanceof org.apache.fluss.types.ArrayType) {
            org.apache.fluss.types.ArrayType arrayType =
                    (org.apache.fluss.types.ArrayType) flussType;
            DataType elementType = toCdcType(arrayType.getElementType());
            return new ArrayType(nullable, elementType);
        } else if (flussType instanceof org.apache.fluss.types.MapType) {
            org.apache.fluss.types.MapType mapType = (org.apache.fluss.types.MapType) flussType;
            DataType keyType = toCdcType(mapType.getKeyType());
            DataType valueType = toCdcType(mapType.getValueType());
            return new MapType(nullable, keyType, valueType);
        } else if (flussType instanceof org.apache.fluss.types.RowType) {
            org.apache.fluss.types.RowType rowType = (org.apache.fluss.types.RowType) flussType;
            List<org.apache.fluss.types.DataField> fields = rowType.getFields();
            List<DataField> cdcFields = new ArrayList<>();
            for (org.apache.fluss.types.DataField field : fields) {
                cdcFields.add(new DataField(field.getName(), toCdcType(field.getType())));
            }
            return new RowType(nullable, cdcFields);
        } else {
            throw new UnsupportedOperationException(
                    "Unsupported Fluss data type: " + flussType.getClass().getSimpleName());
        }
    }

    // ======================== CDC -> Fluss Conversions ========================

    public static TableDescriptor toFlussTable(
            org.apache.flink.cdc.common.schema.Schema cdcSchema,
            @Nullable List<String> bucketKeys,
            @Nullable Integer bucketNum,
            Map<String, String> tableProperties) {
        Map<String, String> options = new HashMap<>(tableProperties);
        options.putAll(cdcSchema.options());
        String keys = options.remove(BUCKET_KEY.key());
        if (keys != null) {
            bucketKeys = FlussConfigUtils.parseColumnNames(BUCKET_KEY.key(), keys);
        }
        String count = options.remove(BUCKET_NUMBER.key());
        // A sink mapping overrides the default, but an upstream bucket count always wins.
        if (bucketNum == null || cdcSchema.options().containsKey(BUCKET_NUMBER.key())) {
            bucketNum = FlussConfigUtils.parseBucketCount(BUCKET_NUMBER.key(), count);
        }

        Schema.Builder schema = toFlussSchemaBuilder(cdcSchema);
        FlussConfigUtils.extractSecondaryIndexes(options, schema);
        // Fluss derives the default bucket keys from the primary key excluding partition keys.
        TableDescriptor.Builder builder =
                TableDescriptor.builder()
                        .schema(schema.build())
                        .partitionedBy(cdcSchema.partitionKeys())
                        .distributedBy(
                                bucketNum,
                                bucketKeys == null ? Collections.emptyList() : bucketKeys)
                        .comment(cdcSchema.comment());
        options.forEach(
                (key, value) -> {
                    if (isTableStorageConfig(key)) {
                        builder.property(key, value);
                    } else {
                        builder.customProperty(key, value);
                    }
                });
        return builder.build();
    }

    public static org.apache.fluss.metadata.Schema toFlussSchema(
            org.apache.flink.cdc.common.schema.Schema cdcSchema) {
        return toFlussSchemaBuilder(cdcSchema).build();
    }

    private static Schema.Builder toFlussSchemaBuilder(
            org.apache.flink.cdc.common.schema.Schema cdcSchema) {
        Schema.Builder schemaBuilder = Schema.newBuilder();
        if (!CollectionUtil.isNullOrEmpty(cdcSchema.primaryKeys())) {
            schemaBuilder.primaryKey(cdcSchema.primaryKeys());
        }

        // Assign fresh field IDs to nested rows.
        cdcSchema
                .getColumns()
                .forEach(
                        column ->
                                schemaBuilder
                                        .column(
                                                column.getName(),
                                                column.getType().accept(TO_FLUSS_TYPE_INSTANCE))
                                        .withComment(column.getComment()));
        return schemaBuilder;
    }

    public static org.apache.fluss.types.DataType toFlussType(
            org.apache.flink.cdc.common.types.DataType flinkDataType) {
        return flinkDataType.accept(TO_FLUSS_TYPE_INSTANCE);
    }

    public static Boolean sameSchemaIgnoreCommentAndDefaultValue(
            org.apache.flink.cdc.common.schema.Schema oldSchema,
            org.apache.flink.cdc.common.schema.Schema newSchema) {
        List<org.apache.flink.cdc.common.schema.Column> upstreamColumns = oldSchema.getColumns();
        List<org.apache.flink.cdc.common.schema.Column> physicalColumns = newSchema.getColumns();
        if (upstreamColumns.size() != physicalColumns.size()) {
            return false;
        }
        for (int i = 0; i < physicalColumns.size(); i++) {
            org.apache.flink.cdc.common.schema.Column upstreamColumn = upstreamColumns.get(i);
            org.apache.flink.cdc.common.schema.Column physicalColumn = physicalColumns.get(i);
            // Case sensitive.
            if (!upstreamColumn.getName().equals(physicalColumn.getName())) {
                return false;
            }
            if (!upstreamColumn.getType().equals(physicalColumn.getType())) {
                return false;
            }
        }
        return true;
    }

    private static class CdcTypeToFlussType
            implements org.apache.flink.cdc.common.types.DataTypeVisitor<
                    org.apache.fluss.types.DataType> {

        @Override
        public org.apache.fluss.types.DataType visit(CharType charType) {
            return new org.apache.fluss.types.CharType(charType.isNullable(), charType.getLength());
        }

        @Override
        public org.apache.fluss.types.DataType visit(VarCharType varCharType) {
            // fluss not support varchar type
            return new org.apache.fluss.types.StringType(varCharType.isNullable());
        }

        @Override
        public org.apache.fluss.types.DataType visit(BooleanType booleanType) {
            return new org.apache.fluss.types.BooleanType(booleanType.isNullable());
        }

        @Override
        public org.apache.fluss.types.DataType visit(BinaryType binaryType) {
            return new org.apache.fluss.types.BinaryType(
                    binaryType.isNullable(), binaryType.getLength());
        }

        @Override
        public org.apache.fluss.types.DataType visit(VarBinaryType varBinaryType) {
            // fluss not support varbinary type
            return new org.apache.fluss.types.BytesType(varBinaryType.isNullable());
        }

        @Override
        public org.apache.fluss.types.DataType visit(DecimalType decimalType) {
            return new org.apache.fluss.types.DecimalType(
                    decimalType.isNullable(), decimalType.getPrecision(), decimalType.getScale());
        }

        @Override
        public org.apache.fluss.types.DataType visit(TinyIntType tinyIntType) {
            return new org.apache.fluss.types.TinyIntType(tinyIntType.isNullable());
        }

        @Override
        public org.apache.fluss.types.DataType visit(SmallIntType smallIntType) {
            return new org.apache.fluss.types.SmallIntType(smallIntType.isNullable());
        }

        @Override
        public org.apache.fluss.types.DataType visit(IntType intType) {
            return new org.apache.fluss.types.IntType(intType.isNullable());
        }

        @Override
        public org.apache.fluss.types.DataType visit(BigIntType bigIntType) {
            return new org.apache.fluss.types.BigIntType(bigIntType.isNullable());
        }

        @Override
        public org.apache.fluss.types.DataType visit(FloatType floatType) {
            return new org.apache.fluss.types.FloatType(floatType.isNullable());
        }

        @Override
        public org.apache.fluss.types.DataType visit(DoubleType doubleType) {
            return new org.apache.fluss.types.DoubleType(doubleType.isNullable());
        }

        @Override
        public org.apache.fluss.types.DataType visit(DateType dateType) {
            return new org.apache.fluss.types.DateType(dateType.isNullable());
        }

        @Override
        public org.apache.fluss.types.DataType visit(TimeType timeType) {
            return new org.apache.fluss.types.TimeType(
                    timeType.isNullable(), timeType.getPrecision());
        }

        @Override
        public org.apache.fluss.types.DataType visit(TimestampType timestampType) {
            return new org.apache.fluss.types.TimestampType(
                    timestampType.isNullable(), timestampType.getPrecision());
        }

        @Override
        public org.apache.fluss.types.DataType visit(ZonedTimestampType zonedTimestampType) {
            throw new UnsupportedOperationException(
                    "Unsupported data type in fluss " + zonedTimestampType);
        }

        @Override
        public org.apache.fluss.types.DataType visit(
                LocalZonedTimestampType localZonedTimestampType) {
            return new org.apache.fluss.types.LocalZonedTimestampType(
                    localZonedTimestampType.isNullable(), localZonedTimestampType.getPrecision());
        }

        @Override
        public org.apache.fluss.types.DataType visit(ArrayType arrayType) {
            List<DataType> children = arrayType.getChildren();
            Preconditions.checkState(!children.isEmpty());
            org.apache.fluss.types.DataType flussChildType = toFlussType(children.get(0));
            return new org.apache.fluss.types.ArrayType(arrayType.isNullable(), flussChildType);
        }

        @Override
        public org.apache.fluss.types.DataType visit(MapType mapType) {
            org.apache.fluss.types.DataType flussKeyType = toFlussType(mapType.getKeyType());
            org.apache.fluss.types.DataType flussValueType = toFlussType(mapType.getValueType());
            return new org.apache.fluss.types.MapType(
                    mapType.isNullable(), flussKeyType, flussValueType);
        }

        @Override
        public org.apache.fluss.types.DataType visit(RowType rowType) {
            return new org.apache.fluss.types.RowType(
                    rowType.isNullable(),
                    rowType.getFields().stream()
                            .map(
                                    field ->
                                            new org.apache.fluss.types.DataField(
                                                    field.getName(), field.getType().accept(this)))
                            .collect(Collectors.toList()));
        }
    }
}
