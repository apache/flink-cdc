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

package org.apache.flink.cdc.connectors.iceberg.sink.utils;

import org.apache.flink.cdc.common.data.ArrayData;
import org.apache.flink.cdc.common.data.DecimalData;
import org.apache.flink.cdc.common.data.LocalZonedTimestampData;
import org.apache.flink.cdc.common.data.RecordData;
import org.apache.flink.cdc.common.data.ZonedTimestampData;
import org.apache.flink.cdc.common.schema.Column;
import org.apache.flink.cdc.common.schema.PhysicalColumn;
import org.apache.flink.cdc.common.schema.Schema;
import org.apache.flink.cdc.common.types.ArrayType;
import org.apache.flink.cdc.common.types.DataType;
import org.apache.flink.cdc.common.types.DataTypeChecks;
import org.apache.flink.cdc.common.types.DataTypes;
import org.apache.flink.cdc.connectors.iceberg.sink.IcebergDataSink;
import org.apache.flink.table.data.TimestampData;

import org.apache.iceberg.expressions.Literal;
import org.apache.iceberg.types.Type;
import org.apache.iceberg.types.Types;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.annotation.Nullable;

import java.io.Serializable;
import java.time.ZoneId;
import java.util.ArrayList;
import java.util.List;
import java.util.function.IntSupplier;

import static org.apache.flink.cdc.common.types.DataTypeChecks.getFieldCount;
import static org.apache.flink.cdc.common.types.DataTypeChecks.getPrecision;

/** Util class for types in {@link IcebergDataSink}. */
public class IcebergTypeUtils {

    private static final Logger LOG = LoggerFactory.getLogger(IcebergTypeUtils.class);

    /** Rejects nested types when no supplier of nested field ids is available. */
    private static final IntSupplier NO_NESTED_FIELD_IDS =
            () -> {
                throw new IllegalArgumentException(
                        "Nested types require a supplier of nested field ids");
            };

    public static Types.NestedField convertCdcColumnToIcebergField(
            int index, PhysicalColumn column) {
        return convertCdcColumnToIcebergField(index, column, NO_NESTED_FIELD_IDS);
    }

    /**
     * Convert column from Flink CDC to Iceberg format. Nested types (e.g. ARRAY) take the field ids
     * of their nested fields from {@code nestedFieldIdSupplier}, which must not return ids that are
     * used by any other field of the same schema.
     */
    public static Types.NestedField convertCdcColumnToIcebergField(
            int index, PhysicalColumn column, IntSupplier nestedFieldIdSupplier) {
        DataType dataType = column.getType();
        return Types.NestedField.of(
                index,
                dataType.isNullable(),
                column.getName(),
                convertCDCTypeToIcebergType(dataType, nestedFieldIdSupplier),
                column.getComment());
    }

    /**
     * Parse a CDC default value expression string into an Iceberg {@link Literal}.
     *
     * @return the parsed Literal, or null if the expression is null or cannot be parsed for the
     *     given type.
     */
    @Nullable
    public static Literal<?> parseDefaultValue(
            @Nullable String defaultValueExpression, DataType cdcType) {
        if (defaultValueExpression == null) {
            return null;
        }
        try {
            switch (cdcType.getTypeRoot()) {
                case CHAR:
                case VARCHAR:
                    return Literal.of(defaultValueExpression);
                case BOOLEAN:
                    if ("true".equalsIgnoreCase(defaultValueExpression)) {
                        return Literal.of(true);
                    } else if ("false".equalsIgnoreCase(defaultValueExpression)) {
                        return Literal.of(false);
                    } else {
                        LOG.warn(
                                "Invalid boolean default value '{}', skipping default value.",
                                defaultValueExpression);
                        return null;
                    }
                case TINYINT:
                case SMALLINT:
                case INTEGER:
                    return Literal.of(Integer.parseInt(defaultValueExpression));
                case BIGINT:
                    return Literal.of(Long.parseLong(defaultValueExpression));
                case FLOAT:
                    return Literal.of(Float.parseFloat(defaultValueExpression));
                case DOUBLE:
                    return Literal.of(Double.parseDouble(defaultValueExpression));
                case DECIMAL:
                    int scale = DataTypes.getScale(cdcType).orElse(0);
                    return Literal.of(
                            new java.math.BigDecimal(defaultValueExpression)
                                    .setScale(scale, java.math.RoundingMode.HALF_UP));
                default:
                    LOG.debug(
                            "Unsupported default value type {} for expression '{}', skipping default value.",
                            cdcType.getTypeRoot(),
                            defaultValueExpression);
                    return null;
            }
        } catch (NumberFormatException e) {
            LOG.warn(
                    "Failed to parse default value '{}' for type {}, skipping default value.",
                    defaultValueExpression,
                    cdcType.getTypeRoot(),
                    e);
            return null;
        }
    }

    /**
     * Convert data type from Flink CDC to Iceberg format, refer to <a
     * href="https://iceberg.apache.org/docs/nightly/flink/#flink-to-iceberg">...</a>.
     */
    public static Type convertCDCTypeToIcebergType(DataType type) {
        return convertCDCTypeToIcebergType(type, NO_NESTED_FIELD_IDS);
    }

    /**
     * Convert data type from Flink CDC to Iceberg format. Nested types take the field ids of their
     * nested fields from {@code nestedFieldIdSupplier}.
     */
    public static Type convertCDCTypeToIcebergType(
            DataType type, IntSupplier nestedFieldIdSupplier) {
        // ordered by type root definition
        List<DataType> children = type.getChildren();
        int length = DataTypes.getLength(type).orElse(0);
        int precision = DataTypes.getPrecision(type).orElse(0);
        int scale = DataTypes.getScale(type).orElse(0);
        switch (type.getTypeRoot()) {
            case CHAR:
            case VARCHAR:
                return new Types.StringType();
            case BOOLEAN:
                return new Types.BooleanType();
            case BINARY:
            case VARBINARY:
                return new Types.BinaryType();
            case DECIMAL:
                return Types.DecimalType.of(precision, scale);
            case TINYINT:
            case SMALLINT:
            case INTEGER:
                return new Types.IntegerType();
            case BIGINT:
                return new Types.LongType();
            case FLOAT:
                return new Types.FloatType();
            case DOUBLE:
                return new Types.DoubleType();
            case DATE:
                return new Types.DateType();
            case TIME_WITHOUT_TIME_ZONE:
                return Types.TimeType.get();
            case TIMESTAMP_WITHOUT_TIME_ZONE:
                return Types.TimestampType.withoutZone();
            case TIMESTAMP_WITH_LOCAL_TIME_ZONE:
            case TIMESTAMP_WITH_TIME_ZONE:
                return Types.TimestampType.withZone();
            case ARRAY:
                DataType elementType = ((ArrayType) type).getElementType();
                int elementId = nestedFieldIdSupplier.getAsInt();
                Type icebergElementType =
                        convertCDCTypeToIcebergType(elementType, nestedFieldIdSupplier);
                return elementType.isNullable()
                        ? Types.ListType.ofOptional(elementId, icebergElementType)
                        : Types.ListType.ofRequired(elementId, icebergElementType);
            default:
                throw new IllegalArgumentException("Unsupported cdc type in iceberg: " + type);
        }
    }

    /**
     * Returns whether two Iceberg types are the same when the ids of their nested fields are
     * ignored. Nested field names, optionality and order are compared; docs are not.
     */
    public static boolean sameTypeIgnoringFieldIds(Type left, Type right) {
        if (left.isPrimitiveType() || right.isPrimitiveType()) {
            return left.equals(right);
        }
        if (left.typeId() != right.typeId()) {
            return false;
        }
        switch (left.typeId()) {
            case LIST:
                Types.ListType leftList = left.asListType();
                Types.ListType rightList = right.asListType();
                return leftList.isElementOptional() == rightList.isElementOptional()
                        && sameTypeIgnoringFieldIds(
                                leftList.elementType(), rightList.elementType());
            case MAP:
                Types.MapType leftMap = left.asMapType();
                Types.MapType rightMap = right.asMapType();
                return leftMap.isValueOptional() == rightMap.isValueOptional()
                        && sameTypeIgnoringFieldIds(leftMap.keyType(), rightMap.keyType())
                        && sameTypeIgnoringFieldIds(leftMap.valueType(), rightMap.valueType());
            case STRUCT:
                List<Types.NestedField> leftFields = left.asStructType().fields();
                List<Types.NestedField> rightFields = right.asStructType().fields();
                if (leftFields.size() != rightFields.size()) {
                    return false;
                }
                for (int i = 0; i < leftFields.size(); i++) {
                    Types.NestedField leftField = leftFields.get(i);
                    Types.NestedField rightField = rightFields.get(i);
                    if (!leftField.name().equals(rightField.name())
                            || leftField.isOptional() != rightField.isOptional()
                            || !sameTypeIgnoringFieldIds(leftField.type(), rightField.type())) {
                        return false;
                    }
                }
                return true;
            default:
                return false;
        }
    }

    public static List<RecordData.FieldGetter> createFieldGetters(Schema schema, ZoneId zoneId) {
        List<Column> columns = schema.getColumns();
        List<RecordData.FieldGetter> fieldGetters = new ArrayList<>(columns.size());
        for (int i = 0; i < columns.size(); i++) {
            fieldGetters.add(
                    IcebergTypeUtils.createFieldGetter(columns.get(i).getType(), i, zoneId));
        }
        return fieldGetters;
    }

    /** Create a {@link RecordData.FieldGetter} for the given {@link DataType}. */
    public static RecordData.FieldGetter createFieldGetter(
            DataType fieldType, int fieldPos, ZoneId zoneId) {
        final RecordData.FieldGetter fieldGetter;
        // ordered by type root definition
        switch (fieldType.getTypeRoot()) {
            case CHAR:
            case VARCHAR:
                fieldGetter =
                        row ->
                                org.apache.flink.table.data.StringData.fromString(
                                        row.getString(fieldPos).toString());
                break;
            case BOOLEAN:
                fieldGetter = row -> row.getBoolean(fieldPos);
                break;
            case BINARY:
            case VARBINARY:
                fieldGetter = row -> row.getBinary(fieldPos);
                break;
            case DECIMAL:
                final int decimalScale = DataTypeChecks.getScale(fieldType);
                int precision = getPrecision(fieldType);
                fieldGetter =
                        row -> {
                            DecimalData decimalData =
                                    row.getDecimal(fieldPos, precision, decimalScale);
                            return org.apache.flink.table.data.DecimalData.fromBigDecimal(
                                    decimalData.toBigDecimal(), precision, decimalScale);
                        };
                break;
            case TINYINT:
                fieldGetter = row -> (int) row.getByte(fieldPos);
                break;
            case SMALLINT:
                fieldGetter = row -> ((Short) row.getShort(fieldPos)).intValue();
                break;
            case BIGINT:
                fieldGetter = row -> row.getLong(fieldPos);
                break;
            case FLOAT:
                fieldGetter = row -> row.getFloat(fieldPos);
                break;
            case DOUBLE:
                fieldGetter = row -> row.getDouble(fieldPos);
                break;
            case INTEGER:
                fieldGetter = (row) -> row.getInt(fieldPos);
                break;
            case DATE:
                fieldGetter = (row) -> (int) row.getDate(fieldPos).toEpochDay();
                break;
            case TIME_WITHOUT_TIME_ZONE:
                fieldGetter = (row) -> (int) row.getTime(fieldPos).toMillisOfDay();
                break;
            case TIMESTAMP_WITHOUT_TIME_ZONE:
                fieldGetter =
                        (row) ->
                                TimestampData.fromTimestamp(
                                        row.getTimestamp(fieldPos, getPrecision(fieldType))
                                                .toTimestamp());
                break;
            case TIMESTAMP_WITH_LOCAL_TIME_ZONE:
                fieldGetter =
                        row ->
                                TimestampData.fromInstant(
                                        row.getLocalZonedTimestampData(
                                                        fieldPos,
                                                        DataTypeChecks.getPrecision(fieldType))
                                                .toInstant());
                break;
            case TIMESTAMP_WITH_TIME_ZONE:
                fieldGetter =
                        (row) ->
                                TimestampData.fromInstant(
                                        row.getZonedTimestamp(fieldPos, getPrecision(fieldType))
                                                .toInstant());
                break;
            case ROW:
                final int rowFieldCount = getFieldCount(fieldType);
                fieldGetter = row -> row.getRow(fieldPos, rowFieldCount);
                break;
            case ARRAY:
                final DataType arrayElementType = ((ArrayType) fieldType).getElementType();
                final ArrayData.ElementGetter elementGetter =
                        ArrayData.createElementGetter(arrayElementType);
                final ElementConverter elementConverter = createElementConverter(arrayElementType);
                fieldGetter =
                        row ->
                                convertArray(
                                        row.getArray(fieldPos), elementGetter, elementConverter);
                break;
            default:
                throw new IllegalArgumentException(
                        "don't support type of " + fieldType.getTypeRoot());
        }
        if (!fieldType.isNullable()) {
            return fieldGetter;
        }
        return row -> {
            if (row.isNullAt(fieldPos)) {
                return null;
            }
            return fieldGetter.getFieldOrNull(row);
        };
    }

    /** Converts a non-null array element from Flink CDC internal data to Flink internal data. */
    private interface ElementConverter extends Serializable {
        Object convert(Object element);
    }

    private static org.apache.flink.table.data.ArrayData convertArray(
            ArrayData array, ArrayData.ElementGetter elementGetter, ElementConverter converter) {
        Object[] elements = new Object[array.size()];
        for (int i = 0; i < elements.length; i++) {
            Object element = elementGetter.getElementOrNull(array, i);
            elements[i] = element == null ? null : converter.convert(element);
        }
        return new org.apache.flink.table.data.GenericArrayData(elements);
    }

    private static ElementConverter createElementConverter(DataType elementType) {
        switch (elementType.getTypeRoot()) {
            case CHAR:
            case VARCHAR:
                return element ->
                        org.apache.flink.table.data.StringData.fromString(element.toString());
            case BOOLEAN:
            case BINARY:
            case VARBINARY:
            case INTEGER:
            case BIGINT:
            case FLOAT:
            case DOUBLE:
            case DATE:
            case TIME_WITHOUT_TIME_ZONE:
                return element -> element;
            case TINYINT:
                return element -> (int) (Byte) element;
            case SMALLINT:
                return element -> (int) (Short) element;
            case DECIMAL:
                final int precision = getPrecision(elementType);
                final int scale = DataTypeChecks.getScale(elementType);
                return element ->
                        org.apache.flink.table.data.DecimalData.fromBigDecimal(
                                ((DecimalData) element).toBigDecimal(), precision, scale);
            case TIMESTAMP_WITHOUT_TIME_ZONE:
                return element ->
                        TimestampData.fromTimestamp(
                                ((org.apache.flink.cdc.common.data.TimestampData) element)
                                        .toTimestamp());
            case TIMESTAMP_WITH_LOCAL_TIME_ZONE:
                return element ->
                        TimestampData.fromInstant(((LocalZonedTimestampData) element).toInstant());
            case TIMESTAMP_WITH_TIME_ZONE:
                return element ->
                        TimestampData.fromInstant(((ZonedTimestampData) element).toInstant());
            case ARRAY:
                final DataType nestedElementType = ((ArrayType) elementType).getElementType();
                final ArrayData.ElementGetter nestedGetter =
                        ArrayData.createElementGetter(nestedElementType);
                final ElementConverter nestedConverter = createElementConverter(nestedElementType);
                return element -> convertArray((ArrayData) element, nestedGetter, nestedConverter);
            default:
                throw new IllegalArgumentException(
                        "don't support array element type of " + elementType.getTypeRoot());
        }
    }
}
