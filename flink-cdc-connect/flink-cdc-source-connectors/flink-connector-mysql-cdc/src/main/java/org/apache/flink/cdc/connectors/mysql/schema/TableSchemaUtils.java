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

package org.apache.flink.cdc.connectors.mysql.schema;

import io.debezium.relational.Column;
import io.debezium.relational.Table;

import java.util.Arrays;
import java.util.List;
import java.util.Locale;
import java.util.stream.IntStream;

/** Utilities to compare two versions of a table. */
public class TableSchemaUtils {

    private static final List<String> TYPES_OF_ANY_LENGTH = Arrays.asList("TEXT", "BLOB", "SET");

    private TableSchemaUtils() {}

    /** Whether both tables have columns with the same names in the same order. */
    public static boolean haveSameColumns(Table left, Table right) {
        final List<Column> leftColumns = left.columns();
        final List<Column> rightColumns = right.columns();
        return leftColumns.size() == rightColumns.size()
                && IntStream.range(0, leftColumns.size())
                        .allMatch(
                                i ->
                                        leftColumns
                                                .get(i)
                                                .name()
                                                .equalsIgnoreCase(rightColumns.get(i).name()));
    }

    /**
     * Whether pipelines that know the types of one table can use the values of the other one, if
     * both have the same columns. All text types are strings and all binary types are bytes there.
     */
    public static boolean haveSameGeneralTypes(Table left, Table right) {
        return IntStream.range(0, left.columns().size())
                .allMatch(i -> haveSameGeneralType(left.columns().get(i), right.columns().get(i)));
    }

    private static boolean haveSameGeneralType(Column left, Column right) {
        final String type = getGeneralType(left);
        return type.equals(getGeneralType(right))
                && (TYPES_OF_ANY_LENGTH.contains(type)
                        || left.length() == right.length() && left.scale().equals(right.scale()));
    }

    private static String getGeneralType(Column column) {
        final String typeName = String.valueOf(column.typeName()).toUpperCase(Locale.ROOT);
        if (typeName.endsWith("CHAR") || typeName.endsWith("TEXT") || typeName.equals("ENUM")) {
            return "TEXT";
        }
        return typeName.endsWith("BINARY") || typeName.endsWith("BLOB") ? "BLOB" : typeName;
    }
}
