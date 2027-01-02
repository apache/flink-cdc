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

import org.apache.flink.cdc.connectors.mysql.source.offset.BinlogOffset;

import io.debezium.relational.Table;
import io.debezium.relational.history.TableChanges.TableChange;

import javax.annotation.Nullable;

import java.util.Objects;

/**
 * A table schema together with the binlog offset it is valid from. Binlog events of the table
 * before that offset may have been written with another schema and must not be read with this one.
 */
public class PositionedTableChange extends TableChange {

    /** Why the schema of a table is not known from an offset on. */
    public enum Removal {
        /** The table was dropped, or it was not created yet. */
        DROPPED,
        /** The table has another name now. For the consumers of the source, it still exists. */
        RENAMED
    }

    private final BinlogOffset validFrom;

    /** If it is set, the table has the last known schema, and no schema from the offset on. */
    @Nullable private final Removal removal;

    /** The table that the snapshot splits were created for, if they still depend on it. */
    @Nullable private final Table splitTable;

    public PositionedTableChange(TableChange tableChange, BinlogOffset validFrom) {
        this(tableChange, validFrom, null);
    }

    public PositionedTableChange(
            TableChange tableChange, BinlogOffset validFrom, @Nullable Removal removal) {
        this(tableChange, validFrom, removal, null);
    }

    public PositionedTableChange(
            TableChange tableChange,
            BinlogOffset validFrom,
            @Nullable Removal removal,
            @Nullable Table splitTable) {
        super(tableChange.getType(), tableChange.getTable());
        this.validFrom = validFrom;
        this.removal = removal;
        this.splitTable = splitTable;
    }

    public BinlogOffset getValidFrom() {
        return validFrom;
    }

    /** Returns the offset the schema is valid from, or null if it is not known. */
    @Nullable
    public static BinlogOffset validFromOf(@Nullable TableChange tableChange) {
        return tableChange instanceof PositionedTableChange
                ? ((PositionedTableChange) tableChange).validFrom
                : null;
    }

    /** Whether the schema is only valid from an offset after the given one. */
    public static boolean isValidAfter(TableChange tableChange, BinlogOffset offset) {
        final BinlogOffset validFrom = validFromOf(tableChange);
        return validFrom != null && validFrom.isAfter(offset);
    }

    /** Returns how the table was removed, or null if its schema is known. */
    @Nullable
    public static Removal removalOf(@Nullable TableChange tableChange) {
        return tableChange instanceof PositionedTableChange
                ? ((PositionedTableChange) tableChange).removal
                : null;
    }

    /** Returns the table that the splits depend on, or null if this is the table of the schema. */
    @Nullable
    public static Table splitTableOf(@Nullable TableChange tableChange) {
        return tableChange instanceof PositionedTableChange
                ? ((PositionedTableChange) tableChange).splitTable
                : null;
    }

    @Override
    public boolean equals(Object o) {
        return o instanceof PositionedTableChange
                && super.equals(o)
                && validFrom.equals(((PositionedTableChange) o).validFrom)
                && removal == ((PositionedTableChange) o).removal
                && Objects.equals(splitTable, ((PositionedTableChange) o).splitTable);
    }

    @Override
    public int hashCode() {
        return Objects.hash(super.hashCode(), validFrom, removal, splitTable);
    }
}
