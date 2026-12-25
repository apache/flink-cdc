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

package org.apache.flink.cdc.connectors.mysql.source.config;

/** The compare mode for string chunk key during incremental snapshot. */
public enum ChunkKeyCompareMode {
    /** Use the default behavior, which relies on Java's natural String comparison. */
    DEFAULT("default"),

    /**
     * Emulate MySQL's utf8mb4_general_ci comparison (accent-insensitive, case-insensitive and PAD
     * SPACE). Only utf8mb4_general_ci and characters in U+0000 to U+00FF are supported; other
     * collations or characters fail with an {@link IllegalArgumentException}. No SQL changes are
     * needed.
     */
    CASE_INSENSITIVE("case-insensitive"),

    /**
     * Use binary comparison for character chunk keys only. MySQL SQL predicates add {@code BINARY}
     * and Java compares UTF-8 bytes. Only utf8mb4, utf8mb3, utf8 and ascii character sets are
     * supported; other character sets fail with an {@link IllegalArgumentException}. Numeric chunk
     * keys are unaffected. This may impact index usage during chunk splitting.
     */
    BINARY("binary");

    private final String value;

    ChunkKeyCompareMode(String value) {
        this.value = value;
    }

    public String getValue() {
        return value;
    }

    public static ChunkKeyCompareMode fromValue(String value) {
        for (ChunkKeyCompareMode mode : values()) {
            if (mode.value.equalsIgnoreCase(value)) {
                return mode;
            }
        }
        return DEFAULT;
    }
}
