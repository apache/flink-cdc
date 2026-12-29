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

package org.apache.flink.cdc.connectors.mysql.source.utils;

/**
 * Compares strings with the weights and PAD SPACE semantics of MySQL's {@code utf8mb4_general_ci}
 * collation. The collation is only supported for characters in the Basic Latin and Latin-1
 * Supplement blocks (U+0000 to U+00FF). Unsupported characters fail with an {@link
 * IllegalArgumentException} instead of silently producing a different order than MySQL.
 */
final class MySqlGeneralCiCollation {

    private static final int SPACE_WEIGHT = 0x20;

    // WEIGHT_STRING(CONVERT(... USING utf8mb4) COLLATE utf8mb4_general_ci) for U+0080 to U+00FF.
    private static final int[] LATIN1_WEIGHTS = {
        0x0080, 0x0081, 0x0082, 0x0083, 0x0084, 0x0085, 0x0086, 0x0087,
        0x0088, 0x0089, 0x008A, 0x008B, 0x008C, 0x008D, 0x008E, 0x008F,
        0x0090, 0x0091, 0x0092, 0x0093, 0x0094, 0x0095, 0x0096, 0x0097,
        0x0098, 0x0099, 0x009A, 0x009B, 0x009C, 0x009D, 0x009E, 0x009F,
        0x00A0, 0x00A1, 0x00A2, 0x00A3, 0x00A4, 0x00A5, 0x00A6, 0x00A7,
        0x00A8, 0x00A9, 0x00AA, 0x00AB, 0x00AC, 0x00AD, 0x00AE, 0x00AF,
        0x00B0, 0x00B1, 0x00B2, 0x00B3, 0x00B4, 0x039C, 0x00B6, 0x00B7,
        0x00B8, 0x00B9, 0x00BA, 0x00BB, 0x00BC, 0x00BD, 0x00BE, 0x00BF,
        0x0041, 0x0041, 0x0041, 0x0041, 0x0041, 0x0041, 0x00C6, 0x0043,
        0x0045, 0x0045, 0x0045, 0x0045, 0x0049, 0x0049, 0x0049, 0x0049,
        0x00D0, 0x004E, 0x004F, 0x004F, 0x004F, 0x004F, 0x004F, 0x00D7,
        0x00D8, 0x0055, 0x0055, 0x0055, 0x0055, 0x0059, 0x00DE, 0x0053,
        0x0041, 0x0041, 0x0041, 0x0041, 0x0041, 0x0041, 0x00C6, 0x0043,
        0x0045, 0x0045, 0x0045, 0x0045, 0x0049, 0x0049, 0x0049, 0x0049,
        0x00D0, 0x004E, 0x004F, 0x004F, 0x004F, 0x004F, 0x004F, 0x00F7,
        0x00D8, 0x0055, 0x0055, 0x0055, 0x0055, 0x0059, 0x00DE, 0x0059
    };

    private MySqlGeneralCiCollation() {}

    static int compare(String left, String right) {
        validateSupportedCharacters(left);
        validateSupportedCharacters(right);
        int leftIndex = 0;
        int rightIndex = 0;
        while (leftIndex < left.length() && rightIndex < right.length()) {
            int leftWeight = weight(left.charAt(leftIndex));
            int rightWeight = weight(right.charAt(rightIndex));
            if (leftWeight != rightWeight) {
                return Integer.compare(leftWeight, rightWeight);
            }
            leftIndex++;
            rightIndex++;
        }

        // PAD SPACE: pad the shorter string with spaces up to the longer string's length.
        while (leftIndex < left.length()) {
            int compare = Integer.compare(weight(left.charAt(leftIndex++)), SPACE_WEIGHT);
            if (compare != 0) {
                return compare;
            }
        }
        while (rightIndex < right.length()) {
            int compare = Integer.compare(SPACE_WEIGHT, weight(right.charAt(rightIndex++)));
            if (compare != 0) {
                return compare;
            }
        }
        return 0;
    }

    private static int weight(char character) {
        if (character < 0x80) {
            return character >= 'a' && character <= 'z' ? character - ('a' - 'A') : character;
        }
        if (character <= 0xFF) {
            return LATIN1_WEIGHTS[character - 0x80];
        }
        throw unsupportedCharacter(character);
    }

    private static void validateSupportedCharacters(String value) {
        for (int i = 0; i < value.length(); i++) {
            if (value.charAt(i) > 0xFF) {
                throw unsupportedCharacter(value.charAt(i));
            }
        }
    }

    private static IllegalArgumentException unsupportedCharacter(char character) {
        return new IllegalArgumentException(
                String.format(
                        "ChunkKeyCompareMode CASE_INSENSITIVE only supports U+0000 to U+00FF characters for utf8mb4_general_ci, but found U+%04X.",
                        (int) character));
    }
}
