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

import org.apache.flink.cdc.connectors.mysql.source.config.ChunkKeyCompareMode;

import org.assertj.core.api.Assertions;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;

/** Tests for {@link org.apache.flink.cdc.connectors.mysql.source.utils.ObjectUtils}. */
class ObjectUtilsTest {

    @Test
    void testMinus() {
        Assertions.assertThat(ObjectUtils.minus(10000, 1)).isEqualTo(BigDecimal.valueOf(9999));
        Assertions.assertThat(ObjectUtils.minus(Integer.MAX_VALUE, Integer.MIN_VALUE))
                .isEqualTo(BigDecimal.valueOf(4294967295L));

        Assertions.assertThat(ObjectUtils.minus(10000000000000L, 1L))
                .isEqualTo(BigDecimal.valueOf(9999999999999L));

        Assertions.assertThat(ObjectUtils.minus(Long.MAX_VALUE, Long.MIN_VALUE))
                .isEqualTo(new BigDecimal("18446744073709551615"));

        Assertions.assertThat(
                        ObjectUtils.minus(new BigDecimal("100.12345"), new BigDecimal("1.00001")))
                .isEqualTo(new BigDecimal("99.12344"));
    }

    @Test
    void testCompareByteArraysByValue() {
        Assertions.assertThat(ObjectUtils.compare(new byte[] {4, 4, 4, 5}, new byte[] {4, 4, 4, 6}))
                .isLessThan(0);
        Assertions.assertThat(ObjectUtils.compare(new byte[] {4, 4, 4, 6}, new byte[] {4, 4, 4, 5}))
                .isGreaterThan(0);
        Assertions.assertThat(ObjectUtils.compare(new byte[] {1, 2, 3}, new byte[] {1, 2, 3}))
                .isZero();
    }

    @Test
    void testCompareByteArraysAsUnsignedValues() {
        Assertions.assertThat(ObjectUtils.compare(new byte[] {0x7f}, new byte[] {(byte) 0x80}))
                .isLessThan(0);
        Assertions.assertThat(ObjectUtils.compare(new byte[] {(byte) 0x80}, new byte[] {0x7f}))
                .isGreaterThan(0);
    }

    @Test
    void testCompareByteArraysIgnoresCompareMode() {
        // byte[] comparison must stay byte-based regardless of the configured compare mode.
        Assertions.assertThat(
                        ObjectUtils.compare(
                                new byte[] {0x7f},
                                new byte[] {(byte) 0x80},
                                ChunkKeyCompareMode.CASE_INSENSITIVE))
                .isLessThan(0);
        Assertions.assertThat(
                        ObjectUtils.compare(
                                new byte[] {(byte) 0x80},
                                new byte[] {0x7f},
                                ChunkKeyCompareMode.BINARY))
                .isGreaterThan(0);
    }

    @Test
    void testCompareStringsWithDefaultMode() {
        // 'A' (65) sorts before 'a' (97) in Java's default String ordering.
        Assertions.assertThat(ObjectUtils.compare("Apple", "apple", ChunkKeyCompareMode.DEFAULT))
                .isLessThan(0);
        Assertions.assertThat(ObjectUtils.compare("apple", "Apple", ChunkKeyCompareMode.DEFAULT))
                .isGreaterThan(0);
        Assertions.assertThat(ObjectUtils.compare("apple", "apple", ChunkKeyCompareMode.DEFAULT))
                .isZero();
    }

    @Test
    void testCompareStringsWithCaseInsensitiveMode() {
        Assertions.assertThat(
                        ObjectUtils.compare("Apple", "apple", ChunkKeyCompareMode.CASE_INSENSITIVE))
                .isZero();
        Assertions.assertThat(
                        ObjectUtils.compare("APPLE", "apple", ChunkKeyCompareMode.CASE_INSENSITIVE))
                .isZero();
        Assertions.assertThat(
                        ObjectUtils.compare(
                                "banana", "apple", ChunkKeyCompareMode.CASE_INSENSITIVE))
                .isGreaterThan(0);
    }

    @Test
    void testCompareStringsWithBinaryMode() {
        // Binary mode compares the UTF-8 bytes, so it must distinguish letter case.
        Assertions.assertThat(ObjectUtils.compare("Apple", "apple", ChunkKeyCompareMode.BINARY))
                .isLessThan(0);
        Assertions.assertThat(ObjectUtils.compare("apple", "Apple", ChunkKeyCompareMode.BINARY))
                .isGreaterThan(0);
        Assertions.assertThat(ObjectUtils.compare("apple", "apple", ChunkKeyCompareMode.BINARY))
                .isZero();
    }

    @Test
    void testCompareNonStringValuesWithCompareMode() {
        Assertions.assertThat(ObjectUtils.compare(1, 2, ChunkKeyCompareMode.DEFAULT)).isLessThan(0);
        Assertions.assertThat(ObjectUtils.compare("a", "b", ChunkKeyCompareMode.BINARY))
                .isLessThan(0);
        Assertions.assertThat(ObjectUtils.compare("a", "B", ChunkKeyCompareMode.CASE_INSENSITIVE))
                .isLessThan(0);
    }

    @Test
    void testCaseInsensitiveModeMatchesMySqlGeneralCiOrdering() {
        Assertions.assertThat(ObjectUtils.compare("é", "e", ChunkKeyCompareMode.CASE_INSENSITIVE))
                .isZero();
        Assertions.assertThat(ObjectUtils.compare("É", "e", ChunkKeyCompareMode.CASE_INSENSITIVE))
                .isZero();
        Assertions.assertThat(ObjectUtils.compare("é", "f", ChunkKeyCompareMode.CASE_INSENSITIVE))
                .isLessThan(0);
        Assertions.assertThat(ObjectUtils.compare("f", "é", ChunkKeyCompareMode.CASE_INSENSITIVE))
                .isGreaterThan(0);
        Assertions.assertThat(ObjectUtils.compare("ß", "S", ChunkKeyCompareMode.CASE_INSENSITIVE))
                .isZero();
        Assertions.assertThat(ObjectUtils.compare("æ", "ae", ChunkKeyCompareMode.CASE_INSENSITIVE))
                .isGreaterThan(0);
    }

    @Test
    void testCaseInsensitiveModeUsesPadSpaceSemantics() {
        Assertions.assertThat(ObjectUtils.compare("a", "a ", ChunkKeyCompareMode.CASE_INSENSITIVE))
                .isZero();
        Assertions.assertThat(
                        ObjectUtils.compare("a ", "a  ", ChunkKeyCompareMode.CASE_INSENSITIVE))
                .isZero();
        Assertions.assertThat(ObjectUtils.compare("é", "É ", ChunkKeyCompareMode.CASE_INSENSITIVE))
                .isZero();
        Assertions.assertThat(ObjectUtils.compare("a", "ab", ChunkKeyCompareMode.CASE_INSENSITIVE))
                .isLessThan(0);
        Assertions.assertThat(
                        ObjectUtils.compare("a", "a\u0001", ChunkKeyCompareMode.CASE_INSENSITIVE))
                .isGreaterThan(0);
    }

    @Test
    void testCaseInsensitiveModeRejectsUnsupportedCharacter() {
        Assertions.assertThatThrownBy(
                        () -> ObjectUtils.compare("a", "中", ChunkKeyCompareMode.CASE_INSENSITIVE))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("U+4E2D");
        Assertions.assertThatThrownBy(
                        () -> ObjectUtils.compare("a中", "b", ChunkKeyCompareMode.CASE_INSENSITIVE))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("U+4E2D");
        Assertions.assertThatThrownBy(
                        () -> ObjectUtils.compare("b", "a中", ChunkKeyCompareMode.CASE_INSENSITIVE))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("U+4E2D");
    }

    @Test
    void testBinaryModeComparesUtf8Bytes() {
        Assertions.assertThat(
                        ObjectUtils.compare("\uE000", "\uD83D\uDE00", ChunkKeyCompareMode.BINARY))
                .isLessThan(0);
        Assertions.assertThat(
                        ObjectUtils.compare("\uE000", "\uD83D\uDE00", ChunkKeyCompareMode.DEFAULT))
                .isGreaterThan(0);
        Assertions.assertThat(ObjectUtils.compare("a", "a ", ChunkKeyCompareMode.BINARY))
                .isLessThan(0);
        Assertions.assertThat(ObjectUtils.compare("a ", "a", ChunkKeyCompareMode.BINARY))
                .isGreaterThan(0);
    }

    @Test
    void testNonStringComparisonIgnoresStringCompareMode() {
        for (ChunkKeyCompareMode mode : ChunkKeyCompareMode.values()) {
            Assertions.assertThat(ObjectUtils.compare(10, 2, mode)).isGreaterThan(0);
            Assertions.assertThat(ObjectUtils.compare(2L, 10L, mode)).isLessThan(0);
            Assertions.assertThat(
                            ObjectUtils.compare(new BigDecimal("10"), new BigDecimal("2"), mode))
                    .isGreaterThan(0);
            Assertions.assertThat(
                            ObjectUtils.compare(new byte[] {0x7f}, new byte[] {(byte) 0x80}, mode))
                    .isLessThan(0);
        }
    }
}
