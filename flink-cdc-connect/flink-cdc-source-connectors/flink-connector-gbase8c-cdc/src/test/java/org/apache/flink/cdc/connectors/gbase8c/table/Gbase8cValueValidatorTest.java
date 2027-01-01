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

package org.apache.flink.cdc.connectors.gbase8c.table;

import org.apache.flink.table.data.GenericRowData;
import org.apache.flink.types.RowKind;

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class Gbase8cValueValidatorTest {

    private final Gbase8cValueValidator validator = new Gbase8cValueValidator("public", "orders");

    @Test
    void testNullRowDataIsRejected() {
        assertThatThrownBy(() -> validator.validate(null, RowKind.UPDATE_AFTER))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("public.orders")
                .hasMessageContaining("REPLICA IDENTITY FULL");
    }

    @Test
    void testNonNullRowDataIsAccepted() {
        assertThatCode(() -> validator.validate(GenericRowData.of(1, "order"), RowKind.INSERT))
                .doesNotThrowAnyException();
    }

    @Test
    void testNullRowDataIsRejectedForDelete() {
        assertThatThrownBy(() -> validator.validate(null, RowKind.DELETE))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("GBase8c");
    }
}
