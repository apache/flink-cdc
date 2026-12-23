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

package org.apache.flink.cdc.connectors.mysql.factory;

import org.apache.flink.cdc.common.configuration.ConfigOption;
import org.apache.flink.cdc.connectors.mysql.source.MySqlDataSourceOptions;

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

/** Tests for the options declared by {@link MySqlDataSourceFactory}. */
class MySqlDataSourceFactoryOptionsTest {

    @Test
    void testBatchEmitCreateTableEventsOptionIsOptionalAndDisabledByDefault() {
        ConfigOption<Boolean> option =
                MySqlDataSourceOptions.SCAN_EMIT_CREATE_TABLE_EVENTS_IN_BATCH_ENABLED;

        assertThat(option.key()).isEqualTo("scan.emit.create-table-events.in-batch.enabled");
        assertThat(option.defaultValue()).isFalse();
        assertThat(new MySqlDataSourceFactory().optionalOptions()).contains(option);
    }
}
