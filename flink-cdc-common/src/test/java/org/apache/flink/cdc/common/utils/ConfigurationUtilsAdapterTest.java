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

package org.apache.flink.cdc.common.utils;

import org.apache.flink.configuration.ConfigurationUtilsAdapter;
import org.apache.flink.runtime.util.EnvironmentInformation;

import org.junit.jupiter.api.Test;

import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

/** Tests the configuration redaction adapter selected by the active Flink profile. */
class ConfigurationUtilsAdapterTest {

    @Test
    void testRedactConnectorOptions() {
        Map<String, String> options =
                Map.of(
                        "hostname", "localhost",
                        "database.password", "secret",
                        "security.redaction.additional-keys", "account",
                        "account", "alice");

        Map<String, String> redacted = ConfigurationUtilsAdapter.hideSensitiveValues(options);

        assertThat(redacted)
                .containsEntry("hostname", "localhost")
                .containsEntry("database.password", "******");
        if (EnvironmentInformation.getVersion().startsWith("2.4.")) {
            assertThat(redacted).containsEntry("account", "******");
        }
    }
}
