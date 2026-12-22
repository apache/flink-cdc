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

package org.apache.flink.configuration;

import org.apache.flink.annotation.Internal;

import java.util.Map;

/** Adapts configuration redaction to the Flink version used by the connector. */
@Internal
public final class ConfigurationUtilsAdapter {

    private ConfigurationUtilsAdapter() {}

    public static Map<String, String> hideSensitiveValues(Map<String, String> config) {
        return ConfigurationUtils.hideSensitiveValues(
                config,
                Configuration.fromMap(config).get(SecurityOptions.ADDITIONAL_SENSITIVE_KEYS));
    }
}
