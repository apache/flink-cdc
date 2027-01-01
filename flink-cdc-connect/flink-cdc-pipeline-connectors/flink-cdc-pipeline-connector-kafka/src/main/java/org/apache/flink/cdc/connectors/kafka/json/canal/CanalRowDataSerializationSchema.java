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

package org.apache.flink.cdc.connectors.kafka.json.canal;

import org.apache.flink.api.common.serialization.SerializationSchema;
import org.apache.flink.formats.common.TimestampFormat;
import org.apache.flink.formats.json.JsonFormatOptions.MapNullKeyMode;
import org.apache.flink.formats.json.RowDataToJsonConverters;
import org.apache.flink.formats.json.RowDataToJsonConverters.RowDataToJsonConverter;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.types.logical.RowType;
import org.apache.flink.util.jackson.JacksonMapperFactory;

import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.core.JsonGenerator;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.databind.JsonNode;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.databind.node.ArrayNode;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.databind.node.ObjectNode;

import java.util.HashSet;
import java.util.Iterator;
import java.util.Map.Entry;
import java.util.Set;

import static java.lang.String.format;

/** Serializes Canal JSON with a compact UPDATE before image. */
final class CanalRowDataSerializationSchema implements SerializationSchema<RowData> {

    private static final long serialVersionUID = 1L;

    private final RowDataToJsonConverter converter;
    private final boolean encodeDecimalAsPlainNumber;
    private transient ObjectMapper mapper;

    CanalRowDataSerializationSchema(
            RowType rowType,
            TimestampFormat timestampFormat,
            MapNullKeyMode mapNullKeyMode,
            String mapNullKeyLiteral,
            boolean encodeDecimalAsPlainNumber,
            boolean ignoreNullFields) {
        this.converter =
                new RowDataToJsonConverters(
                                timestampFormat,
                                mapNullKeyMode,
                                mapNullKeyLiteral,
                                ignoreNullFields)
                        .createConverter(rowType);
        this.encodeDecimalAsPlainNumber = encodeDecimalAsPlainNumber;
    }

    @Override
    public void open(InitializationContext context) {
        mapper =
                JacksonMapperFactory.createObjectMapper()
                        .configure(
                                JsonGenerator.Feature.WRITE_BIGDECIMAL_AS_PLAIN,
                                encodeDecimalAsPlainNumber);
    }

    @Override
    public byte[] serialize(RowData row) {
        // Do not reuse a pruned old row for subsequent events.
        ObjectNode node = mapper.createObjectNode();
        try {
            converter.convert(mapper, node, row);
            JsonNode old = node.get("old");
            if (old != null && !old.isNull()) {
                ((ArrayNode) old)
                        .set(
                                0,
                                compactBeforeImage(
                                        (ObjectNode) old.get(0), node.get("data").get(0)));
            }
            return mapper.writeValueAsBytes(node);
        } catch (Throwable t) {
            throw new RuntimeException(format("Could not serialize row '%s'.", row), t);
        }
    }

    static ObjectNode compactBeforeImage(ObjectNode before, JsonNode after) {
        ObjectNode compact = before.objectNode();
        Set<String> unchangedFields = new HashSet<>();
        Iterator<Entry<String, JsonNode>> fields = before.fields();
        while (fields.hasNext()) {
            Entry<String, JsonNode> field = fields.next();
            if (field.getValue().equals(after.get(field.getKey()))) {
                unchangedFields.add(field.getKey());
            } else {
                compact.set(field.getKey(), field.getValue());
            }
        }
        // Flink's Canal decoder searches recursively for before-image field names.
        // In a collision, use the full row so omitted columns are not restored as null.
        if (!unchangedFields.isEmpty() && containsFieldName(compact, unchangedFields)) {
            return before;
        }
        return compact;
    }

    private static boolean containsFieldName(JsonNode node, Set<String> names) {
        if (node.isObject()) {
            Iterator<Entry<String, JsonNode>> fields = node.fields();
            while (fields.hasNext()) {
                Entry<String, JsonNode> field = fields.next();
                if (names.contains(field.getKey()) || containsFieldName(field.getValue(), names)) {
                    return true;
                }
            }
        } else if (node.isArray()) {
            for (JsonNode element : node) {
                if (containsFieldName(element, names)) {
                    return true;
                }
            }
        }
        return false;
    }
}
