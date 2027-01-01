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

package org.apache.flink.cdc.cli.parser;

import org.apache.flink.cdc.cli.utils.ConfigurationUtils;
import org.apache.flink.cdc.common.configuration.Configuration;
import org.apache.flink.cdc.common.event.SchemaChangeEventType;
import org.apache.flink.cdc.common.event.SchemaChangeEventTypeFamily;
import org.apache.flink.cdc.common.pipeline.ExistingTableSchemaExpansionMode;
import org.apache.flink.cdc.common.pipeline.SchemaChangeBehavior;
import org.apache.flink.cdc.common.utils.ChangeEventUtils;
import org.apache.flink.cdc.common.utils.Preconditions;
import org.apache.flink.cdc.common.utils.StringUtils;
import org.apache.flink.cdc.composer.definition.ModelDef;
import org.apache.flink.cdc.composer.definition.PipelineDef;
import org.apache.flink.cdc.composer.definition.RouteDef;
import org.apache.flink.cdc.composer.definition.SinkDef;
import org.apache.flink.cdc.composer.definition.SourceDef;
import org.apache.flink.cdc.composer.definition.TransformDef;
import org.apache.flink.cdc.composer.definition.UdfDef;
import org.apache.flink.core.fs.FSDataInputStream;
import org.apache.flink.core.fs.FileSystem;
import org.apache.flink.core.fs.Path;

import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.core.type.TypeReference;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.databind.JsonNode;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.databind.node.ObjectNode;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.dataformat.yaml.YAMLFactory;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.stream.Stream;

import static org.apache.flink.cdc.common.pipeline.PipelineOptions.PIPELINE_SCHEMA_CHANGE_BEHAVIOR;
import static org.apache.flink.cdc.common.utils.ChangeEventUtils.resolveSchemaEvolutionOptions;
import static org.apache.flink.cdc.common.utils.Preconditions.checkNotNull;

/** Parser for converting YAML formatted pipeline definition to {@link PipelineDef}. */
public class YamlPipelineDefinitionParser implements PipelineDefinitionParser {

    private static final String TOP_LEVEL_NAME = "top-level";

    // Parent node keys
    private static final String SOURCE_KEY = "source";
    private static final String SINK_KEY = "sink";
    private static final String ROUTE_KEY = "route";
    private static final String TRANSFORM_KEY = "transform";
    private static final String PIPELINE_KEY = "pipeline";
    private static final String MODEL_KEY = "model";
    private static final String FLINK_KEY = "flink-conf";

    // Source / sink keys
    private static final String TYPE_KEY = "type";
    private static final String NAME_KEY = "name";
    private static final String INCLUDE_SCHEMA_EVOLUTION_TYPES = "include.schema.changes";
    private static final String EXCLUDE_SCHEMA_EVOLUTION_TYPES = "exclude.schema.changes";
    private static final String EXISTING_TABLE_SCHEMA_EXPANSION_MODE =
            "existing-table.schema-expansion.mode";

    // Route keys
    private static final String ROUTE_SOURCE_TABLE_KEY = "source-table";
    private static final String ROUTE_SINK_TABLE_KEY = "sink-table";
    private static final String ROUTE_REPLACE_SYMBOL = "replace-symbol";
    private static final String ROUTE_DESCRIPTION_KEY = "description";

    // Transform keys
    private static final String TRANSFORM_SOURCE_TABLE_KEY = "source-table";
    private static final String TRANSFORM_PROJECTION_KEY = "projection";
    private static final String TRANSFORM_FILTER_KEY = "filter";
    private static final String TRANSFORM_DESCRIPTION_KEY = "description";
    private static final String TRANSFORM_CONVERTER_AFTER_TRANSFORM_KEY =
            "converter-after-transform";

    // UDF related keys
    private static final String UDF_KEY = "user-defined-function";
    private static final String UDF_FUNCTION_NAME_KEY = "name";
    private static final String UDF_CLASSPATH_KEY = "classpath";
    private static final String UDF_PYTHON_CODE_KEY = "python-code";
    private static final String UDF_PYTHON_EXECUTABLE_KEY = "python-executable";
    private static final String UDF_PYTHON_FILES_KEY = "python-files";
    private static final String UDF_OPTIONS_KEY = "options";
    private static final String PYTHON_UDF_CLASSPATH = "org.apache.flink.cdc.python.PythonUdf";

    // Model related keys
    private static final String MODEL_NAME_KEY = "name";
    private static final String MODEL_TYPE_KEY = "type";
    private static final String MODEL_OPTIONS_KEY = "options";
    private static final String LEGACY_MODEL_NAME_KEY = "model-name";
    private static final String LEGACY_MODEL_CLASS_NAME_KEY = "class-name";

    public static final String TRANSFORM_PRIMARY_KEY_KEY = "primary-keys";

    public static final String TRANSFORM_PARTITION_KEY_KEY = "partition-keys";

    public static final String TRANSFORM_TABLE_OPTION_KEY = "table-options";

    public static final String TRANSFORM_TABLE_OPTION_DELIMITER_KEY = "table-options.delimiter";

    private static final ObjectMapper mapper = new ObjectMapper(new YAMLFactory());

    /** Parse the specified pipeline definition file. */
    @Override
    public PipelineDef parse(Path pipelineDefPath, Configuration globalPipelineConfig)
            throws Exception {
        FileSystem fileSystem = FileSystem.get(pipelineDefPath.toUri());
        FSDataInputStream pipelineInStream = fileSystem.open(pipelineDefPath);
        return parse(mapper.readTree(pipelineInStream), globalPipelineConfig);
    }

    @Override
    public PipelineDef parse(String pipelineDefText, Configuration globalPipelineConfig)
            throws Exception {
        return parse(mapper.readTree(pipelineDefText), globalPipelineConfig);
    }

    private PipelineDef parse(JsonNode pipelineDefJsonNode, Configuration globalPipelineConfig)
            throws Exception {
        validateJsonNodeKeys(
                TOP_LEVEL_NAME,
                pipelineDefJsonNode,
                Arrays.asList(SOURCE_KEY, SINK_KEY),
                Arrays.asList(ROUTE_KEY, TRANSFORM_KEY, PIPELINE_KEY));

        // UDFs are optional. We parse UDF first and remove it from the pipelineDefJsonNode since
        // it's not of plain data types and must be removed before calling toPipelineConfig.
        List<UdfDef> udfDefs = new ArrayList<>();
        final List<ModelDef> modelDefs = new ArrayList<>();
        if (pipelineDefJsonNode.get(PIPELINE_KEY) != null) {
            Optional.ofNullable(
                            ((ObjectNode) pipelineDefJsonNode.get(PIPELINE_KEY)).remove(UDF_KEY))
                    .map(node -> validateArray("UDF", node))
                    .ifPresent(node -> node.forEach(udf -> udfDefs.add(toUdfDef(udf))));

            Optional.ofNullable(
                            ((ObjectNode) pipelineDefJsonNode.get(PIPELINE_KEY)).remove(MODEL_KEY))
                    .ifPresent(node -> modelDefs.addAll(parseModels(node)));

            ((ObjectNode) pipelineDefJsonNode.get(PIPELINE_KEY)).remove(FLINK_KEY);
        }

        // Pipeline configs are optional
        Configuration userPipelineConfig = toPipelineConfig(pipelineDefJsonNode.get(PIPELINE_KEY));

        SchemaChangeBehavior schemaChangeBehavior =
                userPipelineConfig.get(PIPELINE_SCHEMA_CHANGE_BEHAVIOR);

        // Source is required
        SourceDef sourceDef =
                toSourceDef(
                        checkNotNull(
                                pipelineDefJsonNode.get(SOURCE_KEY),
                                "Missing required field \"%s\" in pipeline definition",
                                SOURCE_KEY));

        // Sink is required
        SinkDef sinkDef =
                toSinkDef(
                        checkNotNull(
                                pipelineDefJsonNode.get(SINK_KEY),
                                "Missing required field \"%s\" in pipeline definition",
                                SINK_KEY),
                        schemaChangeBehavior);

        // Transforms are optional
        List<TransformDef> transformDefs = new ArrayList<>();
        Optional.ofNullable(pipelineDefJsonNode.get(TRANSFORM_KEY))
                .map(node -> validateArray("transform", node))
                .ifPresent(
                        node ->
                                node.forEach(
                                        transform -> transformDefs.add(toTransformDef(transform))));

        // Routes are optional
        List<RouteDef> routeDefs = new ArrayList<>();
        Optional.ofNullable(pipelineDefJsonNode.get(ROUTE_KEY))
                .map(node -> validateArray("route", node))
                .ifPresent(node -> node.forEach(route -> routeDefs.add(toRouteDef(route))));

        // Merge user config into global config
        Configuration pipelineConfig = new Configuration();
        pipelineConfig.addAll(globalPipelineConfig);
        pipelineConfig.addAll(userPipelineConfig);

        return new PipelineDef(
                sourceDef, sinkDef, routeDefs, transformDefs, udfDefs, modelDefs, pipelineConfig);
    }

    private SourceDef toSourceDef(JsonNode sourceNode) {
        Map<String, Object> sourceMap = new LinkedHashMap<>();
        sourceNode
                .fields()
                .forEachRemaining(
                        entry -> {
                            JsonNode value = entry.getValue();
                            sourceMap.put(
                                    entry.getKey(),
                                    value.isContainerNode()
                                            ? mapper.convertValue(value, Object.class)
                                            : mapper.convertValue(value, String.class));
                        });

        // "type" field is required
        String type =
                checkNotNull(
                        (String) sourceMap.remove(TYPE_KEY),
                        "Missing required field \"%s\" in source configuration",
                        TYPE_KEY);

        // "name" field is optional
        String name = (String) sourceMap.remove(NAME_KEY);

        return new SourceDef(type, name, Configuration.fromMap(sourceMap));
    }

    private SinkDef toSinkDef(JsonNode sinkNode, SchemaChangeBehavior schemaChangeBehavior) {
        List<String> includedSETypes = new ArrayList<>();
        List<String> excludedSETypes = new ArrayList<>();
        boolean excludedFieldNotPresent = sinkNode.get(EXCLUDE_SCHEMA_EVOLUTION_TYPES) == null;
        ExistingTableSchemaExpansionMode existingTableSchemaExpansionMode =
                parseExpansionMode(sinkNode.get(EXISTING_TABLE_SCHEMA_EXPANSION_MODE));

        Optional.ofNullable(sinkNode.get(INCLUDE_SCHEMA_EVOLUTION_TYPES))
                .ifPresent(e -> e.forEach(tag -> includedSETypes.add(tag.asText())));

        Optional.ofNullable(sinkNode.get(EXCLUDE_SCHEMA_EVOLUTION_TYPES))
                .ifPresent(e -> e.forEach(tag -> excludedSETypes.add(tag.asText())));

        if (includedSETypes.isEmpty()) {
            // If no schema evolution types are specified, include all schema evolution types by
            // default.
            Arrays.stream(SchemaChangeEventTypeFamily.ALL)
                    .map(SchemaChangeEventType::getTag)
                    .forEach(includedSETypes::add);
        } else {
            // CreateTableEvent is always required as the foundation for all subsequent processing.
            // Automatically add it if not explicitly excluded by user.
            // Use resolveSchemaEvolutionTag to properly handle both exact tags and family tags.
            boolean createTableExplicitlyExcluded =
                    excludedSETypes.stream()
                            .flatMap(
                                    tag -> ChangeEventUtils.resolveSchemaEvolutionTag(tag).stream())
                            .anyMatch(type -> type == SchemaChangeEventType.CREATE_TABLE);
            if (!createTableExplicitlyExcluded
                    && !includedSETypes.contains(SchemaChangeEventType.CREATE_TABLE.getTag())) {
                includedSETypes.add(SchemaChangeEventType.CREATE_TABLE.getTag());
            }
        }

        if (excludedFieldNotPresent && SchemaChangeBehavior.LENIENT.equals(schemaChangeBehavior)) {
            // In lenient mode, we exclude DROP_TABLE and TRUNCATE_TABLE by default. This could be
            // overridden by manually specifying excluded types.
            Stream.of(SchemaChangeEventType.DROP_TABLE, SchemaChangeEventType.TRUNCATE_TABLE)
                    .map(SchemaChangeEventType::getTag)
                    .forEach(excludedSETypes::add);
        }

        Set<SchemaChangeEventType> declaredSETypes =
                resolveSchemaEvolutionOptions(includedSETypes, excludedSETypes);

        if (sinkNode instanceof ObjectNode) {
            ((ObjectNode) sinkNode).remove(INCLUDE_SCHEMA_EVOLUTION_TYPES);
            ((ObjectNode) sinkNode).remove(EXCLUDE_SCHEMA_EVOLUTION_TYPES);
            ((ObjectNode) sinkNode).remove(EXISTING_TABLE_SCHEMA_EXPANSION_MODE);
        }

        Map<String, String> sinkMap =
                mapper.convertValue(sinkNode, new TypeReference<Map<String, String>>() {});

        // "type" field is required
        String type =
                checkNotNull(
                        sinkMap.remove(TYPE_KEY),
                        "Missing required field \"%s\" in sink configuration",
                        TYPE_KEY);

        // "name" field is optional
        String name = sinkMap.remove(NAME_KEY);

        return new SinkDef(
                type,
                name,
                Configuration.fromMap(sinkMap),
                declaredSETypes,
                existingTableSchemaExpansionMode);
    }

    private static ExistingTableSchemaExpansionMode parseExpansionMode(JsonNode optionValue) {
        if (optionValue == null) {
            return ExistingTableSchemaExpansionMode.DISABLED;
        }
        if (!optionValue.isTextual()) {
            throw new IllegalArgumentException(
                    String.format(
                            "Option \"%s\" must be one of DISABLED, CHECK, TRY_EXPAND, EXPAND, but was \"%s\".",
                            EXISTING_TABLE_SCHEMA_EXPANSION_MODE, optionValue));
        }
        String value = optionValue.asText();
        for (ExistingTableSchemaExpansionMode mode : ExistingTableSchemaExpansionMode.values()) {
            if (mode.name().equalsIgnoreCase(value)) {
                return mode;
            }
        }
        throw new IllegalArgumentException(
                String.format(
                        "Option \"%s\" must be one of DISABLED, CHECK, TRY_EXPAND, EXPAND, but was \"%s\".",
                        EXISTING_TABLE_SCHEMA_EXPANSION_MODE, value));
    }

    private RouteDef toRouteDef(JsonNode routeNode) {
        validateJsonNodeKeys(
                "route",
                routeNode,
                Arrays.asList(ROUTE_SOURCE_TABLE_KEY, ROUTE_SINK_TABLE_KEY),
                Arrays.asList(ROUTE_REPLACE_SYMBOL, ROUTE_DESCRIPTION_KEY));

        String sourceTable =
                checkNotNull(
                                routeNode.get(ROUTE_SOURCE_TABLE_KEY),
                                "Missing required field \"%s\" in route configuration",
                                ROUTE_SOURCE_TABLE_KEY)
                        .asText();
        String sinkTable =
                checkNotNull(
                                routeNode.get(ROUTE_SINK_TABLE_KEY),
                                "Missing required field \"%s\" in route configuration",
                                ROUTE_SINK_TABLE_KEY)
                        .asText();
        String replaceSymbol =
                Optional.ofNullable(routeNode.get(ROUTE_REPLACE_SYMBOL))
                        .map(JsonNode::asText)
                        .orElse(null);
        String description =
                Optional.ofNullable(routeNode.get(ROUTE_DESCRIPTION_KEY))
                        .map(JsonNode::asText)
                        .orElse(null);
        return new RouteDef(sourceTable, sinkTable, replaceSymbol, description);
    }

    private UdfDef toUdfDef(JsonNode udfNode) {
        validateJsonNodeKeys(
                "UDF",
                udfNode,
                Collections.singletonList(UDF_FUNCTION_NAME_KEY),
                Arrays.asList(
                        UDF_CLASSPATH_KEY,
                        UDF_PYTHON_CODE_KEY,
                        UDF_PYTHON_EXECUTABLE_KEY,
                        UDF_PYTHON_FILES_KEY,
                        UDF_OPTIONS_KEY));

        String functionName =
                checkNotNull(
                                udfNode.get(UDF_FUNCTION_NAME_KEY),
                                "Missing required field \"%s\" in UDF configuration",
                                UDF_FUNCTION_NAME_KEY)
                        .asText();
        JsonNode classpathNode = udfNode.get(UDF_CLASSPATH_KEY);
        JsonNode pythonCodeNode = udfNode.get(UDF_PYTHON_CODE_KEY);

        Preconditions.checkArgument(
                classpathNode != null || pythonCodeNode != null,
                "Missing required field \"%s\" or \"%s\" in UDF configuration",
                UDF_CLASSPATH_KEY,
                UDF_PYTHON_CODE_KEY);
        Preconditions.checkArgument(
                classpathNode == null || pythonCodeNode == null,
                "UDF configuration cannot define both \"%s\" and \"%s\"",
                UDF_CLASSPATH_KEY,
                UDF_PYTHON_CODE_KEY);

        JsonNode pythonExecutableNode = udfNode.get(UDF_PYTHON_EXECUTABLE_KEY);
        JsonNode pythonFilesNode = udfNode.get(UDF_PYTHON_FILES_KEY);

        Map<String, String> options =
                Optional.ofNullable(udfNode.get(UDF_OPTIONS_KEY))
                        .map(
                                node ->
                                        mapper.convertValue(
                                                node, new TypeReference<Map<String, String>>() {}))
                        .orElseGet(HashMap::new);

        if (pythonCodeNode != null) {
            Preconditions.checkArgument(
                    udfNode.get(UDF_OPTIONS_KEY) == null,
                    "UDF configuration using \"%s\" cannot define \"%s\"; use top-level \"%s\" and \"%s\" instead",
                    UDF_PYTHON_CODE_KEY,
                    UDF_OPTIONS_KEY,
                    UDF_PYTHON_EXECUTABLE_KEY,
                    UDF_PYTHON_FILES_KEY);
            options.put("source", pythonCodeNode.asText());
            Optional.ofNullable(pythonExecutableNode)
                    .map(JsonNode::asText)
                    .ifPresent(value -> options.put("python-executable", value));
            Optional.ofNullable(normalizePythonFiles(pythonFilesNode))
                    .ifPresent(value -> options.put("python-files", value));
            return new UdfDef(functionName, PYTHON_UDF_CLASSPATH, options);
        }

        Preconditions.checkArgument(
                pythonExecutableNode == null && pythonFilesNode == null,
                "UDF configuration using \"%s\" or \"%s\" requires \"%s\"",
                UDF_PYTHON_EXECUTABLE_KEY,
                UDF_PYTHON_FILES_KEY,
                UDF_PYTHON_CODE_KEY);

        String classpath = classpathNode.asText();
        return new UdfDef(functionName, classpath, options);
    }

    private String normalizePythonFiles(JsonNode pythonFilesNode) {
        if (pythonFilesNode == null || pythonFilesNode.isNull()) {
            return null;
        }
        if (pythonFilesNode.isTextual()) {
            throw new IllegalArgumentException(
                    String.format(
                            "YAML UDF field `%s` should be a list when used with `python-code`.",
                            UDF_PYTHON_FILES_KEY));
        }
        if (!pythonFilesNode.isArray()) {
            throw new IllegalArgumentException(
                    String.format(
                            "YAML UDF field `%s` should be a list, but got %s.",
                            UDF_PYTHON_FILES_KEY, pythonFilesNode.getNodeType()));
        }
        List<String> pythonFiles = new ArrayList<>();
        pythonFilesNode.forEach(node -> pythonFiles.add(node.asText()));
        return String.join(",", pythonFiles);
    }

    private TransformDef toTransformDef(JsonNode transformNode) {
        validateJsonNodeKeys(
                "transform",
                transformNode,
                Collections.singletonList(TRANSFORM_SOURCE_TABLE_KEY),
                Arrays.asList(
                        TRANSFORM_PROJECTION_KEY,
                        TRANSFORM_FILTER_KEY,
                        TRANSFORM_PRIMARY_KEY_KEY,
                        TRANSFORM_PARTITION_KEY_KEY,
                        TRANSFORM_TABLE_OPTION_KEY,
                        TRANSFORM_TABLE_OPTION_DELIMITER_KEY,
                        TRANSFORM_DESCRIPTION_KEY,
                        TRANSFORM_CONVERTER_AFTER_TRANSFORM_KEY));

        String sourceTable =
                checkNotNull(
                                transformNode.get(TRANSFORM_SOURCE_TABLE_KEY),
                                "Missing required field \"%s\" in transform configuration",
                                TRANSFORM_SOURCE_TABLE_KEY)
                        .asText();
        String projection =
                Optional.ofNullable(transformNode.get(TRANSFORM_PROJECTION_KEY))
                        .map(JsonNode::asText)
                        .orElse(null);
        // When the star is in the first place, a backslash needs to be added for escape.
        if (!StringUtils.isNullOrWhitespaceOnly(projection) && projection.contains("\\*")) {
            projection = projection.replace("\\*", "*");
        }
        String filter =
                Optional.ofNullable(transformNode.get(TRANSFORM_FILTER_KEY))
                        .map(JsonNode::asText)
                        .orElse(null);
        String primaryKeys =
                Optional.ofNullable(transformNode.get(TRANSFORM_PRIMARY_KEY_KEY))
                        .map(JsonNode::asText)
                        .orElse(null);
        String partitionKeys =
                Optional.ofNullable(transformNode.get(TRANSFORM_PARTITION_KEY_KEY))
                        .map(JsonNode::asText)
                        .orElse(null);
        String tableOptions =
                Optional.ofNullable(transformNode.get(TRANSFORM_TABLE_OPTION_KEY))
                        .map(JsonNode::asText)
                        .orElse(null);
        String tableOptionsDelimiter =
                Optional.ofNullable(transformNode.get(TRANSFORM_TABLE_OPTION_DELIMITER_KEY))
                        .map(JsonNode::asText)
                        .orElse(",");
        String description =
                Optional.ofNullable(transformNode.get(TRANSFORM_DESCRIPTION_KEY))
                        .map(JsonNode::asText)
                        .orElse(null);
        String postTransformConverter =
                Optional.ofNullable(transformNode.get(TRANSFORM_CONVERTER_AFTER_TRANSFORM_KEY))
                        .map(JsonNode::asText)
                        .orElse(null);

        return new TransformDef(
                sourceTable,
                projection,
                filter,
                primaryKeys,
                partitionKeys,
                tableOptions,
                tableOptionsDelimiter,
                description,
                postTransformConverter);
    }

    private Configuration toPipelineConfig(JsonNode pipelineConfigNode) {
        if (pipelineConfigNode == null || pipelineConfigNode.isNull()) {
            return new Configuration();
        }
        Map<String, String> pipelineConfigMap =
                mapper.convertValue(
                        pipelineConfigNode, new TypeReference<Map<String, String>>() {});
        return Configuration.fromMap(pipelineConfigMap);
    }

    private List<ModelDef> parseModels(JsonNode modelsNode) {
        List<ModelDef> modelDefs = new ArrayList<>();
        Preconditions.checkNotNull(modelsNode, "`model` in `pipeline` should not be empty.");
        if (modelsNode.isArray()) {
            for (JsonNode modelNode : modelsNode) {
                modelDefs.add(convertJsonNodeToModelDef(modelNode));
            }
        } else {
            modelDefs.add(convertJsonNodeToModelDef(modelsNode));
        }
        Set<String> seenNames = new HashSet<>();
        for (ModelDef model : modelDefs) {
            if (!seenNames.add(model.getName())) {
                throw new IllegalArgumentException(
                        "Duplicate model name '" + model.getName() + "' in pipeline definition.");
            }
        }
        return modelDefs;
    }

    private ModelDef convertJsonNodeToModelDef(JsonNode modelNode) {
        Preconditions.checkArgument(
                modelNode instanceof ObjectNode,
                "`model` in `pipeline` should be an object, but got %s",
                modelNode);
        ObjectNode node = ((ObjectNode) modelNode).deepCopy();
        boolean usesNewFormat = node.has(MODEL_NAME_KEY) || node.has(MODEL_TYPE_KEY);
        boolean usesLegacyFormat =
                node.has(LEGACY_MODEL_NAME_KEY) && node.has(LEGACY_MODEL_CLASS_NAME_KEY);
        Preconditions.checkArgument(
                !(usesNewFormat && usesLegacyFormat),
                "Model definition must use either name/type/options or model-name/class-name, but not both: %s",
                modelNode);

        if (usesLegacyFormat) {
            String modelName =
                    checkNotNull(
                                    node.get(LEGACY_MODEL_NAME_KEY),
                                    "Missing required field \"%s\" in `model`",
                                    LEGACY_MODEL_NAME_KEY)
                            .asText();
            validateModelName(modelName);
            String className =
                    checkNotNull(
                                    node.get(LEGACY_MODEL_CLASS_NAME_KEY),
                                    "Missing required field \"%s\" in `model`",
                                    LEGACY_MODEL_CLASS_NAME_KEY)
                            .asText();
            Map<String, String> parameters =
                    mapper.convertValue(node, new TypeReference<Map<String, String>>() {});
            return new ModelDef(modelName, className, parameters);
        }

        String name =
                checkNotNull(
                                node.remove(MODEL_NAME_KEY),
                                "Missing required field \"%s\" in `model`",
                                MODEL_NAME_KEY)
                        .asText();
        validateModelName(name);
        String type =
                checkNotNull(
                                node.remove(MODEL_TYPE_KEY),
                                "Missing required field \"%s\" in `model`",
                                MODEL_TYPE_KEY)
                        .asText();
        Preconditions.checkArgument(
                !StringUtils.isNullOrWhitespaceOnly(type),
                "Model type must not be empty for model '%s'.",
                name);

        Map<String, String> options = new LinkedHashMap<>();
        JsonNode optionsNode = node.remove(MODEL_OPTIONS_KEY);
        if (optionsNode != null) {
            Preconditions.checkArgument(
                    optionsNode instanceof ObjectNode,
                    "Model options must be an object, but got %s",
                    optionsNode);
            options.putAll(
                    mapper.convertValue(optionsNode, new TypeReference<Map<String, String>>() {}));
        }
        node.fields()
                .forEachRemaining(
                        entry -> {
                            Preconditions.checkArgument(
                                    !options.containsKey(entry.getKey()),
                                    "Duplicate model option '%s' for model '%s'.",
                                    entry.getKey(),
                                    name);
                            options.put(entry.getKey(), entry.getValue().asText());
                        });
        return ModelDef.of(name, type, options);
    }

    private void validateModelName(String name) {
        Preconditions.checkArgument(
                name.matches("[a-zA-Z_][a-zA-Z0-9_]*") && !name.startsWith("__"),
                "Model name \"%s\" is not a valid identifier. "
                        + "It must start with a letter or underscore, "
                        + "contain only letters, digits, or underscores, "
                        + "and must not start with double underscores.",
                name);
    }

    private void validateJsonNodeKeys(
            String contextName,
            JsonNode jsonNode,
            List<String> requiredKeys,
            List<String> optionalKeys)
            throws IllegalArgumentException {
        List<String> validKeys = new ArrayList<>(requiredKeys);
        Set<String> presentedKeys = new HashSet<>();
        validKeys.addAll(optionalKeys);

        for (Iterator<String> it = jsonNode.fieldNames(); it.hasNext(); ) {
            String key = it.next();
            presentedKeys.add(key);
            if (!validKeys.contains(key)) {
                if (TOP_LEVEL_NAME.equals(contextName)) {
                    throw new IllegalArgumentException(
                            String.format(
                                    "Unexpected key `%s` in YAML top-level block.\n"
                                            + "Allowed keys in this context are: %s\n"
                                            + "Note: Flink configurations should be defined in \"Runtime Configurations\" instead of YAML scripts.",
                                    key, validKeys));
                } else {
                    throw new IllegalArgumentException(
                            String.format(
                                    "Unexpected key `%s` in YAML %s block.\n"
                                            + "Allowed keys in this context are: %s\n"
                                            + "Note: option %s: %s is unexpected. It was silently ignored in previous versions, and probably should be removed.",
                                    key, contextName, validKeys, key, jsonNode.get(key)));
                }
            }
        }

        for (String key : requiredKeys) {
            if (!presentedKeys.contains(key)) {
                throw new IllegalArgumentException(
                        String.format(
                                "Missing required field \"%s\" in %s configuration",
                                key, contextName));
            }
        }
    }

    private JsonNode validateArray(String contextName, JsonNode jsonNode) {
        if (jsonNode.isArray()) {
            return jsonNode;
        } else {
            throw new IllegalArgumentException(
                    String.format(
                            "YAML %s block is expecting an array children, but got an %s (%s). Perhaps you missed a dash prefix `-`?",
                            contextName, jsonNode.getNodeType(), jsonNode));
        }
    }

    public static Map<String, String> getFlinkConfigFromPipelineDef(Path pipelineDefPath)
            throws IOException {
        FileSystem fileSystem = FileSystem.get(pipelineDefPath.toUri());
        try (FSDataInputStream pipelineInStream = fileSystem.open(pipelineDefPath)) {
            JsonNode pipelineDefJsonNode = mapper.readTree(pipelineInStream);
            return Optional.ofNullable(pipelineDefJsonNode.get(PIPELINE_KEY))
                    .map(node -> node.get(FLINK_KEY))
                    .filter(JsonNode::isObject)
                    .map(
                            flinkNode -> {
                                Map<String, Object> rawMap =
                                        mapper.convertValue(
                                                flinkNode,
                                                new TypeReference<Map<String, Object>>() {});
                                return ConfigurationUtils.flattenConfigMap(rawMap, "");
                            })
                    .orElse(Collections.emptyMap());
        }
    }
}
