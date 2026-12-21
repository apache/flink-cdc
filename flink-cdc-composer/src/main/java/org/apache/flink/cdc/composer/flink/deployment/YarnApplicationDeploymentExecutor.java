/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file distributed with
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

package org.apache.flink.cdc.composer.flink.deployment;

import org.apache.flink.cdc.common.annotation.VisibleForTesting;
import org.apache.flink.cdc.common.utils.Preconditions;
import org.apache.flink.cdc.composer.PipelineDeploymentExecutor;
import org.apache.flink.cdc.composer.PipelineExecution;
import org.apache.flink.client.deployment.ClusterSpecification;
import org.apache.flink.client.deployment.application.ApplicationConfiguration;
import org.apache.flink.client.program.ClusterClient;
import org.apache.flink.client.program.ClusterClientProvider;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.configuration.PipelineOptions;
import org.apache.flink.core.fs.FSDataInputStream;
import org.apache.flink.core.fs.FileStatus;
import org.apache.flink.core.fs.FileSystem;
import org.apache.flink.core.fs.Path;
import org.apache.flink.yarn.YarnClusterClientFactory;
import org.apache.flink.yarn.YarnClusterDescriptor;
import org.apache.flink.yarn.configuration.YarnConfigOptions;
import org.apache.flink.yarn.configuration.YarnLogConfigUtil;

import org.apache.flink.shaded.guava31.com.google.common.base.Joiner;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.dataformat.yaml.YAMLFactory;

import org.apache.commons.cli.CommandLine;
import org.apache.hadoop.yarn.api.records.ApplicationId;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.File;
import java.io.FileNotFoundException;
import java.io.IOException;
import java.security.CodeSource;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Optional;
import java.util.stream.Collectors;

/** Deploy flink cdc job by yarn application mode. */
public class YarnApplicationDeploymentExecutor implements PipelineDeploymentExecutor {
    private static final Logger LOG =
            LoggerFactory.getLogger(YarnApplicationDeploymentExecutor.class);

    private static final String FLINK_CDC_HOME_ENV_VAR = "FLINK_CDC_HOME";
    private static final String FLINK_CDC_DIST_JAR_PREFIX = "flink-cdc-dist-";
    private static final String JAR_SUFFIX = ".jar";
    private static final String APPLICATION_MAIN_CLASS = "org.apache.flink.cdc.cli.CliExecutor";

    @Override
    public PipelineExecution.ExecutionInfo deploy(
            CommandLine commandLine,
            Configuration flinkConfig,
            List<Path> additionalJars,
            Path flinkHome)
            throws Exception {
        LOG.info("Submitting application in 'Flink Yarn Application Mode'.");
        if (flinkConfig.get(PipelineOptions.JARS) == null) {
            flinkConfig.set(
                    PipelineOptions.JARS, Collections.singletonList(getFlinkCDCDistJarFromEnv()));
        }
        flinkConfig.set(
                YarnConfigOptions.SHIP_FILES,
                additionalJars.stream().map(Path::toString).collect(Collectors.toList()));

        ObjectMapper mapper = new ObjectMapper(new YAMLFactory());

        Path pipelinePath = new Path(commandLine.getArgList().get(0));
        FileSystem fileSystem = FileSystem.get(pipelinePath.toUri());
        FSDataInputStream pipelineInStream = fileSystem.open(pipelinePath);

        flinkConfig.set(
                ApplicationConfiguration.APPLICATION_ARGS,
                Collections.singletonList(mapper.readTree(pipelineInStream).toString()));
        YarnLogConfigUtil.setLogConfigFileInConfig(
                flinkConfig, Joiner.on(File.separator).join(flinkHome, "conf"));

        flinkConfig.set(ApplicationConfiguration.APPLICATION_MAIN_CLASS, APPLICATION_MAIN_CLASS);
        final YarnClusterClientFactory yarnClusterClientFactory = new YarnClusterClientFactory();
        final YarnClusterDescriptor descriptor =
                yarnClusterClientFactory.createClusterDescriptor(flinkConfig);
        ClusterSpecification specification =
                yarnClusterClientFactory.getClusterSpecification(flinkConfig);
        ApplicationConfiguration applicationConfiguration =
                ApplicationConfiguration.fromConfiguration(flinkConfig);

        ClusterClient<ApplicationId> client = null;
        try {
            ClusterClientProvider<ApplicationId> clusterClientProvider =
                    descriptor.deployApplicationCluster(specification, applicationConfiguration);
            client = clusterClientProvider.getClusterClient();
            ApplicationId clusterId = client.getClusterId();
            LOG.info("Deployment Flink CDC From Cluster ID {}", clusterId);
            return new PipelineExecution.ExecutionInfo(
                    clusterId.toString(), "submit job successful");
        } catch (Exception e) {
            if (client != null) {
                client.shutDownCluster();
            }
            throw new RuntimeException("Failed to deploy Flink CDC job", e);
        } finally {
            descriptor.close();
            if (client != null) {
                client.close();
            }
        }
    }

    private String getFlinkCDCDistJarFromEnv() throws IOException {
        String flinkCDCHomeFromEnvVar = System.getenv(FLINK_CDC_HOME_ENV_VAR);
        Preconditions.checkNotNull(
                flinkCDCHomeFromEnvVar,
                "FLINK_CDC_HOME is not correctly set in environment variable, current FLINK_CDC_HOME is: "
                        + flinkCDCHomeFromEnvVar);
        return getFlinkCDCDistJar(new Path(flinkCDCHomeFromEnvVar, "lib"));
    }

    /**
     * Finds the Flink CDC dist jar under the given lib directory, matching the Flink line this
     * flink-cdc build targets. The line is derived at runtime from the identity of the jar the
     * executor itself is running from, so a build-time stamped value cannot go stale across the
     * per-line releases: a jar that answers for itself is correct on every line by construction.
     */
    static String getFlinkCDCDistJar(Path flinkCDCLibPath) throws IOException {
        return getFlinkCDCDistJar(flinkCDCLibPath, resolveRuntimeFlinkLine());
    }

    /**
     * Finds the Flink CDC dist jar under the given lib directory for the given Flink line. A null
     * line means the running jar carries no line information (unsuffixed development builds, or
     * dist jars predating the per-line version-suffix releases, e.g. {@code
     * flink-cdc-dist-3.5.0.jar}); the lookup then falls back to plain name matching, as before.
     *
     * <p>With a line present, jars whose version suffix names the line ({@code
     * flink-cdc-dist-<revision>-<line>.jar}, the shape released since 3.6.0) are matched exactly,
     * so a lib directory holding dist jars of several Flink lines resolves to the right one, and a
     * lib holding only dist jars of other Flink lines fails loudly instead of silently picking the
     * wrong jar.
     */
    @VisibleForTesting
    static String getFlinkCDCDistJar(Path flinkCDCLibPath, String flinkLine) throws IOException {
        if (!flinkCDCLibPath.getFileSystem().exists(flinkCDCLibPath)
                || !flinkCDCLibPath.getFileSystem().getFileStatus(flinkCDCLibPath).isDir()) {
            throw new RuntimeException(
                    "Flink cdc home lib is not file or not directory: "
                            + flinkCDCLibPath.makeQualified(flinkCDCLibPath.getFileSystem()));
        }

        FileStatus[] fileStatuses = flinkCDCLibPath.getFileSystem().listStatus(flinkCDCLibPath);
        List<Path> distJars =
                Arrays.stream(fileStatuses)
                        .filter(status -> !status.isDir())
                        .map(FileStatus::getPath)
                        .filter(
                                path ->
                                        path.getName().startsWith(FLINK_CDC_DIST_JAR_PREFIX)
                                                && path.getName().endsWith(JAR_SUFFIX))
                        .collect(Collectors.toList());
        if (flinkLine == null) {
            return legacyLookup(flinkCDCLibPath, distJars);
        }
        List<Path> matchingLine =
                distJars.stream()
                        .filter(
                                path ->
                                        lineSuffixOf(path.getName())
                                                .map(flinkLine::equals)
                                                .orElse(false))
                        .collect(Collectors.toList());
        if (matchingLine.size() > 1) {
            throw new RuntimeException(
                    "Multiple Flink CDC dist jars for Flink "
                            + flinkLine
                            + " found in path: "
                            + flinkCDCLibPath
                            + ", found: "
                            + jarNames(matchingLine));
        }
        if (matchingLine.size() == 1) {
            return qualified(matchingLine.get(0));
        }
        List<Path> otherLineJars =
                distJars.stream()
                        .filter(path -> lineSuffixOf(path.getName()).isPresent())
                        .collect(Collectors.toList());
        if (!otherLineJars.isEmpty()) {
            throw new RuntimeException(
                    "Flink CDC dist jars found in path "
                            + flinkCDCLibPath
                            + " are built for other Flink lines, found: "
                            + jarNames(otherLineJars)
                            + ", but this flink-cdc build targets Flink "
                            + flinkLine);
        }
        return legacyLookup(flinkCDCLibPath, distJars);
    }

    private static String legacyLookup(Path flinkCDCLibPath, List<Path> distJars)
            throws IOException {
        Optional<Path> legacyJar = distJars.stream().findFirst();
        if (legacyJar.isPresent()) {
            return qualified(legacyJar.get());
        }
        throw new FileNotFoundException(
                "Failed to fetch Flink CDC dist jar from path: " + flinkCDCLibPath);
    }

    private static String qualified(Path path) throws IOException {
        return path.makeQualified(path.getFileSystem()).toString();
    }

    private static String jarNames(List<Path> paths) {
        return paths.stream().map(Path::getName).collect(Collectors.joining(", "));
    }

    /**
     * Resolves the Flink line this build targets, derived from the identity of the jar the executor
     * itself is running from: the dist jar carries the line in its version suffix ({@code
     * flink-cdc-dist-<revision>-<line>.jar}), so a dist jar can always answer for itself. Classpath
     * shapes without a dist-jar identity (thin jars, class directories, third-party fat jars) carry
     * no line information and fail loudly with an actionable message.
     */
    private static String resolveRuntimeFlinkLine() {
        CodeSource codeSource =
                YarnApplicationDeploymentExecutor.class.getProtectionDomain().getCodeSource();
        Preconditions.checkNotNull(
                codeSource, "Cannot determine the running jar: code source is unavailable");
        String location = codeSource.getLocation().getPath();
        int lastSlash = location.lastIndexOf('/');
        String jarName = lastSlash >= 0 ? location.substring(lastSlash + 1) : location;
        return parseFlinkLineFromJarName(jarName);
    }

    /**
     * Extracts the Flink line from a dist jar file name. Understands the per-line version-suffix
     * naming ({@code flink-cdc-dist-<revision>-<line>.jar}, e.g. {@code
     * flink-cdc-dist-3.8.0-1.20.jar}); names carrying no line suffix (unsuffixed development builds
     * like {@code flink-cdc-dist-3.8-SNAPSHOT.jar}, or pre-3.6.0 unsuffixed releases like {@code
     * flink-cdc-dist-3.5.0.jar}) yield null and fall back to legacy name matching. Non-dist jar
     * names fail loudly.
     */
    @VisibleForTesting
    static String parseFlinkLineFromJarName(String jarName) {
        String name = jarName;
        if (name.endsWith(JAR_SUFFIX)) {
            name = name.substring(0, name.length() - JAR_SUFFIX.length());
        }
        if (!name.startsWith(FLINK_CDC_DIST_JAR_PREFIX)) {
            throw new RuntimeException(
                    "Cannot determine the Flink line of the running flink-cdc build from jar name '"
                            + jarName
                            + "': Yarn application deployment requires the dist jar "
                            + "(flink-cdc-dist-<revision>-<line>.jar) on the classpath");
        }
        String remainder = name.substring(FLINK_CDC_DIST_JAR_PREFIX.length());
        if (!remainder.contains("-")) {
            // A bare version segment, e.g. flink-cdc-dist-3.8-SNAPSHOT or flink-cdc-dist-3.5.0:
            // no line information in the name.
            return null;
        }
        String lastSegment = remainder.substring(remainder.lastIndexOf('-') + 1);
        return lastSegment.matches("\\d+\\.\\d+\\w*") ? lastSegment : null;
    }

    /**
     * Returns the line segment of a dist jar name, when the name ends in a line suffix (a single
     * dash-separated token like {@code 1.20} or {@code 2.2}).
     */
    private static Optional<String> lineSuffixOf(String jarName) {
        String line = parseFlinkLineQuietly(jarName);
        return Optional.ofNullable(line);
    }

    private static String parseFlinkLineQuietly(String jarName) {
        try {
            return parseFlinkLineFromJarName(jarName);
        } catch (RuntimeException ignored) {
            return null;
        }
    }
}
