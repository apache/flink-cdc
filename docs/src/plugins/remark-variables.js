/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

module.exports = function remarkVariables({
  version,
  baseUrl,
  locale = process.env.DOCUSAURUS_CURRENT_LOCALE || 'en',
}) {
  const replacements = {
    '@@VERSION@@': version,
    '@@BASE_URL@@': baseUrl,
    '@@LOCALE_PREFIX@@': locale === 'zh' ? 'zh/' : '',
  };
  const FLINK_LINE_TOKEN = '@@FLINK_LINE@@';
  // The first full Flink version on the page (e.g. "Flink 2.4.0" in the
  // download step of a quickstart) is the worked example; the line suffix
  // used in URLs and paths derives from it.
  const FLINK_LINE_PATTERN = /[Ff]link[ :](\d+\.\d+)\.\d+/;
  function findFlinkLine(node) {
    for (const key of ['value', 'url']) {
      if (typeof node[key] === 'string') {
        const match = node[key].match(FLINK_LINE_PATTERN);
        if (match) {
          return match[1];
        }
      }
    }
    for (const child of node.children ?? []) {
      const line = findFlinkLine(child);
      if (line !== null) {
        return line;
      }
    }
    return null;
  }
  function contains(node, needle) {
    for (const key of ['value', 'url']) {
      if (typeof node[key] === 'string' && node[key].includes(needle)) {
        return true;
      }
    }
    return (node.children ?? []).some((child) => contains(child, needle));
  }
  return (tree, file) => {
    const pageReplacements = { ...replacements };
    const flinkLine = findFlinkLine(tree);
    if (flinkLine !== null) {
      pageReplacements[FLINK_LINE_TOKEN] = flinkLine;
    } else if (contains(tree, FLINK_LINE_TOKEN)) {
      throw new Error(
        `${FLINK_LINE_TOKEN} is used but no Flink version to derive it from was found in ${
          file?.path ?? 'this page'
        }`,
      );
    }
    function visit(node) {
      for (const key of ['value', 'url']) {
        if (typeof node[key] === 'string') {
          for (const [token, value] of Object.entries(pageReplacements)) {
            node[key] = node[key].split(token).join(value);
          }
        }
      }
      node.children?.forEach(visit);
    }
    visit(tree);
  };
};
