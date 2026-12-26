---
title: "StarRocks"
slug: "/docs/connectors/pipeline-connectors/starrocks"
sidebar_position: 6
hide_title: true
displayed_sidebar: docs
---
<!--
Licensed to the Apache Software Foundation (ASF) under one
or more contributor license agreements.  See the NOTICE file
distributed with this work for additional information
regarding copyright ownership.  The ASF licenses this file
to you under the Apache License, Version 2.0 (the
"License"); you may not use this file except in compliance
with the License.  You may obtain a copy of the License at

  http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing,
software distributed under the License is distributed on an
"AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
KIND, either express or implied.  See the License for the
specific language governing permissions and limitations
under the License.
-->

# StarRocks Connector

StarRocks Pipeline 连接器可以用作 Pipeline 的 *Data Sink*，将数据写入 [StarRocks](https://github.com/StarRocks/starrocks)。本文档介绍如何设置 StarRocks Pipeline 连接器。

## 连接器的功能
* 自动建表
* 表结构变更同步
* 数据实时同步

## 示例

从 MySQL 读取数据同步到 StarRocks 的 Pipeline 可以定义如下：

```yaml
source:
   type: mysql
   name: MySQL Source
   hostname: 127.0.0.1
   port: 3306
   username: admin
   password: pass
   tables: adb.\.*, bdb.user_table_[0-9]+, [app|web].order_\.*
   server-id: 5401-5404

sink:
  type: starrocks
  name: StarRocks Sink
  jdbc-url: jdbc:mysql://127.0.0.1:9030
  load-url: 127.0.0.1:8030
  username: root
  password: pass

pipeline:
   name: MySQL to StarRocks Pipeline
   parallelism: 2
```

## 连接器配置项

<div class="highlight">
<table class="colwidths-auto docutils">
   <thead>
      <tr>
        <th class="text-left" style="width: 25%">Option</th>
        <th class="text-left" style="width: 8%">Required</th>
        <th class="text-left" style="width: 7%">Default</th>
        <th class="text-left" style="width: 10%">Type</th>
        <th class="text-left" style="width: 50%">Description</th>
      </tr>
    </thead>
    <tbody>
    <tr>
      <td>type</td>
      <td>required</td>
      <td style="word-wrap: break-word;">(none)</td>
      <td>String</td>
      <td>指定要使用的连接器，这里需要设置成 <code>'starrocks'</code>。</td>
    </tr>
    <tr>
      <td>name</td>
      <td>optional</td>
      <td style="word-wrap: break-word;">(none)</td>
      <td>String</td>
      <td>Sink 的名称。</td>
    </tr>
    <tr>
      <td>jdbc-url</td>
      <td>required</td>
      <td style="word-wrap: break-word;">(none)</td>
      <td>String</td>
      <td>用于访问 FE 节点上的 MySQL 服务器。多个地址用英文逗号（,）分隔。格式：`jdbc:mysql://fe_host1:fe_query_port1,fe_host2:fe_query_port2`。</td>
    </tr>
    <tr>
      <td>load-url</td>
      <td>required</td>
      <td style="word-wrap: break-word;">(none)</td>
      <td>String</td>
      <td>用于访问 FE 节点上的 HTTP 服务器。多个地址用英文分号（;）分隔。格式：`fe_host1:fe_http_port1;fe_host2:fe_http_port2`。</td>
    </tr>
    <tr>
      <td>username</td>
      <td>required</td>
      <td style="word-wrap: break-word;">(none)</td>
      <td>String</td>
      <td>StarRocks 集群的用户名。</td>
    </tr>
    <tr>
      <td>password</td>
      <td>required</td>
      <td style="word-wrap: break-word;">(none)</td>
      <td>String</td>
      <td>StarRocks 集群的用户密码。</td>
    </tr>
    <tr>
      <td>sink.label-prefix</td>
      <td>optional</td>
      <td style="word-wrap: break-word;">(none)</td>
      <td>String</td>
      <td>指定 Stream Load 使用的 label 前缀。</td>
    </tr>
    <tr>
      <td>sink.connect.timeout-ms</td>
      <td>optional</td>
      <td style="word-wrap: break-word;">30000</td>
      <td>Integer</td>
      <td>与 FE 建立 HTTP 连接的超时时间。取值范围：[100, 60000]。</td>
    </tr>
    <tr>
      <td>sink.wait-for-continue.timeout-ms</td>
      <td>optional</td>
      <td style="word-wrap: break-word;">30000</td>
      <td>Integer</td>
      <td>等待 FE HTTP 100-continue 应答的超时时间。取值范围：[3000, 600000]。</td>
    </tr>
    <tr>
      <td>sink.buffer-flush.max-bytes</td>
      <td>optional</td>
      <td style="word-wrap: break-word;">157286400</td>
      <td>Long</td>
      <td>内存中缓冲的数据量大小，缓冲区由所有导入的表共享，达到阈值后将选择一个或多个表的数据写入到 StarRocks。
          达到阈值后取值范围：[64MB, 10GB]。</td>
    </tr>
    <tr>
      <td>sink.buffer-flush.interval-ms</td>
      <td>optional</td>
      <td style="word-wrap: break-word;">300000</td>
      <td>Long</td>
      <td>每个表缓冲数据发送的间隔，用于控制数据写入 StarRocks 的延迟。单位是毫秒，取值范围：[1000, 3600000]。</td>
    </tr>
    <tr>
      <td>sink.scan-frequency.ms</td>
      <td>optional</td>
      <td style="word-wrap: break-word;">50</td>
      <td>Long</td>
      <td>连接器会定期检查每个表是否到达发送间隔，该配置控制检查频率，单位为毫秒。</td>
    </tr>
    <tr>
      <td>sink.io.thread-count</td>
      <td>optional</td>
      <td style="word-wrap: break-word;">2</td>
      <td>Integer</td>
      <td>用来执行 Stream Load 的线程数，不同表之间的导入可以并发执行。</td>
    </tr>
    <tr>
      <td>sink.at-least-once.use-transaction-stream-load</td>
      <td>optional</td>
      <td style="word-wrap: break-word;">true</td>
      <td>Boolean</td>
      <td>at-least-once 下是否使用 transaction stream load。</td>
    </tr>
    <tr>
      <td>sink.transaction.multi-table.enabled</td>
      <td>optional</td>
      <td style="word-wrap: break-word;">false</td>
      <td>Boolean</td>
      <td>是否启用多表事务 Stream Load。启用后，同一个 Sink 子任务在同一刷写周期内写入的所有表共享一个 StarRocks 事务标签，数据原子可见。要求 StarRocks 服务端版本 &gt;= 4.0.17（4.0.x 系列）、&gt;= 4.1.7（4.1.x 系列）或 &gt;= 4.2.0，且所有目标表必须位于同一个数据库。多表事务始终使用 transaction stream load，因此不能与 <code>sink.at-least-once.use-transaction-stream-load</code> 设置为 <code>false</code> 同时使用。</td>
    </tr>
    <tr>
      <td>sink.transaction.multi-table.buffer-size</td>
      <td>optional</td>
      <td style="word-wrap: break-word;">134217728</td>
      <td>Long</td>
      <td>多表事务模式的全局缓冲区大小（字节），缓冲数据达到该阈值时触发刷写。</td>
    </tr>
    <tr>
      <td>sink.metric.histogram-window-size</td>
      <td>optional</td>
      <td style="word-wrap: break-word;">100</td>
      <td>Integer</td>
      <td>直方图指标的窗口大小。</td>
    </tr>
    <tr>
      <td>sink.properties.*</td>
      <td>optional</td>
      <td style="word-wrap: break-word;">(none)</td>
      <td>String</td>
      <td>Stream Load 的参数，控制 Stream Load 导入行为。例如 参数 `sink.properties.timeout` 用来控制导入的超时时间。
            全部参数和解释请参考 <a href="https://docs.starrocks.io/zh/docs/sql-reference/sql-statements/loading_unloading/STREAM_LOAD">
            STREAM LOAD</a>。</td>
    </tr>
    <tr>
      <td>table.create.num-buckets</td>
      <td>optional</td>
      <td style="word-wrap: break-word;">(none)</td>
      <td>Integer</td>
      <td>自动创建 StarRocks 表时使用的桶数。对于 StarRocks 2.5 及之后的版本可以不设置，StarRocks 将会
          <a href="https://docs.starrocks.io/zh/docs/3.3/table_design/data_distribution/#%E8%AE%BE%E7%BD%AE%E5%88%86%E6%A1%B6%E6%95%B0%E9%87%8F">
          自动设置分桶数量</a>；对于 StarRocks 2.5 之前的版本必须设置。</td>
    </tr>
    <tr>
      <td>table.create.properties.*</td>
      <td>optional</td>
      <td style="word-wrap: break-word;">(none)</td>
      <td>String</td>
      <td>自动创建 StarRocks 表时使用的属性。比如：如果使用 StarRocks 3.2 及之后的版本，<code>'table.create.properties.fast_schema_evolution' = 'true'</code>
          将会打开 fast schema evolution 功能。更多信息请参考
          <a href="https://docs.starrocks.io/zh/docs/table_design/table_types/primary_key_table/">主键模型</a>。</td> 
    </tr>
    <tr>
      <td>table.schema-change.timeout</td>
      <td>optional</td>
      <td style="word-wrap: break-word;">30min</td>
      <td>Duration</td>
      <td>StarRocks 侧执行 schema change 的超时时间，必须是秒的整数倍。超时后 StarRocks 将会取消 schema change，从而导致作业失败。</td>
    </tr>
    <tr>
      <td>unicode-char.max-bytes</td>
      <td>optional</td>
      <td style="word-wrap: break-word;">3</td>
      <td>Integer</td>
      <td>将上游 CHAR 和 VARCHAR 类型映射到 StarRocks 时，为每个字符分配的最大字节数。由于 StarRocks 的长度以字节为单位，如果上游使用 utf8mb4，建议将该选项设置为 4，以避免低估目标列长度。默认值仍为 3，以保持向后兼容。</td>
    </tr>
    <tr>
      <td>sink.socket.timeout-ms</td>
      <td>optional</td>
      <td style="word-wrap: break-word;">-1</td>
      <td>Integer</td>
      <td>StarRocks 客户端等待数据的超时时间，默认值 -1 表示永不超时。</td>
    </tr>
    </tbody>
</table>    
</div>

## 使用说明

* 只支持主键表，因此源表必须有主键

* 在 Transform 规则中配置 `primary-keys` 时，请避免使用值可能随更新而变化的 `TIMESTAMP` 或 `TIMESTAMP_LTZ` 列。
  例如，源表主键为 `id`，目标表主键为 `(id, updated_at)` 时，即使只有 `updated_at` 的小数秒发生变化，也可能改变目标表主键。
  如果上游针对这次变更只发送一条 `UPDATE` 事件，连接器会按新主键写入数据，旧行仍会保留。后续按新主键执行 `DELETE` 也无法删除旧行。

* 暂不支持 exactly-once，连接器 通过 at-least-once 和主键表实现幂等写

* 多表事务 Stream Load（`sink.transaction.multi-table.enabled`）仅支持 StarRocks 服务端版本 >= 4.0.17（4.0.x 系列）、>= 4.1.7（4.1.x 系列）或 >= 4.2.0。更低版本可能把失败的多表事务提交报告为成功，从而造成数据静默丢失，因此在这类服务端或集群不可达时启用该选项会导致任务提交直接失败。多表事务始终使用 transaction stream load，因此与 `sink.at-least-once.use-transaction-stream-load: false` 同时启用时，任务提交也会直接失败。启用后：
  * 所有目标表必须路由到同一个 StarRocks 数据库，检测到跨库写入时任务会快速失败
  * 同一个 Sink 子任务在同一刷写周期内写入的表共享一个 StarRocks 事务并原子可见，跨子任务之间的可见性不保证同步
  * 语义仍为 at-least-once，故障恢复产生的重复数据依靠主键表幂等去重

* 对于自动建表
  * 分桶键和主键相同
  * 没有分区键
  * 分桶数由 `table.create.num-buckets` 控制。如果使用的 StarRocks 2.5 及之后的版本可以不设置，StarRocks 能够
    <a href="https://docs.starrocks.io/zh/docs/3.3/table_design/data_distribution/#%E8%AE%BE%E7%BD%AE%E5%88%86%E6%A1%B6%E6%95%B0%E9%87%8F">
    自动设置分桶数量</a>。对于 StarRocks 2.5 之前的版本必须设置，否则无法自动创建表。

* 对于表结构变更同步
  * 支持创建/删除/清空表，增加/删除/重命名列，修改列类型
  * 新增列只能添加到最后一列
  * 如果使用 StarRocks 3.2 及之后版本，并且通过连接器来自动建表，可以通过配置 `table.create.properties.fast_schema_evolution` 为 `true`
    来加速 StarRocks 执行变更。

* 对于数据同步，pipeline 连接器使用 [StarRocks Sink 连接器](https://github.com/StarRocks/starrocks-connector-for-apache-flink)
  将数据写入 StarRocks，具体可以参考 [Sink 文档](https://github.com/StarRocks/starrocks-connector-for-apache-flink/blob/main/docs/content/connector-sink.md)。

### 主键包含时间戳时的升级注意事项

如果主键中包含 `TIMESTAMP` 或 `TIMESTAMP_LTZ` 列，请在升级前检查源数据是否包含小数秒。
旧版连接器只写入整秒。例如，源表主键中的 `2024-01-01 12:00:00.123456` 在目标表中可能存为 `2024-01-01 12:00:00`。

升级连接器不会改写已有主键。如果目标表保留小数秒，升级后按完整时间戳删除数据时可能无法匹配旧行，执行 upsert 时也可能额外插入一行。
恢复增量写入前，请对照源表核对并修正受影响的主键。必要时，可将源表的最新全量快照同步到新表。

## 数据类型映射

连接器按 `TIMESTAMP` 和 `TIMESTAMP_LTZ` 声明的精度写入小数秒，实际存储精度取决于目标表。
例如，StarRocks 3.5.10 的 `DATETIME` 列最多保留 6 位小数（微秒），会将 `.123456789` 截断为 `.123456`。

<div class="wy-table-responsive">
<table class="colwidths-auto docutils">
    <thead>
      <tr>
        <th class="text-left">CDC type</th>
        <th class="text-left">StarRocks type</th>
        <th class="text-left" style="width:60%;">NOTE</th>
      </tr>
    </thead>
    <tbody>
    <tr>
      <td>TINYINT</td>
      <td>TINYINT</td>
      <td></td>
    </tr>
    <tr>
      <td>SMALLINT</td>
      <td>SMALLINT</td>
      <td></td>
    </tr>
    <tr>
      <td>INT</td>
      <td>INT</td>
      <td></td>
    </tr>
    <tr>
      <td>BIGINT</td>
      <td>BIGINT</td>
      <td></td>
    </tr>
    <tr>
      <td>FLOAT</td>
      <td>FLOAT</td>
      <td></td>
    </tr>
    <tr>
      <td>DOUBLE</td>
      <td>DOUBLE</td>
      <td></td>
    </tr>
    <tr>
      <td>DECIMAL(p, s)</td>
      <td>DECIMAL(p, s)</td>
      <td></td>
    </tr>
    <tr>
      <td>BOOLEAN</td>
      <td>BOOLEAN</td>
      <td></td>
    </tr>
    <tr>
      <td>DATE</td>
      <td>DATE</td>
      <td></td>
    </tr>
    <tr>
      <td>TIME</td>
      <td>VARCHAR</td>
      <td>StarRocks 不支持 TIME 类型，因此映射为 VARCHAR。TIME(p) 值以字符串形式存储：当 p = 0 时格式为 "HH:mm:ss"，当 p > 0 时格式为 "HH:mm:ss.&lt;p 位小数&gt;"（例如 p = 3 时为 "HH:mm:ss.SSS"）。</td>
    </tr>
    <tr>
      <td>TIMESTAMP</td>
      <td>DATETIME</td>
      <td>保留原始日期和本地时间，不进行时区转换。</td>
    </tr>
    <tr>
      <td>TIMESTAMP_LTZ</td>
      <td>DATETIME</td>
      <td>按 Pipeline 配置项 <code>local-time-zone</code> 指定的时区将时间点转换为本地时间。</td>
    </tr>
    <tr>
      <td>CHAR(n)，且 n * unicode-char.max-bytes <= 255，并且不是主键列</td>
      <td>CHAR(n * unicode-char.max-bytes)</td>
      <td>CDC 中长度表示字符数，而 StarRocks 中长度表示字节数。StarRocks 的长度按 n * unicode-char.max-bytes 计算。由于 StarRocks CHAR 类型的最大长度为 255，只有当计算后的长度不超过 255 时，才将 CDC CHAR 映射到 StarRocks CHAR。如果该列是主键列，则会映射为 VARCHAR。</td>
    </tr>
    <tr>
      <td>CHAR(n)，且 n * unicode-char.max-bytes > 255，或主键列</td>
      <td>VARCHAR(min(n * unicode-char.max-bytes, 1048576))</td>
      <td>CDC 中长度表示字符数，而 StarRocks 中长度表示字节数。StarRocks 的长度按 n * unicode-char.max-bytes 计算。由于 StarRocks CHAR 类型的最大长度为 255，当计算后的长度超过 255 时，会将 CDC CHAR 映射到 StarRocks VARCHAR。主键 CHAR 列也会映射为 VARCHAR。</td>
    </tr>
    <tr>
      <td>VARCHAR(n)</td>
      <td>VARCHAR(min(n * unicode-char.max-bytes, 1048576))</td>
      <td>CDC 中长度表示字符数，而 StarRocks 中长度表示字节数。StarRocks 的长度按 n * unicode-char.max-bytes 计算，并且最大不会超过 1048576。</td>
    </tr>
    <tr>
      <td>BINARY(n)</td>
      <td>VARBINARY(min(n,1048576))</td>
      <td>长度上限为 1048576。</td>
    </tr>
    <tr>
      <td>VARBINARY(n)</td>
      <td>VARBINARY(min(n,1048576))</td>
      <td>长度上限为 1048576。</td>
    </tr>
    <tr>
      <td>BYTES</td>
      <td>VARBINARY(1048576)</td>
      <td>BYTES 映射为最大长度为 1048576 的 VARBINARY。</td>
    </tr>
    </tbody>
</table>
</div>
