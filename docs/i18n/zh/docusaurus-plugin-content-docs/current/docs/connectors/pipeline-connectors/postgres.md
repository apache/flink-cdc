---
title: "Postgres"
slug: "/docs/connectors/pipeline-connectors/postgres"
sidebar_position: 2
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

# Postgres Connector

Postgres CDC Pipeline 连接器允许从 Postgres 数据库读取快照数据和增量数据，并提供端到端的整库数据同步能力。本文描述了如何设置 Postgres CDC Pipeline 连接器。

## 示例

从 Postgres 读取数据同步到 Fluss 的 Pipeline 可以定义如下：

```yaml
source:
   type: postgres
   name: Postgres Source
   hostname: 127.0.0.1
   port: 5432
   username: admin
   password: pass
   # 需要确保所有的表来自同一个database
   tables: adb.\.*.\.*
   decoding.plugin.name:  pgoutput
   slot.name: pgtest
   schema-change.enabled: true

sink:
  type: fluss
  name: Fluss Sink
  bootstrap.servers: localhost:9123
  # Security-related properties for the Fluss client
  properties.client.security.protocol: sasl
  properties.client.security.sasl.mechanism: PLAIN
  properties.client.security.sasl.username: developer
  properties.client.security.sasl.password: developer-pass

pipeline:
   name: Postgres to Fluss Pipeline
   parallelism: 4
   schema.change.behavior: lenient
```

## 连接器配置项

<div class="highlight">
<table class="colwidths-auto docutils">
    <thead>
      <tr>
        <th class="text-left" style="width: 10%">Option</th>
        <th class="text-left" style="width: 8%">Required</th>
        <th class="text-left" style="width: 7%">Default</th>
        <th class="text-left" style="width: 10%">Type</th>
        <th class="text-left" style="width: 65%">Description</th>
      </tr>
    </thead>
    <tbody>
    <tr>
      <td>hostname</td>
      <td>required</td>
      <td style="word-wrap: break-word;">(none)</td>
      <td>String</td>
      <td> Postgres 数据库服务器的 IP 地址或主机名。</td>
    </tr>
    <tr>
      <td>port</td>
      <td>optional</td>
      <td style="word-wrap: break-word;">5432</td>
      <td>Integer</td>
      <td>Postgres 数据库服务器的整数端口号。</td>
    </tr>
    <tr>
      <td>username</td>
      <td>required</td>
      <td style="word-wrap: break-word;">(none)</td>
      <td>String</td>
      <td>连接到 Postgres 数据库服务器时要使用的 Postgres 用户的名称。</td>
    </tr>
    <tr>
      <td>password</td>
      <td>required</td>
      <td style="word-wrap: break-word;">(none)</td>
      <td>String</td>
      <td>连接 Postgres 数据库服务器时使用的密码。</td>
    </tr>
    <tr>
      <td>tables</td>
      <td>required</td>
      <td style="word-wrap: break-word;">(none)</td>
      <td>String</td>
      <td>需要监视的 Postgres 数据库的表名。表名支持正则表达式，以监视满足正则表达式的多个表。<br>
          需要确保所有的表来自同一个数据库。<br>
          需要注意的是，点号（.）被视为数据库、模式和表名的分隔符。如果需要在正则表达式中使用点（.）来匹配任何字符，必须使用反斜杠对点进行转义。<br>
          例如，bdb.user_schema_[0-9].user_table_[0-9]+, bdb.schema_\.*.order_\.*</td>
    </tr>
    <tr>
      <td>slot.name</td>
      <td>required</td>
      <td style="word-wrap: break-word;">(none)</td>
      <td>String</td>
      <td>为从特定插件以流式传输方式获取某个数据库/模式的变更数据，所创建的 Postgre 逻辑解码槽（logical decoding slot）的名称。服务器使用这个槽（slot）将事件流式传输给你要配置的连接器（connector）。
          <br/>复制槽名称必须符合 <a href="https://www.postgresql.org/docs/current/static/warm-standby.html#STREAMING-REPLICATION-SLOTS-MANIPULATION">PostgreSQL 复制插槽的命名规则</a>, 其规则如下："Each replication slot has a name, which can contain lower-case letters, numbers, and the underscore character."</td>
    </tr>
    <tr>
      <td>changelog-mode</td>
      <td>optional</td>
      <td>all</td>
      <td>String</td>
      <td>支持 <code>all</code> 和 <code>upsert</code>。<code>all</code> 需要配置 <code>REPLICA IDENTITY FULL</code> 才能获取 UPDATE/DELETE 的完整旧值。<code>upsert</code> 要求表具有数据库主键，更新事件只包含更新后的数据。两种模式均保留源表列的 nullability。DELETE 行为和使用限制见下文。</td>
    </tr>
    <tr>
      <td>scan.delete.non-key-null-as-default.enabled</td>
      <td>optional</td>
      <td>false</td>
      <td>Boolean</td>
      <td>仅支持 <code>changelog-mode: upsert</code>。将 DELETE 事件中为 null 的 NOT NULL 非主键字段填充为对应类型的占位值。这些值不是历史旧值，仅当下游链路删除时只依赖主键才能开启。支持的类型及限制见下文。</td>
    </tr>
    <tr>
      <td>decoding.plugin.name</td>
      <td>optional</td>
      <td style="word-wrap: break-word;">(none)</td>
      <td>String</td>
      <td>The name of the Postgres logical decoding plug-in installed on the server. Supported values are decoderbufs and pgoutput.</td>
    </tr> 
    <tr>
      <td>tables.exclude</td>
      <td>optional</td>
      <td style="word-wrap: break-word;">(none)</td>
      <td>String</td>
      <td>需要排除的 Postgres 数据库的表名，参数会在 tables 参数后发生排除作用。表名支持正则表达式，以排除满足正则表达式的多个表。<br>
          用法和 tables 参数相同</td>
    </tr>
     <tr>
      <td>server-time-zone</td>
      <td>optional</td>
      <td style="word-wrap: break-word;">(none)</td>
      <td>String</td>
      <td>数据库服务器中的会话时区，例如："Asia/Shanghai"。
          它控制 Postgres 中的时间戳类型如何转换为字符串。
          更多请参考 <a href="https://debezium.io/documentation/reference/1.9/connectors/postgresql.html#postgresql-data-types"> 这里</a>。
          如果没有设置，则使用 ZoneId.systemDefault() 来确定服务器时区。
      </td>
    </tr>
    <tr>
      <td>scan.incremental.snapshot.chunk.size</td>
      <td>optional</td>
      <td style="word-wrap: break-word;">8096</td>
      <td>Integer</td>
      <td>表快照的块大小（行数），读取表的快照时，捕获的表被拆分为多个块。</td>
    </tr>
    <tr>
      <td>scan.incremental.snapshot.chunk.key-column</td>
      <td>optional</td>
      <td style="word-wrap: break-word;">(none)</td>
      <td>String</td>
      <td>用于拆分表快照的列。省略此选项时，各表默认使用各自主键的第一列。
        如果显式配置，请填写一个列名，例如 <code>id</code>。所有采集的表都必须包含该列，不能按表分别配置。
        <br>
        对于无主键表，必须指定一个 <code>NOT NULL</code> 列。设置 <code>changelog-mode: upsert</code> 仍要求每张表都有主键。
        <br>
        建议选择有索引且值稳定的列。更新分片键可能导致数据行跨越分片边界。
        启用回填时，变更事件的键必须包含分片键列。详见 <a href="@@BASE_URL@@@@LOCALE_PREFIX@@docs/connectors/flink-sources/postgres-cdc/#警告">PostgreSQL 分片键的使用限制</a>。
      </td>
    </tr>
    <tr>
      <td>scan.snapshot.fetch.size</td>
      <td>optional</td>
      <td style="word-wrap: break-word;">1024</td>
      <td>Integer</td>
      <td>读取表快照时每次读取数据的最大条数。</td>
    </tr>
    <tr>
      <td>scan.startup.mode</td>
      <td>optional</td>
      <td style="word-wrap: break-word;">initial</td>
      <td>String</td>
      <td> Postgres CDC 消费者可选的启动模式，
         合法的模式为 "initial"，"latest-offset"，"committed-offset" 和 ""snapshot"。</td>
    </tr>
    <tr>
      <td>scan.incremental.snapshot.backfill.skip</td>
      <td>optional</td>
      <td style="word-wrap: break-word;">true</td>
      <td>Boolean</td>
      <td>是否跳过增量快照回填。设为 <code>true</code> 时，连接器在增量读取阶段重放快照期间的变更，只能保证<b>至少一次</b>（at-least-once）语义。
        即使分片键的值不变，快照查询已读到的插入记录也可能在增量阶段再次出现。
        设为 <code>false</code> 时，连接器按事件键缓存快照记录并合并并发变更。同一分片内多条事件键为 <code>null</code> 的记录可能相互覆盖。
      </td>
    </tr>
    <tr>
      <td>scan.lsn-commit.checkpoints-num-delay</td>
      <td>optional</td>
      <td style="word-wrap: break-word;">3</td>
      <td>Integer</td>
      <td>在开始提交 LSN 偏移量之前，允许的检查点延迟次数。 <br>
          检查点的 LSN 偏移量将以滚动方式提交，最早的那个检查点标识符将首先从延迟的检查点中提交。
      </td>
    </tr>
    <tr>
      <td>connect.timeout</td>
      <td>optional</td>
      <td style="word-wrap: break-word;">30s</td>
      <td>Duration</td>
      <td>连接器在尝试连接到 Postgres 数据库服务器后超时前应等待的最长时间。该时长不能少于 250 毫秒。</td>
    </tr>    
    <tr>
      <td>connect.max-retries</td>
      <td>optional</td>
      <td style="word-wrap: break-word;">3</td>
      <td>Integer</td>
      <td>连接器应重试以建立 Postgres 数据库服务器连接的最大重试次数。</td>
    </tr>
    <tr>
      <td>connection.pool.size</td>
      <td>optional</td>
      <td style="word-wrap: break-word;">20</td>
      <td>Integer</td>
      <td>连接池大小。</td>
    </tr>
    <tr>
      <td>jdbc.properties.*</td>
      <td>optional</td>
      <td style="word-wrap: break-word;">20</td>
      <td>String</td>
      <td>传递自定义 JDBC URL 属性的选项。用户可以传递自定义属性，如 'jdbc.properties.useSSL' = 'false'。</td>
    </tr>
    <tr>
      <td>heartbeat.interval</td>
      <td>optional</td>
      <td style="word-wrap: break-word;">30s</td>
      <td>Duration</td>
      <td>用于跟踪最新可用 wal committed offset 偏移的发送心跳事件的间隔。</td>
    </tr>
    <tr>
      <td>debezium.*</td>
      <td>optional</td>
      <td style="word-wrap: break-word;">(none)</td>
      <td>String</td>
      <td>将 Debezium 的属性传递给 Debezium 嵌入式引擎，该引擎用于从 Postgres 服务器捕获数据更改。
          例如：<code>'debezium.snapshot.mode' = 'never'</code>。
          查看更多关于 <a href="https://debezium.io/documentation/reference/1.9/connectors/postgresql.html"> Debezium 的  Postgres 连接器属性</a></td> 
    </tr>
    <tr>
      <td>scan.incremental.close-idle-reader.enabled</td>
      <td>optional</td>
      <td style="word-wrap: break-word;">false</td>
      <td>Boolean</td>
      <td>是否在快照结束后关闭空闲的 Reader。此特性需要 flink 版本大于等于 1.14 并且 'execution.checkpointing.checkpoints-after-tasks-finish.enabled' 需要设置为 true。<br>
          若 flink 版本大于等于 1.15，'execution.checkpointing.checkpoints-after-tasks-finish.enabled' 默认值变更为 true，可以不用显式配置 'execution.checkpointing.checkpoints-after-tasks-finish.enabled' = true。</td>
    </tr>
    <tr>
      <td>chunk-meta.group.size</td>
      <td>optional</td>
      <td style="word-wrap: break-word;">1000</td>
      <td>String</td>
      <td>
        分块元数据的组大小，如果元数据大小超过该组大小，则元数据将被划分为多个组。
      </td>
    </tr>
    <tr>
      <td>metadata.list</td>
      <td>optional</td>
      <td style="word-wrap: break-word;">(none)</td>
      <td>String</td>
      <td>
        源记录中可读取的元数据列表，将传递给下游并在转换模块中使用，各字段以逗号分隔。可用的可读元数据包括：op_ts、table_name、database_name、schema_name。详见<a href="#支持的元数据列">支持的元数据列</a>。
      </td>
    </tr>
    <tr>
     <td>scan.incremental.snapshot.unbounded-chunk-first.enabled</td>
     <td>optional</td>
     <td style="word-wrap: break-word;">false</td>
     <td>String</td>
     <td>
        在快照读取阶段，是否优先分配无界分块。<br>
        这有助于降低在对最大无界分块进行快照时，TaskManager 发生内存溢出（OOM）错误的风险。<br>
        此为实验性选项，默认值为 false。
      </td>
    </tr>
    <tr>
      <td>table-id.include-database</td>
      <td>optional</td>
      <td style="word-wrap: break-word;">false</td>
      <td>Boolean</td>
      <td>
        是否在生成的 Table ID 中包含数据库名称。<br>
        如果设置为 true，Table ID 的格式为（数据库，模式，表）。<br>
        如果设置为 false，Table ID 的格式为（模式，表）。<br>
        默认值为 false。
      </td>
    </tr>
    <tr>
      <td>scan.newly-added-table.enabled</td>
      <td>optional</td>
      <td style="word-wrap: break-word;">false</td>
      <td>Boolean</td>
      <td>
        是否扫描新增的表。默认值为 false。
        该选项仅在从 savepoint 或 checkpoint 恢复时生效，
        会启用 SnapshotSplitAssigner#captureNewlyAddedTables() 代码路径，
        以发现在 savepoint 时刻未被捕获但匹配 source <code>tables</code> 模式的新表。
      </td>
    </tr>
    <tr>
      <td>schema-change.enabled</td>
      <td>optional</td>
      <td style="word-wrap: break-word;">false</td>
      <td>Boolean</td>
      <td>
        是否开启 Postgres 源的 Schema 变更推导。开启后，连接器会通过对比 pgoutput Relation 消息与缓存的 Schema 来推导 Schema 变更事件（新增列、删除列、重命名列、修改列类型）。<br>
        需要将 <code>decoding.plugin.name</code> 设置为 <code>pgoutput</code>。<br>
        默认值为 false。
      </td>
    </tr>
    <tr>
      <td>scan.rate-limit.records-per-second</td>
      <td>optional</td>
      <td style="word-wrap: break-word;">-1</td>
      <td>Double</td>
      <td>
        每秒发出的最大记录数，默认值为 -1，表示不进行速率限制。（仅适用于 flink 2.x）<br>
        警告：增量/二进制日志阶段：速率限制可能导致连接器落后于上游变更流，在连接器赶上之前，二进制日志/WAL 可能会被清除（MySQL 数据丢失，PostgreSQL 复制槽问题）。
      </td>
    </tr>
    </tbody>
</table>
</div>

注意：
1. 配置选项 `tables` 指定 Postgres CDC 需要采集的表，格式为 `db.schema1.tabe1,db.schema2.table2`，其中所有的 db 需要为同一个 db，这是因为 postgres 链接 url 中需要指定 dbname，目前 cdc 只支持链接一个 db。

## Changelog 模式与 Replica Identity

默认的 `changelog-mode: all` 在更新事件中提供旧行和新行，在删除事件中提供旧行。为了获取这些事件的完整旧值，请为表配置 `REPLICA IDENTITY FULL`，例如：

```sql
ALTER TABLE public.orders REPLICA IDENTITY FULL;
```

连接器不会在读取前校验 replica identity。快照和插入事件不需要旧行。如果 UPDATE 或 DELETE 因缺少旧行而处理失败，运行时异常会保留原始 cause，并包含表名、操作类型、可能的 replica identity 原因及配置建议。

如需使用 PostgreSQL 默认的 replica identity，可以配置 upsert 模式：

```yaml
source:
  type: postgres
  # Other connection and table options...
  changelog-mode: upsert
```

upsert 模式要求所有采集表都具有数据库主键，仅有 UNIQUE 索引不满足此要求。支持 `REPLICA IDENTITY DEFAULT` 和 `FULL`。当复制标识索引的键列包含所有主键列时，也支持 `USING INDEX`，不支持 `NOTHING`。连接器在创建 source 时校验主键，并在首次读取某张表时校验复制标识索引，因为旧主键不在复制标识中时，Debezium 无法识别主键变更。如果 DELETE 无法根据可用的键和旧值构造，运行时错误会指出具体表名和缺失的信息。

快照和插入事件包含新行；更新输出仅包含新行的 `REPLACE` 事件，主键值更新则先输出旧键的 DELETE，再输出新键的 INSERT。删除事件保留旧主键及实际可用的非主键旧值。使用 `DEFAULT` 时非主键旧值通常不可用；使用 `FULL` 时会保留可用的旧值。初始 CDC schema 和后续 schema 变更均保留源表列的 nullability。

默认情况下，DELETE 中 NOT NULL 非主键列的值为 null 或不可用时，会报错并指出表名和列名；nullable 字段保留 null。如果希望保留源表的 NOT NULL 约束，同时允许下游仅按主键删除，可以显式开启：

```yaml
source:
  type: postgres
  # Other connection and table options...
  changelog-mode: upsert
  scan.delete.non-key-null-as-default.enabled: true
```

此选项只填充 DELETE 中为 null 的 NOT NULL 非主键字段，不填充缺失主键、不覆盖实际存在的值、不替换 nullable 字段的 null，也不填充 INSERT/UPDATE 的新行。`all` 模式不允许开启。占位值由输出 CDC 类型确定，不执行源表的 SQL DEFAULT 表达式，也不将其当作历史旧值。

| CDC 类型 | DELETE 占位值 |
| --- | --- |
| BOOLEAN | `false` |
| TINYINT、SMALLINT、INT、BIGINT、FLOAT、DOUBLE、DECIMAL | 零，保留数值类型及 decimal 的 scale |
| CHAR、VARCHAR / STRING | 空字符串 |
| BINARY、VARBINARY / BYTES | 空字节数组 |
| DATE | `1970-01-01` |
| TIME | `00:00:00` |
| TIMESTAMP | `1970-01-01 00:00:00` |
| TIMESTAMP_LTZ、TIMESTAMP_TZ | Unix epoch，TIMESTAMP_TZ 使用 UTC |

其他类型（包括 ARRAY、MAP、ROW 和 VARIANT）不支持占位值，仍会报错并指出具体列。这些值仅满足 CDC 的数据表示要求，不能还原旧值，也不保证满足源库特定类型或下游约束。

upsert 模式只适用于支持仅新行更新和仅主键删除的 sink，transform 必须保留主键。若没有额外状态补全旧值，则不支持依赖可变非主键列的过滤，也不支持在删除时需要非主键值的变换或 sink 分区。例如，当 `amount` 从大于 100 变为小于 100 时，过滤条件 `amount > 100` 无法仅根据新行撤回下游原有记录。此类 pipeline 应使用 `all` 和 `FULL`。

开启 DELETE 占位值不能解除这些限制。例如，删除 `(id=1, amount=200)` 可能输出 `(id=1, amount=0)`，过滤条件 `amount > 100` 会丢弃此删除；软删除变换也可能将占位值作为真实数据写入下游。

在 `REPLICA IDENTITY DEFAULT` 下，更新事件的新行也可能缺少未发生变化的 TOAST 值。Debezium 会提供不可用值占位符，连接器不会重建这些值。在 upsert 模式下，对于字符串、JSON 和二进制（bytes 模式）列，source 不会在插入、更新或快照事件中输出该占位符，而是直接失败（包括 `scan.incremental.snapshot.backfill.skip` 为 false 时与并发更新合并的快照行）；数组等其他类型的列会被输出为 null。由于 WAL 记录本身缺少该值，从 checkpoint 恢复仍会在同一条记录上失败：请为该表配置 `REPLICA IDENTITY FULL`，并以新的快照启动新的 pipeline。如果表中存在不与其他列一起更新的大字段，建议一开始就使用 `REPLICA IDENTITY FULL`。详情见 [Debezium TOAST 文档](https://debezium.io/documentation/reference/1.9/connectors/postgresql.html#postgresql-toasted-values)。

从 checkpoint 或 savepoint 恢复时应保持 changelog 模式不变。切换模式会改变事件语义，切换时请启动新的 pipeline。运行期间不要修改 replica identity 或主键定义。upsert 模式会读取 replica identity 元数据，以区分 DELETE 中可用的旧值和 SQL 默认值，`schema-change.enabled` 为 false 时也会读取。这些查询得到的是数据库当前元数据，可能与积压 WAL 生成时的元数据不同。

## 启动模式

配置选项 `scan.startup.mode` 指定 Postgres CDC 使用者的启动模式。有效枚举包括：
- `initial`（默认）：在连接器首次启动时，会对被监控的数据库表执行一次初始快照（snapshot），然后继续读取复制插槽中的变更事件。。
- `latest-offset`：在首次启动时不执行快照操作，而是直接从复制插槽的末尾开始读取，即只获取连接器启动之后发生的变更。
- `committed-offset`：跳过快照阶段，从复制插槽中已确认的 confirmed_flush_lsn 偏移量开始读取事件，即从上次提交的位置继续读取变更。
- `snapshot`: 只进行快照阶段，跳过增量阶段，快照阶段读取结束后退出。

### 可用的指标

指标系统能够帮助了解分片分发的进展，下面列举出了支持的 Flink 指标 [Flink metrics](https://nightlies.apache.org/flink/flink-docs-master/docs/ops/metrics/)：

| Group                  | Name                       | Type  | Description    |
|------------------------|----------------------------|-------|----------------|
| namespace.schema.table | isSnapshotting             | Gauge | 表是否在快照读取阶段     |     
| namespace.schema.table | isStreamReading            | Gauge | 表是否在增量读取阶段     |
| namespace.schema.table | numTablesSnapshotted       | Gauge | 已经被快照读取完成的表的数量 |
| namespace.schema.table | numTablesRemaining         | Gauge | 还没有被快照读取的表的数据  |
| namespace.schema.table | numSnapshotSplitsProcessed | Gauge | 正在处理的分片的数量     |
| namespace.schema.table | numSnapshotSplitsRemaining | Gauge | 还没有被处理的分片的数量   |
| namespace.schema.table | numSnapshotSplitsFinished  | Gauge | 已经处理完成的分片的数据   |
| namespace.schema.table | snapshotStartTime          | Gauge | 快照读取阶段开始的时间    |
| namespace.schema.table | snapshotEndTime            | Gauge | 快照读取阶段结束的时间    |

注意：
1. Group 名称是 `namespace.schema.table`，这里的 `namespace` 是实际的数据库名称，`schema` 是实际的 schema 名称，`table` 是实际的表名称。

## 支持的元数据列

PostgreSQL CDC 连接器支持从源记录中读取元数据列。这些元数据列可以在转换操作中使用或传递给下游 Sink。

**注意：** 部分元数据信息也可以通过 Transform 表达式获取（例如 `__namespace_name__`、`__schema_name__`、`__table_name__`）。主要区别如下：
- **`op_ts`**：仅可通过 `metadata.list` 获取 - 提供数据库中实际的操作时间戳。
- **`table_name`、`database_name`、`schema_name`**：可通过 `metadata.list` 或 Transform 表达式获取。使用 `metadata.list` 可以直接将这些值传递给下游 Sink，无需编写转换规则，对于基本用例更加简单。

要启用元数据列，请使用逗号分隔的元数据列名称列表配置 `metadata.list` 选项：

```yaml
source:
  type: postgres
  # ... 其他配置
  metadata.list: op_ts,table_name,database_name,schema_name
```

支持以下元数据列：

<div class="wy-table-responsive">
<table class="colwidths-auto docutils">
    <thead>
      <tr>
        <th class="text-left" style="width: 20%">元数据列</th>
        <th class="text-left" style="width: 15%">数据类型</th>
        <th class="text-left" style="width: 65%">描述</th>
      </tr>
    </thead>
    <tbody>
    <tr>
      <td>op_ts</td>
      <td>BIGINT NOT NULL</td>
      <td>数据变更事件在数据库中发生的时间戳（自纪元以来的毫秒数）。对于快照记录，此值为 0。</td>
    </tr>
    <tr>
      <td>table_name</td>
      <td>STRING NOT NULL</td>
      <td>包含变更行的表名称。替代方案：在 Transform 表达式中使用 <code>__table_name__</code>。</td>
    </tr>
    <tr>
      <td>database_name</td>
      <td>STRING NOT NULL</td>
      <td>包含变更行的数据库名称。替代方案：在 Transform 表达式中使用 <code>__namespace_name__</code>。</td>
    </tr>
    <tr>
      <td>schema_name</td>
      <td>STRING NOT NULL</td>
      <td>包含变更行的 Schema 名称。这是 PostgreSQL 特有的。替代方案：在 Transform 表达式中使用 <code>__schema_name__</code>。</td>
    </tr>
    </tbody>
</table>
</div>

**使用示例：**

```yaml
source:
  type: postgres
  hostname: localhost
  port: 5432
  username: postgres
  password: postgres
  tables: mydb.public.orders
  slot.name: flink_slot
  metadata.list: op_ts,table_name,schema_name

transform:
  - source-table: mydb.public.orders
    projection: order_id, customer_id, op_ts, table_name, schema_name
    description: 在输出中包含元数据列
```

## 数据类型映射

<div class="wy-table-responsive">
<table class="colwidths-auto docutils">
    <thead>
      <tr>
        <th class="text-left">PostgreSQL type<a href="https://www.postgresql.org/docs/12/datatype.html"></a></th>
        <th class="text-left">CDC type</th>
      </tr>
    </thead>
    <tbody>
    <tr>
      <td>
        BOOLEAN <br>
        BIT(1) <br>
      <td>BOOLEAN</td>
    </tr>
    <tr>
      <td>
        BIT( > 1)
      <td>BYTES</td>
    </tr>
    <tr>
      <td>
        SMALLINT<br>
        INT2<br>
        SMALLSERIAL<br>
        SERIAL2</td>
      <td>SMALLINT</td>
    </tr>
    <tr>
      <td>
        INTEGER<br>
        SERIAL</td>
      <td>INT</td>
    </tr>
    <tr>
      <td>
        BIGINT<br>
        BIGSERIAL<br>
        OID<br>
      </td>
      <td>BIGINT</td>
    </tr>
    <tr>
      <td>
        REAL<br>
        FLOAT4
      </td>
      <td>FLOAT</td>
    </tr>
   <tr>
      <td>NUMERIC</td>
      <td>DECIMAL(38, 0)</td>
    </tr>
    <tr>
      <td>DOUBLE PRECISION<br>
          FLOAT8
      </td>
      <td>DOUBLE</td>
    </tr>
     <tr>
       <td> CHAR[(M)]<br>
            VARCHAR[(M)]<br>
            CHARACTER[(M)]<br>
            BPCHAR[(M)]<br>
            CHARACTER VARYING[(M)]
       </td>
       <td>STRING</td>
     </tr>
    <tr>
      <td>TIMESTAMPTZ<br>
          TIMESTAMP WITH TIME ZONE</td>
      <td>ZonedTimestampType</td>
    </tr>
    <tr>
      <td>INTERVAL [P]</td>
      <td>BIGINT</td>
    </tr>
    <tr>
      <td>INTERVAL [P]</td>
      <td>STRING(when <code>debezium.interval.handling.mode</code> is set to string)</td>
    </tr>
    <tr>
      <td>BYTEA</td>
      <td>BYTES or STRING (when <code>debezium.binary.handling.mode</code> is set to base64 or base64-url-safe or hex)</td>
    </tr>
    <tr>
      <td>
        JSON<br>
        JSONB<br>
        XML<br>
        UUID<br>
        POINT<br>
        LTREE<br>
        CITEXT<br>
        INET<br>
        INT4RANGE<br>
        INT8RANGE<br>
        NUMRANGE<br>
        TSRANGE<br>
        DATERANGE<br>
        ENUM
      </td>
      <td>STRING</td>
    </tr>
    </tbody>
</table>
</div>

注意：由于 Debezium 版本不支持多维数组，目前只支持 PostgreSQL 的单维数组，如：'ARRAY[1,2,3]'，'int[]'。

注意：如果表中存在无法捕获的列类型（上表未列出的类型，或 `bytea`、`interval` 的数组），读取该表时作业会失败。如需捕获该表的其余列，可以通过 Debezium 配置项 `debezium.column.exclude.list` 排除该列，例如 `debezium.column.exclude.list: public\.products\.embedding`。被 `debezium.column.exclude.list` 或 `debezium.column.include.list` 过滤掉的列不会出现在发送给下游的表结构中。主键列不能被过滤。

注意：配置 `debezium.include.unknown.datatypes: true` 后，上表未列出类型的列会以 `BYTES` 捕获，内容为 PostgreSQL 输出该值的文本形式（当 `debezium.binary.handling.mode` 为 `base64` 或 `hex` 时为 `STRING`；此类类型的数组为 `ARRAY`），而不会导致作业失败。Debezium 无法输出的数组类型（例如 `bytea`、`interval` 的数组）不适用。

### Temporal types Mapping
除了包含时区信息的 PostgreSQL 的 TIMESTAMPTZ 数据类型之外，其他时间类型如何映射取决于连接器配置属性 <code>debezium.time.precision.mode</code> 的值。以下各节将描述这些映射关系：
- debezium.time.precision.mode=adaptive
- debezium.time.precision.mode=adaptive_time_microseconds
- debezium.time.precision.mode=connect

注意：受限当前 CDC 对时间类型 Time 的精度为 3，<code>debezium.time.precision.mode</code> 为 adaptive 或 adaptive_time_microseconds 或 connect Time 类型都转化为 Time(3) 类型。

<u>debezium.time.precision.mode=adaptive</u>

当 <code>debezium.time.precision.mode</code> 属性设置为默认的 adaptive（自适应）时，TIME 的精度为 3，TIMESTAMP 的精度为 6。
<div class="wy-table-responsive">
<table class="colwidths-auto docutils">
    <thead>
      <tr>
        <th class="text-left">PostgreSQL type<a href="https://www.postgresql.org/docs/12/datatype.html"></a></th>
        <th class="text-left">CDC type</th>
      </tr>
    </thead>
    <tbody>
       <tr>
        <td>
          DATE
        <td>DATE</td>
      </tr>
      <tr>
        <td>
          TIME([P])
        </td>
        <td>TIME(3)</td>
      </tr>
      <tr>
        <td>
          TIMESTAMP([P])
        </td>
        <td>TIMESTAMP([P])</td>
      </tr>
    </tbody>
</table>
</div>

<u>debezium.time.precision.mode=adaptive_time_microseconds</u>

当 <code>debezium.time.precision.mode</code> 属性设置为默认的 adaptive_time_microseconds 时，TIME 的精度为 3，TIMESTAMP 的精度为 6。
<div class="wy-table-responsive">
<table class="colwidths-auto docutils">
    <thead>
      <tr>
        <th class="text-left">PostgreSQL type<a href="https://www.postgresql.org/docs/12/datatype.html"></a></th>
        <th class="text-left">CDC type</th>
      </tr>
    </thead>
    <tbody>
       <tr>
        <td>
          DATE
        <td>DATE</td>
      </tr>
      <tr>
        <td>
          TIME([P])
        </td>
        <td>TIME(3)</td>
      </tr>
      <tr>
        <td>
          TIMESTAMP([P])
        </td>
        <td>TIMESTAMP([P])</td>
      </tr>
    </tbody>
</table>
</div>

<u>debezium.time.precision.mode=connect</u>

当 <code>debezium.time.precision.mode</code> 属性设置为默认的 connect 时，TIME 和 TIMESTAMP 的精度都为 3。
<div class="wy-table-responsive">
<table class="colwidths-auto docutils">
    <thead>
      <tr>
        <th class="text-left">PostgreSQL type<a href="https://www.postgresql.org/docs/12/datatype.html"></a></th>
        <th class="text-left">CDC type</th>
      </tr>
    </thead>
    <tbody>
       <tr>
        <td>
          DATE
        <td>DATE</td>
      </tr>
      <tr>
        <td>
          TIME([P])
        </td>
        <td>TIME(3)</td>
      </tr>
      <tr>
        <td>
          TIMESTAMP([P])
        </td>
        <td>TIMESTAMP(3)</td>
      </tr>
    </tbody>
</table>
</div>

### Decimal types Mapping
PostgreSQL 连接器配置属性 <code>debezium.decimal.handling.mode</code> 的设置决定了连接器如何映射十进制类型。

当 <code>debezium.decimal.handling.mode</code> 属性设置为 precise（精确）时，连接器会对所有 DECIMAL、NUMERIC 和 MONEY 列使用 Kafka Connect 的 org.apache.kafka.connect.data.Decimal 逻辑类型。这是默认模式。
<div class="wy-table-responsive">
<table class="colwidths-auto docutils">
    <thead>
      <tr>
        <th class="text-left">PostgreSQL type<a href="https://www.postgresql.org/docs/12/datatype.html"></a></th>
        <th class="text-left">CDC type</th>
      </tr>
    </thead>
    <tbody>
       <tr>
        <td>
          NUMERIC[(M[,D])]
        <td>DECIMAL[(M[,D])]</td>
      </tr>
      <tr>
        <td>
          NUMERIC
        <td>DECIMAL(38,0)</td>
      </tr>
      <tr>
        <td>
          DECIMAL[(M[,D])]
        <td>DECIMAL[(M[,D])]</td>
      </tr>
      <tr>
        <td>
          DECIMAL
        <td>DECIMAL(38,0)</td>
      </tr>
      <tr>
        <td>
          MONEY[(M[,D])]
        <td>DECIMAL(38,digits)（schema 参数 scale 包含一个整数，表示小数点移动了多少位。scale schema 参数由 money.fraction.digits 连接器配置属性决定。）</td>
      </tr>
    </tbody>
</table>
</div>

当 <code>debezium.decimal.handling.mode</code> 属性设置为 double 时，连接器将所有 DECIMAL、NUMERIC 和 MONEY 值表示为 Java 的 double 值，并按照下表所示进行编码。

<div class="wy-table-responsive">
<table class="colwidths-auto docutils">
    <thead>
      <tr>
        <th class="text-left">PostgreSQL type<a href="https://www.postgresql.org/docs/12/datatype.html"></a></th>
        <th class="text-left">CDC type</th>
      </tr>
    </thead>
    <tbody>
       <tr>
        <td>
          NUMERIC[(M[,D])]
        <td>DOUBLE</td>
      </tr>
      <tr>
        <td>
          DECIMAL[(M[,D])]
        <td>DOUBLE</td>
      </tr>
      <tr>
        <td>
          MONEY[(M[,D])]
        <td>DOUBLE</td>
      </tr>
    </tbody>
</table>
</div>

<code>debezium.decimal.handling.mode</code> 配置属性的最后一个可选设置是 string（字符串）。在这种情况下，连接器将 DECIMAL、NUMERIC 和 MONEY 值表示为其格式化的字符串形式，并按照下表所示进行编码。
<div class="wy-table-responsive">
<table class="colwidths-auto docutils">
    <thead>
      <tr>
        <th class="text-left">PostgreSQL type<a href="https://www.postgresql.org/docs/12/datatype.html"></a></th>
        <th class="text-left">CDC type</th>
      </tr>
    </thead>
    <tbody>
       <tr>
        <td>
          NUMERIC[(M[,D])]
        <td>STRING</td>
      </tr>
      <tr>
        <td>
          DECIMAL[(M[,D])]
        <td>STRING</td>
      </tr>
      <tr>
        <td>
          MONEY[(M[,D])]
        <td>STRING</td>
      </tr>
    </tbody>
</table>
</div>

当 <code>debezium.decimal.handling.mode</code> 的设置为 string 或 double 时，PostgreSQL 支持将 NaN（非数字）作为一个特殊值存储在 DECIMAL/NUMERIC 值中。在这种情况下，连接器会将 NaN 编码为 Double.NaN 或字符串常量 NAN。

### HSTORE type Mapping
PostgreSQL 连接器配置属性 <code>debezium.hstore.handling.mode</code> 的设置决定了连接器如何映射 HSTORE 值。

当 <code>debezium.hstore.handling.mode</code> 属性设置为 json（默认值）时，连接器将 HSTORE 值表示为 JSON 值的字符串形式，并按照下表所示进行编码。当 <code>debezium.hstore.handling.mode</code> 属性设置为 map 时，连接器对 HSTORE 值使用 MAP 模式类型。
<div class="wy-table-responsive">
<table class="colwidths-auto docutils">
    <thead>
      <tr>
        <th class="text-left">PostgreSQL type<a href="https://www.postgresql.org/docs/12/datatype.html"></a></th>
        <th class="text-left">CDC type</th>
      </tr>
    </thead>
    <tbody>
       <tr>
        <td>
         HSTORE
        <td>STRING(<code>`debezium.hstore.handling.mode`=`string`</code>)</td>
      </tr>
      <tr>
        <td>
         HSTORE
        <td>MAP(<code>`debezium.hstore.handling.mode`=`map`</code>)</td>
      </tr>
    </tbody>
</table>
</div>

### Network address types Mapping
PostgreSQL 拥有可以存储 IPv4、IPv6 和 MAC 地址的数据类型。使用这些类型来存储网络地址比使用纯文本类型更为合适。网络地址类型提供了输入错误检查以及专用的操作符和函数。
<div class="wy-table-responsive">
<table class="colwidths-auto docutils">
    <thead>
      <tr>
        <th class="text-left">PostgreSQL type<a href="https://www.postgresql.org/docs/12/datatype.html"></a></th>
        <th class="text-left">CDC type</th>
      </tr>
    </thead>
    <tbody>
       <tr>
        <td>
         INET
        <td>STRING</td>
      </tr>
      <tr>
        <td>
         CIDR
        <td>STRING</td>
      </tr>
      <tr>
        <td>
         MACADDR
        <td>STRING</td>
      </tr>
      <tr>
        <td>
         MACADDR8
        <td>STRING</td>
      </tr> 
    </tbody>
</table>
</div>

### PostGIS Types Mapping
PostgreSQL 通过 PostGIS 扩展支持空间数据类型：
```
    GEOMETRY(POINT, xx): 在笛卡尔坐标系中表示一个点，其中 EPSG:xx 定义了坐标系。它适用于局部平面计算。
    GEOGRAPHY(MULTILINESTRING): 在基于球面模型的纬度和经度上存储多条线串。它适用于全球范围的空间分析。
```
前者适用于小范围的平面数据，而后者适用于需要考虑地球曲率的大范围数据。
<div class="wy-table-responsive">
<table class="colwidths-auto docutils">
    <thead>
      <tr>
        <th class="text-left">Spatial data in Postgres</th>
        <th class="text-left">Json String converted in Flink</th>
      </tr>
    </thead>
    <tbody>
      <tr>
        <td>GEOMETRY(POINT, xx)</td>
        <td>{"coordinates":"[[174.9479, -36.7208]]","type":"Point","srid":3187}"</td>
      </tr>
      <tr>
        <td>GEOGRAPHY(MULTILINESTRING)</td>
        <td>{"coordinates":"[[169.1321, -44.7032],[167.8974, -44.6414]]","type":"MultiLineString","srid":4326}</td>
      </tr>
    </tbody>
</table>
</div>
