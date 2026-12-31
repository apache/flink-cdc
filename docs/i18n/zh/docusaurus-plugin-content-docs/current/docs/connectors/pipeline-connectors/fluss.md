---
title: "Fluss"
slug: "/docs/connectors/pipeline-connectors/fluss"
sidebar_position: 4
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

# Fluss Pipeline 连接器
Fluss Pipeline 连接器可用作 Pipeline 的 *Data Source* 或 *Data Sink*，从 [Fluss](https://fluss.apache.org)
读取或向其写入数据。本文档介绍这两种用法的配置。

## What can the connector do?
* 自动创建不存在的表 
* 数据同步
* Schema 变更同步（lenient 模式）
* 动态 Source 表订阅

## Fluss Source

以下是动态发现 Fluss 表并读取的最小配置：

```yaml
source:
  type: fluss
  bootstrap.servers: localhost:9123
  table.discoverer.type: fluss-default
  table.discoverer.pattern: 'inventory\..*'
  scan.discovery.interval: 10 s
  scan.startup.mode: earliest
```

`table.discoverer.type` 用于选择 Source 的表发现器。`fluss-default` 通过
`table.discoverer.pattern` 匹配全限定表名；选择其他发现器时，需配置其必需的
`table.discoverer.*` 参数。

How to create Pipeline
----------------

从 MySQL 读取数据并写入 Fluss 的 Pipeline 可定义如下：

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
  type: fluss
  name: Fluss Sink
  bootstrap.servers: localhost:9123
  # Security-related properties for the Fluss client
  properties.client.security.protocol: sasl
  properties.client.security.sasl.mechanism: PLAIN
  properties.client.security.sasl.username: developer
  properties.client.security.sasl.password: developer-pass

pipeline:
  name: MySQL to Fluss Pipeline
  parallelism: 2
  schema.change.behavior: LENIENT
```

Pipeline Connector Options
----------------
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
      <td>指定要使用的连接器，这里需要设置成 <code>'fluss'</code>。 </td>
    </tr>
    <tr>
      <td>name</td>
      <td>optional</td>
      <td style="word-wrap: break-word;">(none)</td>
      <td>String</td>
      <td>Sink 的名称。 </td>
    </tr>
    <tr>
      <td>bootstrap.servers</td>
      <td>required</td>
      <td style="word-wrap: break-word;">(none)</td>
      <td>String</td>
      <td>用于建立与 Fluss 集群初始连接的主机/端口对列表。 </td>
    </tr>
    <tr>
      <td>sink.partitioning.strategy</td>
      <td>optional</td>
      <td style="word-wrap: break-word;">DEFAULT</td>
      <td>String</td>
      <td>DataChangeEvent 路由使用的分区策略。可选值为 <code>DEFAULT</code> 和 <code>FORWARD</code>。<code>DEFAULT</code> 对主键表按主键进行哈希分区，对日志表采用随机分发，将事件分散到各下游 subtask 以实现负载均衡。<code>FORWARD</code> 将数据事件发送到与上游 subtask 索引相同的下游 subtask，用于 Fluss 到 Fluss 的数据同步。上游数据分布必须与 Fluss 表的分桶策略保持一致，否则可能出现数据正确性问题。</td>
    </tr>
    <tr>
      <td>bucket.key</td>
      <td>optional</td>
      <td style="word-wrap: break-word;">(none)</td>
      <td>String</td>
      <td>指定每个 Fluss 表的数据分布策略。表之间用 ';' 分隔，分桶键之间用 ',' 分隔。格式：database1.table1:key1,key2;database1.table2:key3。
          数据将根据分桶键的哈希值分配到各个桶中（分桶键必须是主键的子集，且不包含主键表的分区键）。
          若表有主键但未指定分桶键，则分桶键默认为主键（不含分区键）；若表无主键且未指定分桶键，则数据将随机分配到各个桶中。 </td>
    </tr>
    <tr>
      <td>bucket.num</td>
      <td>optional</td>
      <td style="word-wrap: break-word;">(none)</td>
      <td>String</td>
      <td>按表指定桶数，例如 <code>database1.table1:4;database1.table2:8</code>。</td>
    </tr>
    <tr>
      <td>default.bucket.num</td>
      <td>optional</td>
      <td style="word-wrap: break-word;">(none)</td>
      <td>Integer</td>
      <td>未单独指定桶数的新表使用的默认桶数，必须为正整数。未设置时使用 Fluss 集群的默认值。</td>
    </tr>
    <tr>
      <td>secondary-index.&lt;name&gt;.*</td>
      <td>optional</td>
      <td style="word-wrap: break-word;">(none)</td>
      <td>String</td>
      <td>为此 Sink 创建的所有表配置二级索引。若只为特定表配置索引，请使用 transform 规则。</td>
    </tr>
    <tr>
      <td>properties.table.*</td>
      <td>optional</td>
      <td style="word-wrap: break-word;">(none)</td>
      <td>String</td>
      <td>将 Fluss table 支持的参数传递给 pipeline，参考，See <a href="https://fluss.apache.org/docs/engine-flink/options/#storage-options">Fluss table options</a>。</td>
    </tr>
    <tr>
      <td>properties.&lt;data-lake-format&gt;.*</td>
      <td>optional</td>
      <td style="word-wrap: break-word;">(none)</td>
      <td>String</td>
      <td>建表时向 Fluss 传递数据湖表参数。支持的前缀跟随 Fluss 客户端的数据湖格式，当前包括 <code>properties.paimon.*</code>、<code>properties.iceberg.*</code>、<code>properties.hudi.*</code> 和 <code>properties.lance.*</code>。仅移除最外层的 <code>properties.</code> 前缀，Flink CDC 不校验其中的具体参数。</td>
    </tr>
    <tr>
      <td>properties.client.*</td>
      <td>optional</td>
      <td style="word-wrap: break-word;">(none)</td>
      <td>String</td>
      <td>将 Fluss client 支持的参数传递给 pipeline，See <a href="https://fluss.apache.org/docs/engine-flink/options/#write-options">Fluss client options</a>。</td>
    </tr>
    <tr>
      <td>scan.rate-limit.records-per-second</td>
      <td>optional</td>
      <td style="word-wrap: break-word;">-1</td>
      <td>Double</td>
      <td>
        每秒发出的最大记录数，默认值为 -1，表示不进行速率限制。（仅适用于 flink 2.x）<br>
        警告：在日志读取阶段，速率限制可能导致 Source 落后于表的日志保留时间（table.log.ttl），记录在被消费之前就可能过期，从而导致数据丢失。
      </td>
    </tr>
    </tbody>
</table>    
</div>

### 在 transform 规则中配置表参数

可以通过 transform 规则中的 `table-options` 为匹配的表配置 Fluss 表参数。
参数名直接使用 `table.replication.factor` 等 Fluss 表属性名称，无需添加 sink 配置中的 `properties.` 前缀。
这些参数会覆盖同名的 `sink.properties.table.*` 配置，未覆盖的 sink 表参数仍然生效。

```yaml
transform:
  - source-table: inventory.products
    projection: "*"
    table-options: table.replication.factor=2,table.log.ttl=7d

sink:
  type: fluss
  bootstrap.servers: localhost:9123
  properties.table.replication.factor: 3
```

在此示例中，为 `inventory.products` 创建的 Fluss 表副本数为 2，日志保留时间为 7 天，其他表的副本数为 3。
这些参数仅在建表时生效，不会修改已有表的属性。
与 Fluss SQL 一致，Sink 将 `table.log.ttl` 等存储选项作为表属性，将 `paimon.file.format` 等其他属性作为自定义属性传递。

### 分桶键、桶数和二级索引

transform 规则中的 `bucket.key` 和 `bucket.num` 分别覆盖 Sink 为匹配表配置的分桶键和桶数。
使用 `table-options.delimiter: ";"` 可以保留列名之间的逗号。

```yaml
transform:
  - source-table: inventory.orders
    projection: "*"
    table-options.delimiter: ";"
    table-options: >-
      bucket.key=tenant_id,order_id;
      bucket.num=16;
      secondary-index.by_user_amount.columns=user_id,amount

sink:
  type: fluss
  bootstrap.servers: localhost:9123
  bucket.num: "inventory.orders:8;inventory.customers:8"
  default.bucket.num: 4
```

示例中，`inventory.orders` 的主键为 `(tenant_id, order_id)`。Sink 为该表创建 16 个桶，并在
`(user_id, amount)` 上创建联合二级索引。`inventory.customers` 按 Sink 中的配置使用 8 个桶，其余表使用默认的 4 个桶。

在支持二级索引的 Fluss 集群上，可以在创建主键表时声明二级索引。表选项会覆盖 Sink 中的同名选项。
每个索引都需要通过 `secondary-index.<name>.columns` 指定列名，多列用逗号分隔。
可通过 `secondary-index.<name>.visibility` 设置可见性，支持 `sync`（默认）和 `async`。
索引桶数默认与主表相同，也可通过 `secondary-index.<name>.bucket.num` 指定正整数。

## 使用说明

* 支持 Fluss 主键表和日志表。

### 数据湖表参数

要自动创建启用湖存储的 Fluss 表，可以使用以下 Sink 配置：

```yaml
sink:
  type: fluss
  bootstrap.servers: localhost:9123
  properties.table.datalake.enabled: 'true'
  properties.table.datalake.freshness: 30s
  properties.paimon.file.format: orc
  properties.paimon.deletion-vectors.enabled: 'true'
```

连接器仅移除 `properties.`，因此 `properties.paimon.file.format` 会作为
`paimon.file.format` 传入 Fluss 表参数。使用 Iceberg 时，配置 `properties.iceberg.*`，
例如 `properties.iceberg.write.format.default: parquet`。
数据湖格式和分层服务需要在 Fluss 中配置，详见
[Fluss 湖存储文档](https://fluss.apache.org/docs/streaming-lakehouse/datalake-formats/paimon/)。

这些参数对该 Sink 创建的所有表生效，不会修改已有表的属性。
Flink CDC 允许支持的数据湖前缀下的任意参数名和值，由 Fluss 和对应的湖集成负责解释和校验；
如果下游实现不拒绝未知参数，拼写错误也可能被忽略。
不支持的前缀（例如 `properties.icerberg.*`）仍会被 Flink CDC 拒绝。

### 动态 Source 订阅

当 Fluss 作为带表发现器的 Source 使用时，每次成功发现的结果都是当前订阅表的完整权威集合。配置正数
`scan.discovery.interval` 才会周期性更新订阅。空结果会退订全部已发现的表；发现失败不会修改当前订阅，并会使作业失败。

退订表只会停止并清理 Source 侧 reader，不会删除 Fluss 表，也不会改变 Sink 行为。恢复后的 reader 会先等待新的订阅快照，
再打开 checkpoint 中恢复的 split，因此当前仍处于退订状态的表不会通过恢复的 split 输出记录。表再次被订阅时会作为新表处理，
并使用配置的 `scan.startup.mode`。

移除与 checkpoint 状态协同：故障恢复时会从最近一次成功 checkpoint 恢复 Source split 和待移除 tombstone；订阅由发现流程刷新。如果退订和重新订阅都发生在
相邻两次已完成的 checkpoint 之间，故障回滚时可以表现为从未退订过；若人为恢复到移除 tombstone 之前的 checkpoint，
而该表当前已重新订阅，则不承诺重新开始一个全新的表生命周期。对于主键表，移除时不会提前释放快照 lease，仍由现有的
过期和关闭逻辑处理。

* 关于自动建表
  * 没有分区键
  * 如果表选项和 Sink 的按表配置都未指定 `bucket.num`，则使用 `default.bucket.num` 或集群默认值。
  * 数据分布由 `bucket.key` 选项控制。对于主键表，若未指定分桶键，则分桶键默认为主键（不含分区键）；对于无主键的日志表，若未指定分桶键，则数据将随机分配到各个桶中。 

* 支持在 `lenient` 模式下进行 Schema 变更同步，通过 `schema.change.behavior: lenient` 配置。支持以下 Schema 变更事件：
  * **新增列** — 新列会追加到 Fluss 表中。
  * **删除列** — 在 lenient 模式下不会真正删除列，而是忽略该删除操作，后续写入时将该列的值设为 null。
  * **重命名列** — 在 lenient 模式下，此操作会被转换为新增列 + 将旧列类型修改为可空的序列。
  * **修改列类型** — 不支持。

  要启用 Schema 变更同步，请在 pipeline 中配置 `schema.change.behavior: lenient`。如果想要忽略所有 Schema 变更，使用 `schema.change.behavior: IGNORE`。

* 关于数据同步，Pipeline 连接器使用 [Fluss Java Client](https://fluss.apache.org/docs/apis/java/) 向 Fluss 写入数据。

Data Type Mapping
----------------
<div class="wy-table-responsive">
<table class="colwidths-auto docutils">
    <thead>
      <tr>
        <th class="text-left">Flink CDC type</th>
        <th class="text-left">Fluss type</th>
        <th class="text-left" style="width:60%;">Note</th>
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
      <td>TIME</td>
      <td></td>
    </tr>
    <tr>
      <td>TIMESTAMP</td>
      <td>TIMESTAMP</td>
      <td></td>
    </tr>
    <tr>
      <td>TIMESTAMP_LTZ</td>
      <td>TIMESTAMP_LTZ</td>
      <td></td>
    </tr>
    <tr>
      <td>CHAR(n)</td>
      <td>CHAR(n)</td>
      <td></td>
    </tr>
    <tr>
      <td>VARCHAR(n)</td>
      <td>STRING</td>
      <td></td>
    </tr>
    <tr>
      <td>BINARY(n)</td>
      <td>BINARY(n)</td>
      <td></td>
    </tr>
    <tr>
      <td>VARBINARY(N)</td>
      <td>BYTES</td>
      <td></td>
    </tr>
    <tr>
      <td>ARRAY</td>
      <td>ARRAY</td>
      <td>元素类型递归映射。</td>
    </tr>
    <tr>
      <td>MAP</td>
      <td>MAP</td>
      <td>键和值类型递归映射。</td>
    </tr>
    <tr>
      <td>ROW</td>
      <td>ROW</td>
      <td>字段类型递归映射。</td>
    </tr>
    </tbody>
</table>
</div>
