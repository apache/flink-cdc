---
title: "GBase8c"
slug: "/docs/connectors/flink-sources/gbase8c-cdc"
sidebar_position: 11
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

# GBase8c CDC Connector

The GBase8c CDC connector allows for reading snapshot data and incremental data from GBase8c databases.
It is implemented on top of the Debezium PostgreSQL connector and requires the GBase8c database to have a
compatible logical replication configuration.

## Dependencies

In order to setup the GBase8c CDC connector, the following table provides dependency information for both projects using a build automation tool (such as Maven or SBT) and SQL Client with SQL JAR bundles.

### Maven dependency

{{< artifact flink-connector-gbase8c-cdc >}}

### SQL Client JAR

Download [flink-sql-connector-gbase8c-cdc-{{< param Version >}}.jar](https://repo1.maven.org/maven2/org/apache/flink/flink-sql-connector-gbase8c-cdc/{{< param Version >}}/flink-sql-connector-gbase8c-cdc-{{< param Version >}}.jar) and put it under `<FLINK_HOME>/lib/`.

## How to create a GBase8c CDC table

The GBase8c CDC table can be defined as following:

```sql
-- register a GBase8c table 'orders' in Flink SQL
CREATE TABLE orders (
  id INT NOT NULL,
  order_id INT,
  product_name STRING,
  PRIMARY KEY (id) NOT ENFORCED
) WITH (
  'connector' = 'gbase8c-cdc',
  'hostname' = 'localhost',
  'port' = '5432',
  'username' = 'gbase',
  'password' = 'gbase',
  'database-name' = 'test_db',
  'schema-name' = 'public',
  'table-name' = 'orders',
  'slot.name' = 'flink',
  'decoding.plugin.name' = 'pgoutput',
  -- optional: enable parallel incremental snapshot reading
  'scan.incremental.snapshot.enabled' = 'true'
);

-- read snapshot and changes from orders table
SELECT * FROM orders;
```

## Connector Options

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
      <td>connector</td>
      <td>required</td>
      <td style="word-wrap: break-word;">(none)</td>
      <td>String</td>
      <td>Specify what connector to use, here should be <code>'gbase8c-cdc'</code>.</td>
    </tr>
    <tr>
      <td>hostname</td>
      <td>required</td>
      <td style="word-wrap: break-word;">(none)</td>
      <td>String</td>
      <td>IP address or hostname of the GBase8c database server.</td>
    </tr>
    <tr>
      <td>username</td>
      <td>required</td>
      <td style="word-wrap: break-word;">(none)</td>
      <td>String</td>
      <td>Name of the GBase8c database user.</td>
    </tr>
    <tr>
      <td>password</td>
      <td>required</td>
      <td style="word-wrap: break-word;">(none)</td>
      <td>String</td>
      <td>Password of the GBase8c database user.</td>
    </tr>
    <tr>
      <td>database-name</td>
      <td>required</td>
      <td style="word-wrap: break-word;">(none)</td>
      <td>String</td>
      <td>Database name of the GBase8c server to monitor.</td>
    </tr>
    <tr>
      <td>schema-name</td>
      <td>required</td>
      <td style="word-wrap: break-word;">(none)</td>
      <td>String</td>
      <td>Schema name of the GBase8c database to monitor.</td>
    </tr>
    <tr>
      <td>table-name</td>
      <td>required</td>
      <td style="word-wrap: break-word;">(none)</td>
      <td>String</td>
      <td>Table name of the GBase8c database to monitor.</td>
    </tr>
    <tr>
      <td>port</td>
      <td>optional</td>
      <td style="word-wrap: break-word;">5432</td>
      <td>Integer</td>
      <td>Integer port number of the GBase8c database server.</td>
    </tr>
    <tr>
      <td>slot.name</td>
      <td>required</td>
      <td style="word-wrap: break-word;">(none)</td>
      <td>String</td>
      <td>The name of the GBase8c logical decoding slot used for streaming changes.</td>
    </tr>
    <tr>
      <td>decoding.plugin.name</td>
      <td>optional</td>
      <td style="word-wrap: break-word;">decoderbufs</td>
      <td>String</td>
      <td>The name of the logical decoding plug-in installed on the GBase8c server,
          such as <code>decoderbufs</code>, <code>wal2json</code> or <code>pgoutput</code>.</td>
    </tr>
    <tr>
      <td>changelog-mode</td>
      <td>optional</td>
      <td style="word-wrap: break-word;">all</td>
      <td>String</td>
      <td>The changelog mode used for encoding streaming changes. Supported values are <code>all</code> and <code>upsert</code>.</td>
    </tr>
    <tr>
      <td>scan.startup.mode</td>
      <td>optional</td>
      <td style="word-wrap: break-word;">initial</td>
      <td>String</td>
      <td>Startup mode for the GBase8c CDC source. Supported values are <code>initial</code>, <code>snapshot</code>, <code>latest-offset</code> and <code>committed-offset</code>.
          <code>latest-offset</code> requires <code>scan.incremental.snapshot.enabled</code> to be enabled.</td>
    </tr>
    <tr>
      <td>scan.incremental.snapshot.enabled</td>
      <td>optional</td>
      <td style="word-wrap: break-word;">false</td>
      <td>Boolean</td>
      <td>Whether to use the incremental snapshot framework with parallel snapshot reading.</td>
    </tr>
    <tr>
      <td>scan.incremental.snapshot.chunk.size</td>
      <td>optional</td>
      <td style="word-wrap: break-word;">8096</td>
      <td>Integer</td>
      <td>The chunk size of table snapshot when incremental snapshot is enabled.</td>
    </tr>
    <tr>
      <td>scan.snapshot.fetch.size</td>
      <td>optional</td>
      <td style="word-wrap: break-word;">1024</td>
      <td>Integer</td>
      <td>The maximum fetch size for reading table snapshot.</td>
    </tr>
    <tr>
      <td>heartbeat.interval.ms</td>
      <td>optional</td>
      <td style="word-wrap: break-word;">30s</td>
      <td>Duration</td>
      <td>The interval of sending heartbeat events to track the latest available replication slot offsets.</td>
    </tr>
    <tr>
      <td>debezium.*</td>
      <td>optional</td>
      <td style="word-wrap: break-word;">(none)</td>
      <td>String</td>
      <td>Pass-through Debezium's properties to the Debezium Embedded Engine.
          For example: <code>'debezium.snapshot.mode' = 'never'</code>.</td>
    </tr>
    </tbody>
</table>
</div>

## Metadata Columns

The connector supports reading the following metadata columns:

- `table_name`
- `schema_name`
- `database_name`
- `op_ts`
- `row_kind`

## Note

The connector reads snapshot and streaming changes through the Flink CDC incremental source framework
with a Debezium PostgreSQL-compatible backend. Set `scan.incremental.snapshot.enabled` to `true` to use
the parallel incremental snapshot source; otherwise the legacy source function is used.
Please verify that the target GBase8c version supports the selected logical decoding plug-in, and set
`REPLICA IDENTITY FULL` on the monitored table when the table does not have a primary key or when
the `before` image is required for UPDATE/DELETE events.
