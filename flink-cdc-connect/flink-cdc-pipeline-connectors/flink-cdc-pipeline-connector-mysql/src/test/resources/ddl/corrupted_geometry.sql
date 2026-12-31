-- Licensed to the Apache Software Foundation (ASF) under one or more
-- contributor license agreements.  See the NOTICE file distributed with
-- this work for additional information regarding copyright ownership.
-- The ASF licenses this file to You under the Apache License, Version 2.0
-- (the "License"); you may not use this file except in compliance with
-- the License.  You may obtain a copy of the License at
--
--      http://www.apache.org/licenses/LICENSE-2.0
--
-- Unless required by applicable law or agreed to in writing, software
-- distributed under the License is distributed on an "AS IS" BASIS,
-- WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
-- See the License for the specific language governing permissions and
-- limitations under the License.

CREATE TABLE geo_shapes
(
    id    INT NOT NULL,
    shape POLYGON,
    PRIMARY KEY (id)
);

-- MySQL does not validate spatial values on write, so the self-intersecting "bow-tie" polygon
-- (ST_IsValid = 0) inserts without error but cannot be exported to GeoJSON.
INSERT INTO geo_shapes VALUES
    (1, ST_GeomFromText('POLYGON((0 0, 10 0, 5 10, 0 0))')),
    (2, ST_GeomFromText('POLYGON((0 0, 10 10, 10 0, 0 10, 0 0))'));

CREATE TABLE geo_shapes_not_null
(
    id    INT     NOT NULL,
    shape POLYGON NOT NULL,
    PRIMARY KEY (id)
);

INSERT INTO geo_shapes_not_null VALUES
    (1, ST_GeomFromText('POLYGON((0 0, 10 10, 10 0, 0 10, 0 0))'));
