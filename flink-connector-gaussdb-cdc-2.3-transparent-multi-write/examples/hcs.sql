-- Licensed under the Apache License, Version 2.0 (the "License");
-- you may not use this file except in compliance with the License.
-- You may obtain a copy of the License at
--
--     http://www.apache.org/licenses/LICENSE-2.0
--
-- Unless required by applicable law or agreed to in writing, software
-- distributed under the License is distributed on an "AS IS" BASIS,
-- WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
-- See the License for the specific language governing permissions and
-- limitations under the License.

-- Replace placeholders; use a dedicated slot pre-created in the target tenant/database.
-- Incremental example. See hcs-initial.sql for the opt-in snapshot experiment.
SET 'parallelism.default' = '1';
SET 'execution.checkpointing.interval' = '10 s';
CREATE TABLE hcs_changes (event STRING) WITH (
    'connector' = 'gaussdb-cdc',
    'hcs.cms-endpoints' = 'cms-a.example.com:8000,cms-b.example.com:8000',
    'database' = 'your_pdb',
    'username' = 'flink_cdc_user',
    'password' = 'replace_locally',
    'hcs.tenant-name' = 'your_tenant',
    'hcs.tenant-password' = 'replace_locally',
    'slot.name' = 'flink_cdc_slot',
    'schema-name' = 'public',
    'table-name' = 'cdc_probe',
    'scan.startup.mode' = 'incremental',
    'output.format' = 'json',
    'sslmode' = 'require'
);
SELECT * FROM hcs_changes;
