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

-- Fresh initial jobs are BLOCKED by default: global scan visibility is unverified.
-- For isolated experiments only, explicitly add this option to WITH:
-- 'scan.snapshot.allow-unverified-consistency' = 'true',
-- This opt-in does not verify consistency or implement a read barrier.
-- Run the signal-table DDL from the module README in the target PDB first.
-- Source parallelism must be 1; configure reliable checkpoint storage for recovery tests.
SET 'parallelism.default' = '1';
SET 'execution.checkpointing.interval' = '10s';

CREATE TABLE hcs_initial_changes (event STRING) WITH (
  'connector' = 'gaussdb-cdc',
  'hcs.cms-endpoints' = 'cms-a.example.com:8000,cms-b.example.com:8001',
  'database' = 'your_pdb',
  'username' = 'flink_cdc_user',
  'password' = 'replace_locally',
  'hcs.tenant-name' = 'your_tenant',
  'hcs.tenant-password' = 'replace_locally',
  'slot.name' = 'your_dedicated_initial_slot',
  'schema-name' = 'public',
  'table-name' = 'cdc_probe',
  'scan.startup.mode' = 'initial',
  'scan.snapshot.signal-table' = 'cdc_meta.flink_snapshot_signal',
  'scan.slot.create' = 'true',
  'scan.snapshot.storage' = 'disk',
  'scan.snapshot.disk.cache.mb' = '16',
  'scan.snapshot.disk.write-buffer.bytes' = '1048576',
  'scan.snapshot.disk.max.row.bytes' = '16777216',
  'scan.snapshot.disk.max.bytes' = '10737418240',
  'scan.snapshot.fetch.size' = '1000',
  'scan.snapshot.batch.rows' = '1000',
  'scan.snapshot.batch.bytes' = '1048576',
  'scan.snapshot.timeout.seconds' = '300',
  'output.format' = 'json',
  'sslmode' = 'require'
);

SELECT * FROM hcs_initial_changes;
