# GaussDB Flink 连接器

按实例类型和作业用途选择连接器。JDBC 模块用于读写数据库，CDC 模块用于捕获数据变更。

| 场景 | 模块与使用指南 |
| --- | --- |
| **HCS GaussDB 透明多写实例**，Flink 1.13–1.16 | [Flink CDC 2.3.0 透明多写专用版](flink-connector-gaussdb-cdc-2.3-transparent-multi-write/README.md) · [下载 Fat / Thin](https://github.com/huaweicloud-samples/database-gaussdb-flink-connector-jdbc/releases/tag/v0.1.0-hcs-cdc23-transparent-multi-write.20261218.2) |
| 常规 CDC，Flink 1.13–1.17 | [GaussDB CDC 2.4.x](flink-connector-gaussdb-cdc-2.4.x/README.md) |
| 常规 CDC，Flink 1.17 专用 | [GaussDB CDC 1.17](flink-connector-gaussdb-cdc-1.17/README.md) |
| JDBC Source / Sink | [JDBC 通用模块](flink-connector-jdbc-gaussdb/README.md) · [JDBC 1.17](flink-connector-jdbc-gaussdb-1.17/README.md) |

三个 CDC 模块都使用 SQL 标识符 `gaussdb-cdc`。同一个类加载路径只部署一种 CDC 实现。
透明多写版通过 CMS 和租户认证读取并行逻辑复制流，使用 `CSN,WAL-ID,LSN` 三段位点。
请勿直接沿用其他模块的连接参数、复制槽或 checkpoint。

## 透明多写实例前置操作

以下步骤用于 HCS 透明多写实例的默认增量模式。由实例管理员在目标租户和目标数据库
（PDB）确认设置。示例使用租户 `your_tenant`、采集账号 `flink_cdc_user` 和专用槽
`flink_cdc_slot`。请按实际部署替换。托管环境通过相应管理入口配置。

### 1. 确认入口和逻辑日志

准备 CMS 入口列表、租户名和租户密码、目标数据库名以及数据库账号和密码。每台
TaskManager 都应能访问 CMS 和驱动发现的租户节点。在目标数据库执行以下检查。

```sql
SHOW wal_level;
SHOW server_encoding;
SHOW client_encoding;
```

`wal_level` 应为 `logical`。如果需要修改，请通过租户管理工具统一更新各写节点。
下面是支持 `gs_tenant` 的部署示例。按实例版本在维护窗口安排必要的重启，
待数据库恢复后再逐节点检查 `SHOW wal_level;`。仅执行 reload 不代表修改已经生效。

```bash
gs_tenant -t set_tenant_guc_config --tenant-name=your_tenant --config-type=GAUSSDB --configs='{"wal_level":"logical"}'
gs_tenant -t reload_tenant_guc_config --tenant-name=your_tenant
```

### 2. 授权并配置复制连接访问规则

给专用采集账号授予复制权限，确认账号可以连接目标库并读取复制槽元数据。若需全量扫描，
还要授予业务表和相关元数据的读取权限。

```sql
ALTER USER flink_cdc_user REPLICATION;
```

在已有普通 SQL 访问规则之外，按 TaskManager 实际出口 IP 配置 HBA 的
`host replication` 规则。先检查并保留现有规则，按当前版本的配置方式合并后再加载。
下例中的 `192.0.2.10/32` 仅为示例，多个出口应分别授权。

```bash
gs_tenant -t set_tenant_guc_config --tenant-name=your_tenant --config-type=HBA --configs='["host replication flink_cdc_user 192.0.2.10/32 sha256"]'
gs_tenant -t reload_tenant_guc_config --tenant-name=your_tenant
```

### 3. 在目标库准备专用并行逻辑复制槽

先查询槽信息。首次启动 `incremental` 前，如果尚无本任务的专用槽，再执行建槽语句并复查。
启动前确认槽属于目标数据库、插件匹配且未被其他任务占用。

```sql
SELECT slot_name, plugin, slot_type, active
FROM pg_get_replication_slots()
WHERE slot_name = 'flink_cdc_slot';

-- 仅在首次部署且槽不存在时执行
SELECT * FROM pg_create_logical_replication_slot('flink_cdc_slot', 'parallel_json_decoding');
```

一个任务独占一个槽。同一数据库可用正则选择多表。不同数据库分别配置任务和槽。
监控槽保留的 WAL 与磁盘空间。恢复时保留原槽和已完成的 checkpoint，
删除并重建同名槽可能导致待回放日志缺失。

### 4. 部署并验证

- 下载文件名带 `transparent-multi-write` 的专用包。Fat 已内置 507 CloudNative JDK8 驱动。
  Thin 需将配套驱动放到提交端、JobManager 和各 TaskManager 的
  `$FLINK_HOME/lib/gaussdbjdbc.jar`。更新 `lib/` 后重启相关进程。
- 用 [Flink SQL 增量示例](flink-connector-gaussdb-cdc-2.3-transparent-multi-write/examples/hcs.sql) 配置
  `hcs.cms-endpoints`、租户认证和目标 PDB。源并行度设为 1，开启 checkpoint 并配置持久化存储。
- 在隔离测试表上从不同写节点执行插入、更新和删除，核对事件内容、完成的 checkpoint
  与恢复后的增量。普通 JDBC 查询成功只能验证 SQL 连接。
- 默认 `incremental` 不扫描已有行。首次 `initial` 为隔离实验，默认关闭，需额外准备
  [信号表和带主键的普通表](flink-connector-gaussdb-cdc-2.3-transparent-multi-write/README.md#全量与增量衔接)。
  跨写节点的全局读取可见性仍需在目标环境确认。

源码构建、包校验、SQL 和 DataStream 配置详见[透明多写模块使用指南](flink-connector-gaussdb-cdc-2.3-transparent-multi-write/README.md)。
