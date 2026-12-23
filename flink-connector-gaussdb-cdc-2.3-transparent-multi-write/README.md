# Flink CDC 2.3.0 连接器 · GaussDB 透明多写专用

本模块面向 **HCS GaussDB 透明多写实例**，通过 CMS 和租户认证连接目标数据库。
使用 507 CloudNative JDBC 的 `MultiPrimaryReplicationStream` 捕获各写节点的提交事务，
由 Flink CDC 2.3.0 的 `DebeziumSourceFunction` 提供事件输出和 checkpoint 回调。

[实例前置操作](../README.md#透明多写实例前置操作) · [下载专用包](https://github.com/huaweicloud-samples/database-gaussdb-flink-connector-jdbc/releases/tag/v0.1.0-hcs-cdc23-transparent-multi-write.20261218.2) · [增量 SQL 示例](examples/hcs.sql) · [全量实验](#全量与增量衔接)

| 项目 | 适配范围 |
| --- | --- |
| Flink CDC | 2.3.0 |
| Flink 引擎 | 1.13–1.16，构建及测试覆盖 1.13.6、1.14.6、1.15.4、1.16.3 |
| GaussDB | HCS 透明多写，验证组合为 508.0.T1 服务端和 507.0.0.b071 CloudNative JDK8 驱动 |
| Java | Java 8 字节码，推荐使用 JDK 11 构建 |
| 默认模式 | `incremental`，从专用复制槽读取增量。首次 `initial` 仅限隔离实验 |

## 部署与核验

1. 完成[实例前置操作](../README.md#透明多写实例前置操作)。确认各写节点
   `wal_level=logical`，复制账号、复制 HBA、CMS 和租户节点网络可用。默认模式在目标
   PDB 预建独占的 `parallel_json_decoding` 槽，示例槽名为 `flink_cdc_slot`。
2. 从本次发布选择下列一个包。两包都包含 CDC 2.3、Debezium、Kafka Connect、Jackson
   和重定位的 MVStore。Flink 引擎和 SLF4J 由运行环境提供。
3. 检查 Flink 的 `lib/` 和作业依赖，确保只加载一种注册为 `gaussdb-cdc` 的连接器，
   避免与 CDC 1.17、CDC 2.4.x、旧版 `-all.jar` 或其他版本的 JDBC 驱动同时加载。

| 发布附件 | 驱动部署 |
| --- | --- |
| [flink-connector-gaussdb-cdc-2.3-transparent-multi-write-0.1.0-SNAPSHOT-fat.jar](https://github.com/huaweicloud-samples/database-gaussdb-flink-connector-jdbc/releases/download/v0.1.0-hcs-cdc23-transparent-multi-write.20261218.2/flink-connector-gaussdb-cdc-2.3-transparent-multi-write-0.1.0-SNAPSHOT-fat.jar) | 已内置 507 CloudNative JDK8 |
| [flink-connector-gaussdb-cdc-2.3-transparent-multi-write-0.1.0-SNAPSHOT-thin.jar](https://github.com/huaweicloud-samples/database-gaussdb-flink-connector-jdbc/releases/download/v0.1.0-hcs-cdc23-transparent-multi-write.20261218.2/flink-connector-gaussdb-cdc-2.3-transparent-multi-write-0.1.0-SNAPSHOT-thin.jar) | 另行准备同版驱动，放到 `$FLINK_HOME/lib/gaussdbjdbc.jar` |

**Standalone 集群**使用 Thin 包时，提交客户端、JobManager 和每个 TaskManager 的
Flink 安装目录都需要驱动。若 Flink 安装在 `/opt/flink`，完整路径为
`/opt/flink/lib/gaussdbjdbc.jar`。共用同一安装目录时复制一次即可。安装到 Maven 本地仓库
只解决编译依赖。

- SQL Client 使用时，把选定的连接器也放进上述各处的 `$FLINK_HOME/lib/`。
- 通过 `flink run` 提交内置作业时，将连接器作为作业 JAR 传入，无需再复制到 `lib/`。
- 修改 `lib/` 后重启受影响的 JobManager、TaskManager 和 SQL Client。容器化部署需让
  更新后的文件随客户端和集群进程启动时可用。

下载 [SHA256SUMS](https://github.com/huaweicloud-samples/database-gaussdb-flink-connector-jdbc/releases/download/v0.1.0-hcs-cdc23-transparent-multi-write.20261218.2/SHA256SUMS) 后，在附件目录核对所选文件。
以下为 Linux 上使用 Fat 包的示例。Thin 包请替换文件名，并将外置驱动加入 Java 类路径。

```bash
JAR=flink-connector-gaussdb-cdc-2.3-transparent-multi-write-0.1.0-SNAPSHOT-fat.jar
grep -F "  $JAR" SHA256SUMS | sha256sum -c -
java -cp "$JAR" com.ververica.cdc.connectors.gaussdb.examples.HcsConnectionDiagnostics --driver-only
```

`--driver-only` 不连接数据库。Fat 包的 `driver.codeSource.sha256` 对应整个 Fat 包，
Thin 包则对应外置驱动。提交和恢复后在 TaskManager INFO 日志中搜索 `HCS source starting`，
记录 JobID、`restored` 和 `startPosition`。直接使用发布附件时，`walJarSha256` 和
`deserializerJarSha256` 都应与选定的连接器附件一致。无法读取类所在文件时显示
`unavailable`。若重新打成业务 JAR，请核对此业务 JAR 的校验值。

## 增量采集

复制 [examples/hcs.sql](examples/hcs.sql) 到受控环境，填写 CMS 入口、租户凭据、
目标库、数据库账号、槽名和表范围。不要把实际密码提交到仓库。示例只打印变更，
请在隔离环境验证。启用 checkpoint，配置可靠的持久化存储，Source 并行度保持为 1。

- `hcs.cms-endpoints` 支持多个逗号分隔的 `host:port`，端口按 CMS 实际配置填写。
  驱动负责选择入口和发现租户节点。一个任务连接一个目标数据库。
- `schema-name` 和 `table-name` 使用 Java 正则整串匹配。例如 `public` 配合
  `orders|order_items` 捕获同一 schema 下的两张表。跨库请为各库分别部署任务和槽。
- `output.format=json` 的表结构为一列 STRING，事件含 `source.schema` 和
  `source.table`，适合结构不同的多张表。UPDATE/DELETE 的 `before` 仅含实际提供的旧列。
  若插件仅提供旧主键，其他旧列不会被补成 NULL。
- 默认 `output.format=row` 要求表结构匹配且 WAL 提供声明字段的完整前后镜像。
  缺失必要列时作业会报错。复制报文按 UTF-8 严格解码。
- 日志中的 SQL 字面量会在 JSON 解码后还原一次，例如 `'O''Brien'` 输出为
  `O'Brien`。已下发的历史错误值需单独对账。JDBC 全量字段保留原值。

### DataStream 示例

通过 [examples/hcs.example.properties](examples/hcs.example.properties) 的私有副本配置
内置 `HcsSmokeJob`。运行示例会读取并打印业务变更，完成 checkpoint 后会推进槽位点。
请使用专用测试槽。将 `JAR` 指向下载的附件或本地构建的文件。

```bash
flink run -c com.ververica.cdc.connectors.gaussdb.examples.HcsSmokeJob \
  "$JAR" /secure/path/hcs.properties
```

自定义 DataStream 作业可使用以下入口。传入与示例配置相同的 `Map<String, String> options`，
启用 checkpoint 并保持算子 UID 稳定。

```java
GaussDBConfig config = new GaussDBConfig(options);
env.addSource(new GaussDBSource<>(config, new JsonDebeziumDeserializationSchema()))
    .uid("gaussdb-hcs-cdc23").setParallelism(1).print();
```

## 全量与增量衔接

**首次全量默认关闭。** 目标实例在 LOW 提交后能否从扫描节点读到全部更早的提交，
仍需独立确认。没有完成标记的 `initial` 作业会在连接和建槽前拒绝启动。
仅在隔离实验中，按 [examples/hcs-initial.sql](examples/hcs-initial.sql) 的注释显式设置
`scan.snapshot.allow-unverified-consistency=true`。该选项不会建立数据库读屏障。

1. 使用带整数或 UUID 主键的永久普通表，可用复合主键。无主键、分区、继承、临时和
   unlogged 表不在首次全量支持范围内。暂停 DDL 和 TRUNCATE。确保增量能提供新行全部
   业务列和更新、删除前的主键。
2. 在同一目标库准备专用信号表。采集账号需要业务表和元数据的读取权限，以及信号表的
   SELECT、INSERT、DELETE 权限。信号表应仅有下列一列，不应设置触发器或复用为业务表。

```sql
CREATE SCHEMA cdc_meta;
CREATE TABLE cdc_meta.flink_snapshot_signal (signal_id VARCHAR(64) PRIMARY KEY);
```

3. 配置 `scan.snapshot.signal-table=cdc_meta.flink_snapshot_signal`。首次 `initial`
   可按 `scan.slot.create` 创建缺失槽。若由管理员预建，设为 `false`。从已完成的
   checkpoint 恢复不会补建丢失的槽。
4. 连接器先启动复制流、写入并观察 LOW，再用 JDBC 扫描。观察到 HIGH 提交后按主键合并
   区间内的 WAL，分批输出 `op=r` 的全量行，随后继续输出 HIGH 之后的增量。
   信号表不参与业务输出。默认合并状态使用本地磁盘，预留磁盘和 WAL 保留空间。
5. 全量中断且缺少全量完成 checkpoint 时需要重扫，临时文件无法用于恢复。完成后从包含
   完成标记和相同表范围的 checkpoint 继续读取增量。分批输出不提供分块 checkpoint。

## 位点与故障恢复

`gaussdb_position` 保存完整的 `CSN,WAL-ID,LSN`。连接器按完整提交事务输出，
仅在 Flink checkpoint 完成后确认位点。周期性复制状态反馈不会推进 applied/flushed。
仅凭槽的 restart 位置无法推断恢复耗时，请为日志回放预留时间并验证下游事务语义。

恢复时保持原租户、目标库、槽、表范围和算子 UID。不要删除槽、跳过坏记录或将普通
单段 LSN 拼成三段位点。首次无状态启动无法替代 checkpoint 恢复。若遇到字段转换失败，
根据 `phase`、`position`、`image`、`column` 和 `oid` 排查原始报文。
原槽已丢失时，需先核实日志覆盖范围和下游状态，再决定如何建立可信基线。

## 配置项

| 参数 | 默认值 | 说明 |
| --- | --- | --- |
| `hcs.cms-endpoints` | 必填 | CMS `host:port` 列表 |
| `database` / `username` / `password` | 必填 | 目标租户中的数据库与账号 |
| `hcs.tenant-name` / `hcs.tenant-password` | 必填 | 租户认证信息，与数据库密码分开 |
| `slot.name` | 必填 | 专用复制槽，增量模式须预建 |
| `table-name` | 必填 | 表名正则 |
| `schema-name` | `public` | Schema 正则 |
| `sslmode` | `require` | 507 JDBC SSL 模式 |
| `scan.startup.mode` | `incremental` | `incremental` 或实验性 `initial` |
| `scan.snapshot.signal-table` | 无 | initial 必填，专用 `schema.table`，连接器在此写入并清理 LOW/HIGH 信号 |
| `scan.snapshot.allow-unverified-consistency` | `false` | 仅隔离实验允许设 true，不提供一致性保证。首次 initial 默认在连接和建槽前失败 |
| `scan.slot.create` | `true` | 仅 initial 首次启动可创建缺失的槽，恢复时缺槽始终失败 |
| `scan.snapshot.storage` | `disk` | `disk` 落盘合并或 `memory` 内存合并，均先合并再输出 |
| `scan.snapshot.spill-dir` | `java.io.tmpdir` | 已存在且可写的临时文件父目录，各 TaskManager 须配置本地路径 |
| `scan.snapshot.disk.cache.mb` | `16` | MVStore 读缓存目标 MiB，不是 JVM/RSS 上限 |
| `scan.snapshot.disk.write-buffer.bytes` | `1048576` | 落盘合并提交的编码字节目标，同时最多每 1000 次修改提交，不是 Flink checkpoint |
| `scan.snapshot.disk.max.row.bytes` | `16777216` | 单行估算/编码大小上限，超限失败 |
| `scan.snapshot.disk.max.bytes` | `10737418240` | 临时合并存储逻辑数据/物理文件配额，默认 10 GiB，提交后检查物理大小，可能短暂超出 |
| `scan.snapshot.max.rows` | `100000` | 仅 memory 模式的全量行数上限 |
| `scan.snapshot.max.bytes` | `67108864` | 仅 memory 模式的估算字节上限，并非 JVM 总内存上限 |
| `scan.snapshot.fetch.size` | `1000` | JDBC 扫描游标 fetch 大小，并非断点分块大小 |
| `scan.snapshot.batch.rows` | `1000` | 合并完成后的全量输出批次行数上限 |
| `scan.snapshot.batch.bytes` | `1048576` | 全量输出每批估算字节目标，单个大行独占一批 |
| `scan.snapshot.timeout.seconds` | `300` | 全量与 LOW/HIGH 边界等待时限，同时作为单条扫描 SQL 超时 |
| `output.format` | `row` | `row` 或 `json` |
| `server-time-zone` | `UTC` | 官方行反序列化器使用的时区 |
| `connect.timeout.seconds` | `15` | JDBC 单次连接超时，不是多入口总超时 |
| `poll.interval.ms` | `100` | 无变更时轮询间隔 |
| `replication.status.interval.ms` | `1000` | 独立复制状态反馈间隔，扫描/输出暂停 WAL 读取时仍运行，不推进 applied/flushed，须小于目标有效发送超时并留余量 |
| `batch.size` | `1000` | 读取目标批量，不会拆开尚未提交的事务 |

## 源码构建

可直接使用上述发布包。自行构建时，从有权使用的 GaussDB 产品介质取得配套
`gaussdbjdbc.jar`，将其安装到本机 Maven 仓库。该驱动的验证 SHA-256 为
`68391de275ff60c4a747d6e0d39df1259439d8fde8bf2c4d2b087790cb6896c2`。

```bash
mvn install:install-file -Dfile=/path/to/gaussdbjdbc.jar \
  -DgroupId=com.huaweicloud.gaussdb -DartifactId=gaussdbjdbc \
  -Dversion=507.0.0.b071-cloudnative-jdk8 -Dpackaging=jar -DgeneratePom=true

# 在本模块目录执行，默认构建 Flink 1.16.3
mvn -Pflink-1.16 clean verify
scripts/verify-matrix.sh
```

也可以在仓库根目录单独选择本模块。默认构建仍保留原有 JDBC 和 CDC 模块。

```bash
mvn -Dtransparent-multi-write=true -Pflink-1.16 \
  -pl flink-connector-gaussdb-cdc-2.3-transparent-multi-write clean verify
```

部署时只选 `target/` 中的 `-fat.jar` 或 `-thin.jar`。`-all.jar` 是兼容旧脚本的 Fat 别名。
普通无后缀 JAR 不含完整运行依赖。

本模块基于 [GaussDB CDC 2.3 适配代码 c781d34](https://github.com/jarrenL/gaussdb-flink-cdc-2.3/tree/c781d34838796fdb160d3e1d434f98eff88399ec)，使用 Apache-2.0 许可。
本次发布保留已验证的 JAR 字节，仅调整附件名。其内嵌 Maven 坐标沿用原工程。
本目录源码构建使用生态仓的 Maven 坐标，重新构建的文件校验值会不同。
第三方组件许可和声明见包内的 `META-INF/LICENSE` 和 NOTICE 文件。
