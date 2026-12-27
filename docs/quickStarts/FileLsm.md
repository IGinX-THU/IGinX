# 使用 FileLsm 读写和挂载文件

## 新建可写库

在 `conf/config.properties` 中为新库指定一个独立的空目录。省略 `data.struct` 时，新库默认使用 FileLsm 和 Parquet。发行模板显式选择 FileLsm，将内存表超时设为 1 秒，并开启不刷盘的写前日志。下面的配置在每次写入时同步提交。

```properties
storageEngineList=127.0.0.1#6668#filesystem#iginx_port=6888#has_data=false#is_read_only=false#dir=data-lsm#data.struct=FileLsm#data.config.db.storage.fileFormat=PARQUET#data.config.db.memtable.capacity=100MiB#data.config.db.memtable.timeout=0s
```

- `fileFormat` 默认为 `PARQUET`，也可以在建库时选择 `ARROW`。现有单元的格式写在清单中，不能就地更换。
- `capacity` 默认为 100 MiB。将 `timeout` 设为正值（例如 `1s`）会启用内存缓冲，达到容量或定时检查点时刷盘。此时已应答的数据在提交前仍可能因进程崩溃而丢失，除非开启写前日志。关闭写端会等待刷盘，失败时应处理错误并重试。
- `timeout` 为 `0s` 时，每次写入在返回前都已提交。同一单元上并发到达的写入共用一次提交，客户端越多，每次写入分摊的落盘开销越小。单个客户端逐条写入时没有合并对象，小批量写入请尽量攒成大批。
- LegacyParquet 已移除，`data.struct=LegacyParquet` 和 `dummy.struct=LegacyParquet` 会在初始化时报错。已有的 LegacyParquet 库需用仍包含该结构的版本读取，本版本不提供迁移工具。旧的 `data.config.write.buffer.size` 和 `data.config.write.buffer.timeout` 也随之失效，请改用 `data.config.db.memtable.capacity` 和 `data.config.db.memtable.timeout`。
- 每个 `iginx_*` 单元只允许一个写入器。提交通过原子替换 `MANIFEST` 完成，请使用支持原子重命名的本地文件系统。保留 `LAYOUT`、当前及上一个清单和对应的数据与删除记录。不要手工改名单元或复制单个数据文件来恢复库。
- 写端以独占方式创建不可变段和删除记录。只有清单发布后这些文件才可见。意外退出后，下次持有写锁的首次修改会在有限范围内检查未发布的文件。只读挂载不做清理。重开仍逐文件检查当前代的长度和校验和。
- 关闭时会刷完待提交的写入并等候已启动的合并。后续合并受输入大小和轮数限制，因此关闭后可能仍有多个段。不要将文件数量当作提交是否成功的标志。
- 新写入的 Parquet 段使用 V2 数据页，压缩方式仍为 UNCOMPRESSED。旧段可以和新段共存，无需转换。一个表目录可以容纳多个提交，请以清单中的路径为准。
- 对没有缓冲数据、删除记录或筛选条件，且各段键范围互不重叠的查询，COUNT 直接累加清单中各列的非空值数。其他情况先合并可见数据再计数。

## 写前日志

启用内存缓冲（`timeout` 为正值）时，可以用 `data.config.db.wal.sync` 记录写前日志，使已应答但尚未刷盘的写入在崩溃后得以恢复。

| 取值 | 写入返回之前 | 进程崩溃 | 断电或系统崩溃 |
| --- | --- | --- | --- |
| `OFF`（省略时） | 只写入内存 | 丢失未刷盘的写入 | 丢失未刷盘的写入 |
| `NONE`（发行模板） | 日志已交给操作系统 | 不丢失 | 可能丢失未刷盘的写入 |
| `INTERVAL` | 同 `NONE`，另按 `data.config.db.wal.interval` 定时刷盘，默认 `1s` | 不丢失 | 最多丢失约一个间隔 |
| `ALWAYS` | 日志已刷盘，并发写入共用一次刷盘 | 不丢失 | 不丢失 |

- `timeout` 为 `0s` 时每次写入都直接提交，该选项不起作用。内存表超时不超过日志间隔时，`INTERVAL` 与 `NONE` 相差不大，因为内存表刷盘已经足够频繁。
- 日志为单元目录下的 `wal*.log`，内存表刷盘后重新开始，正常关闭后删除。大小受 `capacity` 和 `timeout` 限制。它是单元的一部分，请勿单独删除，复制或备份单元时一并带上。
- 崩溃后以写入方式打开该单元时自动回放，并一次提交全部恢复的数据。即使已改为 `OFF`，遗留的日志也会回放。只读挂载不回放，发现遗留日志时只告警，请先以写入方式打开一次。
- 日志末尾未写完的记录属于未应答的写入，会被忽略。如果已刷盘的部分损坏，打开会失败并给出文件和位置，不会静默丢弃数据。如果损坏的部分从未确认刷盘，则恢复到损坏处之前，并将原文件保留为 `*.damaged`。
- 删除命中内存中的数据时会同时刷盘，因此不记入日志。
- 不识别日志的旧版本会忽略这些文件。回退版本之前请先正常关闭。

## 只读挂载已有库

先关闭源库写入器，或先做一致的目录快照。挂载根目录应直接包含一个或多个 `iginx_*` 单元。

```properties
storageEngineList=127.0.0.1#6668#filesystem#iginx_port=6888#has_data=true#is_read_only=true#dummy_dir=archive#dummy.struct=FileLsm
```

`dummy.struct=FileLsm` 按单元校验清单和文件，支持同一根目录下的 Parquet、Arrow 混合单元。每次查询开始时检查已提交版本，已开始的查询保留原快照。任一单元损坏时整库挂载失败。跨进程复制请使用静态快照，避免源端合并回收仍在读取的段。LegacyParquet 写出的旧库不能用本版本挂载。

挂载时登记的列范围保持不变。新快照为已登记的列追加了键时，即使键超出初始范围，后续查询也能读到它，查询中的 `WHERE key` 条件仍然生效。要访问登记范围之外的新列，请重新挂载。

`dir` 和 `dummy_dir` 必须符合文件权限规则，不能使用文件系统根目录或包含独立的 `..` 路径段。参数校验不会创建目录。只读库的 `dummy_dir` 必须已存在，可写库的 `dir` 可由存储服务在初始化时创建。修改已挂载的历史只读引擎时，可通过 `SHOW CLUSTER INFO` 查询 ID。仅 `has_data=true` 且 `is_read_only=true` 的引擎可以执行 `ALTER STORAGEENGINE`。请在提供该挂载服务的 IGinX 节点上执行。

```sql
ALTER STORAGEENGINE 1 OPTIONS (dummy_dir 'reports', dummy.struct 'FileTree');
ALTER STORAGEENGINE 1 OPTIONS (dummy.config.unreadable 'SKIP');
```

`ip`、`port`、`data_prefix`、`schema_prefix`、`has_data`、`is_read_only` 和 `engine` 不可修改。其他 OPTIONS 可以新增或修改，并按完整配置重新校验。目录与权限、结构及其适用参数、`iginx_port` 所属节点仍须有效。更改 `dummy_dir` 时，使用默认前缀的挂载会重新推导前缀，可同时指定 `embedded_prefix`。校验成功后会在同一个 ID 下自动重载，已经启动的读取保留原视图。校验失败则继续使用原配置。

## 读取外部目录

```properties
storageEngineList=127.0.0.1#6668#filesystem#iginx_port=6888#has_data=true#is_read_only=true#dummy_dir=reports#dummy.struct=FileTree#dummy.config.formats.CSV.inferSchema=true#dummy.config.formats.RawChunk.pageSize=1048576
```

省略 `dummy.struct` 与显式选择 `FileTree` 的读取方式相同。原来的 `LegacyFilesystem` 配置请删除该项或改为 `FileTree`。如同时指定写入目录 `dir`，两个目录不能相同或互相包含。

|          文件          |                             列和 Key                              |                                                                 常用选项                                                                  |
|----------------------|-----------------------------------------------------------------|---------------------------------------------------------------------------------------------------------------------------------------|
| CSV、TSV              | 行号从 0 开始。未声明表头类型且未启用推断时，列为 BINARY                               | `dummy.config.formats.CSV.charset=GBK` 可读 GBK。默认 UTF-8 并去除 BOM。表头可写 `id:long`、`price:double`。使用 `parseTypeFromHeader=false` 可关闭表头类型解析 |
| Parquet              | 以文件行号作为 Key，名为 `key` 的普通列也可查询。INT96 转为纳秒，DATE 和 TIMESTAMP 保留物理值 | DECIMAL 精度不超过 15 时为 DOUBLE，更高精度保留十进制文本字节。定长字节原样返回                                                                                     |
| Arrow、IPC、Feather V2 | 支持文件与流，默认使用跨批次连续行号                                              | `dummy.config.formats.Arrow.keyColumn=id` 可以指定有序整数键。支持未压缩、LZ4 帧和 ZSTD                                                                 |
| 其他文件                 | BINARY 列按字节偏移分块，缺省每块 1 MiB                                      | `dummy.config.formats.RawChunk.pageSize=8` 时，查询 `key >= 8 AND key < 24` 最多返回偏移 8 和 16 的两块                                             |

创建和变更 FileTree 挂载时，会校验已配置的格式名称和选项，即使目录暂时没有对应格式的文件。格式名称区分大小写。RawChunk 的 pageSize 应为 1 至 2,147,483,647 字节，CSV 的 sampleSize 应为正数。字符集、分隔符和日期格式必须有效。无效选项会使整条变更失败，原挂载继续可用。文件内容、表头和键列是否匹配仍在读取时检查。

默认跳过嵌套列并记录告警，可用 `dummy.config.formats.Parquet.nested=FAIL` 或 `dummy.config.formats.Arrow.nested=FAIL` 严格检查。默认遇到不可读文件时查询失败。允许部分结果时可设置 `dummy.config.unreadable=SKIP`，并查看日志了解跳过了哪些文件。

根目录名和文件名中的点默认转义为 `\.`，可用 `dummy.config.dot=_` 更换。隐藏文件和越出根目录的链接不会列出。空目录可在列清单中看到，放入文件后改为显示文件列。`dummy.config.boundary_level=0` 使用整个前缀，设为 1 时按注册时子项的范围确定边界，之后超出范围的新增子项需重新挂载。

外部目录中的 `iginx_*` 子目录带有 FileLsm 布局或清单标记时，读取器检查权限、布局与当前清单，按逻辑列匹配查询。只查询旁边的普通文件时无需校验这些单元的数据段。清单内容有变化时重新解析，命中单元后再校验数据文件。标记存在但清单无效时按 `dummy.config.unreadable` 报错或跳过该单元，避免把内部段文件当成普通文件暴露。

## 验证历史数据

扩容测试可将 `IGINX_FS_HISTORY_FORMAT` 设为 `DEFAULT`、`PARQUET`、`ARROW` 或 `MIXED`。数据生成和节点启动要使用同一个值。单元测试 `FileSystemHistoryLayoutTest` 会分别检查各场景实际生成的文件类型和两次挂载的查询结果。外部格式样本及生成脚本位于 `dataSource/filesystem/src/test/resources/filelsm`。
