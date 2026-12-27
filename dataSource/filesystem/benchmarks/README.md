# FileLsm 本地验收

## 如何复跑

在同一台空闲机器上准备三个独立源码目录，分别检出 main 的 `fad555117`、#675 的 `ea64876ce` 和本分支。使用 JDK 21 运行探针。探针依赖 JFR，放在 Maven 源码目录之外，不进入 JDK 8 发行包。

在各目录根下生成类路径。#675 的旧 Lombok 不能在 JDK 21 上编译，本次只在其临时副本内将 Lombok 从 1.18.20 调至 1.18.48，保留原有存储实现。当前实现也可以使用 JDK 8 编译。三个版本均使用自己的类路径。

```sh
mvn -B -ntp -P-format -pl dataSource/filesystem -am -DskipTests package dependency:build-classpath -Dmdep.outputFile=target/lab.classpath
```

在本分支根目录执行下列命令。输出目录必须是新目录。恢复测试在独立写入进程最后一次删除返回后直接终止 JVM，再由另一进程检查所有键和值。不要将已有数据库传给探针。

```sh
python dataSource/filesystem/benchmarks/compare.py --main ../main --original ../pr675 --current . --output target/forward --resources --recovery
python dataSource/filesystem/benchmarks/compare.py --main ../main --original ../pr675 --current . --output target/reverse --order reverse
```

## 在同一台机器上比较两种文件格式

按上面的 Maven 命令生成本分支类路径后，用 JDK 21 运行 `python dataSource/filesystem/benchmarks/smoke.py target/file-lsm-smoke`。输出目录应当为空。Windows、Linux 和 macOS 的 FileLsm 验收任务都会上传 `samples.csv` 和日志。

该探针比较 FileLsm 的 Parquet 和 Arrow 两种段格式，均使用同步模式。LegacyParquet 已从本分支移除，与它对照需要使用上面的独立源码目录。短顺写为 16 × 512 行，微批为 64 × 8 行，逆序和固定种子乱序为 64 × 512 行。每项在独立 JVM 中预热两轮，记录第三轮。逐行核对重开后的键和值，并校验 64 次点查及 3 次 COUNT。吞吐分母为插入耗时之和加关闭耗时，重开与首行分开计时。写入字节取自 JFR，留存为所有文件的逻辑长度之和，包含上一代。记录实际卷类型。共享运行器的单轮耗时仅用于排查回退，不设速度门槛。比较不同提交时，继续使用上面的独立源码目录和多轮测试。

## 跨合并阈值的持续写入

下方 16 批的原始对照表只适合短写入比较。验证后台合并时可以保留每批 512 行，改用 49 批（25,088 行）或 256 批（131,072 行），并分别运行正序和逆序。例如：

```sh
python dataSource/filesystem/benchmarks/compare.py --main ../main --original ../pr675 --current . --output target/long --rows 131072 --batches 256 --order forward
```

`flush.csv` 逐批记录前台插入耗时，并在每轮末批单列关闭写端的耗时（含等待后台合并）。查看第 17、33、49 批及整轮尾延迟，同时检查写入总字节、关闭耗时和重开后的全量数据校验。合并在后台异步执行，触发批次与实际发布批次可能不同。原始短测结果不能用于推断持续写入吞吐。

## 并发写入同一单元

`WriteModes` 用多个客户端写同一单元，比较不同的写入配置。参数依次为输出目录、批数、每批行数、客户端数、轮数，以及一个或多个配置，同一配置内的多个选项用逗号分隔。每轮重开后逐行核对。先按上面的命令生成类路径，再用 JDK 21 编译和运行，Linux 上把类路径分隔符 `;` 换成 `:`。

```sh
CP="target/modes;dataSource/filesystem/target/test-classes;dataSource/filesystem/target/classes;$(cat dataSource/filesystem/target/lab.classpath)"
javac -proc:none -encoding UTF-8 -cp "$CP" -d target/modes dataSource/filesystem/benchmarks/WriteModes.java
java --add-opens=java.base/java.nio=ALL-UNNAMED -cp "$CP" WriteModes target/modes-data 512 8 16 5 db.memtable.timeout=0s db.memtable.timeout=1s db.memtable.timeout=1s,db.wal.sync=NONE db.memtable.timeout=1s,db.wal.sync=ALWAYS
```

## 写入和读取

在 Windows 上使用 JDK 21，限制为 4 个处理器、堆 256–768 MiB、直接内存 512 MiB。当前版本使用 JDK 8 编译的类和测试类路径，含 Windows 同步写入改动。每轮交替改变五个版本和格式的运行次序。每项启动五个独立 JVM，每个执行两次预热和一次正式测量。原始轮次分别保留在 [顺序样本](forward.csv) 和 [逆序样本](reverse.csv)，pass 为 0 表示冷启动，1 为第二次预热，2 为正式测量。复跑时每个目录另有 JFR 文件和含逐次延迟的日志。

每个新单元同步插入 16 批各 512 行，键为 0 至 8191，单个 LONG 列为键的三倍。逆序按批次倒序，批内有序。用 JFR 的 FileWrite 事件统计单元目录从创建写端到关闭的全部写入，包括临时文件、清单和合并。每次重开写端后逐行比对，随后做 64 次确定性点查。写吞吐按 16 次 insert 调用耗时之和计算。百分位数按向上取整的秩取样，16 次写入的 P99 为本轮最大值。表内为五轮中位数，范围和最慢点查覆盖全部正式轮次。时间单位为毫秒，输出量单位为字节。

| 顺序 |       引擎        |   行/秒 |       行/秒范围 |    总写入量 | 写 P99 | 查 P95 | 查 P99 |  最慢点查 |    重开 |    首行 |
|----|-----------------|------:|------------:|--------:|------:|------:|------:|------:|------:|------:|
| 正  | main            | 30776 |  9326–39360 | 1262874 | 25.20 |  6.07 |  7.13 | 35.54 | 11.37 | 24.22 |
| 正  | #675 Parquet    | 25739 | 19757–58588 | 1254620 | 25.35 | 11.19 | 16.46 | 29.00 | 10.83 | 23.10 |
| 正  | FileLsm Parquet | 38658 | 25568–51010 |  175405 | 17.31 |  3.12 |  3.65 |  5.69 | 55.92 | 10.17 |
| 正  | #675 Arrow      | 37919 | 11777–54744 |  663985 | 20.47 |  4.67 |  5.83 | 38.03 |  7.50 | 13.01 |
| 正  | FileLsm Arrow   | 40687 | 26348–57308 |  181725 | 44.17 |  3.81 |  4.09 | 20.77 | 40.33 |  4.05 |
| 逆  | main            | 19354 | 13901–30476 | 1262869 | 36.04 |  6.34 |  6.69 | 37.35 | 11.47 | 27.37 |
| 逆  | #675 Parquet    | 27179 | 17402–41422 | 1254620 | 24.23 | 16.81 | 18.94 | 46.48 | 18.93 | 32.32 |
| 逆  | FileLsm Parquet | 48179 | 29997–52873 |  175473 | 14.21 |  2.79 |  3.18 |  7.14 | 43.48 |  7.71 |
| 逆  | #675 Arrow      | 30149 | 22002–43236 |  664489 | 26.32 |  5.51 |  6.59 | 15.14 |  8.96 | 19.96 |
| 逆  | FileLsm Arrow   | 51866 | 38961–62168 |  181871 | 12.77 |  3.32 |  4.06 |  8.92 | 44.04 |  5.14 |

默认 Parquet 在这两项负载的吞吐超过 main 的 95%，写 P99、查询 P95 和 P99 均低于 main 的 110%。两种格式的累计写入量分别比 #675 降低约 86% 和 73%。两种格式的重开时间较长，包含清单和段校验。Arrow 顺序写入的 P99 高于 #675。样本轮间波动较大，结果只描述这台机器上的负载。同步应答语义按各自引擎实现，不能据此推断三者断电持久性相同。

## 流式读取和故障恢复

每组固定 16 批输入，堆和直接内存上限各 256 MiB。逐行校验并每 1024 行取一次内存样本，验证全表 COUNT，再做 20 次线程中断和关闭。GC 后的堆值在只读管理器仍打开时取样。句柄数由 Windows 在进程运行期间每 25 毫秒采集，包含 JVM 本身。以下是独立的资源检查，未计入上表的时间对照。

|   格式    |      行数 |  首行 ms | 峰值堆 MiB | 直接内存峰值 MiB | GC ms | 峰值句柄 | 取消后堆 MiB |
|---------|--------:|-------:|--------:|-----------:|------:|-----:|---------:|
| Parquet |  100000 | 428.67 |   67.98 |       0.06 |     0 |  524 |    11.15 |
| Parquet | 1000000 | 447.67 |  175.12 |       0.15 |    18 |  524 |    11.05 |
| Arrow   |  100000 | 155.04 |   45.33 |       4.06 |     0 |  525 |    11.38 |
| Arrow   | 1000000 |  79.99 |  162.35 |       4.06 |     8 |  524 |    11.41 |

随机键、六列，分 20 条语句删除 5000 个键，并发点查与全扫。1 万个键按 228 批写入，10 万个键按 16 批写入。写入批数包含合并前的批次，不能等同于同时存在的文件数。每组删除记录增加 600036 字节。新进程分别逐行核对 5000 和 95000 个幸存键。

|   格式    |   初始键数 | 删除耗时 ms | 最慢删除 ms | 点查 P99 ms | 重开与恢复 ms |
|---------|-------:|--------:|--------:|----------:|---------:|
| Parquet |  10000 |    2336 |     254 |       169 |     2177 |
| Arrow   |  10000 |    2118 |     539 |       385 |     2041 |
| Parquet | 100000 |    3025 |     674 |       693 |     2176 |
| Arrow   | 100000 |    2947 |     590 |       298 |     1907 |

发行包由 JDK 8 执行 `mvn -B -ntp -P-format clean package -DskipTests -P release` 构建。解压 server 归档后，用 `-Diginx.release.root=<解压根目录>` 运行 `FileLsmDistributionIT`。该用例从归档内加载库和驱动，分别测试只安装 filesystem 驱动和安装全部驱动时的启动、写入、查询与重启读取。
