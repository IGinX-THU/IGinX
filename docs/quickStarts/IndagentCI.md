# Indagent PR 栈的测试分工

PR #694–#702 按顺序累积实现。只有本仓库中这组 PR 的前八个、且 PR 编号与源分支精确匹配时，使用专项计划；#702、其它 PR 和后续普通开发仍使用完整回归。测试计划与 `security-patch-stage.json` 不一致时直接失败。

PR 测试及 CodeQL 保持 `opened`、`reopened` 触发，不添加 `synchronize`。lint 保持原有触发方式。推送新提交后，应主动重新触发对应 PR 的测试；旧 SHA 的绿色不代表新提交通过。重新运行旧 workflow run 仍测试旧 SHA，不能代替新提交的验证。

## 每个阶段的必跑检查

前八个 PR 都编译并打包完整 Maven reactor（包括测试源码），保留原有三平台单元测试，在 Linux、Windows 执行下表完整回归类。PR #695 起还按原有平台矩阵执行**该阶段累计的全部安全专项**：常规分组在 Linux、Windows 执行，etcd 专组及原 Jupiter 对照在 Linux 执行。保留已有 SQL/RPC 身份矩阵、真实协议与多节点断言，不只跑最后新增的测试类。#700、#701 的原有业务回归分别使用 ZooKeeper、etcd。

|     PR      |                    本阶段主要验证目标                    |                                      对应专项与相关原有回归                                      |
|-------------|-------------------------------------------------|---------------------------------------------------------------------------------------|
| #694 / PR 0 | 恢复用户测试发现，传播并发 SQL 线程失败，防止超过线程池容量时死锁             | `SQLExecutorTest`、`UserManagementIT`、`SQLSessionIT`                                   |
| #695 / PR 1 | 配置、会话、SQL/RPC 权限、查询及上传归属、管理操作                   | 入口专项、跨节点会话拒绝；`UserManagementIT`、`SQLSessionIT`、`SQLSessionPoolIT`、`LegacyBehaviorIT`  |
| #696 / PR 2 | 身份变更撤销、账户重建、会话资源释放、独立副本上下文                      | 累计专项及三节点撤销；`UserManagementIT`、`SQLSessionPoolIT`、`SessionV2IT`                        |
| #697 / PR 3 | 保留路径、通配读写删除、Transform/Compaction 内部权限与并发修复      | 累计专项及路径拒绝后读回；`SQLSessionIT`、`TagIT`、`CompactionIT`、`TransformIT`                      |
| #698 / PR 4 | REST/MQTT 调用者身份、401/403、撤销、旧模式兼容                | 累计专项及 REST/MQTT 真协议；`RestIT`、`RestAnnotationIT`、`UserManagementIT`、`LegacyBehaviorIT` |
| #699 / PR 5 | ZooKeeper ACL、锁父节点、迁移回退、成员离开竞态                  | 累计专项及原 `IMetaManagerTest` Jupiter；`UserManagementIT`、`SQLSessionPoolIT`、`SessionV2IT` |
| #700 / PR 6 | etcd 凭据、前缀权限、迁移、watch 撤销                        | 累计专项及 etcd 专组；两个元数据后端上的 `UserManagementIT`、`SQLSessionPoolIT`、`SessionV2IT`           |
| #701 / PR 7 | FileSystem 四个 RPC 的 HMAC、optional/required 滚动模式 | 累计专项及原 FileSystem Jupiter 对照；两个元数据后端上的 `NewSessionIT`、`SQLSessionIT`、`CompactionIT`   |
| #702 / PR 8 | 最终组合版本、配置副本数、存量元数据、存储不足和故障读                     | 原默认完整矩阵、全部累计安全专项、基线反例、原 Jupiter 对照、安全模式的原单机及集群套件                                      |

相关业务回归不改写默认 `test-list`，直接逐类执行原测试。执行前由 `JUnitDiscoveryTest` 使用 JUnit 4 的原生发现机制读取已编译的测试类，生成 `junit-discovery.tsv`（包括继承方法和显式忽略），不解析 Java 源码，也不执行目标测试的初始化或测试方法。发现使用现有 Surefire 测试类路径，独立限时 180 秒；失败、超时、清单缺失或为空均不能继续放行。自定义 Runner、类级忽略和没有可运行方法的类会明确失败，须先完善对应的报告核对规则。

执行每个回归类前删除该类旧 XML；执行后逐方法核对 JUnit 清单。缺报告、缺方法、重复项、未知方法、失败、错误和未经登记的跳过均使作业失败。仅允许 `RestIT.pathValidTest` 和 `TransformIT` 的两个既有定时任务测试使用原有 `@Ignore`；新增忽略必须显式更新并审核登记。原有静态忽略会单独记入证据，不计作通过。发现器自测覆盖继承、忽略、非法测试类、报告清单，以及含 5,000 次注解形似文本的合法 Java 字符串，确保发现不会重新引入源码正则回溯。

从 #696 起，三平台单元测试还独立运行 `ConstantTaskSchedulingTest` 的五项回归，覆盖常量任务的规划、叶节点提交、连续算子、双分支和动态重建后的后续任务。常量任务在整个依赖图连接完毕后才提交，避免工作线程提前完成导致后续任务永久等待；该检查与原有单元测试都必须通过。

## 最终交付的完整回归

# 702 保留原默认工作流的全部作业及矩阵参数，包括各操作系统、数据库、优化器开关、DB-CE、集群、重启、远程、assembly、free-thread、TPC-H，以及两项 Dameng 无建库权限测试。没有通过删减共享工作流、默认测试列表或业务断言来减少检查数。此前提到的 440 是 GitHub check-run 的历史数量，包含 lint/CodeQL 等，并不是 JUnit 用例数量；新增计划和汇总检查也会改变这一数量。

关闭优化器的矩阵仍运行完整默认列表。`OptimizerIT` 的既有初始化会通过 JUnit assumption 跳过不适用的优化器用例；报告检查仅在 `confWriter` 明确记录 `Close-Optimizer=true` 时，允许该类原有 12 个方法全部跳过，并逐一核对方法名和记录。缺报告、缺方法、额外方法、错误或失败仍然拒绝；开启优化器的矩阵继续要求实际执行。这些条件跳过单独报告，不计作通过的测试方法。

UDF 启动检查在启动新进程前同步清空日志，等待当前进程的完整就绪标记，默认最多 30 秒。超时输出日志并明确失败，避免后台进程尚未创建日志时提前退出，或重启时误用旧日志。启动脚本自测覆盖延迟写日志、超时、旧标记和就绪后的多行日志。

定时 Transform 的结果回归使用既有 `starts` / `ends` 语法限定三个触发时间，等待 `JOB_FINISHED` 后逐行核对恰好三份预期结果，并拒绝不完整的末行。单轮耗时超过调度间隔时，下一轮可以紧接着开始，因此不再把客户端轮询到的短暂 `JOB_IDLE` 当作某一特定轮次的屏障；临时表清理、状态重置和输出内容的断言仍保留。

测试开始前与最终汇总时，#702 都获取前八个远程分支的最新提交，并逐个检查它们是否是待测 PR 头提交的祖先。缺少任一最新提交即失败，不允许用尚未同步的版本作为最终交付。同步 PR 栈时必须同时检查累积文件内容，不能只建立形式上的 Git 父子关系。

`analyze-required-test-check` 按本次计划检查必跑作业。完整计划中任何默认回归被跳过都不能通过；专项计划只允许显式未选中的完整矩阵跳过。安全工作流还独立检查每个阶段必需的作业，并核对阶段清单中每个测试类都存在于执行组中。报告、运行计划、原有忽略项和前置分支 SHA 以 Actions artifact 保存。

## 验收口径

前八个 PR 通过意味着其编译、专项和相关回归通过，不能称为各自全量通过。最终交付需 #702 **最新提交**的完整计划及原有 lint/CodeQL 全部通过，且测试结束后没有尚未同步的前置分支修改。工作流已配置不等于测试已经通过。

完整回归保留当前实现的全部测试，但不会自动补齐设计审计中尚未实现的细项。已有审计指出的逐项补丁前负向对照、etcd 安全模式完整 IGT-33、三节点在途原调用取消等缺口仍需按设计另行验收。FileSystem 原 Jupiter 对照的绿色表示与基线一致；历史上的 3 个失败和 1 个错误仍须明确披露，不能解释为 43 个方法全部通过。
