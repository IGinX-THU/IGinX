# RESTful 会话接口

[English](RestSession-EnglishVersion.md)

`/api/v1/datapoints` 系列接口之外，RESTful 服务还提供 Java `Session` 的其余能力。

## 约定

- **认证**：以下接口始终要求 HTTP Basic 认证，不论是否启用[安全模式](SecurityMode.md)；账户和口令与 `Session` 相同。HTTP 不加密口令，跨主机访问时请在前面部署 TLS 代理。原有的 `datapoints`、`annotations`、`metric` 接口行为不变。
- **会话**：每个请求对应一个会话，请求结束时关闭。
- **响应**：成功为 `200` 和 JSON 对象；部分成功时含 `warning`。失败为 `{"error": "原因"}`，状态码 `400`（请求或语句有误、执行失败）、`403`（无权限）、`404`（任务不存在）、`500`（服务端异常，也包括 CSV 内容与语句不符）、`503`（负载过高）。认证失败为 `401`。
- **数值**：`BINARY` 按 UTF-8 字符串读写；`NaN`、`Infinity`、`-Infinity` 用字符串表示；任务和会话的 ID 超过 2^53，因此以字符串返回；`key` 是 64 位整数，请使用不丢失精度的 JSON 解析器。

## 接口一览

|            接口（前缀 `/api/v1`）            |                            Session 方法                            |  所需权限   |
|----------------------------------------|------------------------------------------------------------------|---------|
| `POST /sql`                            | `executeSql`                                                     | 由语句决定   |
| `POST /sql/stream`                     | `executeQuery`                                                   | 由语句决定   |
| `GET /columns`                         | `showColumns`                                                    | Read    |
| `POST /columns/delete`                 | `deleteColumns`                                                  | Write   |
| `POST /records`                        | `insert[NonAligned]RowRecords`、`insert[NonAligned]ColumnRecords` | Write   |
| `POST /query/last`                     | `queryLast`                                                      | Read    |
| `POST /query/curve-match`              | `curveMatch`                                                     | Read    |
| `POST /load/csv?statement=...`         | `uploadFileChunk`、`executeLoadCSV`                               | Write   |
| `GET /cluster`                         | `getClusterInfo`                                                 | Cluster |
| `GET /cluster/replica-num`             | `getReplicaNum`                                                  | Read    |
| `POST /cluster/storage-engines`        | `addStorageEngine(s)`                                            | Cluster |
| `POST /cluster/storage-engines/remove` | `removeStorageEngine`                                            | Cluster |
| `POST /users`                          | `addUser`                                                        | Admin   |
| `PUT /users/{username}`                | `updateUser`                                                     | Admin   |
| `DELETE /users/{username}`             | `deleteUser`                                                     | Admin   |
| `POST /functions?statement=...`        | `executeRegisterTask`                                            | Admin   |
| `POST /transform/jobs`                 | `commitTransformJob`                                             | Admin   |
| `GET /transform/jobs[?state=...]`      | `showEligibleJob`                                                | Read    |
| `GET /transform/jobs/{jobId}`          | `queryTransformJobStatus`                                        | Read    |
| `DELETE /transform/jobs/{jobId}`       | `cancelTransformJob`                                             | Admin   |

`queryData`、`aggregateQuery`、`downsampleQuery`、`deleteDataInColumns` 由原有的 `datapoints/query`、`datapoints/delete` 提供，也可以使用 `/sql`。

## SQL

```shell
$ curl -u root:root -d '{"statement": "SELECT s, d FROM a;"}' http://127.0.0.1:7888/api/v1/sql
{"type":"Query","columns":["key","a.s","a.d"],"types":["LONG","BINARY","DOUBLE"],"values":[[1,"one",1.5],[2,"two",null]]}
```

列带有标签时另有 `tags` 数组，与 `columns` 一一对应。其他语句按类型返回 `columns`、`replicaNum`、`pointsNum`、`functions`、`jobs`、`configs`、`rules`、`users` 等字段。

`LOAD DATA`、`COMMIT TRANSFORM JOB`、`INTO OUTFILE` 以及路径为相对路径的 `CREATE FUNCTION` 需要客户端读写本地文件，在这里返回 `400`，请使用下文的专用接口。

### 流式查询

结果较大时使用 `/sql/stream`。`fetchSize`（默认 1000）是服务端每批读取的行数：

```shell
$ curl -u root:root -d '{"statement": "SELECT s FROM a;", "fetchSize": 5000}' http://127.0.0.1:7888/api/v1/sql/stream
{"type":"Query","columns":["key","a.s"],"types":["LONG","BINARY"]}
[1,"one"]
[2,"two"]
{"rowCount":2}
```

响应是 NDJSON：首行为列信息，之后每行一条记录。读取中途出错时状态码已经发出，所以**请以最后一行为准**：`{"rowCount": n}` 表示结果完整，`{"error": ...}` 或两者都没有表示不完整。只有 `SELECT` 和 `SHOW COLUMNS` 会返回记录。

## 数据

写入记录。`layout` 为 `row`（默认，`values[i]` 对应 `keys[i]`）或 `column`（`values[i]` 对应 `paths[i]`）；`aligned` 默认为 `false`，为 `true` 时不允许空值；`tags`、`timePrecision` 可省略：

```json
{
  "paths": ["a.s", "a.d"],
  "dataTypes": ["BINARY", "DOUBLE"],
  "tags": [{"host": "h1"}, {}],
  "keys": [1, 2],
  "values": [["one", 1.5], ["two", null]],
  "timePrecision": "NS"
}
```

其他请求体：

```
POST /columns/delete       {"paths": ["a.*"], "tags": [{"host": ["h1"]}], "tagFilterType": "Precise"}
POST /query/last           {"paths": ["a.s"], "startKey": 0}
POST /query/curve-match    {"paths": ["a.d"], "startKey": 0, "endKey": 100, "curveQuery": [0, 5, 0], "curveUnit": 1}
```

导入 CSV 时，请求体为文件内容，语句中的文件路径仅作占位：

```shell
$ curl -u root:root --data-binary @data.csv --url-query 'statement=LOAD DATA FROM INFILE "data.csv" AS CSV INTO t(key, a, b);' http://127.0.0.1:7888/api/v1/load/csv
{"columns":["t.a","t.b"],"recordsNum":1000}
```

`--url-query` 需要 curl 7.87 以上；使用旧版本时请自行对语句做 URL 编码。

## 集群与用户

```
POST /cluster/storage-engines          {"storageEngines": [{"ip": "127.0.0.1", "port": 6667, "type": "iotdb12", "extraParams": {"username": "root", "password": "root"}}]}
POST /cluster/storage-engines/remove   {"storageEngines": [{"ip": "127.0.0.1", "port": 6667, "schemaPrefix": "", "dataPrefix": ""}], "forAllIginx": false}
POST /users                            {"username": "u", "password": "p", "auths": ["Read", "Write"]}
PUT  /users/u                          {"password": "p2", "auths": ["Read"]}
```

`PUT` 的两个字段至少提供一个，未提供的保持不变。

## 函数与 Transform 任务

注册函数时，请求体是包含 Python 文件或模块目录的 zip，语句中路径的最后一级须与 zip 内的顶层文件或目录同名：

```shell
$ zip udf.zip my_udf.py
$ curl -u root:root --data-binary @udf.zip --url-query 'statement=CREATE FUNCTION UDSF "f" FROM "MyUDF" IN "my_udf.py";' http://127.0.0.1:7888/api/v1/functions
```

提交任务的请求体与 `COMMIT TRANSFORM JOB` 的 YAML 文件结构相同，`exportFile` 是服务端路径：

```shell
$ curl -u root:root -d '{"taskList": [{"taskType": "sql", "sqlList": ["SELECT * FROM a;"]}], "exportType": "none"}' http://127.0.0.1:7888/api/v1/transform/jobs
{"jobId":"1234567890123456789"}
```

