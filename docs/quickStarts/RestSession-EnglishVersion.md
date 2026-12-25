# RESTful Session Interface

[中文](RestSession.md)

Besides the `/api/v1/datapoints` endpoints, the RESTful service offers the remaining operations of the Java `Session`.

## Conventions

- **Authentication**: the endpoints below always require HTTP Basic credentials, with or without [security mode](SecurityMode-EnglishVersion.md). Accounts are the same as for a `Session`. HTTP does not encrypt the password, so put a TLS proxy in front when crossing hosts. The existing `datapoints`, `annotations` and `metric` endpoints behave as before.
- **Sessions**: every request has a session of its own, which is closed when the request ends.
- **Responses**: a success is `200` with a JSON object, containing `warning` if it is only partial. A failure is `{"error": "reason"}` with `400` (invalid request or statement, failed execution), `403` (no permission), `404` (no such job), `500` (server error, including a CSV file that does not match its statement) or `503` (overloaded). Failed authentication is `401`.
- **Values**: `BINARY` is read and written as a UTF-8 string; `NaN`, `Infinity` and `-Infinity` are strings; ids of jobs and sessions exceed 2^53 and are returned as strings; a `key` is a 64-bit integer, so use a JSON parser that preserves it.

## Endpoints

|      Endpoint (prefix `/api/v1`)       |                          Session method                           |     Permission     |
|----------------------------------------|-------------------------------------------------------------------|--------------------|
| `POST /sql`                            | `executeSql`                                                      | depends on the SQL |
| `POST /sql/stream`                     | `executeQuery`                                                    | depends on the SQL |
| `GET /columns`                         | `showColumns`                                                     | Read               |
| `POST /columns/delete`                 | `deleteColumns`                                                   | Write              |
| `POST /records`                        | `insert[NonAligned]RowRecords`, `insert[NonAligned]ColumnRecords` | Write              |
| `POST /query/last`                     | `queryLast`                                                       | Read               |
| `POST /query/curve-match`              | `curveMatch`                                                      | Read               |
| `POST /load/csv?statement=...`         | `uploadFileChunk`, `executeLoadCSV`                               | Write              |
| `GET /cluster`                         | `getClusterInfo`                                                  | Cluster            |
| `GET /cluster/replica-num`             | `getReplicaNum`                                                   | Read               |
| `POST /cluster/storage-engines`        | `addStorageEngine(s)`                                             | Cluster            |
| `POST /cluster/storage-engines/remove` | `removeStorageEngine`                                             | Cluster            |
| `POST /users`                          | `addUser`                                                         | Admin              |
| `PUT /users/{username}`                | `updateUser`                                                      | Admin              |
| `DELETE /users/{username}`             | `deleteUser`                                                      | Admin              |
| `POST /functions?statement=...`        | `executeRegisterTask`                                             | Admin              |
| `POST /transform/jobs`                 | `commitTransformJob`                                              | Admin              |
| `GET /transform/jobs[?state=...]`      | `showEligibleJob`                                                 | Read               |
| `GET /transform/jobs/{jobId}`          | `queryTransformJobStatus`                                         | Read               |
| `DELETE /transform/jobs/{jobId}`       | `cancelTransformJob`                                              | Admin              |

`queryData`, `aggregateQuery`, `downsampleQuery` and `deleteDataInColumns` are covered by the existing `datapoints/query` and `datapoints/delete`, or by `/sql`.

## SQL

```shell
$ curl -u root:root -d '{"statement": "SELECT s, d FROM a;"}' http://127.0.0.1:7888/api/v1/sql
{"type":"Query","columns":["key","a.s","a.d"],"types":["LONG","BINARY","DOUBLE"],"values":[[1,"one",1.5],[2,"two",null]]}
```

If columns have tags, a `tags` array corresponds to `columns`. Other statements return fields such as `columns`, `replicaNum`, `pointsNum`, `functions`, `jobs`, `configs`, `rules` or `users`.

`LOAD DATA`, `COMMIT TRANSFORM JOB`, `INTO OUTFILE`, and `CREATE FUNCTION` with a relative path need a client that accesses local files. They are answered with `400` here; use the dedicated endpoints below.

### Streaming queries

Use `/sql/stream` for large results. `fetchSize` (1000 by default) is the number of rows the server reads at a time:

```shell
$ curl -u root:root -d '{"statement": "SELECT s FROM a;", "fetchSize": 5000}' http://127.0.0.1:7888/api/v1/sql/stream
{"type":"Query","columns":["key","a.s"],"types":["LONG","BINARY"]}
[1,"one"]
[2,"two"]
{"rowCount":2}
```

The response is NDJSON: a header line followed by one line per row. The status code has already been sent when reading fails halfway, so **rely on the last line**: `{"rowCount": n}` means the result is complete; `{"error": ...}`, or neither of them, means it is not. Only `SELECT` and `SHOW COLUMNS` return rows.

## Data

Inserting records. `layout` is `row` (default, `values[i]` belongs to `keys[i]`) or `column` (`values[i]` belongs to `paths[i]`). `aligned` is `false` by default; `true` forbids nulls. `tags` and `timePrecision` are optional:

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

Other request bodies:

```
POST /columns/delete       {"paths": ["a.*"], "tags": [{"host": ["h1"]}], "tagFilterType": "Precise"}
POST /query/last           {"paths": ["a.s"], "startKey": 0}
POST /query/curve-match    {"paths": ["a.d"], "startKey": 0, "endKey": 100, "curveQuery": [0, 5, 0], "curveUnit": 1}
```

To load a CSV file, send its content as the body. The file path in the statement is only a placeholder:

```shell
$ curl -u root:root --data-binary @data.csv --url-query 'statement=LOAD DATA FROM INFILE "data.csv" AS CSV INTO t(key, a, b);' http://127.0.0.1:7888/api/v1/load/csv
{"columns":["t.a","t.b"],"recordsNum":1000}
```

`--url-query` needs curl 7.87 or later; with older versions, URL-encode the statement yourself.

## Cluster and users

```
POST /cluster/storage-engines          {"storageEngines": [{"ip": "127.0.0.1", "port": 6667, "type": "iotdb12", "extraParams": {"username": "root", "password": "root"}}]}
POST /cluster/storage-engines/remove   {"storageEngines": [{"ip": "127.0.0.1", "port": 6667, "schemaPrefix": "", "dataPrefix": ""}], "forAllIginx": false}
POST /users                            {"username": "u", "password": "p", "auths": ["Read", "Write"]}
PUT  /users/u                          {"password": "p2", "auths": ["Read"]}
```

`PUT` needs at least one of the two fields and leaves the other unchanged.

## Functions and transform jobs

To register functions, send a zip archive of the Python file or module directory. The last part of the path in the statement must equal the top-level file or directory in the archive:

```shell
$ zip udf.zip my_udf.py
$ curl -u root:root --data-binary @udf.zip --url-query 'statement=CREATE FUNCTION UDSF "f" FROM "MyUDF" IN "my_udf.py";' http://127.0.0.1:7888/api/v1/functions
```

A job has the same structure as the YAML file of `COMMIT TRANSFORM JOB`; `exportFile` is a path on the server:

```shell
$ curl -u root:root -d '{"taskList": [{"taskType": "sql", "sqlList": ["SELECT * FROM a;"]}], "exportType": "none"}' http://127.0.0.1:7888/api/v1/transform/jobs
{"jobId":"1234567890123456789"}
```

