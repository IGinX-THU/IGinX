# IGinX-PyClient

## What is it?

[IGinX (Intelligent enGine X)](https://github.com/IGinX-THU/IGinX) is an open source polystore system. A polystore system provides an integrated data management service over a set of one or more potentially heterogeneous database/storage engines, serving heterogeneous workloads.

IGinX-PyClient is a Python interface library designed for IGinX, offering a convenient Session interface for users to effortlessly leverage the powerful features of IGinX within a Python environment. With this interface, users can perform database queries, manage data streams, and execute other operations supported by IGinX without leaving the Python ecosystem.

## Where to get?

Python binary installers for the latest released version are available at the [Python package index](https://pypi.org/project/iginx-pyclient)

```bash
pip install iginx-pyclient
```

## Dependencies

- pandas(>=2.0.3)
- thrift(>=0.16.0)
- pyyaml

## Example

Please refer to code below:

- [SQL example code](https://github.com/IGinX-THU/IGinX/blob/main/session_py/example.py)
- [file operation example code](https://github.com/IGinX-THU/IGinX/blob/main/session_py/file_example.py)

### Query by tags

`query`, `last_query`, `aggregate_query` and `downsample_query` accept `tags_list`. `batch_delete_time_series` and
`batch_delete_data` accept `tag_filter_type` as well.

```python
session.insert_column_records(["a.b", "a.b"], [1, 2], [[1, 2], [3, 4]], [DataType.LONG, DataType.LONG],
                              tags_list=[{"k": "v1"}, {"k": "v2"}])
print(session.query(["a.*"], 0, 10, tags_list=[{"k": ["v1"]}]))
session.batch_delete_time_series(["a.*"], [{"k": ["v1"]}], TagFilterType.Precise)
```

### Register UDFs and run transform jobs

Paths are resolved on the client. The python module is uploaded if IGinX runs on another machine.

```python
session.execute_register_task('CREATE FUNCTION TRANSFORM "add_one" FROM "AddOneTransformer" IN "transformer_add_one.py";')

job_id = session.commit_transform_job([
    TaskInfo(TaskType.SQL, DataFlowType.STREAM, sqlList=["SELECT b FROM a;"]),
    TaskInfo(TaskType.PYTHON, DataFlowType.STREAM, pyTaskName="add_one"),
], ExportType.FILE, "/path/on/server/output.txt")
# or describe the job in a YAML file
job_id = session.commit_transform_job_by_yaml("job.yaml")

print(JobState._VALUES_TO_NAMES[session.query_transform_job_status(job_id)])
print(session.show_eligible_job(JobState.JOB_FINISHED))
session.cancel_transform_job(job_id)
```

### Match a curve

```python
result = session.curve_match(["a.*"], 0, 1000, curve_query=[1, 5, 1], curve_unit=10)
print(result.get_matched_path(), result.get_matched_timestamp())
```

