# PR716 CI timeout validation

The integration-test ceiling is 3600 seconds. The usable limit is the smaller of that ceiling and the parent command/job's remaining budget minus its cleanup reserve. Jobs record their deadline before setup. The root command leaves 120 seconds for diagnostics and artifact upload; nested commands leave 90 seconds for their parent to collect the failure. Download attempts and backoff share the same deadline. An exhausted budget returns 124 without starting another process.

Every bounded invocation records its OS, backend, label, elapsed time, effective budget and outcome. Each matrix job uploads its diagnostics with a name derived from the workflow, job, matrix, inputs, run and attempt. Local invocations use a temporary directory outside the checkout. `summarize_timings.py` groups successful samples by OS/backend/label and reports counts, maxima and timeout/failure counts. It leaves p95 unset until a group has at least 20 successful samples; timeout observations are censored and never counted as successful durations.

Historical observations from [run 48538118711](https://github.com/IGinX-THU/IGinX/actions/runs/48538118711), head `8601ed29375b37a7c4f1bb791f92b9e0e0a19bd9`:

|    OS / backend    |     Test     |                                             Evidence                                             |                                                                                  Observation                                                                                  |
|--------------------|--------------|--------------------------------------------------------------------------------------------------|-------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|
| Windows / VectorDB | SQLSessionIT | [job 149649533186](https://github.com/IGinX-THU/IGinX/actions/runs/48538118711/job/149649533186) | Started at 01:14:03 UTC on December 11; wrapper killed it at 01:29:03 under the old 900-second cap. The outer Controller failed. This is a timeout, not a completed duration. |
| Windows / Oracle   | SQLSessionIT | [job 149649535072](https://github.com/IGinX-THU/IGinX/actions/runs/48538118711/job/149649535072) | 64 tests, no failures/errors/skips; test body 245.981 seconds. One sample.                                                                                                    |
| Windows / Oracle   | TransformIT  | Same Oracle job                                                                                  | 48 tests, no failures/errors, 2 skips; test body 428.491 seconds. This is historical timing only, not the acceptance evidence for this change.                                |

These samples cannot establish a cross-backend p95 or show that 3600 seconds suits every backend. C2's full matrix must supply additional samples and any further adjustment. Setup, compilation and JVM startup also consume the enclosing budget.

D's selected acceptance runs on Windows/JDK 8 with the same `-P-format` profile and `dependency,test` reactor:

1. Start a real nested Surefire JVM through Controller, ShellRunner, Bash and Maven, hang it, assert exit 124 is preserved in the Controller failure, capture that JVM's stack, and verify it exited. A separate ordinary assertion in the same scenario must remain exit 1. Upload and download the stack artifact and verify its contents.
2. Inject a Central 429 and verify the limited mirror retry; inject an assertion failure with the same download diagnostic and verify exactly one attempt.
3. Start with an empty Maven repository, prewarm using the distinct `google-central` mirror, then execute both parent Controller and nested IT offline with the same settings and repository. Verify both real Surefire reports.

All split PRs remain unmerged until the complete stack and C2's full validation pass.
