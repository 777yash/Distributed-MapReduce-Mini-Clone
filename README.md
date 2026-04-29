# MapReduce Mini-Clone
This project is a from-scratch implementation of the Google MapReduce model in Go. It features a centralized coordinator that manages job states and assigns tasks to distributed worker nodes. By leveraging gRPC for inter-process communication, workers process data in parallel and synchronize results back through the coordinator to ensure efficient, scalable data aggregation.

---

## 1. What Is MapReduce

MapReduce is a programming model for processing large datasets across many machines. Work is split into two phases:

**Map phase** — each input file is assigned to one worker. The worker applies a user-defined map function that reads the file and emits `(key, value)` pairs. Pairs are partitioned by key across `N` reduce buckets using a hash function and written to local intermediate files.

**Reduce phase** — each reducer handles one partition. It collects all intermediate files for its partition (from every map worker), sorts them by key, groups values under the same key, and applies a user-defined reduce function. One output file is produced per partition.

**This implementation is:**
- **Pull-based** — workers ask the coordinator for tasks; coordinator never pushes
- **Coordinator-gated** — reduce tasks are not released until every map task completes
- **Fault-tolerant** — timed-out tasks are re-queued and retried automatically

The design follows the original [Google MapReduce paper (Dean & Ghemawat, 2004)](https://research.google/pubs/mapreduce-simplified-data-processing-on-large-clusters/).

---

## 2. Architecture

```
                        ┌─────────────────┐
                        │   Coordinator   │
                        │  (gRPC :8080)   │
                        └────────┬────────┘
          ┌──────────────────────┼────────────────────┐
          │                      │                    │
    SubmitJob / GetJobStatus  RegisterWorker    RequestTask / ReportTask
          │                      │                    │
    ┌─────┴────┐          ┌──────┴───────────────────┴──────┐
    │  Client  │          │  Worker-1   Worker-2   Worker-3  │
    └──────────┘          └─────────────────────────────────┘
                                         │
                          ───────────────┴───────────────────
                               shared filesystem (volumes)
                              intermediate/  output/  data/
```

**Component roles:**

| Component | Responsibility |
|---|---|
| Coordinator | Accepts jobs, creates tasks, assigns to workers, tracks state, re-queues failures |
| Worker | Polls for tasks, executes map or reduce logic, reports results |
| Client | Submits jobs, polls status, prints progress and output file paths |

**Coordinator task state machine:**

```
Idle → InProgress → Completed
                 ↘ (timeout or failure) → Idle (retry) → ... → Failed
```

**Key constants** (`shared/types.go`):
- Task timeout: **30 seconds**
- Max retries per task: **3**

---

## 3. Job Types

| Job type | `--job-type` value | Map emits | Reduce produces |
|---|---|---|---|
| Word Count | `wordcount` | `(word, "1")` for each token | `(word, total_count)` |
| Inverted Index | `invertedindex` | `(word, filename)` once per file | `(word, "file1,file2,...")` |

Both strip punctuation and lowercase tokens before emitting.

---

## 4. Tech Stack

| Layer | Technology |
|---|---|
| Language | Go 1.25 |
| RPC | gRPC |
| Serialization | Protocol Buffers v3 |
| Intermediate files | JSON (key-value pairs) |
| Containers | Docker + docker-compose |
| Base image | Alpine Linux |

---

## 5. Project Structure

```
mapreduce/
├── coordinator/        # gRPC server — job queue, task state, worker registry
│   ├── main.go
│   └── coordinator.go
├── worker/             # Task execution loop
│   ├── main.go
│   └── worker.go
├── client/             # Job submission CLI
│   └── main.go
├── jobs/               # Pluggable map/reduce implementations
│   ├── wordcount.go
│   └── invertedindex.go
├── shared/             # Shared types, file I/O, hashing, logging
│   ├── types.go
│   └── utils.go
├── proto/              # gRPC service definition + generated Go code
│   ├── mapreduce.proto
│   ├── mapreduce.pb.go
│   └── mapreduce_grpc.pb.go
├── docker/
│   ├── Dockerfile.coordinator
│   ├── Dockerfile.worker
│   └── Dockerfile.client
├── data/input/         # Sample input files
├── intermediate/       # Map phase output (created at runtime)
├── output/             # Final results (created at runtime)
├── docker-compose.yml
├── Makefile
└── go.mod
```

**File naming conventions:**
- Intermediate: `intermediate/<jobID>/mr-<mapTaskNum>-<partitionNum>.json`
- Output: `output/<jobID>/out-<partitionNum>.txt`
- Input: any `.txt` files in the directory passed to `--input`

---

## 6. Prerequisites

**Docker path:**
- Docker Engine 20+
- docker-compose v2+

**Local path:**
- Go 1.21+
- (optional) `protoc` + `protoc-gen-go` + `protoc-gen-go-grpc` — only needed to regenerate proto files

---

## 7. Quick Start

### (i) With Docker

```bash
# Build images and start coordinator + 3 workers
make up

# Check everything is running
docker-compose ps

# Submit a wordcount job and wait for completion
make client

# View results
ls output/

# Tail live logs
make logs

# Stop everything
make down

# Stop and delete all output/intermediate data and images
make clean
```

**Services started by `make up`:**

| Service | Container | Exposed port |
|---|---|---|
| coordinator | `mapreduce-coordinator` | `8080` |
| worker-1 | `mapreduce-worker-1` | — |
| worker-2 | `mapreduce-worker-2` | — |
| worker-3 | `mapreduce-worker-3` | — |

Workers wait for the coordinator's health check (`nc -z localhost 8080`) to pass before connecting.

**Running a different job type:**

```bash
docker-compose --profile client run --rm \
  -e JOB_TYPE=invertedindex \
  -e NUM_REDUCERS=5 \
  client
```

**Client environment variables:**

| Variable | Default | Description |
|---|---|---|
| `COORDINATOR_ADDRESS` | `coordinator:8080` | Coordinator host:port |
| `JOB_TYPE` | `wordcount` | Job type to run |
| `NUM_REDUCERS` | `3` | Number of reduce partitions |
| `INPUT_DIR` | `/app/data/input` | Input directory inside container |

**Volume mounts (host → container):**

| Host | Container | Purpose |
|---|---|---|
| `./data` | `/app/data` | Input files |
| `./output` | `/app/output` | Output files |
| `./intermediate` | `/app/intermediate` | Intermediate KV files |

**Logs:**

```bash
make logs               # all containers
make logs-coordinator   # coordinator only
make logs-worker        # worker-1, worker-2, worker-3
```

### (ii) Without Docker

```bash
# Build all binaries into bin/
make build
```

Open three terminals from `mapreduce/`:

**Terminal 1 — coordinator:**
```bash
./bin/coordinator --port 8080
```

**Terminal 2 — worker (open more terminals for more parallelism):**
```bash
./bin/worker --coordinator localhost:8080
```

**Terminal 3 — submit a job:**
```bash
./bin/client \
  --coordinator localhost:8080 \
  --input data/input \
  --job-type wordcount \
  --reducers 3
```

Results appear in `output/<jobID>/`. Add more worker processes in additional terminals to parallelize task execution.

---

## 8. CLI Reference

**Coordinator:**

| Flag | Default | Description |
|---|---|---|
| `--port` | `8080` | Port to listen on |

**Worker:**

| Flag | Default | Description |
|---|---|---|
| `--coordinator` | `localhost:8080` | Coordinator address |
| `--worker-id` | auto-generated | Unique ID for this worker |
| `--port` | `0` | Port this worker listens on (unused currently) |

**Client:**

| Flag | Default | Description |
|---|---|---|
| `--coordinator` | `localhost:8080` | Coordinator address |
| `--input` | `data/input` | Directory of `.txt` input files |
| `--job-type` | `wordcount` | Job type (`wordcount`, `invertedindex`) |
| `--reducers` | `3` | Number of reduce partitions |
| `--poll` | `2` | Seconds between status polls |

---

## 9. Running Different Job Types

```bash
# Word count — frequency of each word across all files
./bin/client --input data/input --job-type wordcount --reducers 3

# Inverted index — which files each word appears in
./bin/client --input data/input --job-type invertedindex --reducers 3
```

All workers handle all job types — the job type is embedded in the task payload. No worker restart is needed when switching between job types.

---

## 10. How A Job Flows Through The System

```
1.  Client scans --input directory for .txt files
2.  Client → SubmitJob(files, jobType, numReducers) → coordinator
3.  Coordinator creates:
        N map tasks (one per input file)
        M reduce tasks (one per partition), held back until maps complete
4.  Workers poll RequestTask() in a loop
5.  Coordinator dispatches map tasks first
6.  Map worker:
        a. Reads input file from shared filesystem
        b. Calls MapFunc(filename, content) → []KeyValue
        c. Partitions pairs: bucket = FNV-32a(key) % numReducers
        d. Writes intermediate/<jobID>/mr-<mapID>-<partitionN>.json
        e. Calls ReportTask(COMPLETED, outputFiles) → coordinator
7.  When the last map task completes, coordinator unlocks reduce tasks
8.  Reduce worker:
        a. Globs all intermediate/<jobID>/mr-*-<partitionN>.json
        b. Merges and sorts all pairs by key
        c. Groups values under each key
        d. Calls ReduceFunc(key, []values) → string
        e. Writes output/<jobID>/out-<partitionN>.txt (tab-separated)
        f. Calls ReportTask(COMPLETED, outputFile) → coordinator
9.  When the last reduce task completes, coordinator marks job COMPLETED
10. Client's status poll receives JOB_COMPLETED and prints output paths
```

---

## 11. Fault Tolerance

| Scenario | Behavior |
|---|---|
| Worker crashes mid-task | Background checker (every 10s) detects in-progress task > 30s and re-queues it |
| Task re-queued | Assigned to next available worker; retry count incremented |
| Task fails 3 times | Marked `TaskFailed`; job marked `JobFailed` |
| Worker reports late (task already reassigned) | Report rejected; replacement worker's result is used |
| Coordinator crashes | All in-memory job state is lost; jobs must be resubmitted |

---

## 12. Adding A New Job Type

**Step 1** — create `jobs/myjob.go`:

```go
package jobs

import "github.com/777yash/Distributed-MapReduce-Mini-Clone/shared"

func MyMap(filename, content string) []shared.KeyValue {
    // return (key, value) pairs
    return []shared.KeyValue{}
}

func MyReduce(key string, values []string) string {
    // combine values into a single result string
    return ""
}

func GetMyJobFuncs() (func(string, string) []shared.KeyValue, func(string, []string) string) {
    return MyMap, MyReduce
}
```

**Step 2** — register in `worker/main.go`:

```go
func registerAllJobs(worker *Worker) {
    mapFn, reduceFn := jobs.GetWordCountFuncs()
    worker.RegisterJob("wordcount", mapFn, reduceFn)

    mapFn, reduceFn = jobs.GetInvertedIndexFuncs()
    worker.RegisterJob("invertedindex", mapFn, reduceFn)

    mapFn, reduceFn = jobs.GetMyJobFuncs()           // add this
    worker.RegisterJob("myjobtype", mapFn, reduceFn) // add this
}
```

**Step 3** — rebuild and run:

```bash
make build
./bin/client --job-type myjobtype --input data/input --reducers 3
```

No coordinator changes, no proto changes, no worker restart needed for already-registered types.

---

## 13. Limitations

- **No coordinator persistence** — state is entirely in-memory. A coordinator crash loses all running jobs; workers reconnect but have no tasks to execute.
- **Shared filesystem required** — workers read input and write intermediate/output files to a shared path. Docker handles this with volume mounts. Deploying across separate physical machines requires a network filesystem or object storage.
- **No worker-to-worker communication** — reduce workers glob intermediate files directly from disk rather than fetching from map workers over the network.
- **Single coordinator** — no replication or leader election; the coordinator is a single point of failure.
- **No authentication** — all gRPC connections use `credentials/insecure`. Not suitable for untrusted networks.
- **No concurrent job isolation** — multiple jobs run simultaneously against the same task queue and filesystem. No resource accounting or priority.
- **Output ordering not guaranteed** — reduce output order within a partition depends on Go map iteration, which is randomized per run.

---

## Proto Regeneration

Generated files (`proto/*.pb.go`) are committed. Only needed if `proto/mapreduce.proto` is modified:

```bash
# Requires: protoc, protoc-gen-go, protoc-gen-go-grpc
make proto
```
