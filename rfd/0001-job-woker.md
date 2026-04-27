# RFD 1 - Job Worker Service — Design Document

**State:** draft  
**Author:** Paulo Machado (pauloalexandre3d@gmail.com)
---

## User Stories

- As a **user**, I want to run an arbitrary Linux command on a remote server via a CLI, so that I don't need direct SSH access to the machine.
- As a **user**, I want to stream the output of my running job in real time, so that I can monitor progress without polling.
- As a **user**, I want to check the status of my job at any time, so that I know if it is running, succeeded, or failed.
- As a **user**, I want to stop a job I started, so that I can cancel long-running or misbehaving processes.
- As an **admin**, I want to be able to stop or inspect any job on the server, so that I can manage the system.

---

## Scope

### In scope
- Start an arbitrary Linux process (command + arguments)
- Stop a running job by ID
- Query the status of a job (running, exit code, signal)
- Stream the output of a job from the beginning, supporting multiple concurrent clients
- gRPC API with mTLS authentication and role-based authorization
- CLI client to interact with the server

### Out of scope (TODOs)
- **Cgroups and namespaces** -- no resource limits or process isolation
- **PKI automation** -- certificates are generated locally via `make certs`; a TODO is left for proper CA-based automated issuance
- **Stream persistence** -- output buffers are in-memory only; restarting the server loses all job history
- **Job listing** -- no endpoint to list all jobs
- **Persistence** -- server restart loses all job state
- **High availability** -- single server instance only
- **Job timeouts** -- no maximum runtime enforcement
- **Graceful shutdown** -- drain active jobs before server exits

---

## Design Approach

The system has three layers:

**1. Worker Library (`worker/`)**  
Core domain logic. Owns the job lifecycle: starting processes via `os/exec`, managing job state, buffering output, and stopping jobs. Has no knowledge of gRPC or networking. This layer is independently testable.

**2. gRPC Server (`server/`)**  
Exposes the worker library over the network. Handles mTLS termination, extracts client identity from certificates, enforces authorization, and translates gRPC requests into worker library calls.

**3. CLI Client (`cmd/`)**  
A Cobra-based CLI that the user interacts with. Connects to the server using a client certificate and calls the gRPC API.
 
---

## Data Structures

### JobManager

The central in-memory store. Holds all active and completed jobs.

```go
type JobManager struct {
mu   sync.RWMutex
jobs map[string]*Job
}
```

`RWMutex` is used because multiple clients may read job state or stream output concurrently. Writes (start, stop) require exclusive access.

### JobStatus

```go
type JobStatus string

const (
StatusRunning JobStatus = "running"
StatusExited  JobStatus = "exited"  // process finished naturally
StatusFailed  JobStatus = "failed"  // process finished with non-zero exit code
StatusKilled  JobStatus = "killed"  // process was stopped via Stop()
)
```

See [os.ProcessState](https://pkg.go.dev/os#ProcessState) for how exit codes and signals are retrieved.

### JobResult

```go
type JobResult struct {
Status   JobStatus
ExitCode int
Signal   string
Error    string
}
```

`JobResult` is returned by `Status()` and maps directly to `StatusResponse` in the proto.

### Job

```go
type Job struct {
ID       string
Owner    string        // CN from client certificate
Cmd      *exec.Cmd
Status   JobStatus
Output   *OutputBuffer // append-only, thread-safe
ExitCode int
Signal   string
Error    string
}
```

### OutputBuffer

An append-only in-memory buffer. Each streaming client holds its own cursor (byte offset) and advances it independently. New data is signalled via a `sync.Cond` so waiting clients are woken up when output arrives.

```go
type OutputBuffer struct {
mu   sync.Mutex
cond *sync.Cond
data []byte
done bool // true when process has exited
}
```

### Worker Library Interface

```go
type Worker interface {
Start(ctx context.Context, owner, cmd string, args []string) (jobID string, err error)
Stop(ctx context.Context, caller, jobID string) error
Status(ctx context.Context, caller, jobID string) (*JobResult, error)
Stream(ctx context.Context, caller, jobID string) (<-chan []byte, error)
}
```

The gRPC server depends only on this interface, keeping it decoupled from the implementation and easy to test with a mock.

---

## API

### Proto definition

```proto
syntax = "proto3";
 
package jobworker;
 
service JobService {
  rpc Start(StartRequest)   returns (StartResponse);
  rpc Stop(StopRequest)     returns (StopResponse);
  rpc Status(StatusRequest) returns (StatusResponse);
  rpc Stream(StreamRequest) returns (stream StreamResponse);
}
 
message StartRequest {
  string          cmd  = 1;
  repeated string args = 2;
}
 
message StartResponse {
  string id = 1;
}
 
message StopRequest {
  string id = 1;
}
 
message StopResponse {
  string id = 1;
}
 
message StatusRequest {
  string id = 1;
}
 
enum JobStatus {
  RUNNING = 0;
  EXITED  = 1;
  FAILED  = 2;
  KILLED  = 3;
}

message StatusResponse {
  JobStatus status    = 1;
  int32     exit_code = 2;
  string    signal    = 3;
  string    error     = 4;
}
// status:  current state of the job, aligned with the worker library JobStatus type.
// signal:  name of the OS signal that terminated the process e.g. "SIGKILL".
//          Only set if the process was killed by a signal, empty otherwise.
// error:   unexpected error e.g. process failed to start.
//          Only set if neither a natural exit nor a signal occurred.
// signal and error are mutually exclusive — only one will be set at a time.
 
message StreamRequest {
  string id = 1;
}
 
message StreamResponse {
  bytes output = 1;
}
```

### CLI UX

```bash
# Start a job
$ jobctl start --cert alice -- systemctl status cups.service
Started job: 3f2a1b4c-...
 
# Stream output
$ jobctl stream 3f2a1b4c-...
o cups.service - CUPS Scheduler
   Loaded: loaded (/lib/systemd/system/cups.service; enabled)
   ...
 
# Check status
$ jobctl status 3f2a1b4c-...
status: EXITED
exit_code: 0
 
# Stop a job
$ jobctl stop 3f2a1b4c-...
Stopped job: 3f2a1b4c-...
```

#### Flags

`jobctl` uses persistent flags for connection settings, available to all subcommands:

```bash
--server   string   server address (default "localhost:50051")
--cert     string   path to client certificate
--key      string   path to client key
--ca       string   path to CA certificate
```

#### Separating `jobctl` flags from command arguments

When the command being run has its own flags (e.g. `ls -l`), use `--` to separate them:

```bash
$ jobctl start --cert alice.crt -- ls -l
```

Everything after `--` is treated as the command and its arguments. This is standard POSIX behaviour, supported via [pflag](https://github.com/spf13/pflag) which Cobra uses internally.

---

## Authentication & Authorization

### Authentication via mTLS

Authentication is performed via mTLS. The client certificate is the user's identity -- no separate login step is required. Both sides must present a certificate signed by the shared CA.

TLS configuration:
- Minimum version: TLS 1.3
- Client authentication: `tls.RequireAndVerifyClientCert`
- CA pool: loaded from `ca.crt` on both client and server

**Certificate structure:**
```
ca.crt / ca.key                        -- Certificate Authority
server.crt / server.key                -- server identity
client-alice.crt / client-alice.key    -- CN=alice, O=user
client-admin.crt / client-admin.key    -- CN=paulo, O=admin
```

Certificates are generated locally using the provided Makefile task:

```bash
make certs   # generates CA, server, and client certificates using openssl
```

> TODO: automate certificate issuance via a proper CA for production use.

### Authorization

Identity and role are extracted from the client certificate on every request:

```go
certs := peer.TLS().PeerCertificates
if len(certs) == 0 {
    return nil, status.Error(codes.Unauthenticated, "no client certificate provided")
}
cert := certs[0]
username := cert.Subject.CommonName       // e.g. "alice"
role     := cert.Subject.Organization[0] // e.g. "user" or "admin"
```

Authorization is enforced exclusively in the gRPC server handler before delegating to the worker library.
The worker library trusts its caller and has no authorization logic.

Roles are determined by a hardcoded map of certificate CN to role:

```go
var roles = map[string]string{
    "alice": "user",
    "paulo": "admin",
}
```

> TODO: replace hardcoded map with a dynamic role store for production use.

Authorization rules:

| Operation | user | admin |
|-----------|------|-------|
| Start     | ✓    | ✓     |
| Stop      | own jobs only | ✓ any job |
| Status    | own jobs only | ✓ any job |
| Stream    | own jobs only | ✓ any job |

---

## Implementation Details

### Starting a job

1. Server receives `StartRequest`
2. Generates a UUID as the job ID
3. Creates `exec.Cmd`, sets `Stdout` and `Stderr` to pipe into `OutputBuffer`

> stdout and stderr are merged into a single stream. This simplifies the implementation and preserves output order as the user would see it in a terminal. The ability to distinguish between the two streams is left as a TODO.
4. Stores job in `JobManager` under the UUID
5. Starts the process in a goroutine; on exit, marks job as done and closes the buffer
6. Returns UUID to client

### Streaming output

1. Client sends `StreamRequest` with job UUID
2. Server retrieves the job's `OutputBuffer`
3. Server starts a loop with cursor at offset 0:
    - Read up to 32KB of available bytes from cursor
    - Send chunk to client via gRPC stream `Send()` blocks until the client is ready (backpressure handled by gRPC)
    - Advance cursor by bytes sent
    - If process still running and no new data: wait on `sync.Cond`
    - If process exited and cursor at end: close stream
4. On client disconnect, server exits the loop cleanly (no goroutine leak)

> Reading in fixed 32KB chunks avoids sending arbitrarily large byte slices to the client and keeps memory usage predictable.

### Edge case: command not found

If the command does not exist on the machine, `cmd.Start()` returns an error immediately -- no process is spawned. The server must handle this cleanly:

1. Do not store the job in `JobManager`
2. Return a gRPC error to the client with code `NotFound` and a message like `exec: "foobar": executable file not found in $PATH`

The client displays this as:
```bash
$ jobctl start foobar
Error: command not found: foobar
```

### Stopping a job

1. Server receives `StopRequest`
2. Authorization check: is caller the owner or admin?
3. Calls `cmd.Process.Kill()` (sends SIGKILL)
4. Marks job status accordingly
---

## Development Tools

*Optional but recommended*
- https://github.com/golangci/golangci-lint
- https://pkg.go.dev/gotest.tools/gotestsum
- https://pkg.go.dev/golang.org/x/vuln
- https://github.com/JohnStarich/go/tree/master/gopages

## References

- https://pkg.go.dev/os/exec
- https://pkg.go.dev/sync#Cond
- https://pkg.go.dev/sync#RWMutex
- https://cobra.dev/
- https://go.dev/doc/code
- https://protobuf.dev/
- https://antonz.org/go-concurrency/
- https://man7.org/linux/man-pages/man1/tail.1.html
- https://google.github.io/styleguide/go/
- https://www.dolthub.com/blog/2022-11-28-go-os-exec-patterns/
- https://blog.kowalczyk.info/article/wOYk/advanced-command-execution-in-go-with-osexec.html
- https://dev.to/jones_charles_ad50858dbc0/mastering-synccond-a-go-developers-guide-to-condition-variables-14b1
- https://www.youtube.com/watch?v=0ctat6RBrFo
- https://dev.tube/video/8fi7uSYlOdc