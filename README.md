# Fluxion

[![CI](https://github.com/flipslidersand-labs/fluxion/actions/workflows/ci.yml/badge.svg)](https://github.com/flipslidersand-labs/fluxion/actions/workflows/ci.yml)
![coverage floor](https://img.shields.io/badge/coverage%20floor-60%25-blue)

Release type: `library`

Safe Wasm-based job execution engine with capability-controlled sandboxing and DAG scheduling.

Each job runs as a WebAssembly component — isolated, permission-scoped, and language-agnostic.

## Quick start (prebuilt package)

> Available from the first tagged release (see the Releases page). Until then, build from source below.

Each release attaches `fluxion-<version>-linux-x86_64.tar.gz` (the CLI, `examples/`, and the demo Wasm
components laid out where the examples expect them) and a `.sha256` file.

```bash
sha256sum -c fluxion-<version>-linux-x86_64.tar.gz.sha256
tar xzf fluxion-<version>-linux-x86_64.tar.gz && cd fluxion-<version>-linux-x86_64

# An infinite loop is killed after 2 s (epoch interruption)
./fluxion run examples/resource-limits-demo.yaml
# A component that asks for more memory than its limit is rejected before its code runs
./fluxion run examples/memory-limits-demo.yaml
```

Requirements: Linux x86_64, glibc 2.34 or newer, OpenSSL 3 (`libssl.so.3`). The package is built on Ubuntu 22.04 and the build fails if the binary needs a newer glibc symbol than 2.35 (the current binary needs 2.34). It is smoke-tested on Ubuntu 22.04 by CI; other distributions are not tested.
No Rust toolchain is needed to run the package. Run history is written to `~/.fluxion`
(set `FLUXION_HOME` to use another directory).

## Required Tools

- Rust 1.95+(edition 2024 のクレートを含むため。fluxion-worker のみ edition 2021)
- `wasm32-wasip1` target: `rustup target add wasm32-wasip1`
- `wasm32-wasip2` target: `rustup target add wasm32-wasip2` (network-probe only)
- `cargo-component`: `cargo install cargo-component`

## Setup & Build

```bash
git clone https://github.com/flipslidersand-labs/fluxion
cd fluxion

# Build the CLI (use -j2 to avoid OOM — wasmtime is large)
cargo build -j2

# Build components (each is an independent workspace).
# Use `cargo component build` (not plain `cargo build`): the host loads
# Wasm *components*, and a plain build only produces a core module.
for c in hello file-reader pipeline-stage spin alloc-bomb sandbox-probe; do
  (cd components/$c && cargo component build -j2)
done
# network-probe uses wasip2
(cd components/network-probe && cargo component build --target wasm32-wasip2 -j2)
```

Outputs land in `components/<name>/target/wasm32-wasip1/debug/<name>.wasm`
(`wasm32-wasip2` for network-probe), which is where the E2E tests
(`crates/fluxion-host/tests/e2e.rs`) look for them.

## CLI Commands

```bash
# Run a YAML workflow
fluxion run examples/vehicle-pipeline.yaml

# Retry a previous run from a specific job
# (jobs that succeeded before are NOT re-run, including ones with side effects;
#  for a foreach group (static or dynamic) whose outputs were all saved, only the
#  named child / fan-in re-runs. If an output is missing, e.g. an old run or one
#  over the size limit, the whole group re-runs.)
fluxion retry <run-id> --from validate

# Check run status
fluxion status <run-id>

# Show per-job logs
fluxion logs <run-id>

# List recent runs
fluxion runs list [--limit 20]

# Validate a workflow YAML (structure + optional component paths)
fluxion validate examples/vehicle-pipeline.yaml
fluxion validate examples/vehicle-pipeline.yaml --json  # machine-readable output
fluxion validate examples/vehicle-pipeline.yaml --skip-wasm-check  # skip path checks

# Watch a workflow YAML and re-run on every save
fluxion watch examples/vehicle-pipeline.yaml
fluxion watch examples/vehicle-pipeline.yaml --debounce 200  # debounce in ms (default 500)

# Inspect a component's WIT interface
fluxion inspect components/pipeline-stage/target/wasm32-wasip1/debug/pipeline_stage.wasm

# Run a single component directly
fluxion component run components/hello/target/wasm32-wasip1/debug/hello.wasm \
  --input "hello"
```

## Directory Structure

```text
fluxion/
├── crates/
│   ├── fluxion-cli/     # CLI binary (fluxion command) + MCP server
│   ├── fluxion-core/    # Workflow types, DAG scheduler, run store (SQLite)
│   └── fluxion-host/    # Wasmtime host — loads/runs Wasm components
│       └── tests/
│           └── e2e.rs   # E2E integration tests (#[ignore])
├── components/
│   ├── hello/           # Minimal hello-world (wasip1)
│   ├── file-reader/     # Reads a file path from input; demonstrates FS caps
│   ├── network-probe/   # TCP connect; demonstrates network caps (wasip2)
│   ├── pipeline-stage/  # 4-stage ETL: fetch → normalize → validate → export
│   ├── spin/            # CPU busy-loop; used in timeout / epoch-interrupt demos
│   ├── alloc-bomb/      # Allocates N MB; used in OOM / StoreLimits demos
│   └── sandbox-probe/   # One filesystem op per call; used by sandbox regression tests
├── examples/
│   ├── vehicle-pipeline.yaml     # 4-stage DAG — validate fails on bad year, retry fixes it
│   ├── resource-limits-demo.yaml # spin-forever killed by epoch timeout after 2s
│   ├── memory-limits-demo.yaml   # oom-job rejected by StoreLimits before code runs
│   ├── sandbox-demo.yaml         # FS cap: read-allowed vs read-denied
│   ├── network-sandbox.yaml      # Network cap: connect-allowed vs connect-denied
│   └── three-stage.yaml          # Simple 3-step sequential pipeline
├── wit/
│   └── task.wit         # WIT interface: fluxion:task/processor
├── mcp.json             # MCP server config (copy to project root, adjust binary path)
└── docs/
    ├── spec.md
    ├── tech-stack.md
    ├── data-model.md
    ├── implementation-guide.md
    └── adr/
```

## Data directory (`FLUXION_HOME`)

Run history (`runs.db`), the worker registry (`registry.db`) and the worker CAS
(`cas/`) live in the data directory:

| Setting | Data directory |
|---------|----------------|
| `FLUXION_HOME=/path` | `/path` (also the way to run several instances on one host) |
| otherwise | `$HOME/.fluxion` |
| neither `FLUXION_HOME` nor `HOME` set | **error** (nothing is written to the current directory); set `FLUXION_HOME` |

`runs.db` can also hold the **outputs of finished jobs** (so `retry` can reuse
them; being introduced in #387). Job outputs may contain sensitive data: they
are kept per run and deleted together with the run by `fluxion runs prune --before <days>`.

The compiled-component cache follows `XDG_CACHE_HOME`, else `$HOME/.cache`. In an
environment without `HOME` it falls back to `$FLUXION_HOME/cache`.

## YAML Workflow Format

```yaml
name: my-workflow
version: "1.0"

jobs:
  step-a:
    component: path/to/component.wasm
    input: "payload string"
    permissions:
      filesystem:
        read: [/tmp/data]
        write: [/tmp/out]
      network:
        allow: ["93.184.216.34:443"] # IP-based allowlist only (no hostnames)
      limits: # ⚠️ must be nested under permissions:
        memory_mb: 64
        timeout_secs: 10

  step-b:
    component: path/to/other.wasm
    depends_on: [step-a] # DAG edge; multiple deps allowed
    permissions:
      filesystem:
        read: [/tmp/out]
      network:
        allow: [] # empty = deny all
      limits:
        memory_mb: 32
        timeout_secs: 5
```

> **Network**: `network.allow` is an allowlist of destination addresses; everything else
> (including TCP/UDP socket creation when the list is empty) is denied. Since the move to
> wasmtime 48 the underlying WASI default is "deny", and fluxion enables TCP/UDP only when
> `allow` is non-empty (every connect is still checked against the list).

> **`when` and failures**: `when: "<job>.status == 'SUCCESS'"` etc. decide whether a job runs or
> is skipped. Failure handlers are **not supported**: `when: "<job>.status == 'FAILED'"` is
> rejected by `fluxion validate`, because a failed job cancels everything that depends on it and
> a failure elsewhere stops the run, so such a job could never run (#392).

> **Gotcha**: `limits` must be written **under `permissions:`**, not at the job top level.
> A top-level `limits:` key is silently ignored — memory and timeout use their defaults (256 MB / 60 s).

## Examples

### vehicle-pipeline — validate failure + retry

Row 184 of the generated data has `year=1999` (invalid). `validate` rejects it and the run fails.
Fix the CSV and retry from `validate` — only `validate` and `export` re-run:

```bash
fluxion run examples/vehicle-pipeline.yaml
# → FAILED at validate (year=1999 at row 184)

# Fix the bad row
RUN_ID=<run-id from above>
sed -i 's/,1999,/,2019,/' ~/.fluxion-pipeline/normalized.csv

fluxion retry $RUN_ID --from validate
# → validate ✅  export ✅
```

### resource-limits-demo — epoch timeout

`spin-forever` iterates `u64::MAX` times. With `timeout_secs: 2`, the wasmtime epoch ticker
kills it at the next loop back-edge after ~2 s. `fast-sum` (1M iters) completes normally:

```bash
fluxion run examples/resource-limits-demo.yaml
# spin-forever  FAILED   2.01s   (Timeout after 2s)
# fast-sum      SUCCESS  0.01s
```

### memory-limits-demo — StoreLimits OOM

`oom-job` tries to allocate 10 MB within a 1 MB limit. `StoreLimits` rejects the instantiation
before any user code runs — the failure is near-instant:

```bash
fluxion run examples/memory-limits-demo.yaml
# ok-job   SUCCESS  0.02s
# oom-job  FAILED   0.00s   (OOM: component exceeded memory_mb=1 limit)
```

### map-reduce-demo — static foreach + reduce

`transform` is expanded into one child per item (static fan-out);
`aggregate` collects all outputs via `input_from` + `reduce`:

```bash
fluxion run examples/map-reduce/workflow.yaml
# transform.0  succeeded   0.01s
# transform.1  succeeded   0.01s
# transform.2  succeeded   0.01s
# aggregate    succeeded   0.01s
```

YAML structure:

```yaml
name: map-reduce-demo
jobs:
  transform:
    component: hello.wasm
    input: '["alpha", "beta", "gamma"]'
    foreach: "$[*]"             # fan-out: one child job per item

  aggregate:
    component: hello.wasm
    depends_on: [transform]
    input_from: transform       # collect all transform outputs
    reduce: json_array          # wrap outputs as a JSON array
```

**`reduce` modes:**

| Mode | Behaviour |
|------|-----------|
| `json_array` *(default)* | Wraps each child output as a JSON array element |
| `concat` | Concatenates raw bytes |
| `json_merge` | Deep-merges JSON objects |
| `{ custom: path/to/reducer.wasm }` | Pipes all outputs through a custom Wasm reducer |

### foreach and `when`

A `when:` on a foreach job (static or dynamic) is inherited by every child: when
it is false, all children are Skipped (none runs), and a fan-in (`input_from`)
that depends on the skipped group is Skipped too. Previously the `when` was
silently dropped and the children ran regardless (#393).

### Dynamic foreach (runtime fan-out)

A job with `foreach` but **no** `input` is a dynamic foreach: once its single
dependency finishes, it is expanded from that dependency's output
(`examples/dynamic-fanout.yaml`: `fetch` -> `process.0`, `process.1`, ... -> `aggregate`).

Constraints (checked by `fluxion validate` and at run time):

- exactly **one** dependency (the array is taken from its output);
- cannot be combined with `input_from`: a dynamic foreach is expanded from a single
  dependency's output, so a two-level nest (a dynamic foreach whose children are
  received via `input_from` by another dynamic foreach) is **not supported** and
  `fluxion validate` rejects it (#413; the earlier "nested foreach" #122 was not
  implemented this way);
- `fail_fast` works like static foreach. `retry` reuses saved outputs (#387): the
  dependency and the children that succeeded are **not re-run** (this includes jobs
  with side effects), and only the named child (`--from process.1`) or the
  fan-in re-runs, using the saved outputs of the others. The group is re-expanded
  from the saved dependency output; if any needed output is missing (old run, size
  limit) or the element count differs from the previous run, the whole group
  (dependency, children, fan-in) is re-run instead.

### Workers and TLS

`workers_srv:` (DNS SRV discovery) cannot be combined with static workers that
have `tls:`. DNS SRV records carry no scheme, so SRV-resolved workers are
contacted over plain `http://` with no mTLS. `fluxion validate` rejects the
combination, and `run` / `retry` refuse it too. List all workers statically under
`workers:` (with `tls:` and `https://` URLs), or drop `tls:` (#412).

### DNS SRV worker order and load balancing

SRV-resolved workers are sorted deterministically: priority ascending, then
weight descending within a priority (weight 0 last, as RFC 2782 asks for "a very
small chance"), then target and port. Random weighted selection is not used.
The SRV weight is **not** copied into the worker's load-balancing weight (SRV
workers keep weight 1), and SRV workers are appended after the static `workers:`.
How the order is used depends on the load-balancing strategy:

| strategy | effect of the SRV order |
|---|---|
| round-robin | the primary rotates over all workers, so priority does not make a lower-priority worker wait; the order is the rotation and failover order |
| weighted | weights are those of `workers:` (SRV workers: 1); the order only decides failover order and which worker owns a weight slot |
| least-conn | the worker with the fewest active jobs wins; on a tie the earlier (higher-priority) worker is chosen |

## MCP Integration

Fluxion exposes an MCP server for use with Claude Code or any MCP-compatible AI editor.

Update the binary path in `mcp.json` and place it in your project root:

```json
{
  "mcpServers": {
    "fluxion": {
      "command": "/path/to/fluxion/target/debug/fluxion",
      "args": ["mcp-serve"]
    }
  }
}
```

Available tools:

| Tool              | Description                              |
| ----------------- | ---------------------------------------- |
| `workflow_run`    | Run a YAML workflow by path              |
| `workflow_retry`  | Retry a previous run from a specific job |
| `runs_list`       | List recent runs (newest first)          |
| `workflow_status` | Get status of a specific run             |
| `workflow_logs`   | Get per-job logs of a specific run       |

## E2E Tests

Integration tests are marked `#[ignore]` (they require pre-built Wasm components):

```bash
# Run E2E tests (all three scenarios)
cargo test --package fluxion-host --test e2e -- --ignored

# vehicle-pipeline validate→retry flow     (~2s)
# resource-limits spin-forever timeout     (~2s)
# memory-limits OOM enforcement            (<1s)
```

## Python Components

Fluxion supports Python components built with [componentize-py](https://github.com/bytecodealliance/componentize-py).

### Prerequisites

- Python 3.10+
- `componentize-py` 0.13+: `pip install componentize-py`

### WIT Interface

Python components implement the `processor` interface defined in `wit/task.wit`:

| Type        | Field      | Python type              |
| ----------- | ---------- | ------------------------ |
| `TaskInput` | `content`  | `bytes`                  |
| `TaskInput` | `metadata` | `list[tuple[str, str]]`  |
| `TaskOutput`| `content`  | `bytes`                  |
| `TaskOutput`| `metadata` | `list[tuple[str, str]]`  |

### Quickstart

**1. Generate a stub** (`task.py`) from the WIT interface:

```bash
fluxion build python task.py --stub
```

This creates `task.py` with dataclass definitions and a default `process` implementation:

```python
from dataclasses import dataclass, field

@dataclass
class TaskInput:
    content: bytes = b""
    metadata: list[tuple[str, str]] = field(default_factory=list)

@dataclass
class TaskOutput:
    content: bytes = b""
    metadata: list[tuple[str, str]] = field(default_factory=list)

def process(input: TaskInput) -> TaskOutput:
    """Default implementation — override with your logic."""
    return TaskOutput()
```

**2. Implement your logic** in `task.py`:

```python
def process(input: TaskInput) -> TaskOutput:
    message = input.content.decode("utf-8", errors="replace")
    result = f"hello from Python: {message}".encode()
    return TaskOutput(content=result)
```

**3. Build the Wasm component**:

```bash
fluxion build python task.py -o task.wasm
```

**4. Run it directly**:

```bash
fluxion component run task.wasm --input "world"
# → hello from Python: world
```

**5. Use it in a workflow**:

```yaml
name: python-pipeline
jobs:
  greet:
    component: "task.wasm"
    input: "world"
```

```bash
fluxion run workflow.yaml
```

### Version Constraints

| Dependency        | Minimum | Notes                                    |
| ----------------- | ------- | ---------------------------------------- |
| Python            | 3.10    | Dataclass field typing requires 3.10+    |
| componentize-py   | 0.13    | WIT world `task-component` support       |
| cargo-component   | 0.13    | Required for Rust components only        |

## Benchmarks

Criterion benchmarks covering the full scheduler hot-path (wasmtime compile + execute):

```bash
# Quick start (builds hello.wasm if needed)
./scripts/bench.sh

# Run a specific group
./scripts/bench.sh workflow_run

# Bencher output format (used in CI)
./scripts/bench.sh -- --output-format bencher
```

Benchmark groups:

| Group | What it measures |
|-------|-----------------|
| `cache` | ComponentCache load hit vs cold compile |
| `dag_build` | DAG topological sort for 50 / 200 jobs |
| `run_component` | Single `hello.wasm` execution (warm cache) |
| `workflow_run/sequential/{1,3,5}` | Full scheduler run — N-job chain |
| `workflow_run/parallel/{1,3,5}` | Full scheduler run — N independent jobs |

CI automatically posts benchmark results as PR comments via `bench.yml`.

## OCI Registry

Push and pull Wasm components to/from OCI-compatible registries:

```bash
# Set up a local registry (optional)
docker run -d -p 5000:5000 registry:2

# Push a component
fluxion registry push components/hello/target/wasm32-wasip1/debug/hello.wasm \
  localhost:5000/fluxion/hello:latest

# Pull a component (auto-pulls before execution)
fluxion run examples/oci-registry.yaml
```

In YAML workflows, reference registry components via `oci_ref`:

```yaml
jobs:
  greet:
    component: ignored.wasm   # required by the schema; ignored when oci_ref is set
    oci_ref: localhost:5000/fluxion/hello:latest
    input: '{"name":"World"}'
```

> `component` is currently a required field even when `oci_ref` is used; the
> value is a placeholder and is not read.

## Status

| Phase   | Description                                | Status  |
| ------- | ------------------------------------------ | ------- |
| Phase 1 | Wasm component runtime + CLI               | ✅ Done |
| Phase 2 | YAML workflow + DAG scheduler              | ✅ Done |
| Phase 3 | Capability sandbox (FS / network / limits) | ✅ Done |
| Phase 4 | Persistence (SQLite) + retry from any job  | ✅ Done |
| Phase 5 | OpenTelemetry tracing                      | ✅ Done |
| Phase 6 | MCP server (5 tools)                       | ✅ Done |

Changes are recorded in [CHANGELOG.md](CHANGELOG.md): add an entry under `[Unreleased]` in the same PR,
and rename it to the version when tagging a release.

## Analysis / 分析

- [Analysis](docs/analysis.md) (Japanese): guidelines for changes, assessment, and improvements / 改修の指針・観点別の評価・改善点
- [Metrics](docs/metrics.csv): weekly commits, pull requests, and issues / 週ごとのコミット・PR・Issue など

## License

MIT


## 設計判断 / Architecture decisions

[ADR 一覧](docs/adr/README.md) — 設計判断、根拠資料、未決定事項。
