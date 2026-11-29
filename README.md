# ascin

ascin is a prototype for a central monitoring and command bridge and a harness for collaborative tool use and development across agent threads. Its central hub will let participants define capabilities, connect execution chains, and exchange code and data across otherwise disconnected spaces. Simplicity, efficiency, speed, and scalability guide the design.

## The tools themselves are used to build and define ascin

The development tools used from outside the hub should also be registered with it. A managed agent with the appropriate access should be able to inspect ascin’s definitions and source, propose a change to either, test it, and submit it for review. Once approved, the change should reach other participants through the same publication and registration operations available to an outside developer.

A small starting set of tools can bring the hub online. From there, each registered tool can become an input to the development of another tool or of the hub itself.

One test of this principle is to ask a managed agent to add a tool that ascin lacks. The test succeeds when a second managed agent discovers and uses the reviewed version through an ordinary execution chain. If someone has to carry the patch between spaces or wire up the registry entry by hand, that step identifies a development capability the hub still needs.

The [initial design](DESIGN.md) describes jobs, packets, remote HTTP registration, and the 64-bit Linux and Windows deployment targets.

## Local project layout

Keep source, examples and documentation in this checkout. Use the Git-ignored `.ascin/state/` for the coordinator database, job logs and digest-addressed executables, and `.ascin/scratch/` for disposable experiments and verification runs. Cargo's ordinary checkout builds go under `target/`. Keep any toolchain installed specifically for this checkout under `.ascin/toolchain/`. On this Linux checkout, source `.ascin/toolchain/env` from the project root to use the local Rust and C compilers.

## Check and build in one maintenance job

Coordination registers the checkout as the live `coordination-source` role in `ascin.build-sources.v1`. The `ascin.maintenance.v1` JobType allows `coordination.check.v1` and `coordination.build.v1` to read that role. The receiver `ascin.coordination` binds the type to the set once at bootstrap. Opening a job pins both revision IDs. The worker resolves its working directory from that job on every claim. Cargo scratch files, logs and published binaries use worker-managed storage in the private state directory. A source-set pin identifies a live checkout mapping; a reproducible source snapshot would require a separate source revision. The prototype trusts the local Cargo processes with the host user’s filesystem access.

The [registry bootstrap](src/maintenance.sql) and [tool definitions](tools.json) seed SQLite. The external example client discovers the definitions and runs both tools under one job. Each receipt includes that job and its pinned bindings. Managed processes can use the same HTTP interface.

From this checkout, with Rust, Cargo and a native C toolchain installed, run the following in a shell. Reuse the project-local state directory between runs. This local prototype trusts the source checkout, its Cargo build scripts and the host user running the coordinator.

```sh
export ASCIN_TOKEN="$(python3 -c 'import secrets; print(secrets.token_hex(32))')"
export ASCIN_PORT=8765
umask 077
state_dir="$PWD/.ascin/state"
mkdir -p "$state_dir" .ascin/scratch
cargo build --locked
./target/debug/ascin "$PWD" "$state_dir" &
hub_pid=$!
# Once the coordinator prints its listening address:
python3 examples/build.py http://127.0.0.1:8765
```

Requests use the bearer token. `GET /registry` returns the source sets, job types, and receiver bindings. `GET /tools` lists the recipes. Open or recover a job with `PUT /jobs/{job-id}` and `{"receiver":"ascin.coordination","job_type":"ascin.maintenance.v1"}`. Inspect its pins with `GET /jobs/{job-id}`. Submit each call with `PUT /invocations/{call-id}` and `{"job":"<job-id>","tool":"coordination.build.v1"}`, then poll `GET /invocations/{call-id}`. A retry with the same job and tool returns the original receipt. Reusing the call ID with another job or tool returns a conflict. A caller cannot override the checkout or source set through either request.

On first startup with a stage-one database, coordination migrates it transactionally. Already completed calls retain their original receipts with a null job. Previously queued calls acquire a dedicated migration job so they can finish against the original checkout. New calls require an explicit maintenance job.

Find the executable at `$state_dir/artifacts/<artifact_sha256>` and the tool output at `$state_dir/logs/call-<id>.log`. Stop the demonstration hub with `kill "$hub_pid"`. Starting a coordinator again with the same source and state directories retains the definitions and call history, resumes queued calls, and marks unfinished running calls interrupted for inspection. Cargo children can outlive a killed hub; inspect an interrupted build before submitting a fresh ID. The source is a live checkout and the registration seed is compiled into the hub in this first slice. Keep changes to tool definitions under new version IDs.

## Project tracking

Keep design decisions and proposed acceptance cases in [DESIGN.md](DESIGN.md). The next takeover demonstration needs a registered candidate check and activation handoff to a versioned host launcher.
