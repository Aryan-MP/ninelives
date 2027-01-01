<picture>
  <source media="(prefers-reduced-motion: reduce) and (max-width: 600px)" srcset="assets/banner-phone-still.webp">
  <source media="(prefers-reduced-motion: reduce)" srcset="assets/banner-still.webp">
  <source media="(max-width: 600px)" srcset="assets/banner-phone.webp">
  <img src="assets/banner.webp" width="100%" alt="Nine Lives: runs AI agent jobs that survive the death of their worker. 195 workers killed, 0 jobs lost. Nine glass tubes of light; when one goes out, the one beside it takes over.">
</picture>

# Nine Lives

A runner for AI agent jobs that survive the death of the machine running them.

An agent opens a pull request, and its worker dies before it can write that down. Start the job again and you get a second pull request; give up and the job is lost. Nine Lives writes down exactly what it is about to do before it does it, so the next worker can finish the job without doing things twice. Where that is impossible, it stops and asks a person.

This is a learning project, built in stages. **Stage 1, this one, is the crash-safe core.** The model is a script and the outside service is a fake, so everything here is free and repeatable. There is no sandbox and no real AI model yet.

## See it

```
$ make db demo

A runner that starts the job again
  worker-1 opened the pull request, then died (signal: killed)
  step 0  append_file  workspace  written by owner 2, sent 0 times
  step 1  create_pr    keyed      written by owner 2, sent 0 times
  step 2  read_file    read       written by owner 2, sent 0 times
  job: done, by worker-2.  Pull requests that really exist: 2

Nine Lives
  worker-1 opened the pull request, then died (signal: killed)
  step 0  append_file  workspace  written by owner 1, sent 0 times
  step 1  create_pr    keyed      written by owner 1, sent 2 times
  step 2  read_file    read       written by owner 2, sent 0 times
  job: done, by worker-2.  Pull requests that really exist: 1
```

Nine Lives sent the request twice as well. The second time it sent the same words with the same key, so the service knew it.

## Quick start

Needs Go 1.27 and Docker.

```
make db         # Postgres in a container, on port 55432 of this machine only
make demo       # the output above
make test       # unit and integration tests
make killtest   # every scenario once
```

To run the parts yourself:

```
export NINELIVES_DB=postgres://ninelives:ninelives@127.0.0.1:55432/ninelives
go build -o bin/ninelives ./cmd/ninelives
bin/ninelives world &      # the fake outside service
bin/ninelives api &        # takes jobs on port 8099
bin/ninelives worker &     # start as many as you like, and kill them
bin/ninelives submit examples/hello.json
bin/ninelives show 1
```

## How it works

```mermaid
flowchart LR
  cli[CLI] -->|submit| api[API]
  api --> pg[(Postgres<br/>queue, leases,<br/>journal, checkpoints)]
  w1[worker] <-->|claim, renew,<br/>write down| pg
  w2[worker] <--> pg
  model[model<br/>scripted for now] --- w1
  w1 --> files[job's files<br/>a fresh folder per owner]
  w1 -->|with a key| out[outside service]
```

1. A worker takes a job for a limited time, its **lease**, and keeps renewing it. If the worker dies, the lease runs out and another worker takes the job.
2. Each new owner gets a higher number, the **epoch**. Every database write carries it, so a worker that was only frozen can't write over the new owner.
3. The model picks one action. The worker stores the exact request, the **intent**, and only then acts.
4. The result and a copy of the job's files are stored in one transaction.

After a crash, an intent without a result is the open question: did it happen? The kind of tool decides.

| Kind | Example | What the next owner does |
|---|---|---|
| Read | read a file | does it again |
| Workspace | change a file | goes back to the last copy of the files, does it again |
| Key | open a pull request | sends the recorded request again with the same key |
| Search | post a comment | looks for it until the settle time is over; sends it again if it isn't there |
| Neither | send an email | stops as `unknown`; `ninelives settle ID yes` or `no` lets the job go on |

Just before a request leaves, a counter is stored. While it is zero, the request certainly never left, and even an email is safe to send. A lost reply takes the same path as a crash, because it is the same question.

## Does it work?

`cmd/killtest` starts real worker processes and ends them with `SIGKILL` at chosen points. The fake service keeps its own list of what really happened, so the runner doesn't mark its own homework. If a worker doesn't actually die at its point, the run fails as invalid. Each Nine Lives scenario states its expected outcome, bad ones included, and CI fails if the outcome is different.

What the words mean: **ok**, it happened as often as the task asked. **repeated**, it happened more often. **misled**, it happened once but the agent was told that it failed. **unknown**, stopped for a person, and it had happened. **false unknown**, stopped for a person, but nothing had happened.

<!-- results:start -->
Measured 2027-01-01 on darwin/arm64, go1.27.5, lease 1s, settle time 800ms. 3270 scenarios.

**Four runners, one kill.** Each worker is killed once, at each of the eight points, and a second one takes over.

| Runner | The model's wording | Service takes a key | Service can be searched | Neither |
|---|---|---|---|---|
| Starts the job again | the same | repeated 40, ok 40 of 80 | repeated 40, ok 40 of 80 | repeated 40, ok 40 of 80 |
| Starts the job again | different each time | repeated 40, ok 40 of 80 | repeated 40, ok 40 of 80 | repeated 40, ok 40 of 80 |
| Keeps finished steps, asks the model again, new key | the same | repeated 20, ok 60 of 80 | repeated 20, ok 60 of 80 | repeated 20, ok 60 of 80 |
| Keeps finished steps, asks the model again, new key | different each time | repeated 20, ok 60 of 80 | repeated 20, ok 60 of 80 | repeated 20, ok 60 of 80 |
| The same, with a key built from job and step | the same | ok (80) | repeated 20, ok 60 of 80 | repeated 20, ok 60 of 80 |
| The same, with a key built from job and step | different each time | misled 20, ok 60 of 80 | repeated 20, ok 60 of 80 | repeated 20, ok 60 of 80 |
| **Nine Lives** | the same | ok (80) | ok (80) | unknown 20, false unknown 10, ok 50 of 80 |
| **Nine Lives** | different each time | ok (80) | ok (80) | unknown 20, false unknown 10, ok 50 of 80 |

Steps that only read or change the job's files, all four runners: ok (960).

**Nine Lives, by what goes wrong.**

| What goes wrong | Key | Search | Neither |
|---|---|---|---|
| Killed: after-claim | ok (20) | ok (20) | ok (20) |
| Killed: after-model | ok (20) | ok (20) | ok (20) |
| Killed: after-intent | ok (20) | ok (20) | ok (20) |
| Killed: after-mark | ok (20) | ok (20) | false unknown (20) |
| Killed: in-flight | ok (20) | ok (20) | unknown (20) |
| Killed: after-effect | ok (20) | ok (20) | unknown (20) |
| Killed: after-result | ok (20) | ok (20) | ok (20) |
| Killed: before-finish | ok (20) | ok (20) | ok (20) |
| Killed twice: effect, then again | ok (10) | ok (10) |  |
| Killed twice: before sending, then after the effect | ok (10) | ok (10) |  |
| Killed once: the task wants the same write twice | ok (10) | ok (10) |  |
| reply lost | ok (10) | ok (10) | unknown (10) |
| 500, nothing happened | ok (10) | ok (10) | false unknown (10) |
| 500, but it happened | ok (10) | ok (10) | unknown (10) |
| 429 | ok (10) | ok (10) | ok (10) |
| 409 on the repeat | unknown (10) | ok (10) | unknown (10) |
| late, within the settle time | ok (10) | ok (10) | unknown (10) |
| late, beyond the settle time | ok (10) | repeated (10) | unknown (10) |
| late, no settle time |  | repeated (10) |  |
| search lags, within the settle time |  | ok (10) |  |
| search lags, beyond the settle time |  | repeated (10) |  |
| network delivers it twice | ok (10) | repeated (10) | repeated (10) |
| Frozen and woken late: before the send is marked | ok (10) | ok (10) | ok (10) |
| Frozen and woken late: between the last check and the send | ok (10) | repeated (10) | unknown (10) |

**Time from the death to the end of the job** (Nine Lives, killed once; the job has four short steps)

| Kind of step | Runs | Median | 95th percentile |
|---|---|---|---|
| read | 120 | 1.01 s | 1.04 s |
| workspace | 120 | 1.01 s | 1.04 s |
| keyed | 160 | 1.01 s | 1.03 s |
| lookup | 160 | 1.01 s | 1.04 s |

**Many jobs, trouble at random moments.**

| Trouble | Jobs finished | Times a job changed owner | Outside actions | Exactly once | Repeated | Missing | Wrong files |
|---|---|---|---|---|---|---|---|
| 195 workers killed | 1000 of 1000 | 190 | 10000 | 10000 | 0 | 0 | 0 |
| database restarted 3 times | 400 of 400 | 0 | 4000 | 4000 | 0 | 0 | 0 |
<!-- results:end -->

**What this says**

- Most of the protection comes from the key, not from the journal. A runner that builds its key from job and step is nearly as good and much simpler, as long as the model repeats itself word for word. When the wording changes, the service refuses the repeat, and the agent hears "failed" about something that worked.
- The comparison runners have no rules for services without keys, so they are bound to lose there. Those columns show the size of the problem, not clever engineering on our side.
- These are chosen points, repeated, not a sample of real crashes. The counts say how many of our points go wrong, not how often your job would.
- The time to recover is mostly the wait for the lease to run out (1 second here, 15 by default), plus whatever is left of the settle time for services that can only be searched. Here the settle time is shorter than the lease, so it doesn't show.

To repeat it: `make results` (a few minutes). Raw results are in [`results/`](results/).

## Known limits

- **It is not "exactly once".** Without a key, three things still cause a repeat: a request that arrives after the settle time, a search that lags longer than that, and a network that delivers a request twice. They are in the table. The settle time is a guess about the service, and no value is always right.
- **A frozen worker has one gap.** If it freezes between its last check and the send, and wakes up after losing the job, the request still leaves. Only the service can stop that, with a key.
- **`unknown` has false alarms.** A worker killed just before it sends an email leaves a job waiting for a person, although nothing was sent.
- **One action per model turn.** A batch that is half done can't be described by one intent, so there are no batch tools.
- **No sandbox.** There is no tool that runs commands yet, and file tools can't leave the job's folder. Don't add a shell tool before stage 2.
- **The model is a script.** It can change its wording, but it can't make a wrong decision after an error, as real models do.
- **Postgres is a single point of failure.** Workers wait while it is away for less than a lease. If it loses committed data, the journal is wrong and repeats are possible.
- Each worker runs one job at a time. Files are limited to 32 MB per job and copied whole after each change.
- The API has no login. It answers only on this machine and refuses requests from web pages.

## Decisions

| Decision | Why | What it costs |
|---|---|---|
| Postgres is both queue and journal | A job's state and its journal change together, or not at all | A lower ceiling than a real message broker |
| Resend the recorded request, don't ask the model again | Asked again, a model words it differently, and the service sees a new request | One more write per step |
| Keys are random and stored, not built from the job number | After the database is recreated, job 7 would reuse an old key and its request would be silently ignored | The key must be stored before the send |
| A 4xx is final only if it was the only attempt | "Already exists" on a repeat can mean that the first one worked | Some jobs stop for a person |
| One connection per request | Go's HTTP client can repeat requests on a broken reused connection, which the journal wouldn't see | Slower calls |
| A new folder for every owner | A late worker can't touch the new owner's files | Files are unpacked on every takeover |

## Earlier work

None of this is a new idea. These papers shaped the design:

- [2603.20625](https://arxiv.org/abs/2603.20625): agents that are restored send slightly different requests, which services take as new.
- [2609.29095](https://arxiv.org/abs/2609.29095): looking before you repeat can't give exactly-once when requests arrive late without a limit.
- [2611.23353](https://arxiv.org/abs/2611.23353): preventing repeats and recovering are two different things.
- [2611.31554](https://arxiv.org/abs/2611.31554): a third of harmful recoveries were not repeats at all.

## Next

Stage 2 puts each job in a locked container. Stage 3 adds a real model. Then traces and cost, then Kubernetes on a laptop.

MIT licence.
