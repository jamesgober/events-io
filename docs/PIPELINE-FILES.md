# Pipeline files

A pipeline file defines pipelines without code. It is a strict subset of TOML, so editors highlight it and anyone can read it. The engine loads it with `Engine::load(path)` or `Engine::load_str(text)`, and a pipeline from a file is the same as one built in code: both resolve to the same definition, recorded in the ledger.

```rust
let engine = events_io::Engine::open("./data/events")?;
engine.handler("media.thumbnails", thumbnails)?;
engine.handler("search.index", index)?;
engine.load("pipelines/listing.toml")?;
```

Handlers are still Rust code. A file names them; it never holds code, and it never holds secrets: keys and credentials come from the application through the builder.

## An example

```toml
# What happens when a listing goes live.
[pipeline.listing_published]
on = "listing.published"
timeout = "10m"                 # the default for every step below

[[pipeline.listing_published.step]]
name = "thumbnails"
run = "media.thumbnails"
timeout = "2m"
attempts = 5
backoff = "1s..10m"

[[pipeline.listing_published.step]]
name = "index"
run = "search.index"
after = ["thumbnails"]
heartbeat_timeout = "30s"
```

This is the same pipeline as:

```rust
Pipeline::new("listing_published")
    .on("listing.published")
    .policy(Policy::new().timeout(Duration::from_secs(600)))
    .step(Step::new("thumbnails").run("media.thumbnails")
        .timeout(Duration::from_secs(120))
        .retries(Retry::attempts(5).backoff(Duration::from_secs(1), Duration::from_secs(600))))
    .step(Step::new("index").run("search.index").after(["thumbnails"])
        .heartbeat_timeout(Duration::from_secs(30)))
```

## Pipelines

`[pipeline.NAME]` starts a pipeline. Its steps are `[[pipeline.NAME.step]]` tables, in order. Steps may come before or after the pipeline's own table.

| Key | Value | Meaning |
|---|---|---|
| `on` | a string or an array of strings | the topic patterns that start a run: a literal topic, `*` for one segment, a trailing `#` for one or more |
| `cron` | string | a cron expression (five fields, UTC) whose every tick starts a run; see `docs/API.md`, Cron triggers. A pipeline needs `on`, `cron` or both |
| `catch_up` | `"one"` or `"none"` | for ticks missed while the engine was down: one run at start, for the latest (default), or none |
| `compensate_on_cancel` | `true` or `false` | whether a cancelled run's completed steps are compensated before it ends (default `false`) |
| `sealed` | `true` or `false` | whether the run's data (event payload, headers, dedupe key, step outputs, checkpoints, outbox items) is encrypted in the ledger (default `false`). Needs feature `seal` and a key from `Builder::seal_key`; the key never goes in the file. See `docs/API.md`, Sealing |
| `attempts`, `backoff`, `timeout`, `heartbeat_timeout`, `stall_timeout`, `max_replacements` | see [Policy keys](#policy-keys) | defaults for every step of this pipeline |

## Steps

| Key | Value | Meaning |
|---|---|---|
| `name` | string, required | unique within the pipeline |
| `run` | string | the handler to run; without it, the handler named like the step |
| `after` | a string or an array of strings | the steps this one waits for. With no `after` anywhere, steps run in order; with any, the pipeline is a graph |
| `input` | string | a step whose output is this step's input, instead of the event payload |
| `when` | string | a condition predicate registered with `Engine::condition` |
| `when_header`, `when_output` | string | a condition on an event header, or on the output of a step that comes before |
| `equals`, `not_equals` | string | what `when_header` or `when_output` compares with; with neither, the condition is that the header exists or the step completed |
| `compensate` | string | the handler that undoes this step if its run fails for good, or is cancelled with `compensate_on_cancel` |
| `delay` | a duration, at most `"365d"` | makes this a timer step that waits this long, then completes |
| `wait_cron` | string | makes this a timer step that waits for the next tick of a cron expression, then completes |
| `kind` | `"db_write"`, `"notify"`, `"email"` or `"http"` | makes this a built-in step, in place of `run`; it needs its seam configured in code (`Builder::database`; `Builder::notifier` or `notify_topic`; `Builder::smtp` and `wire_key`; `Builder::http`, `security_sink` and `wire_key`) |
| `method` | `"GET"`, `"POST"`, `"PUT"`, `"PATCH"` or `"DELETE"` | an HTTP step's method; required with `kind = "http"`, and only there |
| `url` | string, `http` or `https`, at most 2 KiB | an HTTP step's URL; required with `kind = "http"`, and only there |
| `headers` | an array of `"name: value"` strings | an HTTP step's fixed headers, at most 32; only with `kind = "http"` |
| `effect` | `"at_least_once"` (default) or `"at_most_once"` | what happens when the engine cannot tell whether the step's effect happened (below) |
| policy keys | see below | this step's own settings |

A step has at most one condition. When it is false the step is skipped: it has no output, and the steps after it run as if it had completed.

```toml
[[pipeline.welcome.step]]
name = "gift"
when_header = "tier"
equals = "gold"

[[pipeline.welcome.step]]
name = "survey"
when = "is_new_customer"
```

A run that fails for good with completed steps to undo runs their `compensate` handlers, one at a time, the step completed last first. Each gets the step's output as its input and the step's idempotency key, under the step's own policy. The run then ends compensated, or in the dead-letter queue if a compensation fails for good (`docs/API.md`, Sagas).

```toml
[pipeline.order]
on = "order.placed"
compensate_on_cancel = true

[[pipeline.order.step]]
name = "reserve"
run = "stock.reserve"
compensate = "stock.release"

[[pipeline.order.step]]
name = "charge"
run = "payments.charge"
compensate = "payments.refund"
```

A step is retried until its result is recorded, so a crash between its effect and the record makes the effect again: at least once, and exactly once where the target honours the step's idempotency key. A step whose target cannot, and whose effect must not happen twice, says `effect = "at_most_once"`. Its start is recorded, durably, before its handler runs; if the engine stops or the worker is replaced before the result is recorded, or the handler panics or returns `StepError::unknown`, the step is not run again and the run goes to the dead-letter queue as `EffectUnknown`. Find out whether the effect happened, then replay the run (the step runs again) or discard it. A failure the handler reports is still retried. Compensations always run at least once.

```toml
[[pipeline.order.step]]
name = "wire"
run = "bank.wire"
effect = "at_most_once"
```

A built-in step names its kind and the step whose output it takes, and no handler:

```toml
[[pipeline.signup.step]]
name = "save"
kind = "db_write"
input = "build"
```

An HTTP step's request is part of the definition, stored with the pipeline. Its body is the input step's output (none for `GET` and `DELETE`). Credentials never go in a file: headers such as `authorization` and `cookie` are refused here, and come from code through `HttpConfig::credential` (`docs/API.md`, HTTP).

```toml
[[pipeline.order.step]]
name = "submit"
kind = "http"
method = "POST"
url = "https://api.example.com/v1/orders"
headers = ["content-type: application/json"]
input = "build"
```

A timer step (`delay` or `wait_cron`, not both) runs no handler, so it takes no `run`, `when`, `compensate` or `effect = "at_most_once"`. Its deadline is recorded when it starts waiting and kept across restarts.

```toml
[pipeline.digest]
cron = "0 7 * * mon-fri"
catch_up = "none"

[[pipeline.digest.step]]
name = "build"
run = "digest.build"

[[pipeline.digest.step]]
name = "cool_off"
delay = "15m"

[[pipeline.digest.step]]
name = "send"
run = "digest.send"
```

## Policy keys

A step's setting wins over its pipeline's, which wins over the engine's.

| Key | Value | Meaning |
|---|---|---|
| `attempts` | integer, 1 to 100 | attempts in all, the first one included |
| `backoff` | `"MIN..MAX"` | the wait between attempts starts at `MIN` and doubles up to `MAX`, with jitter |
| `timeout` | duration | the most one attempt may run |
| `heartbeat_timeout` | duration | the most a handler may go without a heartbeat |
| `stall_timeout` | duration | the most a handler may go without progress |
| `max_replacements` | integer, 0 to 100 | workers replaced for one step before the run goes to the dead-letter queue |

`attempts` and `backoff` are one setting: a step that sets either one replaces both from the level above, with the default for the one it leaves out (5 attempts, `"1s..10m"`).

A duration is a whole number and a unit: `ms`, `s`, `m`, `h` or `d`, such as `"500ms"` or `"90s"`. Timeouts are above zero and at most 365 days.

## Deployment

A file may say what kind of engine it is for. It may share a file with pipelines.

```toml
[node]
mode = "connect"
```

| `mode` | The engine that loads the file |
|---|---|
| `"single"` | owns its ledger and does not listen |
| `"engine"` | owns its ledger and listens (`Builder::listen`) |
| `"connect"` | is built with `Builder::connect` |

A file cannot choose how an engine is built: it is loaded into one already built, and keys never go in files. So `mode` is a check. An engine built another way refuses the file at the `mode` key, naming the builder call for that mode, or the value that matches the engine. A file without `[node]` loads into any engine.

There is no table for where a handler runs. A handler runs wherever it is registered: in the engine's own process, or in any process built with `Builder::connect` that calls `Engine::handler`, and the engine sends its tasks there. A `[service."NAME"]` table is refused with that advice.

## The format

What TOML has, and this format keeps:

- comments, from `#` to the end of the line;
- `[table]` and `[[array.of.tables]]` headers, with bare keys (`A-Z a-z 0-9 _ -`) or quoted ones;
- `key = value`, where a value is a basic string (`"..."`, with the escapes `\b \t \n \f \r \" \\ \uXXXX \UXXXXXXXX`), a literal string (`'...'`, no escapes), a decimal integer (with `_` between digits), `true`, `false`, or an array of these on one line;
- LF or CRLF line ends, and a UTF-8 byte order mark.

What it leaves out, and refuses with a reason: floats, dates and times, inline tables, multi-line strings and arrays, dotted keys (`a.b = 1`), hexadecimal, octal and binary integers.

Every key the format does not know is an error, so a misspelt key never passes in silence. A key or table given twice is an error.

## Errors

Every error names its line and column (counted from 1, columns in characters):

```text
line 7, column 1: unknown key "tmeout"
line 9, column 12: "attempts" must be between 1 and 100
line 3, column 7: floats are not supported
```

`Engine::load` checks every pipeline in a file before it defines any, so a file with one mistake defines nothing. What can only be checked against the engine (a handler that is not registered, a step that waits on itself) comes back as the same `DefineError` the builder gives.

Loading a file again is safe: a pipeline whose definition has not changed records nothing new, and one that changed becomes its next version. Runs already in flight finish on the version they started on.

## Limits

| What | Limit |
|---|---|
| file size | 1 MiB |
| keys in a file, table headers included | 4,096 |
| values in one array | 256 |
| parts in one table header | 8 |
| a key, or a pipeline, step or handler name | 128 bytes |
| steps in a pipeline | 256 |
| trigger patterns in a pipeline | 64 |
