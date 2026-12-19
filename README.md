# pyinfra-collector

Collect [pyinfra](https://pyinfra.com) facts across the entire inventory. Use
the returned mapping in the same deploy. Optionally persist it with `FactStore`
to read the values in a later invocation.

## Collect and use a fact

`collect(fact, *args, include=..., **kwargs)` collects one fact across the
inventory, regardless of `--limit`. It returns a mapping of successful host
names to values without reading or writing storage. Collection happens during
deploy preparation, before the caller adds operations that use the mapping. No
database is opened or created unless the deploy explicitly uses `FactStore`.

For example, `publish_kernels.py` collects kernel versions and passes the
complete mapping to a template:

```python
from pyinfra.facts import server
from pyinfra.operations import files

from pyinfra_collector import collect

kernels = collect(server.KernelVersion)

files.template(
    src="kernels.j2",
    dest="/var/tmp/fleet-kernels",
    kernels=kernels,
)
```

The template, `kernels.j2`, contains:

```jinja2
{% for node, version in kernels.items() %}
{{ node }} {{ version }}
{% endfor %}
```

Run the deploy with your inventory:

```sh
pyinfra inventory.py publish_kernels.py
```

Each collection call declares its complete request. For multiple facts, call
`collect()` for each fact. Pass fact arguments as normal positional or keyword
arguments, such as `collect(files.File, "/etc/example.conf")`, where `files` is
`pyinfra.facts.files`.

### Parallel collection and shared results

Collection uses pyinfra's host connectors and `state.fact_pool`. It reuses
existing connections and connects other selected hosts through pyinfra.
Connections opened only for collection close after use. Deployment connections
stay open for pyinfra to manage.

Connection and fact work run concurrently up to pyinfra's `PARALLEL` limit. A
capped pool processes hosts in waves. With `PARALLEL=1`, collection is serial.
Concurrent requests to the same host use its connector one at a time.

Equivalent calls in one pyinfra state share a single collection. Calls are
equivalent when their fact id, arguments, and `include` predicate object match.
The first caller collects the values. Concurrent callers wait for that result.
Later callers reuse it. Each caller receives an independent copy.

This cache belongs to the collector. Native `host.get_fact()` calls do not reuse
it. With pyinfra 3.10.0, those calls fetch the fact again. Use equivalent
`collect()` calls to share the mapping between deploys in one state.

Callers do not wait for other hosts to reach `collect()`. The call also works
inside a deploy branch that only some hosts execute. No barrier or lifecycle
callback is needed, and `PARALLEL` can be smaller than the inventory.

Unavailable hosts are omitted, as described below. Unexpected collection errors
raise for every caller. Later calls for that request in the same state also
raise rather than retrying. Explicit storage failures do not change the cached
collection result.

### Collection output

Normal output prints one collection heading per pyinfra state. Each successful
result reports its short fact name with pyinfra's host prefix as it arrives:

```text
    Collecting facts from hosts...
    [lotus.rw.example.org] SHA512Fingerprint
    [albatross.fo.example.net] SHA512Fingerprint
    [lotus.rw.example.org] KernelVersion
    [albatross.fo.example.net] KernelVersion
```

These lines appear at all verbosity levels. Each result uses a new line. Results
are not combined into one line per host. Their order depends on when hosts
finish collection. There are no per-fact start or completion messages. The
collection heading uses the same indentation as other preparation output. A
blank line follows each completed request to separate it from later output.
Calls that reuse a shared result do not add a blank line.

Collector messages do not include fact values or arguments. Pyinfra's own
verbose output can include fact arguments, commands, and command output.
Excluded hosts and failed results do not produce a fact-name line. Successful
`None` values do produce a line. Unexpected errors still raise.

Messages appear during operation preparation, when the deploy calls `collect()`,
not before pyinfra's preparation heading. Separate requests report separately.
Calls that reuse a shared result do not repeat the messages.
`FactCollector.run()` reports each queued collection in the same way.

### Collection scope

`collect()` applies its predicate to every host in the inventory. Only matching
hosts enter the collection pool. `--limit` restricts deployment operations, not
collection. Connecting a host for collection does not add it to the deployment
targets.

For example, this command collects across the inventory but renders and writes
the kernel list only on `publisher`:

```sh
pyinfra inventory.py publish_kernels.py --limit publisher
```

A rejected host needs no connection for collection. Pyinfra can still connect
that host independently if it is a deployment target.

### Filtering hosts

The `include` predicate receives the host and the fact class. Only hosts for
which it returns true contribute. Excluded hosts are not contacted for the
requested fact. Define a shared predicate in `shared_predicates.py`:

```python
from pyinfra.api.host import Host

from pyinfra_collector.typedefs import FactClass


def web_hosts(host: Host, fact: FactClass) -> bool:
    """Return whether the host belongs to the web group."""
    return "web" in host.groups
```

Import that predicate into the deploy:

```python
from pyinfra.facts import server
from shared_predicates import web_hosts

from pyinfra_collector import collect

kernels = collect(server.KernelVersion, include=web_hosts)
```

Predicates run before collection connection work starts. A predicate must use
local metadata, such as the host name, groups, or inventory data. It must not
read remote facts or require a connection. This rule also applies when the host
already has a connection for deployment.

Reuse the same predicate object when calls must share a filtered collection.
Deploy files run separately for each host, so functions defined in those files
are different objects. Put shared predicates in an imported Python module.

### Missing hosts and values

A host that cannot connect, times out, or fails to collect its fact is absent
from the returned mapping. Other selected hosts still contribute. Native fact
failures remain local to collection and do not mark deployment targets failed.
Invalid fact arguments and other unexpected errors still raise.

Collection does not fill missing values from SQLite. It also does not write a
default value or delete existing observations for an unavailable host. The
caller decides whether to use old values, reject incomplete results, or change
the stored observations. Successful `None` values remain in the mapping.

Equivalent calls in one state reuse the same result, including omissions. They
do not retry an unavailable host during that state.

## Persist values between invocations

Collection does not persist automatically. To save values for another run, write
them explicitly with `FactStore.record_for()`. The collection deploy,
`collect_facts.py`, contains:

```python
from pyinfra.facts import server

from pyinfra_collector import FactStore, collect

kernels = collect(server.KernelVersion)
with FactStore() as store:
    changed = store.record_for(server.KernelVersion, kernels)
```

`record_for()` saves only the nodes in the mapping and returns the number of new
or changed values. A successful result refreshes its timestamp even when its
value is unchanged or `None`. Omitted nodes retain their values and observation
times. An empty mapping changes nothing. `record_for()` uses the call time as
the observation time. For a delayed write or retry, pass the original collection
time to `record_observed_for()`.

The publishing deploy, `publish.py`, reads the store without collecting again:

```python
from pyinfra.facts import server
from pyinfra.operations import files

from pyinfra_collector import FactStore

with FactStore() as store:
    kernels = store.latest_for(server.KernelVersion)

files.template(
    src="kernels.j2",
    dest="/var/tmp/fleet-kernels",
    kernels=kernels,
)
```

Run collection first. Run publishing only if collection succeeds. Use the same
working directory for both invocations so they share the default database:

```sh
pyinfra inventory.py collect_facts.py && pyinfra inventory.py publish.py
```

Collection runs during preparation, including dry runs and debug preparation. It
does not access SQLite. If a deploy explicitly calls `record_for()` during
preparation, that call writes to the controller-local store even in a dry run.

### Use recent stored values when live collection fails

Collect live values first. If your deploy validates results, remove invalid
entries before calling `record_for()`. Record only new collection results, not
values read from storage or reused from a previous call to `collect()`.

This deploy uses a stored kernel version only for a current inventory member
without a live result. The stored value must be less than one hour old. Run this
deploy on the publisher with `--limit publisher`.

```python
from datetime import UTC, datetime, timedelta

from pyinfra import state
from pyinfra.facts import server
from pyinfra.operations import files

from pyinfra_collector import FactStore, collect

members = {node.name for node in state.inventory}
live = collect(server.KernelVersion)
observed_at = datetime.now(UTC)
with FactStore() as store:
    store.record_observed_for(server.KernelVersion, live, observed_at)
    cached = store.latest_observed_for(server.KernelVersion, timedelta(hours=1))

kernels = {node: value for node, (value, _) in cached.items() if node in members}
kernels.update(live)
files.template(
    src="kernels.j2",
    dest="/var/tmp/fleet-kernels",
    kernels=kernels,
)
```

For a subset such as a peer group, use that group for both `include` and
`members`. A host removed from the group does not get a cached value. A live
`None` is a result, not a reason to use the previous value. Unless the caller
rejects it, it takes precedence over any cached result.

## The store

The store keeps a history of value changes by node, fact, and fact arguments. It
adds a row only when it first records a value or the value changes.

`FactStore` works independently of collection. It needs no active pyinfra state
or host connections. Opening it creates the database if needed. The default path
is `.pyinfra-collector.sqlite3` in the current directory.

The store keeps two UTC times on each row: the first observation of that value
and the last successful observation. Arguments and values are stored as JSON
text. An older observation cannot replace a newer value or move its timestamp
backwards.

`FactStore` offers these methods:

- `record_for(fact, values, *args, **kwargs)` records a node-to-value mapping.
  It accepts a fact class or canonical id and returns the changed row count.
- `record_observed_for(fact, values, observed_at, *args, **kwargs)` is the same
  write with a supplied collection time. Pass `observed_at` as a positional
  `datetime` with a time zone. The store converts it to UTC.
- `latest(node, fact, *args, **kwargs)` returns the newest value for one node
  and canonical fact id, or `None` if no value exists.
- `latest_for(fact, *args, **kwargs)` returns the newest value per node that
  ever reported that fact. It accepts a fact class or its canonical id.
- `latest_observed_for(fact, max_age, *args, **kwargs)` returns a
  `(value, observed_at)` pair per node. Pass `max_age` as a positional
  `timedelta` to set the age limit, or `None` to read without a limit.
- `history(node, fact, *args, **kwargs)` returns value changes newest first.
  Each entry's `collected_at` is the time that row was first recorded.
- `prune(keep=..., older_than=...)` deletes history rows. `keep` retains the
  newest rows per node, fact, and set of arguments. `older_than` uses the time
  of the first observation on each row, not the last successful observation.

Pass arguments in the same form used for collection. Positional and keyword
forms identify different requests. `prune()` with no arguments deletes all
observations.

Both bulk reads can include hosts outside the current inventory. Filter against
current inventory membership before you use their results.

An age-limited read uses one UTC reference time. It excludes values that are as
old as the limit or older. It neither refreshes nor deletes those values. When
`prune()` deletes a row, it also deletes that row's last successful observation
time. A retained row keeps its own time. If pruning removes every row for a
node, fact, and set of arguments, the next write starts its history again.

### Explicit queues for Python callers

Construct `FactCollector()` without a store. Its `gather()` method queues
requests without contacting hosts. With a pyinfra state context bound, `run()`
returns `(request, values)` pairs in queue order. Each request retains its fact
class, positional arguments, and keyword arguments for optional persistence. No
storage is read or written.

Requests remain pending until `reset()` clears the queue. Duplicate fact ids and
arguments retain the first request and its predicate.

This queue does not coordinate per-host deploy loading. Use module-level
`collect(fact, ...)` inside deploys instead.

## Migration

Opening a store from before freshness tracking preserves its value history.
`latest_for()` still returns existing values. `latest_observed_for(fact, None)`
reports `None` for an unknown observation time. An age-limited read excludes
that value until a new successful observation confirms it.

Replace module-level `gather(fact, ...)` followed by `collect()` with
`collect(fact, ...)`. The call returns the mapping directly, so a following
store read is unnecessary for same-run use. Module-level `gather` and
`PrepareEndFlush` are removed. There is no dependency on an unreleased pyinfra
callback.

Predicates must now use local metadata only. Collection covers the entire
inventory even with `--limit`. Unavailable hosts are absent from the returned
mapping, and collection does not access stored observations.

Persistence is now explicit. Pass the returned mapping to
`store.record_for(fact, values, *args, **kwargs)` to save it. `FactCollector()`
no longer takes a store, and `run()` returns request/result pairs rather than a
write count.

## Limitations

- The store is local to the controller. It is not shared between controllers or
  distributed to nodes.
- Equivalent requests reuse one result per state. Repeated calls do not refresh
  changed remote values or retry missing hosts.
- Explicit store writes are serial and commit one observation at a time. A write
  failure can leave some observations committed. The collection result remains
  available for the caller to retry persistence.

## Development and releases

Run `uv sync` to install the project and its development dependencies. Run
`uv run pytest` to run the tests, and `uv build` to build distributions.

Hatchling and `hatch-vcs` derive the package version from Git tags and history.
There is no stored version number in `pyproject.toml`. A clean checkout at
`v1.2.3` builds version `1.2.3`. Commits after a tag produce a development
version with the commit distance and Git identifier. Uncommitted changes add a
date suffix.

Use a checkout with full Git history and tags. CI fetches both before it
installs or builds the package. To release a version, tag the release commit
with `vX.Y.Z`. The existing tag workflow builds and publishes the package.
Source distributions include version metadata and can build without Git. A
source copy without Git metadata or source-distribution metadata cannot
determine its version.

## Legalese

`pyinfra-collector` is © 2026 martin f. krafft
<pyinfra-collector@pobox.madduck.net>.

It is released under the terms of the MIT Licence.
