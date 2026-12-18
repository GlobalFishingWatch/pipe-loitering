<h1 align="center" style="border-bottom: none;"> pipe-loitering </h1>

<p align="center">
  <a href="https://github.com/GlobalFishingWatch/pipe-loitering/actions/workflows/ci.yaml">
    <img alt="CI" src="https://github.com/GlobalFishingWatch/pipe-loitering/actions/workflows/ci.yaml/badge.svg">
  </a>
  <a href="https://codecov.io/gh/GlobalFishingWatch/pipe-loitering">
    <img alt="Coverage" src="https://codecov.io/gh/GlobalFishingWatch/pipe-loitering/graph/badge.svg?token=iztfEHreCi">
  </a>
  <a>
    <img alt="Python versions" src="https://img.shields.io/badge/python-3.13%20|%203.14-blue">
  </a>
  <a>
    <img alt="Apache Beam version" src="https://img.shields.io/badge/ApacheBeam-2.78.0-orange">
  </a>
  <a>
    <img alt="Last release" src="https://img.shields.io/github/v/release/GlobalFishingWatch/pipe-loitering">
  </a>
</p>

Detects loitering events of vessels:
periods in which a vessel moves slowly, from vessel position data.

[contributing guide]: https://github.com/GlobalFishingWatch/python-app-template/blob/main/CONTRIBUTING.md
[preparing the development environment]: https://github.com/GlobalFishingWatch/python-app-template/blob/main/CONTRIBUTING.md#preparing-the-development-environment
[git workflow]: https://github.com/GlobalFishingWatch/python-app-template/blob/main/CONTRIBUTING.md#git-workflow
[python-app-template]: https://github.com/GlobalFishingWatch/python-app-template
[gfw-common]: https://github.com/GlobalFishingWatch/gfw-common
[Makefile]: Makefile

**Table of contents**:
- [Introduction](#introduction)
- [How it works](#how-it-works)
- [Development](#development)
- [Usage](#usage)
  * [Using the CLI](#using-the-cli)
  * [Config files](#config-files)
- [References](#references)

## Introduction

<div align="justify">

Loitering is a behavior of interest in the monitoring of fishing and cargo vessels:
for example, a cargo vessel that loiters at sea long enough to receive the catch of a fishing
vessel can be taking part in a transshipment. [[1]](#1)
Global Fishing Watch computes vessel tracks from the AIS (Automatic Identification System)
messages that vessels broadcast. [[2]](#2)

`pipe-loitering` detects the loitering events in those tracks.
This repository's definition is the following (the thresholds are the ones of this pipeline,
not of the references).
A vessel track is split into hourly pieces, and an hour is *slow* when the vessel's average speed
in it is below a threshold (2 knots by default).
A *loitering event* is a run of consecutive slow hours of the same track segment.
Each event has its start and end time and position, its duration in hours,
the distance travelled, its average speed and its average distance from shore.

The pipeline has two stages, and each one is a command of the CLI (see [Usage](#usage)).
Both run in production *daily*, in the AIS pipeline.

</div>

## How it works

<div align="justify">

The pipeline is a chain of two commands:

</div>

```mermaid
---
config:
  look: classic
  layout: dagre
  flowchart:
    wrappingWidth: 400
    padding: 8
---
flowchart TD
    RM[("<b>research_messages</b>")]
    RL[("<b>raw_loitering</b>")]
    LO[("<b>loitering</b>")]
    DL{{"<b>daily-loitering</b>"}}
    ML{{"<b>loitering</b>"}}

    RM ==> DL ==> RL ==> ML ==> LO

    classDef process fill:#d8f0d8,stroke:#2e7d32,color:#1b5e20,stroke-width:1.5px
    class DL,ML process
```

<div align="justify">

The table names are the production ones.

- **`daily-loitering`** reads the position messages of the dates to process, plus the day before,
  and detects the loitering events of each UTC day.
  It groups the messages of each track segment (`seg_id`) in hourly buckets
  and calculates the average speed of each bucket, as its distance travelled
  (`meters_to_prev`) over its time (`hours`).
  A bucket is slow when that speed is below `--slow-threshold-knots`.
  The buckets are then grouped by day, with a window of two days that slides one day at a time,
  so that each day sees the day before.
  In each of them, the consecutive slow buckets form a group, which also includes
  the last message before the group, even if it is from the day before.
  Groups with a single message are dropped.
  Each remaining group is a *daily* loitering event, with the statistics listed above.
  The output rows are appended to `raw_loitering`,
  after deleting the existing rows of the processed dates (by their end timestamp).
- **`loitering`** merges the daily events into whole events.
  An event that crosses midnight is split by `daily-loitering` into one daily event per day,
  and this command joins the events of the same segment where one ends exactly when the next
  one starts. The duration and the distance are added up, and the speed and the distance from
  shore are calculated again from them, weighted by the duration of each part.
  The output table is replaced on every run, so it runs over the whole `raw_loitering` table.
  It is a BigQuery query only, with no Dataflow job.

</div>

## Development

<div align="justify">

First, clone the repository:

</div>

```shell
git clone https://github.com/GlobalFishingWatch/pipe-loitering.git
cd pipe-loitering
```

<div align="justify">

Then, from the cloned repository, follow the [contributing guide]
shared by the repositories created from [python-app-template]:
[preparing the development environment] (Docker setup, installing dependencies, pre-commit hooks)
and the [git workflow].

This repository's CLI and Apache Beam pipeline infrastructure are built on [gfw-common].

Once your environment is set up, the [Makefile] in this repository exposes the usual targets:
`make docker-build`, `make docker-shell`, `make test`, `make format`, `make lint`, among others --
run `make help` for the full list.
No repository-specific system dependency is required.

</div>

## Usage

### Using the CLI

<div align="justify">

`pipe-loitering`'s CLI covers both stages of the pipeline.
Run `pipe-loitering -h` for the authoritative, up-to-date list,
or `pipe-loitering <command> -h` for a command's own parameters.

</div>

<table>
<tr>
<th width="1%" nowrap>Command</th>
<th>Description</th>
</tr>
<tr>
<td width="1%" nowrap><code>daily&#8209;loitering</code></td>
<td>Detects the loitering events of each UTC day from the position messages,
and appends them to a table.</td>
</tr>
<tr>
<td width="1%" nowrap><code>loitering</code></td>
<td>Merges the daily loitering events into whole events,
replacing a table.</td>
</tr>
</table>

<div align="justify">

The date range of `daily-loitering` starts at `--start-date` and ends before `--end-date`.
Besides each command's own options, it accepts any Apache Beam pipeline option,
like `--runner` or `--max-num-workers`.

Example:

</div>

```shell
pipe-loitering daily-loitering \
    --bq-in-messages gfw-int-ais-datalake.summarized_positions_v1.research_messages \
    --bq-out-raw-loitering world-fishing-827.scratch_tomas_ttl30d.raw_loitering \
    --start-date 2026-12-10 --end-date 2026-12-11 \
    --slow-threshold-knots 2 \
    --labels environment=development resource_creator=tomas-link project=ais stage=loitering

pipe-loitering loitering \
    --bq-in-raw-loitering world-fishing-827.scratch_tomas_ttl30d.raw_loitering \
    --bq-out-loitering world-fishing-827.scratch_tomas_ttl30d.loitering \
    --labels environment=development resource_creator=tomas-link project=ais stage=loitering
```

### Config files

<div align="justify">

Besides plain CLI flags,
every command also accepts a config file via the built-in `-c`/`--config-file` flag (YAML or JSON),
with CLI flags taking precedence over matching config-file keys.
A runnable example for each command lives under `config/<command-name>/`,
e.g. [config/daily-loitering/bq-1-day.yaml](config/daily-loitering/bq-1-day.yaml) --
use these as a starting point rather than hand-writing one from scratch.

</div>

```shell
pipe-loitering daily-loitering -c config/daily-loitering/bq-1-day.yaml
pipe-loitering loitering -c config/loitering/bq-full-history.yaml
```

## References

<a id="1">[1]</a> Miller, N. A., Roan, A., Hochberg, T., Amos, J., Kroodsma, D. A. (2018).
Identifying Global Patterns of Transshipment Behavior. Frontiers in Marine Science, 5, 240.
https://doi.org/10.3389/fmars.2018.00240

<a id="2">[2]</a> Kroodsma, D. A., Mayorga, J., Hochberg, T., Miller, N. A., Boerder, K., Ferretti,
F., Wilson, A., Bergman, B., White, T. D., Block, B. A., Woods, P., Sullivan, B., Costello, C. J.,
Worm, B. (2018). Tracking the global footprint of fisheries. Science, 359(6378), 904-908.
https://doi.org/10.1126/science.aao5646

## License

Copyright 2021 Global Fishing Watch

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
