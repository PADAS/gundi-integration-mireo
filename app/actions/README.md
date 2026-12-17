# Mireo connector

Pulls each vehicle's position history from a Mireo Fleet account into Gundi, every 10 minutes. It replaces the Gundi
v1 Mireo connector. Everything specific to Mireo lives in this folder; the rest of the repo is the action-runner
template.

## Settings (portal)

| Action | Field | Notes |
|---|---|---|
| Authentication | Connection URL | Defaults to `https://fleet.mireo.hr/Fleet2009/webAPIServer/`. https only, no API token in it. |
| Authentication | API token | The account's key, a `SecretStr`. Mireo accepts it only as the `api_token` query parameter. |
| Pull Observations | Days to look back on the first run | 1 to 7, default 3 (v1's `initial_data_window_days`). |
| Pull Observations | Subject type | Default `truck`. Subjects already in EarthRanger keep their type. |

## Register the type

```
python -m app.register --slug mireo --name "Mireo" --description "<portal text>" \
  --schedule "pull_observations:*/10 * * * *"
```

## Operating rule: one v2 connection per API key

Mireo rate-limits bursts per key (HTTP 429 on the 17th request within about 2 s), and the pacing below is per run.
Two connections on the same key, or v1 and v2 together, can collide. So:

- give each API key one v2 connection;
- disable the dev connection before the prod one is enabled;
- turn the v1 integration off at cutover. Until then, a run's first 429 waits 60 s and retries once, so one collision
  doesn't pause the connection.

## How a run works

1. Lists the account's vehicles (`Vehicles/All`), with up to 3 tries.
2. Reads each vehicle in turn (`Vehicles/Positions`), one at a time and at least 1 s apart. Each read runs from the
   earlier of where the vehicle was last read to and its newest position handled, less 30 minutes, and at most 7 days
   back. A new vehicle starts the configured number of days back.
3. Drops Mireo's padding (it adds the nearest position before and after every window), duplicates, positions already
   sent, (0, 0), out-of-range coordinates and positions more than 5 minutes in the future.
4. Sends to Gundi in batches of 200 and saves the vehicle's cursor once Gundi accepts.

No Mireo call starts later than 250 s before the runner's 540 s limit, and no batch is sent later than 220 s before it.
A run that runs out of time saves where it stopped and the next run starts there.

When a Gundi send fails, the error is re-raised with its status only (or the type and message of a timeout or
connection error), so observation data never reaches the portal's Logs tab.

## Errors and the Logs tab

- **API token refused (401):** the run fails at once with a final status (not redelivered, no pause), so a fixed
  token works on the next run.
- **HTTP 429:** the run's first waits 60 s and retries once; a second pauses the connection for 15 minutes.
- **Mireo unreachable or 5xx:** the vehicle list is tried 3 times, a vehicle's read twice. A vehicle that still fails
  is skipped and listed in the run's warning; after 3 runs in a row it is reported once a day instead. The run fails
  only if every vehicle fails.
- **Vehicle Mireo doesn't know** (HTTP 500 "Invalid argument"): that vehicle fails alone, without retries.
- **Positions that can't be read:** skipped and counted.
- **Gundi refusing positions:** a refused batch is split to find them. A refused position is skipped if Gundi accepted
  others of the same batch; a lone one is retried after the vehicle's others and skipped only if refused again after
  Gundi accepted something in between. If Gundi accepts nothing, nothing is skipped, those vehicles fail for the
  run, and the run fails if every vehicle it reached failed.

At most three warnings a run (vehicles that failed this run, vehicles that can't be pulled, positions skipped), each
published before it is marked as reported. The run's result always carries the counts.

## Saved state (Redis, under the integration's keys)

| Key | Holds |
|---|---|
| `vehicle:<id>` | Where the vehicle was read to, its newest position handled, the times sent in the overlap, and its failures |
| `__pull_observations_resume__` | The first vehicle a run didn't finish |
| `__pause__` | The 429 pause |
| `__pull_observations_run_lock__` | Held while a pull runs, so runs never overlap |
| `__reported__:*`, `__unreadable_data_report__`, `__failed_this_run_report__` | When each warning was last published |

## Known limits

- **Vehicles per run.** Reads are 1 s apart and only in the first ~290 s of a run, so one run reads roughly 150 to 250
  vehicles, depending on how fast Mireo answers. A larger account is read over several runs, from the resume point.
- **Late uploads.** A position a vehicle uploads after it already sent a newer one, and older than that newer one less
  30 minutes, is not read. v1 loses these too.
- The draft Test Connection checks the Connection URL against the runner's private-address policy only when
  `EPHEMERAL_BASE_URL_BLOCK_PRIVATE_ADDRESSES` is on in the deployment. Saved connections aren't checked, as the
  runner doesn't check their `base_url` either.
- **A lone refused position with nothing sent after it.** When no other vehicle sends between the two tries (the
  vehicle is the last in the run, or the only one with new positions), the position is never skipped: the vehicle
  fails each run, then is reported as one that can't be pulled, until its next new position is sent with it in one
  batch. Nothing is lost.
- The schedule must stay `*/10`: the run lock's expiry assumes 600 s between runs.
