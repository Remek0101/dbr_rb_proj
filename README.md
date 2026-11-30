# Formula 1 data pipeline

This project takes Formula 1 data from the [Jolpica F1 API](https://github.com/jolpica/jolpica-f1) and turns it
into tables you can actually ask questions of: who won what, how the championship stands, how far a driver
climbed from the grid.

It follows the usual medallion idea. Raw data comes in, gets cleaned up, and ends up in a shape that's nice to
query.

```mermaid
flowchart LR
    A[Landing files<br/>weekly JSON] --> B[Bronze<br/>raw, as it arrived]
    B --> C[Silver<br/>clean, one row per thing]
    C --> D[Gold<br/>ready for analysis]
```

## What the data looks like

Files land in a volume, one folder per week, named after the date:

```
landing/files/
├── 2026-05-12/
│   ├── circuits/      page_1.json, page_2.json, ...
│   ├── constructors/
│   ├── drivers/
│   ├── races/
│   ├── results/
│   └── sprint/
├── 2026-05-18/
└── ...
```

One thing is worth knowing before anything else, because a lot of the design comes from it:

- **The first folder (`2026-05-12`) is the big one.** It holds all of history, back to 1950, plus the 2026
  season so far.
- **Later folders usually hold only the current season**, and they repeat it from the start each time.

So the same race shows up again and again. That's expected. Bronze keeps every copy, and silver sorts it out.

## How a run works

The job is called `f1_medallion` and it does five things in order:

```
next_run_date → bronze → silver → gold → log_run
```

### 1. Which week is next?

We keep a small notebook of our own: the table `utils.load_log`. The first task reads the newest date in it and
picks the next landing folder after that one.

- No log yet? It starts with the very first folder.
- A week is missing (there's no `2026-09-07`, for example)? No problem, it takes the next folder that exists.
- Nothing new? It picks the last one again, and bronze simply skips it.

If you want a particular folder, set the job parameter `run_date_override`.

One folder is processed per run. To catch up on several weeks, run the job several times.

### 2. Bronze: keep what arrived

Bronze reads the chosen folder and appends it to six tables: `circuits`, `constructors`, `drivers`, `races`,
`results` and `sprint`.

We don't try to be clever here. The nested API structure stays as it is, with one row per item, plus a few
columns that tell us where each row came from:

| Column | Meaning |
|---|---|
| `_source_week` | the landing folder date |
| `_source_file` | the exact file |
| `_processed_at` | when we loaded it |
| `_entity` | which feed it belongs to |

Two simple rules protect it:

- **A folder is loaded once.** If a table already has that week, the files aren't even read again, and nothing
  already in bronze is ever changed.
- **Half a download is no download.** The API tells us how many rows to expect. If we have fewer, the folder is
  rejected, so you can fix the files and try again.

Did a folder you already loaded get corrected? Delete that `_source_week` from the bronze tables and load it again.

### 3. Silver: one clean row per thing

Silver is where the data becomes trustworthy. Every run reads **all** of bronze and rebuilds each table from
scratch. The data is small, so this is quick, and it means we never have to wonder what state a table was left in.

Each table goes through the same steps, written out in the notebook so you can follow them:

1. **Pick the columns** you want from the nested structure and give them friendly names.
2. **Set the types.** Text becomes numbers, dates and timestamps.
3. **Remove duplicates** using the table's business key, keeping the newest week.
4. **Check the keys aren't empty**, then overwrite the table.

| Silver table | One row per |
|---|---|
| `circuits` | `circuit_id` |
| `constructors` | `constructor_id` |
| `drivers` | `driver_id` |
| `races` | `season`, `round` |
| `results` | `season`, `round`, `driver_id`, `finish_position` |
| `sprint_results` | `season`, `round`, `driver_id` |

Because we keep the newest row per key, a driver who only appears in the historic load stays, and a driver
whose details changed gets the new ones.

#### Why `results` is a little special

You might expect one row per driver per race. In the 1950s, though, drivers could share cars, and one driver
could be classified twice in the same race. That's why `finish_position` is part of the key.

But position can also change after a penalty, and we don't want to keep both the old and new one. So for results
we first keep everything from the **newest week** for each driver in a race, and only then drop exact repeats.

### 4. Gold: ready to use

Gold is a small star schema, rebuilt from silver on every run.

```
 dim_driver        dim_constructor
      \                 /
       fact_race_results ── dim_race ── dim_circuit
```

**Dimensions** describe things: `dim_driver`, `dim_constructor`, `dim_circuit` and `dim_race` (which also says
whether the weekend had a sprint).

**`fact_race_results`** has races and sprints together, told apart by `session_type`. It adds a few handy flags:

- `is_classified`, `is_win`, `is_podium`
- `positions_gained`, from grid to finish (empty for pit lane starts)

**Season standings** come in two tables, `driver_standings` and `constructor_standings`, with points, wins,
podiums and a rank (most points first, then most wins).

### 5. Write it down

Only when gold has finished do we add a line per table to `utils.load_log`: table name, run date, row count and
time. If anything fails earlier, nothing is logged and the next run tries the same week again.

## Running it twice is fine

This was a design goal, so here it is in one place:

| Layer | What a rerun does |
|---|---|
| bronze | skips weeks it already has |
| silver | rebuilds the same tables |
| gold | rebuilds the same tables |
| load log | replaces that date's lines instead of adding more |

## Good to know

Every design has rough edges. These are ours:

- **Standings are calculated, not official.** Old seasons only counted a driver's best results, the
  constructors' championship started in 1958, and our tie-break is simpler than the real one. Don't be surprised
  if early years differ from the record books.
- **Values that can't be converted become empty**, without an error. For instance, a few results from the 1960s
  say `"None"` for the car number.
- **Rows can linger.** If a key disappears from newer data, say a calendar gets shorter and rounds are
  renumbered, the old row stays in silver.
- **Start times may be empty** when the source has a date but no time. The race date is still there.
- **Silver rereads everything.** That's fine at this size. If the data grows a lot, switch it to processing only
  new rows.

## Where to look in the code

| File | What's inside |
|---|---|
| `notebooks/F1project/90_next_run_date.py` | picking the week |
| `notebooks/F1project/00_bronze.py` | loading raw files |
| `notebooks/F1project/01_silver.py` | columns, types, keys and deduplication |
| `notebooks/F1project/02_gold.py` | dimensions, fact and standings |
| `notebooks/F1project/91_log_run.py` | the load log |
| `src/dbr_rb_proj/helpers.py` | small shared functions |
| `resources/job_f1.yml` | the order of the tasks |

All tables live in the catalog given by the job's `catalog` parameter, in the schemas `bronze`, `silver`,
`gold` and `utils`.
