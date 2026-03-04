# Apple Health Data Pipeline

An end-to-end data pipeline that imports Apple Health XML exports into PostgreSQL, transforms the data through SQL views, and makes it ready for analysis or visualization.

## Architecture

```
iPhone (Apple Health)
  → Export All Health Data (XML, 2-6 GB)
    → Streaming XML Parser (Node.js, constant memory)
      → PostgreSQL Raw Tables (3 tables, upsert-based)
        → SQL Views (12+ computed views)
          → Your API / dashboard / analysis
```

**Design principles:** Idempotent writes (safe to re-run), incremental imports (auto-detects last import), streaming parser (handles multi-GB files in constant memory), ELT pattern (raw storage, transformation in SQL views).

## Prerequisites

- **Node.js 22+** (uses `--env-file` flag)
- **PostgreSQL 14+**
- An Apple Health XML export

## Setup

1. Clone the repo and install dependencies:

```bash
git clone https://github.com/nasprodites/apple-health-pipeline.git
cd apple-health-pipeline
npm install
```

2. Create a `.env` file from the template:

```bash
cp .env.example .env
# Edit .env with your PostgreSQL credentials
```

3. Create the database schema:

```bash
psql -d your_database -f sql/001-schema.sql
```

4. Export your health data from the iPhone Health app:
   - Open Health → profile icon → Export All Health Data
   - Unzip and place `export.xml` at `data/apple_health_export/export.xml`

5. Run the import:

```bash
npm run import
```

6. Create the SQL views (after first import):

```bash
psql -d your_database -f sql/002-views.sql
```

## Usage

```bash
npm run import          # Auto-detect last import, process only new data
npm run import:full     # Full reimport of entire XML
npm run import:dry-run  # Count records without writing to database
```

Manual date cutoff:

```bash
node --env-file=.env import-health-data.js --since 2025-01-01
```

## How It Works

### Streaming Parser

The XML file can be several gigabytes. The script uses `xml-stream` (SAX-style) to process elements one at a time, accumulating records into batches of 500. When a batch is full, the stream pauses, the batch is flushed to PostgreSQL via upsert, and the stream resumes. This keeps memory constant regardless of file size.

### Three Raw Tables

| Table | Contents | Unique Key |
|-------|----------|------------|
| `raw.health_records` | Steps, heart rate, sleep, SpO2, weight, HRV, etc. | `(record_type, start_date, end_date, source_name)` |
| `raw.workouts` | Exercise sessions with duration, distance, calories | `(workout_type, start_date, source_name)` |
| `raw.activity_summaries` | Daily Activity Ring data | `(date)` |

All inserts use `ON CONFLICT DO UPDATE` (upsert), making every import idempotent.

### Incremental Imports

The `raw.ingest_log` table records every import run. On the next run, the script queries the log for the last successful import date, subtracts one day for overlap safety, and skips records before that cutoff. The one-day overlap is safe because upserts are idempotent.

### SQL Views

Views in the `public` schema transform raw data for analysis:

- **`daily_steps`** — SUM of step counts by date
- **`daily_sleep`** / **`sleep_stages`** — Sleep duration and stage breakdown
- **`daily_resting_heart_rate`** / **`daily_hrv`** — Heart metrics
- **`weight_trend`** — Unit-aware conversion (handles both kg and lb)
- **`daily_calories`** — Activity Ring data with goal percentages
- **`workouts_summary`** — Cleaned workout names, normalized units
- **`daily_spo2`** — Blood oxygen (fraction → percentage)
- **`daily_vo2max`** — Cardio fitness
- **`daily_daylight`** — Time in daylight (minutes)
- **`blood_glucose_readings`** — CGM data with Dexcom metadata

## Data Types Supported

The pipeline imports all record types present in the Apple Health XML. The SQL views cover the most common metrics, but the raw data is preserved for any analysis you want to run.

## License

MIT
