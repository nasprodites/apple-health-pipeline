-- Apple Health Data Pipeline: Database Schema
-- Run this first to create the raw tables for storing imported health data.

BEGIN;

-- Create raw schema for untransformed data
CREATE SCHEMA IF NOT EXISTS raw;

-- ============================================================
-- 1. Health Records: individual measurements
--    (steps, heart rate, sleep, SpO2, weight, HRV, etc.)
-- ============================================================
CREATE TABLE IF NOT EXISTS raw.health_records (
    id SERIAL PRIMARY KEY,
    record_type TEXT NOT NULL,
    source_name TEXT,
    source_version TEXT,
    device TEXT,
    unit TEXT,
    value NUMERIC,
    creation_date TIMESTAMPTZ,
    start_date TIMESTAMPTZ,
    end_date TIMESTAMPTZ,
    metadata JSONB,
    updated_at TIMESTAMPTZ DEFAULT NOW(),
    ingested_via TEXT DEFAULT 'xml',
    CONSTRAINT unique_health_record UNIQUE (record_type, start_date, end_date, source_name)
);

CREATE INDEX IF NOT EXISTS idx_health_records_type ON raw.health_records(record_type);
CREATE INDEX IF NOT EXISTS idx_health_records_start_date ON raw.health_records(start_date DESC);
CREATE INDEX IF NOT EXISTS idx_health_records_type_date ON raw.health_records(record_type, start_date DESC);

-- ============================================================
-- 2. Workouts: exercise sessions with duration/distance/calories
-- ============================================================
CREATE TABLE IF NOT EXISTS raw.workouts (
    id SERIAL PRIMARY KEY,
    workout_type TEXT NOT NULL,
    duration NUMERIC,
    duration_unit TEXT,
    total_distance NUMERIC,
    total_distance_unit TEXT,
    total_energy_burned NUMERIC,
    total_energy_burned_unit TEXT,
    source_name TEXT,
    source_version TEXT,
    device TEXT,
    creation_date TIMESTAMPTZ,
    start_date TIMESTAMPTZ,
    end_date TIMESTAMPTZ,
    updated_at TIMESTAMPTZ DEFAULT NOW(),
    ingested_via TEXT DEFAULT 'xml',
    CONSTRAINT unique_workout UNIQUE (workout_type, start_date, source_name)
);

CREATE INDEX IF NOT EXISTS idx_workouts_type ON raw.workouts(workout_type);
CREATE INDEX IF NOT EXISTS idx_workouts_start_date ON raw.workouts(start_date DESC);

-- ============================================================
-- 3. Activity Summaries: daily Activity Ring data (one row/day)
-- ============================================================
CREATE TABLE IF NOT EXISTS raw.activity_summaries (
    id SERIAL PRIMARY KEY,
    date DATE UNIQUE NOT NULL,
    active_energy_burned NUMERIC,
    active_energy_burned_goal NUMERIC,
    exercise_minutes INTEGER,
    exercise_minutes_goal INTEGER,
    stand_hours INTEGER,
    stand_hours_goal INTEGER,
    updated_at TIMESTAMPTZ DEFAULT NOW(),
    ingested_via TEXT DEFAULT 'xml'
);

CREATE INDEX IF NOT EXISTS idx_activity_summaries_date ON raw.activity_summaries(date DESC);

-- ============================================================
-- 4. Ingest Log: audit trail for import runs
-- ============================================================
CREATE TABLE IF NOT EXISTS raw.ingest_log (
    id SERIAL PRIMARY KEY,
    source TEXT NOT NULL,
    started_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    completed_at TIMESTAMPTZ,
    records_inserted INTEGER DEFAULT 0,
    records_updated INTEGER DEFAULT 0,
    records_skipped INTEGER DEFAULT 0,
    date_range_start DATE,
    date_range_end DATE,
    metadata JSONB
);

CREATE INDEX IF NOT EXISTS idx_ingest_log_source ON raw.ingest_log(source);
CREATE INDEX IF NOT EXISTS idx_ingest_log_completed ON raw.ingest_log(completed_at DESC);

COMMIT;
