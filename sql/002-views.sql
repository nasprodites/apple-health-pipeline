-- Apple Health Data Pipeline: SQL Views
-- These views transform raw data into formats optimized for charts and analysis.
-- Run after 001-schema.sql and after importing data.

BEGIN;

-- ============================================================
-- Daily Steps: SUM by date
-- ============================================================
CREATE OR REPLACE VIEW public.daily_steps AS
SELECT
    DATE(start_date) as date,
    SUM(value)::INTEGER as total_steps
FROM raw.health_records
WHERE record_type = 'HKQuantityTypeIdentifierStepCount'
    AND value IS NOT NULL
    AND start_date IS NOT NULL
GROUP BY DATE(start_date)
ORDER BY date DESC;

-- ============================================================
-- Daily Sleep Summary: total time in bed per date
-- ============================================================
CREATE OR REPLACE VIEW public.daily_sleep AS
SELECT
    DATE(start_date) as date,
    SUM(EXTRACT(EPOCH FROM (end_date - start_date)) / 60)::INTEGER as total_sleep_minutes,
    MIN(start_date) as sleep_start,
    MAX(end_date) as sleep_end
FROM raw.health_records
WHERE record_type = 'HKCategoryTypeIdentifierSleepAnalysis'
    AND value = 0  -- 0 = InBed
    AND start_date IS NOT NULL
    AND end_date IS NOT NULL
GROUP BY DATE(start_date)
ORDER BY date DESC;

-- ============================================================
-- Sleep Stages: individual stage records for timeline chart
-- ============================================================
CREATE OR REPLACE VIEW public.sleep_stages AS
SELECT
    id,
    DATE(start_date) as date,
    start_date,
    end_date,
    CASE value::INTEGER
        WHEN 0 THEN 'InBed'
        WHEN 1 THEN 'Asleep'
        WHEN 2 THEN 'Core'
        WHEN 3 THEN 'Deep'
        WHEN 4 THEN 'REM'
        WHEN 5 THEN 'Awake'
        ELSE 'Unknown'
    END as stage,
    value::INTEGER as stage_value,
    EXTRACT(EPOCH FROM (end_date - start_date)) / 60 as duration_minutes,
    source_name
FROM raw.health_records
WHERE record_type = 'HKCategoryTypeIdentifierSleepAnalysis'
    AND start_date IS NOT NULL
    AND end_date IS NOT NULL
    AND value IS NOT NULL
ORDER BY start_date;

-- ============================================================
-- Daily Resting Heart Rate
-- ============================================================
CREATE OR REPLACE VIEW public.daily_resting_heart_rate AS
SELECT
    DATE(start_date) as date,
    value::NUMERIC(5,1) as resting_hr,
    source_name
FROM raw.health_records
WHERE record_type = 'HKQuantityTypeIdentifierRestingHeartRate'
    AND value IS NOT NULL
    AND start_date IS NOT NULL
ORDER BY date DESC;

-- ============================================================
-- Daily HRV: AVG/MIN/MAX per date
-- ============================================================
CREATE OR REPLACE VIEW public.daily_hrv AS
SELECT
    DATE(start_date) as date,
    AVG(value)::NUMERIC(5,1) as avg_hrv_ms,
    MIN(value)::NUMERIC(5,1) as min_hrv_ms,
    MAX(value)::NUMERIC(5,1) as max_hrv_ms,
    COUNT(*) as measurement_count,
    source_name
FROM raw.health_records
WHERE record_type = 'HKQuantityTypeIdentifierHeartRateVariabilitySDNN'
    AND value IS NOT NULL
    AND start_date IS NOT NULL
GROUP BY DATE(start_date), source_name
ORDER BY date DESC;

-- ============================================================
-- Weight Trend: unit-aware conversion (handles both kg and lb)
-- ============================================================
CREATE OR REPLACE VIEW public.weight_trend AS
SELECT
    DATE(start_date) as date,
    start_date as timestamp,
    CASE
        WHEN unit = 'lb' THEN value::NUMERIC(5,1)
        ELSE (value * 2.20462)::NUMERIC(5,1)
    END as weight_lbs,
    CASE
        WHEN unit = 'kg' THEN value::NUMERIC(5,1)
        ELSE (value / 2.20462)::NUMERIC(5,1)
    END as weight_kg,
    source_name
FROM raw.health_records
WHERE record_type = 'HKQuantityTypeIdentifierBodyMass'
    AND value IS NOT NULL
    AND value > 0
    AND start_date IS NOT NULL
    AND COALESCE(ingested_via, 'xml') = 'xml'
ORDER BY date DESC;

-- ============================================================
-- Daily Calories (from Activity Rings)
-- ============================================================
CREATE OR REPLACE VIEW public.daily_calories AS
SELECT
    date,
    active_energy_burned::INTEGER as active_calories,
    active_energy_burned_goal::INTEGER as calorie_goal,
    (active_energy_burned >= active_energy_burned_goal) as goal_met,
    CASE
        WHEN active_energy_burned_goal > 0 THEN
            (active_energy_burned / active_energy_burned_goal * 100)::INTEGER
        ELSE 0
    END as goal_percentage,
    exercise_minutes,
    exercise_minutes_goal,
    (exercise_minutes >= exercise_minutes_goal) as exercise_goal_met,
    stand_hours,
    stand_hours_goal,
    (stand_hours >= stand_hours_goal) as stand_goal_met
FROM raw.activity_summaries
WHERE date IS NOT NULL
ORDER BY date DESC;

-- ============================================================
-- Workouts Summary: cleaned names, converted units
-- ============================================================
CREATE OR REPLACE VIEW public.workouts_summary AS
SELECT
    DATE(start_date) as date,
    start_date as workout_start,
    end_date as workout_end,
    REGEXP_REPLACE(workout_type, '^HKWorkoutActivityType', '') as workout_type,
    workout_type as workout_type_raw,
    CASE
        WHEN duration_unit = 'min' THEN duration::NUMERIC(8,1)
        WHEN duration_unit = 's' THEN (duration / 60)::NUMERIC(8,1)
        WHEN duration_unit = 'hr' THEN (duration * 60)::NUMERIC(8,1)
        ELSE duration::NUMERIC(8,1)
    END as duration_minutes,
    CASE
        WHEN total_distance_unit = 'mi' THEN total_distance::NUMERIC(8,2)
        WHEN total_distance_unit = 'km' THEN (total_distance * 0.621371)::NUMERIC(8,2)
        WHEN total_distance_unit = 'm' THEN (total_distance * 0.000621371)::NUMERIC(8,2)
        ELSE total_distance::NUMERIC(8,2)
    END as distance_miles,
    total_distance::NUMERIC(8,2) as distance_raw,
    total_distance_unit,
    CASE
        WHEN total_energy_burned_unit = 'Cal' THEN total_energy_burned::INTEGER
        WHEN total_energy_burned_unit = 'kcal' THEN total_energy_burned::INTEGER
        ELSE total_energy_burned::INTEGER
    END as calories_burned,
    source_name,
    device
FROM raw.workouts
WHERE start_date IS NOT NULL
ORDER BY date DESC, workout_start DESC;

-- ============================================================
-- Daily Exercise: merges workout + activity summary data
-- ============================================================
CREATE OR REPLACE VIEW public.daily_exercise AS
WITH workout_days AS (
    SELECT
        DATE(start_date) as date,
        SUM(CASE
            WHEN duration_unit = 'min' THEN duration
            WHEN duration_unit = 's' THEN duration / 60
            WHEN duration_unit = 'hr' THEN duration * 60
            ELSE duration
        END)::INTEGER as workout_minutes,
        COUNT(*) as workout_count,
        STRING_AGG(
            DISTINCT REGEXP_REPLACE(workout_type, '^HKWorkoutActivityType', ''),
            ', '
        ) as workout_types,
        SUM(total_energy_burned)::INTEGER as calories_burned
    FROM raw.workouts
    WHERE start_date IS NOT NULL
    GROUP BY DATE(start_date)
),
activity_days AS (
    SELECT
        date,
        exercise_minutes,
        active_energy_burned::INTEGER as calories_from_activity
    FROM raw.activity_summaries
    WHERE exercise_minutes IS NOT NULL
        AND exercise_minutes > 0
)
SELECT
    COALESCE(w.date, a.date) as date,
    COALESCE(w.workout_minutes, a.exercise_minutes) as exercise_minutes,
    COALESCE(w.workout_count, CASE WHEN a.exercise_minutes > 0 THEN 1 ELSE 0 END) as workout_count,
    COALESCE(w.workout_types, 'Exercise') as workout_types,
    COALESCE(w.calories_burned, a.calories_from_activity) as calories_burned,
    CASE
        WHEN w.date IS NOT NULL THEN 'workouts'
        ELSE 'activity_summary'
    END as data_source
FROM workout_days w
FULL OUTER JOIN activity_days a ON w.date = a.date
ORDER BY date DESC;

-- ============================================================
-- Blood Oxygen (SpO2): fraction → percentage
-- ============================================================
CREATE OR REPLACE VIEW public.daily_spo2 AS
SELECT
    DATE(start_date) as date,
    (AVG(value) * 100)::NUMERIC(5,1) as avg_spo2_pct,
    (MIN(value) * 100)::NUMERIC(5,1) as min_spo2_pct,
    (MAX(value) * 100)::NUMERIC(5,1) as max_spo2_pct,
    COUNT(*) as measurement_count
FROM raw.health_records
WHERE record_type = 'HKQuantityTypeIdentifierOxygenSaturation'
    AND value IS NOT NULL
    AND start_date IS NOT NULL
GROUP BY DATE(start_date)
ORDER BY date DESC;

-- ============================================================
-- VO2 Max: cardio fitness (mL/min·kg)
-- ============================================================
CREATE OR REPLACE VIEW public.daily_vo2max AS
SELECT
    DATE(start_date) as date,
    AVG(value)::NUMERIC(5,1) as avg_vo2max,
    MIN(value)::NUMERIC(5,1) as min_vo2max,
    MAX(value)::NUMERIC(5,1) as max_vo2max,
    COUNT(*) as measurement_count
FROM raw.health_records
WHERE record_type = 'HKQuantityTypeIdentifierVO2Max'
    AND value IS NOT NULL
    AND start_date IS NOT NULL
GROUP BY DATE(start_date)
ORDER BY date DESC;

-- ============================================================
-- Time in Daylight: daily total minutes
-- ============================================================
CREATE OR REPLACE VIEW public.daily_daylight AS
SELECT
    DATE(start_date) as date,
    SUM(EXTRACT(EPOCH FROM (end_date - start_date)) / 60)::INTEGER as total_daylight_minutes,
    COUNT(*) as measurement_count
FROM raw.health_records
WHERE record_type = 'HKQuantityTypeIdentifierTimeInDaylight'
    AND start_date IS NOT NULL
    AND end_date IS NOT NULL
GROUP BY DATE(start_date)
ORDER BY date DESC;

-- ============================================================
-- Blood Glucose: with CGM metadata (Dexcom/Libre)
-- ============================================================
CREATE OR REPLACE VIEW public.blood_glucose_readings AS
SELECT
    start_date as timestamp,
    DATE(start_date) as date,
    value::NUMERIC(5,1) as glucose_mg_dl,
    metadata->>'com.dexcom.TrendArrow' as trend_arrow,
    metadata->>'com.dexcom.TrendRate' as trend_rate,
    metadata->>'com.dexcom.GlucoseStatus' as status,
    metadata->>'HKMetadataKeyWasUserEntered' as user_entered,
    source_name,
    device
FROM raw.health_records
WHERE record_type = 'HKQuantityTypeIdentifierBloodGlucose'
    AND value IS NOT NULL
    AND start_date IS NOT NULL
ORDER BY timestamp DESC;

-- ============================================================
-- Monthly Workout Summary
-- ============================================================
CREATE OR REPLACE VIEW public.monthly_workout_summary AS
SELECT
    DATE_TRUNC('month', DATE(start_date)) as month,
    REGEXP_REPLACE(workout_type, '^HKWorkoutActivityType', '') as workout_type,
    COUNT(*) as workout_count,
    SUM(CASE
        WHEN duration_unit = 'min' THEN duration
        WHEN duration_unit = 's' THEN duration / 60
        WHEN duration_unit = 'hr' THEN duration * 60
        ELSE duration
    END)::INTEGER as total_minutes,
    SUM(CASE
        WHEN total_distance_unit = 'mi' THEN total_distance
        WHEN total_distance_unit = 'km' THEN total_distance * 0.621371
        WHEN total_distance_unit = 'm' THEN total_distance * 0.000621371
        ELSE total_distance
    END)::NUMERIC(8,1) as total_miles,
    SUM(total_energy_burned)::INTEGER as total_calories
FROM raw.workouts
WHERE start_date IS NOT NULL
GROUP BY DATE_TRUNC('month', DATE(start_date)), workout_type
ORDER BY month DESC, workout_count DESC;

-- ============================================================
-- Weekly Activity Rings Completion
-- ============================================================
CREATE OR REPLACE VIEW public.weekly_activity_rings AS
SELECT
    DATE_TRUNC('week', date) as week_start,
    COUNT(*) as days_in_week,
    SUM(CASE WHEN active_energy_burned >= active_energy_burned_goal THEN 1 ELSE 0 END) as move_days_met,
    SUM(CASE WHEN exercise_minutes >= exercise_minutes_goal THEN 1 ELSE 0 END) as exercise_days_met,
    SUM(CASE WHEN stand_hours >= stand_hours_goal THEN 1 ELSE 0 END) as stand_days_met,
    AVG(active_energy_burned)::INTEGER as avg_active_calories,
    AVG(exercise_minutes)::INTEGER as avg_exercise_minutes,
    AVG(stand_hours)::INTEGER as avg_stand_hours
FROM raw.activity_summaries
WHERE date IS NOT NULL
GROUP BY DATE_TRUNC('week', date)
ORDER BY week_start DESC;

-- ============================================================
-- Partial indexes for query performance
-- ============================================================
CREATE INDEX IF NOT EXISTS idx_health_records_sleep
    ON raw.health_records(start_date)
    WHERE record_type = 'HKCategoryTypeIdentifierSleepAnalysis';

CREATE INDEX IF NOT EXISTS idx_health_records_steps
    ON raw.health_records(start_date)
    WHERE record_type = 'HKQuantityTypeIdentifierStepCount';

CREATE INDEX IF NOT EXISTS idx_health_records_resting_hr
    ON raw.health_records(start_date)
    WHERE record_type = 'HKQuantityTypeIdentifierRestingHeartRate';

CREATE INDEX IF NOT EXISTS idx_health_records_weight
    ON raw.health_records(start_date)
    WHERE record_type = 'HKQuantityTypeIdentifierBodyMass';

CREATE INDEX IF NOT EXISTS idx_health_records_glucose
    ON raw.health_records(start_date)
    WHERE record_type = 'HKQuantityTypeIdentifierBloodGlucose';

CREATE INDEX IF NOT EXISTS idx_health_records_spo2
    ON raw.health_records(start_date)
    WHERE record_type = 'HKQuantityTypeIdentifierOxygenSaturation';

CREATE INDEX IF NOT EXISTS idx_health_records_vo2max
    ON raw.health_records(start_date)
    WHERE record_type = 'HKQuantityTypeIdentifierVO2Max';

CREATE INDEX IF NOT EXISTS idx_health_records_daylight
    ON raw.health_records(start_date)
    WHERE record_type = 'HKQuantityTypeIdentifierTimeInDaylight';

CREATE INDEX IF NOT EXISTS idx_health_records_sleep_stages
    ON raw.health_records(start_date, end_date)
    WHERE record_type = 'HKCategoryTypeIdentifierSleepAnalysis';

COMMIT;
