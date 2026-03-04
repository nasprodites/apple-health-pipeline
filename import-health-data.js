import fs from 'fs'
import path from 'path'
import { fileURLToPath } from 'url'
import XmlStream from 'xml-stream'
import pool from './db.js'

const __filename = fileURLToPath(import.meta.url)
const __dirname = path.dirname(__filename)

// Configuration
const BATCH_SIZE = 500
const XML_PATH = path.join(__dirname, 'data/apple_health_export/export.xml')

// Apple Health sleep category values → numeric mapping
const SLEEP_VALUE_MAP = {
  'HKCategoryValueSleepAnalysisInBed': 0,
  'HKCategoryValueSleepAnalysisAsleepUnspecified': 1,
  'HKCategoryValueSleepAnalysisAsleep': 1,
  'HKCategoryValueSleepAnalysisAsleepCore': 2,
  'HKCategoryValueSleepAnalysisAsleepDeep': 3,
  'HKCategoryValueSleepAnalysisAsleepREM': 4,
  'HKCategoryValueSleepAnalysisAwake': 5,
}

// Parse CLI flags
const args = process.argv.slice(2)
const fullImport = args.includes('--full')
const dryRun = args.includes('--dry-run')
const sinceIndex = args.indexOf('--since')
let sinceDate = sinceIndex !== -1 && args[sinceIndex + 1]
  ? new Date(args[sinceIndex + 1])
  : null
let autoDetected = false

if (sinceDate && isNaN(sinceDate.getTime())) {
  console.error('Invalid --since date. Use format: YYYY-MM-DD')
  process.exit(1)
}

/**
 * Query ingest_log for the last successful import date.
 * Returns a Date 1 day before the last import's date_range_start for overlap safety.
 * Returns null if no previous imports exist.
 */
async function getLastImportDate() {
  try {
    const result = await pool.query(
      `SELECT date_range_start
       FROM raw.ingest_log
       WHERE source IN ('xml', 'xml-incremental')
         AND completed_at IS NOT NULL
         AND date_range_start IS NOT NULL
       ORDER BY completed_at DESC LIMIT 1`
    )
    if (result.rows.length > 0 && result.rows[0].date_range_start) {
      const lastDate = new Date(result.rows[0].date_range_start)
      lastDate.setDate(lastDate.getDate() - 1) // 1-day overlap for safety
      return lastDate
    }
    return null
  } catch (error) {
    console.error('Warning: Could not query ingest_log:', error.message)
    return null
  }
}

// Batch storage
const batches = {
  healthRecords: [],
  workouts: [],
  activitySummaries: []
}

// Counters for progress logging
const counters = {
  healthRecords: 0,
  workouts: 0,
  activitySummaries: 0,
  skipped: 0
}

// Queue to handle async operations sequentially
let processingQueue = Promise.resolve()
let streamPaused = false

/**
 * Parse Apple Health date format to ISO timestamp
 * Format: "2025-08-31 14:26:37 -0600" -> ISO 8601
 */
function parseHealthDate(dateString) {
  if (!dateString) return null

  // Apple Health format: "YYYY-MM-DD HH:MM:SS ±HHMM"
  // Convert to ISO format for PostgreSQL TIMESTAMPTZ
  const match = dateString.match(/^(\d{4}-\d{2}-\d{2}) (\d{2}:\d{2}:\d{2}) ([+-]\d{4})$/)
  if (!match) return null

  const [, date, time, timezone] = match
  // Convert timezone from ±HHMM to ±HH:MM
  const tz = timezone.slice(0, 3) + ':' + timezone.slice(3)
  return `${date}T${time}${tz}`
}

/**
 * Check if a date string is before the --since cutoff
 */
function isBeforeSince(dateString) {
  if (!sinceDate || !dateString) return false
  // Quick prefix comparison — dateString starts with "YYYY-MM-DD"
  const recordDate = new Date(dateString.slice(0, 10))
  return recordDate < sinceDate
}

/**
 * Parse Apple Health date components to date
 * Format: "2025-08-31" -> Date
 */
function parseDateComponents(dateComponents) {
  if (!dateComponents) return null
  // Date components format is typically YYYY-MM-DD
  return dateComponents.split(' ')[0] // Take just the date part
}

/**
 * Batch insert health records
 */
async function insertHealthRecordsBatch(records) {
  if (records.length === 0) return

  // Deduplicate within batch — keep last record per unique key
  const seen = new Map()
  for (const record of records) {
    const key = `${record.record_type}|${record.start_date}|${record.end_date}|${record.source_name}`
    seen.set(key, record)
  }
  records = Array.from(seen.values())
  counters.healthRecords += records.length

  if (dryRun) return

  const values = []
  const params = []
  let paramCount = 1

  for (const record of records) {
    const placeholders = []
    for (let i = 0; i < 10; i++) {
      placeholders.push(`$${paramCount++}`)
    }
    values.push(`(${placeholders.join(', ')})`)

    params.push(
      record.record_type,
      record.source_name,
      record.source_version,
      record.device,
      record.unit,
      record.value,
      record.creation_date,
      record.start_date,
      record.end_date,
      record.metadata ? JSON.stringify(record.metadata) : null
    )
  }

  const query = `
    INSERT INTO raw.health_records
    (record_type, source_name, source_version, device, unit, value,
     creation_date, start_date, end_date, metadata)
    VALUES ${values.join(', ')}
    ON CONFLICT (record_type, start_date, end_date, source_name)
    DO UPDATE SET
      value = EXCLUDED.value,
      unit = EXCLUDED.unit,
      source_version = EXCLUDED.source_version,
      device = EXCLUDED.device,
      creation_date = EXCLUDED.creation_date,
      metadata = EXCLUDED.metadata,
      updated_at = NOW(),
      ingested_via = 'xml'
  `

  await pool.query(query, params)
}

/**
 * Batch insert workouts
 */
async function insertWorkoutsBatch(workouts) {
  if (workouts.length === 0) return

  counters.workouts += workouts.length

  if (dryRun) return

  const values = []
  const params = []
  let paramCount = 1

  for (const workout of workouts) {
    const placeholders = []
    for (let i = 0; i < 13; i++) {
      placeholders.push(`$${paramCount++}`)
    }
    values.push(`(${placeholders.join(', ')})`)

    params.push(
      workout.workout_type,
      workout.duration,
      workout.duration_unit,
      workout.total_distance,
      workout.total_distance_unit,
      workout.total_energy_burned,
      workout.total_energy_burned_unit,
      workout.source_name,
      workout.source_version,
      workout.device,
      workout.creation_date,
      workout.start_date,
      workout.end_date
    )
  }

  const query = `
    INSERT INTO raw.workouts
    (workout_type, duration, duration_unit, total_distance, total_distance_unit,
     total_energy_burned, total_energy_burned_unit, source_name, source_version,
     device, creation_date, start_date, end_date)
    VALUES ${values.join(', ')}
    ON CONFLICT (workout_type, start_date, source_name)
    DO UPDATE SET
      duration = EXCLUDED.duration,
      duration_unit = EXCLUDED.duration_unit,
      total_distance = EXCLUDED.total_distance,
      total_distance_unit = EXCLUDED.total_distance_unit,
      total_energy_burned = EXCLUDED.total_energy_burned,
      total_energy_burned_unit = EXCLUDED.total_energy_burned_unit,
      source_version = EXCLUDED.source_version,
      device = EXCLUDED.device,
      creation_date = EXCLUDED.creation_date,
      end_date = EXCLUDED.end_date,
      updated_at = NOW(),
      ingested_via = 'xml'
  `

  await pool.query(query, params)
}

/**
 * Batch insert activity summaries
 */
async function insertActivitySummariesBatch(summaries) {
  if (summaries.length === 0) return

  counters.activitySummaries += summaries.length

  if (dryRun) return

  const values = []
  const params = []
  let paramCount = 1

  for (const summary of summaries) {
    const placeholders = []
    for (let i = 0; i < 7; i++) {
      placeholders.push(`$${paramCount++}`)
    }
    values.push(`(${placeholders.join(', ')})`)

    params.push(
      summary.date,
      summary.active_energy_burned,
      summary.active_energy_burned_goal,
      summary.exercise_minutes,
      summary.exercise_minutes_goal,
      summary.stand_hours,
      summary.stand_hours_goal
    )
  }

  const query = `
    INSERT INTO raw.activity_summaries
    (date, active_energy_burned, active_energy_burned_goal,
     exercise_minutes, exercise_minutes_goal, stand_hours, stand_hours_goal)
    VALUES ${values.join(', ')}
    ON CONFLICT (date)
    DO UPDATE SET
      active_energy_burned = EXCLUDED.active_energy_burned,
      active_energy_burned_goal = EXCLUDED.active_energy_burned_goal,
      exercise_minutes = EXCLUDED.exercise_minutes,
      exercise_minutes_goal = EXCLUDED.exercise_minutes_goal,
      stand_hours = EXCLUDED.stand_hours,
      stand_hours_goal = EXCLUDED.stand_hours_goal,
      updated_at = NOW(),
      ingested_via = 'xml'
  `

  await pool.query(query, params)
}

/**
 * Queue an async operation to run sequentially
 */
function queueOperation(operation) {
  processingQueue = processingQueue.then(operation).catch(error => {
    console.error('Error in queued operation:', error.message)
  })
  return processingQueue
}

/**
 * Process and batch health records
 */
function processHealthRecord(attrs, xml) {
  // Skip records before --since date
  if (sinceDate && isBeforeSince(attrs.start_date_raw)) {
    counters.skipped++
    return
  }

  const record = {
    record_type: attrs.record_type,
    source_name: attrs.source_name,
    source_version: attrs.source_version,
    device: attrs.device,
    unit: attrs.unit,
    value: attrs.value ? (SLEEP_VALUE_MAP[attrs.value] ?? parseFloat(attrs.value)) : null,
    creation_date: parseHealthDate(attrs.creation_date),
    start_date: parseHealthDate(attrs.start_date_raw),
    end_date: parseHealthDate(attrs.end_date),
    metadata: attrs.metadata
  }

  batches.healthRecords.push(record)

  if (batches.healthRecords.length >= BATCH_SIZE) {
    const batchToInsert = batches.healthRecords.splice(0, BATCH_SIZE)

    // Pause stream and queue insertion
    if (!streamPaused) {
      xml.pause()
      streamPaused = true
    }

    queueOperation(async () => {
      await insertHealthRecordsBatch(batchToInsert)

      // Log progress
      if (counters.healthRecords % 50000 === 0) {
        console.log(`Processed ${counters.healthRecords.toLocaleString()} health records...`)
      }

      // Resume stream
      if (streamPaused) {
        xml.resume()
        streamPaused = false
      }
    })
  }
}

/**
 * Process and batch workouts
 */
function processWorkout(attrs, xml) {
  // Skip records before --since date
  if (sinceDate && isBeforeSince(attrs.start_date_raw)) {
    counters.skipped++
    return
  }

  const workout = {
    workout_type: attrs.workout_type,
    duration: attrs.duration ? parseFloat(attrs.duration) : null,
    duration_unit: attrs.duration_unit,
    total_distance: attrs.total_distance ? parseFloat(attrs.total_distance) : null,
    total_distance_unit: attrs.total_distance_unit,
    total_energy_burned: attrs.total_energy_burned ? parseFloat(attrs.total_energy_burned) : null,
    total_energy_burned_unit: attrs.total_energy_burned_unit,
    source_name: attrs.source_name,
    source_version: attrs.source_version,
    device: attrs.device,
    creation_date: parseHealthDate(attrs.creation_date),
    start_date: parseHealthDate(attrs.start_date_raw),
    end_date: parseHealthDate(attrs.end_date)
  }

  batches.workouts.push(workout)

  if (batches.workouts.length >= BATCH_SIZE) {
    const batchToInsert = batches.workouts.splice(0, BATCH_SIZE)

    if (!streamPaused) {
      xml.pause()
      streamPaused = true
    }

    queueOperation(async () => {
      await insertWorkoutsBatch(batchToInsert)

      if (streamPaused) {
        xml.resume()
        streamPaused = false
      }
    })
  }
}

/**
 * Process and batch activity summaries
 */
function processActivitySummary(attrs, xml) {
  // Skip records before --since date
  if (sinceDate && attrs.date) {
    const summaryDate = new Date(attrs.date)
    if (summaryDate < sinceDate) {
      counters.skipped++
      return
    }
  }

  const summary = {
    date: parseDateComponents(attrs.date),
    active_energy_burned: attrs.active_energy_burned ? parseFloat(attrs.active_energy_burned) : null,
    active_energy_burned_goal: attrs.active_energy_burned_goal ? parseFloat(attrs.active_energy_burned_goal) : null,
    exercise_minutes: attrs.exercise_minutes ? parseInt(attrs.exercise_minutes) : null,
    exercise_minutes_goal: attrs.exercise_minutes_goal ? parseInt(attrs.exercise_minutes_goal) : null,
    stand_hours: attrs.stand_hours ? parseInt(attrs.stand_hours) : null,
    stand_hours_goal: attrs.stand_hours_goal ? parseInt(attrs.stand_hours_goal) : null
  }

  batches.activitySummaries.push(summary)

  if (batches.activitySummaries.length >= BATCH_SIZE) {
    const batchToInsert = batches.activitySummaries.splice(0, BATCH_SIZE)

    if (!streamPaused) {
      xml.pause()
      streamPaused = true
    }

    queueOperation(async () => {
      await insertActivitySummariesBatch(batchToInsert)

      if (streamPaused) {
        xml.resume()
        streamPaused = false
      }
    })
  }
}

/**
 * Flush remaining batches
 */
async function flushBatches() {
  await insertHealthRecordsBatch(batches.healthRecords)
  await insertWorkoutsBatch(batches.workouts)
  await insertActivitySummariesBatch(batches.activitySummaries)
}

/**
 * Log import to raw.ingest_log
 */
async function logImport(startTime, source) {
  try {
    await pool.query(
      `INSERT INTO raw.ingest_log (source, started_at, completed_at, records_inserted, records_updated, records_skipped, date_range_start, metadata)
       VALUES ($1, $2, NOW(), $3, 0, $4, $5, $6)`,
      [
        source,
        new Date(startTime),
        counters.healthRecords + counters.workouts + counters.activitySummaries,
        counters.skipped,
        sinceDate,
        JSON.stringify({
          health_records: counters.healthRecords,
          workouts: counters.workouts,
          activity_summaries: counters.activitySummaries
        })
      ]
    )
  } catch (error) {
    console.error('Warning: Failed to log import run:', error.message)
  }
}

/**
 * Main import function
 */
async function importHealthData() {
  console.log('Starting Apple Health data import...')
  if (dryRun) console.log('DRY RUN — no data will be written to the database')
  console.log(`Reading XML file: ${XML_PATH}`)

  // Auto-detect since date if no flags provided
  if (!sinceDate && !fullImport) {
    const detected = await getLastImportDate()
    if (detected) {
      sinceDate = detected
      autoDetected = true
      console.log(`Auto-detected: last import found, importing since ${sinceDate.toISOString().slice(0, 10)} (1-day overlap)`)
    } else {
      console.log('No previous import found — running full import')
    }
  } else if (fullImport) {
    console.log('Full import mode — processing entire XML')
  } else if (sinceDate) {
    console.log(`Filtering: only importing records since ${sinceDate.toISOString().slice(0, 10)}`)
  }

  // Check if file exists
  if (!fs.existsSync(XML_PATH)) {
    console.error(`Error: XML file not found at ${XML_PATH}`)
    console.error('Please export your Apple Health data and place export.xml at:')
    console.error('  data/apple_health_export/export.xml')
    process.exit(1)
  }

  const startTime = Date.now()

  return new Promise((resolve, reject) => {
    const stream = fs.createReadStream(XML_PATH)
    const xml = new XmlStream(stream)

    // Parse Record elements (health records)
    xml.collect('MetadataEntry')
    xml.on('endElement: Record', (item) => {
      try {
        // Extract metadata from MetadataEntry children
        const metadata = {}
        if (item.MetadataEntry) {
          const entries = Array.isArray(item.MetadataEntry) ? item.MetadataEntry : [item.MetadataEntry]
          entries.forEach(entry => {
            if (entry.$ && entry.$.key && entry.$.value) {
              metadata[entry.$.key] = entry.$.value
            }
          })
        }

        // Map attributes to snake_case
        const attrs = {
          record_type: item.$.type,
          source_name: item.$.sourceName,
          source_version: item.$.sourceVersion,
          device: item.$.device,
          unit: item.$.unit,
          value: item.$.value,
          creation_date: item.$.creationDate,
          start_date_raw: item.$.startDate,
          end_date: item.$.endDate,
          metadata: Object.keys(metadata).length > 0 ? metadata : null
        }

        processHealthRecord(attrs, xml)
      } catch (error) {
        console.error('Error processing health record:', error.message)
      }
    })

    // Parse Workout elements
    xml.on('endElement: Workout', (item) => {
      try {
        // Map attributes to snake_case
        const attrs = {
          workout_type: item.$.workoutActivityType,
          duration: item.$.duration,
          duration_unit: item.$.durationUnit,
          total_distance: item.$.totalDistance,
          total_distance_unit: item.$.totalDistanceUnit,
          total_energy_burned: item.$.totalEnergyBurned,
          total_energy_burned_unit: item.$.totalEnergyBurnedUnit,
          source_name: item.$.sourceName,
          source_version: item.$.sourceVersion,
          device: item.$.device,
          creation_date: item.$.creationDate,
          start_date_raw: item.$.startDate,
          end_date: item.$.endDate
        }

        processWorkout(attrs, xml)
      } catch (error) {
        console.error('Error processing workout:', error.message)
      }
    })

    // Parse ActivitySummary elements
    xml.on('endElement: ActivitySummary', (item) => {
      try {
        // Map attributes to snake_case
        const attrs = {
          date: item.$.dateComponents,
          active_energy_burned: item.$.activeEnergyBurned,
          active_energy_burned_goal: item.$.activeEnergyBurnedGoal,
          exercise_minutes: item.$.appleExerciseTime,
          exercise_minutes_goal: item.$.appleExerciseTimeGoal,
          stand_hours: item.$.appleStandHours,
          stand_hours_goal: item.$.appleStandHoursGoal
        }

        processActivitySummary(attrs, xml)
      } catch (error) {
        console.error('Error processing activity summary:', error.message)
      }
    })

    // Handle completion
    xml.on('end', async () => {
      try {
        // Wait for all queued operations to complete
        await processingQueue

        if (!dryRun) {
          console.log('\nFlushing remaining batches...')
          await flushBatches()
        }

        const duration = ((Date.now() - startTime) / 1000).toFixed(2)
        const importSource = sinceDate ? 'xml-incremental' : 'xml'
        const totalRecords = counters.healthRecords + counters.workouts + counters.activitySummaries

        if (!dryRun) {
          await logImport(startTime, importSource)
        }

        const label = dryRun ? 'DRY RUN complete' : 'Import completed successfully!'
        console.log(`\n${label}`)
        console.log('─'.repeat(50))
        if (autoDetected) {
          console.log(`Mode:                auto-detect (since ${sinceDate.toISOString().slice(0, 10)})`)
        } else if (sinceDate) {
          console.log(`Mode:                incremental (since ${sinceDate.toISOString().slice(0, 10)})`)
        } else {
          console.log(`Mode:                full import`)
        }
        console.log(`Health Records:      ${counters.healthRecords.toLocaleString()}`)
        console.log(`Workouts:            ${counters.workouts.toLocaleString()}`)
        console.log(`Activity Summaries:  ${counters.activitySummaries.toLocaleString()}`)
        console.log(`Total:               ${totalRecords.toLocaleString()} records`)
        if (sinceDate) {
          console.log(`Skipped (old):       ${counters.skipped.toLocaleString()} records`)
        }
        console.log(`Time:                ${duration}s`)
        console.log('─'.repeat(50))

        await pool.end()
        resolve()
      } catch (error) {
        reject(error)
      }
    })

    // Handle errors
    xml.on('error', (error) => {
      console.error('XML parsing error:', error.message)
      reject(error)
    })

    stream.on('error', (error) => {
      console.error('File read error:', error.message)
      reject(error)
    })
  })
}

// Run import
importHealthData()
  .then(() => {
    process.exit(0)
  })
  .catch((error) => {
    console.error('Import failed:', error)
    pool.end()
    process.exit(1)
  })
