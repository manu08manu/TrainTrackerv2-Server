package com.traintracker.server.database

import com.traintracker.server.Retention

import org.jetbrains.exposed.v1.migration.jdbc.MigrationUtils
import org.jetbrains.exposed.v1.jdbc.JdbcTransaction
import org.jetbrains.exposed.v1.jdbc.transactions.transaction
import org.slf4j.LoggerFactory

/** Creates or migrates every table the application uses. Runs once at startup. */
object Schema {
    private val log = LoggerFactory.getLogger("Database")


    private const val NR_HEADCODE_EXPRESSION =
        "CASE WHEN headcode GLOB '[A-Z][1-9][0-9][0-9]' " +
        "THEN substr(headcode,2,1) || substr(headcode,1,1) || substr(headcode,3) " +
        "ELSE headcode END"

    private val exposedTables = arrayOf(
        SavedMaps, Schedules, Movements, TrainLocations, AppMeta, AllocationLegs,
        HeadcodeAliases, AllocationChanges, ScheduleAssociations, DarwinPlatforms,
        TrainActivations,
    )

    private val rawTables = listOf(
        // Admin users and sessions
        "CREATE TABLE IF NOT EXISTS admin_users (email TEXT PRIMARY KEY, password_hash TEXT NOT NULL, is_master_admin INTEGER NOT NULL DEFAULT 0)",
        "CREATE TABLE IF NOT EXISTS admin_sessions (token TEXT PRIMARY KEY, email TEXT NOT NULL, expires_at TEXT NOT NULL)",
        // Audit trail of admin edits
        "CREATE TABLE IF NOT EXISTS tiploc_audit (id INTEGER PRIMARY KEY AUTOINCREMENT, tiploc TEXT NOT NULL, old_name TEXT, new_name TEXT NOT NULL, changed_by TEXT NOT NULL, changed_at TEXT DEFAULT (datetime('now')))",
        "CREATE TABLE IF NOT EXISTS tiploc_crs_audit (id INTEGER PRIMARY KEY AUTOINCREMENT, tiploc TEXT NOT NULL, old_crs TEXT, new_crs TEXT NOT NULL, changed_by TEXT NOT NULL, changed_at TEXT DEFAULT (datetime('now')))",
        // Manual overrides
        "CREATE TABLE IF NOT EXISTS location_overrides (name TEXT, crs TEXT, tiploc TEXT PRIMARY KEY, stanox TEXT, changed_by TEXT, changed_at TEXT)",
        "CREATE INDEX IF NOT EXISTS idx_location_overrides_stanox ON location_overrides(stanox)",
        // A STANOX shorter than five digits is zero-padded, on insert and when it is changed.
        "CREATE TRIGGER IF NOT EXISTS lo_stanox_pad_i AFTER INSERT ON location_overrides WHEN NEW.stanox GLOB '[0-9]*' AND length(NEW.stanox)<5 BEGIN UPDATE location_overrides SET stanox=printf('%05d',NEW.stanox) WHERE rowid=NEW.rowid; END",
        "CREATE TRIGGER IF NOT EXISTS lo_stanox_pad_u AFTER UPDATE OF stanox ON location_overrides WHEN NEW.stanox GLOB '[0-9]*' AND length(NEW.stanox)<5 BEGIN UPDATE location_overrides SET stanox=printf('%05d',NEW.stanox) WHERE rowid=NEW.rowid; END",
        "CREATE TABLE IF NOT EXISTS tsc_operator_overrides (tsc TEXT PRIMARY KEY, operator TEXT NOT NULL, changed_by TEXT NOT NULL, changed_at TEXT DEFAULT (datetime('now')))",
        "CREATE TABLE IF NOT EXISTS operators (code TEXT PRIMARY KEY, name TEXT NOT NULL, colour TEXT DEFAULT NULL)",
        // Admin work queues
        "CREATE TABLE IF NOT EXISTS missing_tscs (tsc TEXT PRIMARY KEY, first_seen TEXT DEFAULT (datetime('now')), last_seen TEXT DEFAULT (datetime('now')), seen_count INTEGER DEFAULT 1, headcode TEXT DEFAULT '', uid TEXT DEFAULT '')",
        "CREATE TABLE IF NOT EXISTS missing_tiplocs (tiploc TEXT PRIMARY KEY, first_seen TEXT DEFAULT (datetime('now')), last_seen TEXT DEFAULT (datetime('now')), seen_count INTEGER DEFAULT 1, headcode TEXT DEFAULT '', uid TEXT DEFAULT '')",
        "CREATE TABLE IF NOT EXISTS missing_smart_stanox (stanox TEXT PRIMARY KEY, first_seen TEXT DEFAULT (datetime('now')), last_seen TEXT DEFAULT (datetime('now')), seen_count INTEGER DEFAULT 1, headcode TEXT DEFAULT '', uid TEXT DEFAULT '')",
        "CREATE TABLE IF NOT EXISTS feedback (id INTEGER PRIMARY KEY AUTOINCREMENT, message TEXT NOT NULL, page TEXT DEFAULT '', submitted_at TEXT DEFAULT (datetime('now')), dismissed_at TEXT)",
        // Train describer events
        "CREATE TABLE IF NOT EXISTS td_events (headcode TEXT NOT NULL, stanox TEXT NOT NULL, event_type TEXT NOT NULL, event_s INTEGER NOT NULL, platform TEXT, nr_headcode TEXT GENERATED ALWAYS AS ($NR_HEADCODE_EXPRESSION) VIRTUAL, PRIMARY KEY (headcode, stanox, event_type, event_s)) WITHOUT ROWID",
        "CREATE INDEX IF NOT EXISTS idx_td_events_s ON td_events(event_s)",
        "CREATE INDEX IF NOT EXISTS idx_td_events_stanox ON td_events(stanox)",
        "CREATE INDEX IF NOT EXISTS idx_td_events_nrhc ON td_events(nr_headcode, stanox, event_s)",
        // Schedule cancellation windows (STP 'C' schedules)
        "CREATE TABLE IF NOT EXISTS schedule_cancellations (uid TEXT NOT NULL, start_date TEXT NOT NULL, end_date TEXT NOT NULL, days TEXT NOT NULL, PRIMARY KEY (uid, start_date, end_date, days)) WITHOUT ROWID",
        // Keep replaced CIF schedule rows for service-history lookups. The key includes schedule_date so
        // one version per stop and import day is retained without duplicating the full timetable daily.
        "CREATE TABLE IF NOT EXISTS schedule_history (uid VARCHAR(6) NOT NULL, headcode VARCHAR(4) NOT NULL, tsc VARCHAR(8) NOT NULL DEFAULT '', stp_indicator CHAR NOT NULL, tiploc VARCHAR(7) NOT NULL, crs VARCHAR(3), scheduled_time VARCHAR(5) NOT NULL, scheduled_arrival VARCHAR(5), scheduled_departure VARCHAR(5), wtt_arrival VARCHAR(5), wtt_departure VARCHAR(5), platform VARCHAR(3), is_pass BOOLEAN NOT NULL, stop_type VARCHAR(2) NOT NULL, origin_tiploc VARCHAR(7) NOT NULL, dest_tiploc VARCHAR(7) NOT NULL, origin_crs VARCHAR(3), dest_crs VARCHAR(3), schedule_start_date VARCHAR(10) NOT NULL DEFAULT '', schedule_end_date VARCHAR(10) NOT NULL DEFAULT '', schedule_date VARCHAR(10) NOT NULL DEFAULT '', days_run VARCHAR(7) NOT NULL DEFAULT '1111111', stop_sequence INT NOT NULL DEFAULT 0, PRIMARY KEY (uid, stp_indicator, schedule_start_date, stop_sequence, schedule_date)) WITHOUT ROWID",
        "CREATE INDEX IF NOT EXISTS idx_schedule_history_uid ON schedule_history(uid, stp_indicator, schedule_start_date)",
        "DROP TRIGGER IF EXISTS archive_schedule_before_delete",
        "CREATE TRIGGER archive_schedule_before_delete BEFORE DELETE ON schedules WHEN NOT EXISTS (SELECT 1 FROM app_meta WHERE key = 'suppress_schedule_history') AND OLD.schedule_start_date <= date('now') AND OLD.schedule_end_date >= date('now', '-${Retention.DAYS} days') BEGIN INSERT OR REPLACE INTO schedule_history (uid, headcode, tsc, stp_indicator, tiploc, crs, scheduled_time, scheduled_arrival, scheduled_departure, wtt_arrival, wtt_departure, platform, is_pass, stop_type, origin_tiploc, dest_tiploc, origin_crs, dest_crs, schedule_start_date, schedule_end_date, schedule_date, days_run, stop_sequence) VALUES (OLD.uid, OLD.headcode, OLD.tsc, OLD.stp_indicator, OLD.tiploc, OLD.crs, OLD.scheduled_time, OLD.scheduled_arrival, OLD.scheduled_departure, OLD.wtt_arrival, OLD.wtt_departure, OLD.platform, OLD.is_pass, OLD.stop_type, OLD.origin_tiploc, OLD.dest_tiploc, OLD.origin_crs, OLD.dest_crs, OLD.schedule_start_date, OLD.schedule_end_date, OLD.schedule_date, OLD.days_run, OLD.stop_sequence); END",
        "DROP VIEW IF EXISTS schedule_versions",
        "CREATE VIEW schedule_versions AS SELECT uid, headcode, tsc, stp_indicator, tiploc, crs, scheduled_time, scheduled_arrival, scheduled_departure, wtt_arrival, wtt_departure, platform, is_pass, stop_type, origin_tiploc, dest_tiploc, origin_crs, dest_crs, schedule_start_date, schedule_end_date, schedule_date, days_run, stop_sequence, 0 AS is_history FROM schedules UNION ALL SELECT uid, headcode, tsc, stp_indicator, tiploc, crs, scheduled_time, scheduled_arrival, scheduled_departure, wtt_arrival, wtt_departure, platform, is_pass, stop_type, origin_tiploc, dest_tiploc, origin_crs, dest_crs, schedule_start_date, schedule_end_date, schedule_date, days_run, stop_sequence, 1 AS is_history FROM schedule_history",
        // RDM location reference files
        "CREATE TABLE IF NOT EXISTS pif_loc (tiploc TEXT PRIMARY KEY, name TEXT NOT NULL DEFAULT '', start_date TEXT NOT NULL, end_date TEXT, os_easting INTEGER, os_northing INTEGER, timing_point_type TEXT NOT NULL DEFAULT '', zone TEXT NOT NULL DEFAULT '', stanox TEXT, off_network INTEGER NOT NULL DEFAULT 0, force_lpb TEXT NOT NULL DEFAULT '', action TEXT NOT NULL DEFAULT '', source_file TEXT NOT NULL DEFAULT '', loaded_at TEXT DEFAULT (datetime('now')))",
        "CREATE INDEX IF NOT EXISTS idx_pif_loc_stanox ON pif_loc(stanox)",
        "CREATE TABLE IF NOT EXISTS nlc_loc (tiploc TEXT PRIMARY KEY, nlc TEXT NOT NULL DEFAULT '', capts_ident TEXT NOT NULL DEFAULT '', check_char TEXT NOT NULL DEFAULT '', description TEXT NOT NULL DEFAULT '', capri_desc TEXT NOT NULL DEFAULT '', crs TEXT NOT NULL DEFAULT '', tiploc_owner TEXT NOT NULL DEFAULT '', uic TEXT NOT NULL DEFAULT '', stanox TEXT NOT NULL DEFAULT '', po_mcp TEXT NOT NULL DEFAULT '', source_file TEXT NOT NULL DEFAULT '', loaded_at TEXT DEFAULT (datetime('now')))",
        "CREATE INDEX IF NOT EXISTS idx_nlc_loc_crs ON nlc_loc(crs)",
        "CREATE INDEX IF NOT EXISTS idx_nlc_loc_stanox ON nlc_loc(stanox)",
        // SMART berth steps: the RDM file plus manual edits
        "CREATE TABLE IF NOT EXISTS smart_berths (id INTEGER PRIMARY KEY AUTOINCREMENT, TD TEXT NOT NULL DEFAULT '', StepType TEXT NOT NULL DEFAULT '', FromBerth TEXT NOT NULL DEFAULT '', ToBerth TEXT NOT NULL DEFAULT '', Stanox TEXT NOT NULL DEFAULT '', Stanme TEXT NOT NULL DEFAULT '', Event TEXT NOT NULL DEFAULT '', Platform TEXT NOT NULL DEFAULT '', ToLine TEXT NOT NULL DEFAULT '', BerthOffset INTEGER, Route TEXT NOT NULL DEFAULT '', FromLine TEXT NOT NULL DEFAULT '', Comment TEXT NOT NULL DEFAULT '', Source TEXT NOT NULL DEFAULT '', ChangedBy TEXT, ChangedAt TEXT DEFAULT (datetime('now')))",
        "CREATE INDEX IF NOT EXISTS idx_smart_berths_stanox ON smart_berths(stanox)",
        "CREATE INDEX IF NOT EXISTS idx_smart_berths_key ON smart_berths(TD, FromBerth, ToBerth)",
        // LINX EI (standalone for now; see LinxConsumer). Times are kept as sent, plus "HH:mm".
        "CREATE TABLE IF NOT EXISTS linx_movements (train_id TEXT NOT NULL, uid TEXT NOT NULL DEFAULT '', headcode TEXT NOT NULL DEFAULT '', start_date TEXT NOT NULL DEFAULT '', tiploc TEXT NOT NULL, stanox TEXT, crs TEXT, loc_status TEXT NOT NULL DEFAULT '', event_type TEXT NOT NULL, booked_ts TEXT NOT NULL DEFAULT '', actual_ts TEXT NOT NULL DEFAULT '', booked_time TEXT NOT NULL DEFAULT '', actual_time TEXT NOT NULL DEFAULT '', delay INTEGER, reference_otn TEXT, received_ms INTEGER NOT NULL, platform TEXT, platform_source TEXT, PRIMARY KEY (train_id, tiploc, loc_status, booked_ts)) WITHOUT ROWID",
        "CREATE INDEX IF NOT EXISTS idx_linx_mvt_uid ON linx_movements(uid, start_date)",
        "CREATE INDEX IF NOT EXISTS idx_linx_mvt_received ON linx_movements(received_ms)",
        "CREATE TABLE IF NOT EXISTS linx_activations (train_id TEXT PRIMARY KEY, uid TEXT NOT NULL DEFAULT '', headcode TEXT NOT NULL DEFAULT '', start_date TEXT NOT NULL DEFAULT '', origin_tiploc TEXT, origin_stanox TEXT, origin_time TEXT, received_ms INTEGER NOT NULL)",
        "CREATE INDEX IF NOT EXISTS idx_linx_act_uid ON linx_activations(uid, start_date)",
        "CREATE TABLE IF NOT EXISTS linx_modifications (id INTEGER PRIMARY KEY AUTOINCREMENT, train_id TEXT NOT NULL, uid TEXT NOT NULL DEFAULT '', headcode TEXT NOT NULL DEFAULT '', start_date TEXT NOT NULL DEFAULT '', code TEXT NOT NULL, kind TEXT NOT NULL, tiploc TEXT, stanox TEXT, time TEXT, reason TEXT, modified_at TEXT, received_ms INTEGER NOT NULL, previous_headcode TEXT, locations TEXT)",
        "CREATE INDEX IF NOT EXISTS idx_linx_mod_train ON linx_modifications(train_id)",
        "CREATE INDEX IF NOT EXISTS idx_linx_mod_uid ON linx_modifications(uid, start_date)",
        "CREATE INDEX IF NOT EXISTS idx_linx_mod_received ON linx_modifications(received_ms)",
        // Punctuality: calls per station, operator and half-hour of each finished day (routes/Punctuality.kt)
        "CREATE TABLE IF NOT EXISTS punctuality_daily (date TEXT NOT NULL, crs TEXT NOT NULL, toc TEXT NOT NULL, slot INTEGER NOT NULL, total INTEGER NOT NULL, early INTEGER NOT NULL, on_time INTEGER NOT NULL, late_minor INTEGER NOT NULL, late_moderate INTEGER NOT NULL, late_severe INTEGER NOT NULL, cancelled INTEGER NOT NULL, no_report INTEGER NOT NULL, delay_sum INTEGER NOT NULL, PRIMARY KEY (crs, date, toc, slot)) WITHOUT ROWID",
        "CREATE INDEX IF NOT EXISTS idx_punctuality_toc ON punctuality_daily(toc, date)",
        "CREATE INDEX IF NOT EXISTS idx_punctuality_date ON punctuality_daily(date)",
        "CREATE TABLE IF NOT EXISTS punctuality_days (date TEXT PRIMARY KEY, built_at TEXT NOT NULL, calls INTEGER NOT NULL)",
        "CREATE TABLE IF NOT EXISTS linx_raw (id INTEGER PRIMARY KEY AUTOINCREMENT, flow TEXT NOT NULL, note TEXT NOT NULL DEFAULT '', xml TEXT NOT NULL, received_ms INTEGER NOT NULL)",
        // allocation_days: one row per service per day (latest + first of day, UTC). Initially built by scripts/migrate_allocation_days.py.
        "CREATE TABLE IF NOT EXISTS allocation_days (core_id VARCHAR(20) NOT NULL, service_date VARCHAR(10) NOT NULL, headcode VARCHAR(6) NOT NULL, operator VARCHAR(10) NOT NULL, vehicles VARCHAR(2000) NOT NULL, units VARCHAR(500) NOT NULL DEFAULT '', unit_count INT NOT NULL DEFAULT 0, updated_at TEXT NOT NULL, uid VARCHAR(10) NULL, first_vehicles VARCHAR(2000) NOT NULL, first_units VARCHAR(500) NOT NULL DEFAULT '', first_unit_count INT NOT NULL DEFAULT 0, first_recorded_at TEXT NOT NULL, PRIMARY KEY (core_id, service_date))",
        "CREATE INDEX IF NOT EXISTS idx_alloc_days_hc_date ON allocation_days (headcode, service_date)",
        "CREATE INDEX IF NOT EXISTS idx_alloc_days_uid_date ON allocation_days (uid, service_date)",
        "CREATE INDEX IF NOT EXISTS idx_alloc_days_date ON allocation_days (service_date)",
    )

    private fun JdbcTransaction.migrateMovementVisits() {
        var needsMigration = false
        query(
            "SELECT 1 FROM pragma_table_info('movements') WHERE name = 'train_id' " +
                "AND NOT EXISTS (SELECT 1 FROM pragma_table_info('movements') WHERE name = 'visit_key')",
            emptyList()
        ) { rs -> needsMigration = rs.next() }
        if (!needsMigration) return

        log.info("Migrating movements to preserve repeated visits")
        exec("""
            CREATE TABLE movements_by_visit (
                headcode VARCHAR(4) NOT NULL, train_id VARCHAR(10) NOT NULL,
                uid VARCHAR(6) DEFAULT '' NOT NULL, stanox VARCHAR(6) NOT NULL,
                crs VARCHAR(3), event_type VARCHAR(15) NOT NULL,
                scheduled_time VARCHAR(5), actual_time VARCHAR(5), platform VARCHAR(3),
                is_cancelled BOOLEAN NOT NULL, cancel_reason VARCHAR(4), event_ts TEXT NOT NULL,
                service_date VARCHAR(10) NOT NULL, visit_key TEXT DEFAULT '' NOT NULL,
                CONSTRAINT pk_trust_movements PRIMARY KEY (train_id, service_date, stanox, event_type, visit_key)
            )
        """.trimIndent())
        exec("""
            INSERT INTO movements_by_visit (
                headcode, train_id, uid, stanox, crs, event_type, scheduled_time, actual_time,
                platform, is_cancelled, cancel_reason, event_ts, service_date, visit_key
            )
            SELECT headcode, train_id, uid, stanox, crs, event_type, scheduled_time, actual_time,
                   platform, is_cancelled, cancel_reason, event_ts, service_date, COALESCE(scheduled_time, '')
            FROM movements
        """.trimIndent())
        exec("DROP TABLE movements")
        exec("ALTER TABLE movements_by_visit RENAME TO movements")
        exec("CREATE INDEX idx_mov_hc ON movements(headcode)")
        exec("CREATE INDEX idx_mov_ts ON movements(event_ts)")
        exec("CREATE INDEX idx_mov_crs_time ON movements(crs, scheduled_time)")
        exec("CREATE INDEX idx_mov_uid ON movements(uid, event_ts)")
    }

    fun create() {
        transaction {
            migrateMovementVisits()
            MigrationUtils.statementsRequiredForDatabaseMigration(*exposedTables).forEach { sql ->
                if (sql.uppercase().contains("DROP ")) {
                    log.warn("Schema drop skipped: $sql")
                } else {
                    log.info("Schema change: $sql")
                    exec(sql)
                }
            }
        }
        transaction { rawTables.forEach { exec(it) } }
    }

}
