package com.traintracker.server.database

import com.traintracker.server.Retention

import com.traintracker.server.Config
import com.traintracker.server.reference.CorpusLookup
import com.traintracker.server.routes.StatusResponse
import com.zaxxer.hikari.HikariConfig
import com.zaxxer.hikari.HikariDataSource
import java.time.Instant
import java.time.LocalDate
import java.time.LocalDateTime
import java.time.ZoneOffset
import java.util.concurrent.Executors
import java.util.concurrent.TimeUnit
import org.jetbrains.exposed.v1.core.and
import org.jetbrains.exposed.v1.core.eq
import org.jetbrains.exposed.v1.core.greaterEq
import org.jetbrains.exposed.v1.core.inList
import org.jetbrains.exposed.v1.core.less
import org.jetbrains.exposed.v1.core.neq
import org.jetbrains.exposed.v1.jdbc.Database
import org.jetbrains.exposed.v1.jdbc.JdbcTransaction
import org.jetbrains.exposed.v1.jdbc.batchInsert
import org.jetbrains.exposed.v1.jdbc.batchReplace
import org.jetbrains.exposed.v1.jdbc.deleteAll
import org.jetbrains.exposed.v1.jdbc.deleteWhere
import org.jetbrains.exposed.v1.jdbc.replace
import org.jetbrains.exposed.v1.jdbc.selectAll
import org.jetbrains.exposed.v1.jdbc.statements.jdbc.JdbcConnectionImpl
import org.jetbrains.exposed.v1.jdbc.transactions.transaction
import org.jetbrains.exposed.v1.jdbc.upsert
import org.json.JSONObject
import org.slf4j.LoggerFactory

data class MovementBatch(
    val headcode: String,
    val trainId: String,
    val stanox: String,
    val crs: String?,
    val eventType: String,
    val scheduledTime: String?,
    val actualTime: String?,
    val isCancelled: Boolean,
    val cancelReason: String? = null,
    val uid: String = "",
    val platform: String? = null,
    val bookedTimestamp: String? = null,
    val serviceDate: String? = null,
)

data class AssociationRecord(
    val mainUid: String,
    val assocUid: String,
    val assocTiploc: String,
    val assocType: String,
    val stpInd: Char,
    val dateIndicator: Char? = null,
)

data class ActivationInfo(val updatedAt: String, val originStanox: String?)

/** Latest activation of each uid on the service day [date]. */
fun JdbcTransaction.activationsFor(uids: Collection<String>, date: String): Map<String, ActivationInfo> {
    val result = mutableMapOf<String, ActivationInfo>()
    uids.chunked(500).forEach { chunk ->
        query(
            "SELECT uid, updated_at, origin_stanox FROM train_activations WHERE uid IN (${placeholders(chunk.size)}) AND ${serviceDaySql("updated_at")} ORDER BY updated_at DESC",
            chunk + serviceDayArgs(date)
        ) { rs ->
            while (rs.next()) {
                result.putIfAbsent(rs.getString("uid"), ActivationInfo(rs.getString("updated_at"), rs.getString("origin_stanox")))
            }
        }
    }
    return result
}

object AppDatabase {
    private val log = LoggerFactory.getLogger("Database")

    fun init() {
        val pool = HikariDataSource(HikariConfig().apply {
            jdbcUrl = "jdbc:sqlite:${Config.sqlitePath}?busy_timeout=5000&journal_mode=WAL&synchronous=NORMAL&cache_size=-32768" +
                "&temp_store=MEMORY&mmap_size=268435456&journal_size_limit=67108864"
            driverClassName = "org.sqlite.JDBC"
            maximumPoolSize = 10
        })
        Database.connect(pool)
        Schema.create()
        startStatusRefresher()
        log.info("Database ready (SQLite)")
    }

    // ---- Retention -----------------------------------------------------------------------------------

    /** Hourly clean-up. The first group shares one failure path (an error stops the rest); the second does not. */
    fun pruneExpired() {
        pruneExpiredSchedules()
        transaction { Movements.deleteWhere { Movements.eventTs less LocalDateTime.now().minusDays(Retention.MOVEMENT_DAYS) } }
        transaction { TrainLocations.deleteWhere { TrainLocations.updatedAt less LocalDateTime.now().minusHours(24L) } }
        transaction { AllocationLegs.deleteWhere { AllocationLegs.updatedAt less LocalDateTime.now().minusDays(Retention.ALLOCATION_DAYS) } }
        transaction { AllocationDays.deleteWhere { AllocationDays.updatedAt less LocalDateTime.now(ZoneOffset.UTC).minusDays(Retention.ALLOCATION_DAYS) } }
        transaction { AllocationChanges.deleteWhere { AllocationChanges.changedAt less LocalDateTime.now(ZoneOffset.UTC).minusDays(Retention.ALLOCATION_DAYS) } }
        listOf(
            "DELETE FROM darwin_platforms WHERE updated_at < datetime('now', '-24 hours')",
            "DELETE FROM train_activations WHERE updated_at < datetime('now', '-${Retention.TRAIN_ACTIVATION_DAYS} days')",
            "DELETE FROM name_change_alerts WHERE dismissed_at IS NOT NULL AND dismissed_at < datetime('now', '-7 days')",
            "DELETE FROM feedback WHERE dismissed_at IS NOT NULL AND dismissed_at < datetime('now', '-${Retention.FEEDBACK_DISMISSED_DAYS} days')",
            // linx_movements / linx_activations duplicate movements / train_activations; they are only
            // needed for the TD platform fill (15 minutes) and debugging.
            "DELETE FROM linx_movements WHERE received_ms < (strftime('%s','now') - 2*86400) * 1000",
            "DELETE FROM linx_activations WHERE received_ms < (strftime('%s','now') - 2*86400) * 1000",
            "DELETE FROM linx_modifications WHERE received_ms < (strftime('%s','now') - ${Retention.LINX_MODIFICATION_DAYS}*86400) * 1000",
            "DELETE FROM linx_raw WHERE received_ms < (strftime('%s','now') - 7*86400) * 1000",
        ).forEach { sql ->
            try {
                transaction { exec(sql) }
            } catch (e: Exception) {
                log.debug("Prune failed ($sql): ${e.message}")
            }
        }
    }

    /** Keep every timetable variant for the configured post-service history window. */
    fun pruneExpiredSchedules() {
        val cutoff = LocalDate.now(ZoneOffset.UTC).minusDays(Retention.EXPIRED_SCHEDULE_DAYS.toLong()).toString()
        transaction {
            exec("DELETE FROM schedules WHERE schedule_end_date < '$cutoff'")
            exec("DELETE FROM schedule_history WHERE schedule_end_date < '$cutoff'")
        }
    }

    // ---- Movements ------------------------------------------------------------------------------------

    fun batchUpsertMovements(movements: List<MovementBatch>) {
        if (movements.isEmpty()) return
        transaction {
            val now = LocalDateTime.now()
            val eventTs = now.format(java.time.format.DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss.SSS"))
            val jdbc = (connection as JdbcConnectionImpl).connection
            jdbc.prepareStatement("""
                INSERT INTO movements (
                    headcode, train_id, uid, stanox, crs, event_type, scheduled_time, actual_time,
                    platform, is_cancelled, cancel_reason, event_ts, service_date, visit_key
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT (train_id, service_date, stanox, event_type, visit_key) DO UPDATE SET
                    headcode = excluded.headcode, uid = excluded.uid, crs = excluded.crs,
                    scheduled_time = excluded.scheduled_time, actual_time = excluded.actual_time,
                    platform = COALESCE(excluded.platform, movements.platform),
                    is_cancelled = excluded.is_cancelled, cancel_reason = excluded.cancel_reason,
                    event_ts = excluded.event_ts
            """.trimIndent()).use { statement ->
                for (movement in movements) {
                    val date = movement.serviceDate?.takeIf { it.isNotBlank() }
                        ?: movementServiceDate(movement.trainId, now).toString()
                    val minute = movement.scheduledTime.orEmpty()
                    val visit = movement.bookedTimestamp?.takeIf { it.isNotBlank() } ?: minute
                    if (visit != minute) {
                        // Promote a matching pre-migration row before upserting the full visit key.
                        execUpdate(
                            "UPDATE OR IGNORE movements SET visit_key = ? WHERE train_id = ? " +
                                "AND service_date = ? AND stanox = ? AND event_type = ? AND visit_key = ?",
                            listOf(visit, movement.trainId, date, movement.stanox, movement.eventType, minute)
                        )
                    }
                    val values = listOf(
                        movement.headcode, movement.trainId, movement.uid, movement.stanox,
                        movement.crs, movement.eventType, movement.scheduledTime, movement.actualTime,
                        movement.platform, if (movement.isCancelled) "1" else "0", movement.cancelReason,
                        eventTs, date, visit
                    )
                    values.forEachIndexed { index, value -> statement.setString(index + 1, value) }
                    statement.addBatch()
                }
                statement.executeBatch()
            }
        }
    }

    fun upsertLocation(headcode: String, rid: String, stationName: String, crs: String?, actualTime: String, eventType: String, delayMinutes: Int) {
        transaction {
            TrainLocations.replace {
                it[TrainLocations.headcode] = headcode
                it[TrainLocations.rid] = rid
                it[TrainLocations.stationName] = stationName
                it[TrainLocations.crs] = crs
                it[TrainLocations.actualTime] = actualTime
                it[TrainLocations.eventType] = eventType
                it[TrainLocations.delayMinutes] = delayMinutes
                it[TrainLocations.updatedAt] = LocalDateTime.now()
            }
        }
    }

    /** Moves a train's last known location to its new headcode after a change of identity.
     *  Falls back to a rid-only lookup when (oldHeadcode, rid) misses: ReferenceOTN is the
     *  originally planned id, not the immediate predecessor, so on a second S515 it points at
     *  the wrong headcode. Returns the headcode actually transferred from (null if none). */
    fun transferLocation(oldHeadcode: String, newHeadcode: String, rid: String): String? {
        var priorOut: String? = null
        transaction {
            val byOld = TrainLocations.selectAll()
                .where { (TrainLocations.headcode eq oldHeadcode) and (TrainLocations.rid eq rid) }
                .singleOrNull()
            val existing = byOld ?: rid.takeIf { it.isNotEmpty() }?.let { r ->
                TrainLocations.selectAll()
                    .where { TrainLocations.rid eq r }
                    .toList()
                    .maxByOrNull { it[TrainLocations.updatedAt] }
            } ?: return@transaction
            val prior = existing[TrainLocations.headcode]
            priorOut = prior
            TrainLocations.upsert {
                it[TrainLocations.headcode] = newHeadcode
                it[TrainLocations.rid] = rid
                it[TrainLocations.stationName] = existing[TrainLocations.stationName]
                it[TrainLocations.crs] = existing[TrainLocations.crs]
                it[TrainLocations.actualTime] = existing[TrainLocations.actualTime]
                it[TrainLocations.eventType] = existing[TrainLocations.eventType]
                it[TrainLocations.updatedAt] = existing[TrainLocations.updatedAt]
            }
            if (prior != newHeadcode) {
                TrainLocations.deleteWhere { (TrainLocations.headcode eq prior) and (TrainLocations.rid eq rid) }
            }
        }
        priorOut?.let { log.info("transferLocation: $it -> $newHeadcode (rid=$rid)") }
        return priorOut
    }

    fun saveHeadcodeAlias(oldHeadcode: String, newHeadcode: String, uid: String = "") {
        transaction {
            HeadcodeAliases.upsert {
                it[HeadcodeAliases.oldHeadcode] = oldHeadcode
                it[HeadcodeAliases.newHeadcode] = newHeadcode
                it[HeadcodeAliases.uid] = uid
                it[HeadcodeAliases.updatedAt] = LocalDateTime.now()
            }
        }
    }

    fun saveTrainActivation(trainId: String, uid: String, originStanox: String? = null) {
        val origin = originStanox?.replace("'", "")?.ifEmpty { null }
        try {
            transaction {
                execUpdate(
                    "INSERT INTO train_activations(train_id, run_date, uid, updated_at, origin_stanox) VALUES(?, ?, ?, ?, ?) ON CONFLICT(train_id, run_date) DO UPDATE SET uid=excluded.uid, updated_at=excluded.updated_at, origin_stanox=excluded.origin_stanox",
                    listOf(trainId, trainRunDate(trainId, LocalDate.now(ZoneOffset.UTC)), uid, utcStamp(), origin)
                )
            }
        } catch (e: Exception) {
            log.warn("saveTrainActivation error: ${e.message}")
        }
    }

    /** Train ID -> uid for activations in the last day. */
    fun loadTrainActivations(): Map<String, String> = try {
        transaction {
            queryList("SELECT train_id, uid FROM train_activations WHERE updated_at >= datetime('now', '-1 day')") {
                it.getString("train_id") to it.getString("uid")
            }.toMap()
        }
    } catch (e: Exception) {
        emptyMap()
    }

    /** uids activated on the service day [date]. */
    fun activatedUids(uids: Collection<String>, date: String): Set<String> {
        if (uids.isEmpty()) return emptySet()
        return try {
            transaction {
                queryList(
                    "SELECT DISTINCT uid FROM train_activations WHERE uid IN (${placeholders(uids.size)}) AND ${serviceDaySql("updated_at")}",
                    uids.toList() + serviceDayArgs(date)
                ) { it.getString("uid") }.toSet()
            }
        } catch (e: Exception) {
            emptySet()
        }
    }

    /** (uid, CRS) -> platform from movements of the last 12 hours; the latest report wins. */
    fun movementPlatforms(uids: Collection<String>, svcDate: String): Map<Pair<String, String>, String> {
        if (uids.isEmpty()) return emptyMap()
        return try {
            transaction {
                val result = mutableMapOf<Pair<String, String>, String>()
                query(
                    "SELECT uid, crs, stanox, platform FROM movements WHERE uid IN (${placeholders(uids.size)}) AND platform IS NOT NULL AND platform != '' AND " +
                        serviceDaySql("event_ts") + " ORDER BY event_ts ASC",
                    uids.toList() + serviceDayArgs(svcDate)
                ) { rs ->
                    while (rs.next()) {
                        val uid = rs.getString("uid") ?: continue
                        val rawCrs = rs.getString("crs")
                        val stanox = rs.getString("stanox") ?: continue
                        val crs = rawCrs?.takeIf { it.isNotEmpty() } ?: CorpusLookup.crsFromStanox(stanox) ?: continue
                        result[uid to crs] = rs.getString("platform") ?: continue
                    }
                }
                result
            }
        } catch (e: Exception) {
            emptyMap()
        }
    }

    // ---- Darwin --------------------------------------------------------------------------------------

    fun upsertDarwinPlatforms(uid: String, rid: String, platforms: Map<String, String>) {
        if (platforms.isEmpty()) return
        val now = utcStamp()
        try {
            transaction {
                // A JDBC batch: one Darwin message can carry dozens of platforms.
                val conn = (connection as JdbcConnectionImpl).connection
                conn.prepareStatement(
                    "INSERT INTO darwin_platforms(uid, rid, tiploc, platform, updated_at) VALUES(?, ?, ?, ?, ?) ON CONFLICT(uid, tiploc) DO UPDATE SET platform=excluded.platform, rid=excluded.rid, updated_at=excluded.updated_at"
                ).use { stmt ->
                    for ((tiploc, platform) in platforms) {
                        stmt.setString(1, uid)
                        stmt.setString(2, rid)
                        stmt.setString(3, tiploc)
                        stmt.setString(4, platform)
                        stmt.setString(5, now)
                        stmt.addBatch()
                    }
                    stmt.executeBatch()
                }
            }
        } catch (e: Exception) {
            log.debug("Darwin DB upsert error: ${e.message}")
        }
    }

    /** (uid, TIPLOC) -> Darwin platform, from the last 24 hours. */
    fun darwinPlatforms(uids: Collection<String>, svcDate: String): Map<Pair<String, String>, String> {
        if (uids.isEmpty()) return emptyMap()
        // darwin_platforms has no service date, only the last 24 hours: use it for today's page and no other.
        if (svcDate != java.time.LocalDate.now().toString()) return emptyMap()
        return try {
            transaction {
                queryList(
                    "SELECT uid, tiploc, platform FROM darwin_platforms WHERE uid IN (${placeholders(uids.size)}) AND updated_at >= datetime('now', '-24 hours')",
                    uids.toList()
                ) { rs ->
                    val uid = rs.getString("uid") ?: return@queryList null
                    val tiploc = rs.getString("tiploc") ?: return@queryList null
                    val platform = rs.getString("platform") ?: return@queryList null
                    (uid to tiploc) to platform
                }.toMap()
            }
        } catch (e: Exception) {
            emptyMap()
        }
    }

    /** TIPLOC -> Darwin platform for one uid, from the last 24 hours. */
    fun darwinPlatforms(uid: String, tiplocs: Collection<String>, svcDate: String): Map<String, String> {
        if (tiplocs.isEmpty()) return emptyMap()
        // darwin_platforms has no service date, only the last 24 hours: use it for today's page and no other.
        if (svcDate != java.time.LocalDate.now().toString()) return emptyMap()
        return try {
            transaction {
                queryList(
                    "SELECT tiploc, platform FROM darwin_platforms WHERE uid=? AND tiploc IN (${placeholders(tiplocs.size)}) AND updated_at >= datetime('now', '-24 hours')",
                    listOf(uid) + tiplocs
                ) { rs ->
                    val tiploc = rs.getString("tiploc") ?: return@queryList null
                    val platform = rs.getString("platform") ?: return@queryList null
                    tiploc to platform
                }.toMap()
            }
        } catch (e: Exception) {
            emptyMap()
        }
    }

    // ---- Schedules and associations ------------------------------------------------------------------

    /** (TSC, uid) of a schedule running today with this headcode. */
    fun scheduleForHeadcode(headcode: String): Pair<String, String>? = transaction {
        Schedules.selectAll()
            .where { (Schedules.headcode eq headcode) and scheduleDateScope(effectiveDateFor(LocalDate.now().toString())) }
            .limit(1)
            .firstOrNull()
            ?.let { it[Schedules.tsc] to it[Schedules.uid] }
    }

    /** Replaces all associations, keeping one record per (main, assoc, TIPLOC) by STP precedence and dropping cancellations. */
    fun replaceAssociations(all: List<AssociationRecord>) {
        val rank = mapOf('C' to 4, 'N' to 3, 'O' to 2, 'P' to 1)
        val best = HashMap<String, AssociationRecord>()
        for (r in all) {
            val key = "${r.mainUid}|${r.assocUid}|${r.assocTiploc}"
            val existing = best[key]
            if (existing == null || (rank[r.stpInd] ?: 0) > (rank[existing.stpInd] ?: 0)) best[key] = r
        }
        val kept = best.values.filter { it.stpInd != 'C' }
        log.info("replaceAssociations: ${all.size} valid today, ${kept.size} after STP precedence")
        if (kept.isEmpty()) return
        transaction {
            ScheduleAssociations.deleteAll()
            ScheduleAssociations.batchInsert(kept, ignore = true) { r ->
                this[ScheduleAssociations.mainUid] = r.mainUid
                this[ScheduleAssociations.assocUid] = r.assocUid
                this[ScheduleAssociations.assocTiploc] = r.assocTiploc
                this[ScheduleAssociations.assocType] = r.assocType
                this[ScheduleAssociations.stpInd] = r.stpInd
                this[ScheduleAssociations.dateIndicator] = r.dateIndicator
            }
        }
        log.info("replaceAssociations: ${kept.size} records stored")
    }

    /** Associations keyed by main uid. */
    fun associationsFrom(uids: Set<String>): Map<String, List<AssociationRecord>> = associations(uids, byMain = true)

    /** Associations keyed by associated uid. */
    fun associationsTo(uids: Set<String>): Map<String, List<AssociationRecord>> = associations(uids, byMain = false)

    private fun associations(uids: Set<String>, byMain: Boolean): Map<String, List<AssociationRecord>> {
        if (uids.isEmpty()) return emptyMap()
        val column = if (byMain) ScheduleAssociations.mainUid else ScheduleAssociations.assocUid
        return transaction {
            ScheduleAssociations.selectAll().where { (column inList uids) and (ScheduleAssociations.stpInd neq 'C') }
                .map { row ->
                    AssociationRecord(
                        row[ScheduleAssociations.mainUid],
                        row[ScheduleAssociations.assocUid],
                        row[ScheduleAssociations.assocTiploc],
                        row[ScheduleAssociations.assocType],
                        row[ScheduleAssociations.stpInd],
                        row[ScheduleAssociations.dateIndicator]
                    )
                }
                .groupBy { if (byMain) it.mainUid else it.assocUid }
        }
    }

    // ---- Key/value stores ----------------------------------------------------------------------------

    fun getMeta(key: String): String? = transaction {
        AppMeta.selectAll().where { AppMeta.key eq key }.singleOrNull()?.get(AppMeta.value)
    }

    fun setMeta(key: String, value: String) {
        transaction {
            AppMeta.replace {
                it[AppMeta.key] = key
                it[AppMeta.value] = value
            }
        }
    }

    fun saveStanoxMap(map: Map<String, String>) = saveMap("stanox_map", map)
    fun loadStanoxMap(): Map<String, String> = loadMap("stanox_map")
    fun saveStanoxTiplocMap(map: Map<String, String>) = saveMap("stanox_tiploc_map", map)
    fun loadStanoxTiplocMap(): Map<String, String> = loadMap("stanox_tiploc_map")

    private fun saveMap(key: String, map: Map<String, String>) {
        if (map.isEmpty()) return
        val json = JSONObject()
        map.forEach { (k, v) -> json.put(k, v) }
        transaction {
            SavedMaps.replace {
                it[SavedMaps.key] = key
                it[SavedMaps.json] = json.toString()
                it[SavedMaps.savedAt] = Instant.now().toString()
            }
        }
    }

    private fun loadMap(key: String): Map<String, String> {
        val raw = transaction { SavedMaps.selectAll().where { SavedMaps.key eq key }.singleOrNull()?.get(SavedMaps.json) } ?: return emptyMap()
        return try {
            val json = JSONObject(raw)
            json.keySet().associateWith { json.getString(it) }
        } catch (e: Exception) {
            emptyMap()
        }
    }

    // ---- Status --------------------------------------------------------------------------------------
    //
    // The dashboard polls /api/status every 30s, so this endpoint must never touch the database on the
    // request path. One background thread recomputes the counters every 60 s and they are served from
    // memory. Schedule counts are rescanned only when the timetable import markers change.

    /** Everything /api/status reports except the live LINX flags. */
    private class StatusCounts(
        val scheduleLastImport: String? = null,
        val scheduleCount: Int = 0,
        val uniqueServiceCount: Int = 0,
        val movementCount: Int = 0,
        val movementCount24h: Int = 0,
        val allocationsToday: Int = 0,
        val allocationRecords: Int = 0,
        val nameChangePendingCount: Int = 0,
        val missingTiplocCount: Int = 0,
        val missingTscCount: Int = 0,
        val feedbackCount: Int = 0,
    )

    @Volatile
    private var counts = StatusCounts()

    /** Import markers the schedule counts were last computed for. */
    private var scheduleKey: String? = null

    /** One daemon thread recomputes the counters every 60 s. */
    private fun startStatusRefresher() {
        Executors.newSingleThreadScheduledExecutor { r -> Thread(r, "status-refresher").apply { isDaemon = true } }
            .scheduleWithFixedDelay(::refreshStatus, 2, 60, TimeUnit.SECONDS)
        log.info("Status refresher started (every 60 s)")
    }

    private fun refreshStatus() {
        try {
            val lastDownload = getMeta("last_download_date")
            // Schedule counts only change on import, so rescan only when the import markers change.
            val key = "$lastDownload|${getMeta("schedule_source_mtime")}|${getMeta("schedule_update_mtime")}"
            val same = scheduleKey == key
            val prev = counts
            val today = LocalDate.now().toString()
            counts = transaction {
                StatusCounts(
                    scheduleLastImport = lastDownload,
                    scheduleCount = if (same) prev.scheduleCount else count("SELECT COUNT(*) FROM schedules"),
                    uniqueServiceCount = if (same) prev.uniqueServiceCount else count("SELECT COUNT(DISTINCT uid) FROM schedules"),
                    // Rowid span, not COUNT(*): movements is append-only and pruned oldest-first. Two sub-selects
                    // so SQLite uses its O(1) MIN/MAX shortcut; MAX(rowid)-MIN(rowid) in one SELECT scans the table.
                    movementCount = count("SELECT COALESCE((SELECT MAX(rowid) FROM movements) - (SELECT MIN(rowid) FROM movements) + 1, 0)"),
                    movementCount24h = Movements.selectAll()
                        .where { Movements.eventTs greaterEq LocalDateTime.now().minusHours(24L) }.count().toInt(),
                    allocationsToday = count("SELECT COUNT(DISTINCT headcode) FROM allocation_days WHERE service_date=?", listOf(today)),
                    allocationRecords = AllocationDays.selectAll().count().toInt(),
                    nameChangePendingCount = count("SELECT COUNT(*) FROM name_change_alerts WHERE dismissed_at IS NULL"),
                    missingTiplocCount = count("SELECT COUNT(*) FROM missing_tiplocs"),
                    missingTscCount = count("SELECT COUNT(*) FROM missing_tscs"),
                    feedbackCount = count("SELECT COUNT(*) FROM feedback WHERE dismissed_at IS NULL"),
                )
            }
            scheduleKey = key
        } catch (e: Exception) {
            log.warn("Status refresh failed: ${e.message}")
        }
    }

    /** Served entirely from memory; the only per-request values are the live LINX flags. */
    fun status(linxConnected: Boolean, trainLocCount: Int): StatusResponse {
        val c = counts
        return StatusResponse(
            scheduleLastImport = c.scheduleLastImport,
            linxConnected = linxConnected,
            trainLocationsCount = trainLocCount,
            scheduleCount = c.scheduleCount,
            uniqueServiceCount = c.uniqueServiceCount,
            movementCount = c.movementCount,
            movementCount24h = c.movementCount24h,
            allocationsToday = c.allocationsToday,
            allocationRecords = c.allocationRecords,
            tiplocNameCount = CorpusLookup.tiplocNameCount(),
            nameChangePendingCount = c.nameChangePendingCount,
            missingTiplocCount = c.missingTiplocCount,
            missingTscCount = c.missingTscCount,
            feedbackCount = c.feedbackCount,
        )
    }
}

/** The date nearest [ref] whose day of month ends the train ID. */
fun trainRunDate(trainId: String, ref: LocalDate): String {
    val day = trainId.takeLast(2).toIntOrNull()?.takeIf { it in 1..31 } ?: return ref.toString()
    return (-1L..1L).map { ref.plusMonths(it) }
        .filter { day <= it.lengthOfMonth() }
        .map { it.withDayOfMonth(day) }
        .minByOrNull { Math.abs(java.time.temporal.ChronoUnit.DAYS.between(ref, it)) }
        ?.toString() ?: ref.toString()
}
