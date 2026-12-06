package com.traintracker.server.reference

import com.traintracker.server.Config
import com.traintracker.server.database.AppDatabase
import com.traintracker.server.database.Schedules
import org.jetbrains.exposed.v1.core.and
import org.jetbrains.exposed.v1.core.greaterEq
import org.jetbrains.exposed.v1.jdbc.deleteWhere
import java.io.File
import java.io.FileInputStream
import java.nio.file.Files
import java.nio.file.StandardCopyOption
import java.time.LocalDate
import java.time.format.DateTimeFormatter
import java.util.zip.GZIPInputStream
import org.jetbrains.exposed.v1.jdbc.transactions.transaction
import org.slf4j.LoggerFactory

private val importLog = LoggerFactory.getLogger("ScheduleImporter")

/**
 * Loads the full CIF once, then applies only the daily update files that have not been applied yet. A new full
 * file starts the cycle again (and is the only time the schedules table is cleared and rebuilt). Expired
 * schedules are pruned after every run. Needs the table to hold every schedule that has not expired.
 */
object ScheduleImporter {
    private val UPDATE_FILE = Regex("CIF_ALL_UPDATE_DAILY_toc-update-(mon|tue|wed|thu|fri|sat|sun)\\.CIF\\.gz")
    private const val KEEP_APPLIED = 14

    /** The update's own ref (header cols 33-39), so an update is recognised by what it is, not by its file time. */
    private fun readRef(file: File): String? = try {
        GZIPInputStream(FileInputStream(file)).bufferedReader(Charsets.UTF_8).use { r ->
            r.readLine()?.padEnd(80)?.takeIf { it.startsWith("HD") }?.substring(32, 39)?.trim()?.ifEmpty { null }
        }
    } catch (e: Exception) {
        null
    }

    /** Returns true when the import could not run yet and the caller should retry soon. */
    fun importIfNeeded(): Boolean {
        val source = File(Config.scheduleSourcePath)
        if (!source.isFile) {
            importLog.warn("Schedule source missing: ${source.path} — skipping import")
            return true
        }
        val sourceMtime = source.lastModified()
        // Updates older than the full file are already inside it.
        val updates = source.parentFile.listFiles()
            ?.filter { it.isFile && UPDATE_FILE.matches(it.name) && it.lastModified() > sourceMtime }
            ?.sortedBy { it.lastModified() } ?: emptyList()
        val ageMs = System.currentTimeMillis() - (updates.maxOfOrNull { it.lastModified() } ?: sourceMtime)
        if (ageMs < 5 * 60_000) {
            importLog.info("Schedule source modified <5 min ago — waiting")
            return true
        }
        if (ageMs > 36 * 3_600_000L) {
            importLog.warn("Newest schedule file is ${ageMs / 3_600_000}h old — RDM feed may have stopped")
        }
        val refs = updates.associateWith { readRef(it) }
        if (refs.values.any { it == null }) {
            importLog.warn("A daily CIF update is not readable yet — retrying shortly")
            return true
        }

        val lastFull = AppDatabase.getMeta("schedule_source_mtime")?.toLongOrNull() ?: 0L
        val fullChanged = sourceMtime != lastFull || !Config.SCHEDULE_CACHE.isFile
        val applied = AppDatabase.getMeta("schedule_applied_updates")?.split(',')?.filter { it.isNotEmpty() } ?: emptyList()
        val pending = if (fullChanged) updates else updates.filter { refs[it] !in applied }
        if (!fullChanged && pending.isEmpty()) {
            importLog.info("Schedule up to date: no new full file or daily updates — skipping import")
            return false
        }
        importLog.info(
            "Schedule import starting: " +
                (if (fullChanged) "full file ${source.name} (${source.length() / 1024 / 1024}MB) + " else "") +
                "${pending.size} daily update(s): ${pending.joinToString { refs[it] ?: it.name }}"
        )

        var count = 0
        try {
            if (fullChanged) {
                // Copy → verify → atomically replace the cache, so a bad copy never touches the table.
                val tmp = File(Config.SCHEDULE_CACHE.path + ".tmp")
                try {
                    source.copyTo(tmp, overwrite = true)
                    if (source.lastModified() != sourceMtime) {
                        importLog.warn("Schedule source changed during copy — retrying shortly")
                        return true
                    }
                    GZIPInputStream(FileInputStream(tmp)).use { it.copyTo(java.io.OutputStream.nullOutputStream()) }
                    Files.move(tmp.toPath(), Config.SCHEDULE_CACHE.toPath(), StandardCopyOption.REPLACE_EXISTING)
                } finally {
                    tmp.delete()
                }
                val today = LocalDate.now(java.time.ZoneOffset.UTC).toString()
                transaction {
                    // The flag row exists only inside this transaction, so no other connection ever sees it,
                    // and a failed delete rolls it back with everything else.
                    exec("INSERT OR REPLACE INTO app_meta (key, value) VALUES ('suppress_schedule_history', '1')")
                    // Only the rows the new full file will reload. Expired ones stay until the retention prune,
                    // so boards and service pages for recent dates keep their timetable.
                    Schedules.deleteWhere { Schedules.cifOwned() and (Schedules.scheduleEndDate greaterEq today) }
                    exec("DELETE FROM app_meta WHERE key = 'suppress_schedule_history'")
                }
                count += CifScheduleParser.importFull(Config.SCHEDULE_CACHE)
            }
            for (update in pending) count += CifScheduleParser.applyUpdate(update)
            AppDatabase.pruneExpiredSchedules()
        } catch (e: Exception) {
            // Nothing is marked as applied, so the next attempt redoes it (applying an update twice is safe).
            importLog.error("Schedule import failed: ${e.message}", e)
            return true
        }

        val appliedNow = ((if (fullChanged) emptyList() else applied) + pending.mapNotNull { refs[it] }).takeLast(KEEP_APPLIED)
        AppDatabase.setMeta("schedule_source_mtime", sourceMtime.toString())
        AppDatabase.setMeta("schedule_applied_updates", appliedNow.joinToString(","))
        AppDatabase.setMeta("last_download_date", LocalDate.now().format(DateTimeFormatter.ISO_LOCAL_DATE))
        importLog.info("Schedule import complete — $count stops inserted (${if (fullChanged) "full + " else ""}${pending.size} updates)")
        return false
    }

}
