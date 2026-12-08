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
import java.time.LocalDateTime
import java.time.format.DateTimeFormatter
import java.util.zip.GZIPInputStream
import org.jetbrains.exposed.v1.jdbc.transactions.transaction
import org.slf4j.LoggerFactory

private val importLog = LoggerFactory.getLogger("ScheduleImporter")

/**
 * Loads the full CIF once, then applies only the daily update files that have not been applied yet.
 *
 * Files are recognised by their header, not by file time. Each update must follow the last one applied (its
 * previous ref is the ref before it); if one is missing the import says so and stops at the last verified update
 * instead of silently skipping changes. A new full file (a different ref or extract time) starts the cycle again
 * and is also the repair for a broken chain. An update extracted in the same run as the full file is already
 * inside it. Expired schedules stay until the retention prune.
 */
object ScheduleImporter {
    private val UPDATE_FILE = Regex("CIF_ALL_UPDATE_DAILY_toc-update-(mon|tue|wed|thu|fri|sat|sun)\\.CIF\\.gz")
    private const val KEEP_APPLIED = 14

    /** The full file and the update from the same run are stamped within a minute or two of each other. */
    private const val SAME_RUN_MINUTES = 15L

    private const val FULL_ID = "schedule_full_id"
    private const val STATE_REF = "schedule_state_ref"
    private const val STATE_STAMP = "schedule_state_stamp"

    private val STAMP = DateTimeFormatter.ofPattern("ddMMyyHHmm")

    /** What the importer needs from a CIF header line. */
    internal class Head(
        val file: File,
        val ref: String,   // cols 33-39
        val prev: String,  // cols 40-46, blank on a full file
        val isFull: Boolean, // col 47
        val stamp: LocalDateTime, // cols 23-32, the extract time
    )

    /** How far the stored data has got: the full file loaded, and the last update applied to it. */
    internal class Saved(val fullId: String, val ref: String, val stamp: LocalDateTime)

    internal class Plan(
        val rebuild: Boolean,
        val pending: List<Head>,
        val endRef: String,
        val endStamp: LocalDateTime,
        val unverifiedLink: Boolean,
        val gap: List<Head>,
    )

    internal fun readHead(file: File): Head? = try {
        GZIPInputStream(FileInputStream(file)).bufferedReader(Charsets.UTF_8).use { r ->
            val line = r.readLine()?.padEnd(80)
            if (line == null || !line.startsWith("HD")) {
                null
            } else {
                Head(
                    file = file,
                    ref = line.substring(32, 39).trim(),
                    prev = line.substring(39, 46).trim(),
                    isFull = line[46] == 'F',
                    stamp = LocalDateTime.parse(line.substring(22, 32), STAMP),
                )
            }
        }
    } catch (e: Exception) {
        null
    }

    private fun fullIdOf(base: Head) = "${base.ref}|${base.stamp}"

    /** The update extracted in the same run as the full file. Its ref is where the full file stands. */
    private fun twinPoint(base: Head, updates: List<Head>): Triple<String, LocalDateTime, Boolean> {
        val twin = updates.filter { !it.stamp.isAfter(base.stamp.plusMinutes(SAME_RUN_MINUTES)) }.maxByOrNull { it.stamp }
        return if (twin != null) {
            Triple(twin.ref, if (twin.stamp.isAfter(base.stamp)) twin.stamp else base.stamp, true)
        } else {
            Triple("", base.stamp, false)
        }
    }

    /** What to do now, from the files on disk and what was stored last time. Touches nothing. */
    internal fun planImport(base: Head, updates: List<Head>, saved: Saved?, cacheExists: Boolean): Plan {
        val rebuild: Boolean
        var ref: String
        var stamp: LocalDateTime
        var unverified = false
        // A new weekly full file does not force a rebuild; the daily chain carries on from the saved state.
        if (saved != null && cacheExists) {
            rebuild = false
            ref = saved.ref
            stamp = saved.stamp
        } else {
            rebuild = true
            val (twinRef, twinStamp, found) = twinPoint(base, updates)
            ref = twinRef
            stamp = twinStamp
            unverified = !found
        }
        val chain = ArrayList<Head>()
        var curRef = ref
        var curStamp = stamp
        while (true) {
            val next = (if (curRef.isEmpty()) {
                updates.filter { it.stamp.isAfter(curStamp) }.minByOrNull { it.stamp }
            } else {
                updates.firstOrNull { it.prev == curRef && it.stamp.isAfter(curStamp) }
            }) ?: break
            chain.add(next)
            curRef = next.ref
            curStamp = next.stamp
        }
        val gap = updates.filter { it.stamp.isAfter(curStamp) }
        return Plan(rebuild, chain, curRef, curStamp, unverified && chain.isNotEmpty(), gap)
    }

    private fun saveState(fullId: String, ref: String, stamp: LocalDateTime) {
        AppDatabase.setMeta(FULL_ID, fullId)
        AppDatabase.setMeta(STATE_REF, ref)
        AppDatabase.setMeta(STATE_STAMP, stamp.toString())
    }

    /** The stored state. Falls back to what the previous importer stored, so deploying this does not force a rebuild. */
    private fun loadSaved(source: File, base: Head, heads: List<Head>, cacheExists: Boolean): Saved? {
        val fullId = AppDatabase.getMeta(FULL_ID)
        val ref = AppDatabase.getMeta(STATE_REF)
        val stamp = AppDatabase.getMeta(STATE_STAMP)?.let { runCatching { LocalDateTime.parse(it) }.getOrNull() }
        if (fullId != null && ref != null && stamp != null) return Saved(fullId, ref, stamp)

        val loadedMtime = AppDatabase.getMeta("schedule_source_mtime")?.toLongOrNull()
        if (loadedMtime == null || loadedMtime != source.lastModified() || !cacheExists) return null
        val lastRef = AppDatabase.getMeta("schedule_applied_updates")?.split(',')?.lastOrNull { it.isNotEmpty() }
        if (lastRef == null) {
            val (twinRef, twinStamp, _) = twinPoint(base, heads)
            return Saved(fullIdOf(base), twinRef, twinStamp)
        }
        val lastHead = heads.firstOrNull { it.ref == lastRef } ?: return null
        return Saved(fullIdOf(base), lastHead.ref, lastHead.stamp)
    }

    /** Returns true when the import could not run yet and the caller should retry soon. */
    fun importIfNeeded(): Boolean {
        val source = File(Config.scheduleSourcePath)
        if (!source.isFile) {
            importLog.warn("Schedule source missing: ${source.path} — skipping import")
            return true
        }
        val sourceMtime = source.lastModified()
        val updateFiles = source.parentFile.listFiles()?.filter { it.isFile && UPDATE_FILE.matches(it.name) } ?: emptyList()
        val newest = (updateFiles.maxOfOrNull { it.lastModified() } ?: sourceMtime).coerceAtLeast(sourceMtime)
        val ageMs = System.currentTimeMillis() - newest
        if (ageMs < 5 * 60_000) {
            importLog.info("Schedule source modified <5 min ago — waiting")
            return true
        }
        if (ageMs > 36 * 3_600_000L) {
            importLog.warn("Newest schedule file is ${ageMs / 3_600_000}h old — RDM feed may have stopped")
        }
        val base = readHead(source)
        if (base == null || !base.isFull) {
            importLog.warn("Full CIF file not readable yet (${source.name}) — retrying shortly")
            return true
        }
        val heads = updateFiles.mapNotNull { f ->
            readHead(f).also { if (it == null) importLog.warn("Ignoring unreadable update file ${f.name}") }
        }.filter { !it.isFull }

        val cacheExists = Config.SCHEDULE_CACHE.isFile
        val saved = loadSaved(source, base, heads, cacheExists)
        val plan = planImport(base, heads, saved, cacheExists)
        val fullId = fullIdOf(base)

        if (plan.gap.isNotEmpty()) {
            importLog.error(
                "Update chain broken after ${plan.endRef.ifEmpty { "the full file" }}: " +
                    "${plan.gap.joinToString { "${it.ref} (previous ${it.prev})" }} do not follow it, so changes " +
                    "may be missing until the schedule is rebuilt from a full file"
            )
        }
        if (!plan.rebuild && plan.pending.isEmpty()) {
            saveState(fullId, plan.endRef, plan.endStamp)
            if (plan.gap.isEmpty()) {
                importLog.info("Schedule up to date: no new full file or daily updates — skipping import")
            }
            return false
        }
        if (plan.unverifiedLink) {
            importLog.warn("No update matches the full file's extract time; linking to ${plan.pending.first().ref} without checking")
        }
        importLog.info(
            "Schedule import starting: " +
                (if (plan.rebuild) "full file ${source.name} (${source.length() / 1024 / 1024}MB) + " else "") +
                "${plan.pending.size} daily update(s): ${plan.pending.joinToString { it.ref }}"
        )

        var count = 0
        try {
            if (plan.rebuild) {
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
            for (update in plan.pending) count += CifScheduleParser.applyUpdate(update.file)
            AppDatabase.pruneExpiredSchedules()
        } catch (e: Exception) {
            // Nothing is marked as applied, so the next attempt redoes it (applying an update twice is safe).
            importLog.error("Schedule import failed: ${e.message}", e)
            return true
        }

        val previouslyApplied = AppDatabase.getMeta("schedule_applied_updates")?.split(',')?.filter { it.isNotEmpty() } ?: emptyList()
        val appliedNow = ((if (plan.rebuild) emptyList() else previouslyApplied) + plan.pending.map { it.ref }).takeLast(KEEP_APPLIED)
        AppDatabase.setMeta("schedule_source_mtime", sourceMtime.toString())
        AppDatabase.setMeta("schedule_applied_updates", appliedNow.joinToString(","))
        saveState(fullId, plan.endRef, plan.endStamp)
        AppDatabase.setMeta("last_download_date", LocalDate.now().format(DateTimeFormatter.ISO_LOCAL_DATE))
        importLog.info("Schedule import complete — $count stops inserted (${if (plan.rebuild) "full + " else ""}${plan.pending.size} updates)")
        return false
    }

    /** Prints what the importer would do with the files in [dir]. Reads headers only: no database, no changes. */
    internal fun dryRun(dir: File, saved: Saved?) {
        val full = File(dir, "CIF_ALL_FULL_DAILY_toc-full.CIF.gz")
        val base = readHead(full)
        if (base == null || !base.isFull) {
            println("Full file not readable: ${full.path}")
            return
        }
        val heads = (dir.listFiles() ?: emptyArray()).filter { UPDATE_FILE.matches(it.name) }
            .mapNotNull { readHead(it) }.filter { !it.isFull }.sortedBy { it.stamp }
        println("full : ${base.file.name}  ref=${base.ref}  extracted=${base.stamp}")
        for (h in heads) println("update: ${h.file.name.removePrefix("CIF_ALL_UPDATE_DAILY_toc-update-")}  ref=${h.ref}  previous=${h.prev}  extracted=${h.stamp}")
        val plan = planImport(base, heads, saved, true)
        println()
        println(if (plan.rebuild) "REBUILD from the full file" else "INCREMENTAL")
        println("apply: ${plan.pending.joinToString(" -> ") { it.ref }.ifEmpty { "(nothing)" }}")
        println("ends at: ${plan.endRef.ifEmpty { "(unknown)" }}  ${plan.endStamp}")
        if (plan.unverifiedLink) println("WARNING: no update matches the full file's extract time, link is unverified")
        if (plan.gap.isNotEmpty()) println("ERROR: chain broken, these do not follow it: ${plan.gap.joinToString { "${it.ref} (previous ${it.prev})" }}")
        else println("chain: intact")
    }
}

/**
 * Dry run on the real files, no database:
 *   java -cp /opt/traintracker/traintracker.jar com.traintracker.server.reference.ScheduleImporterKt [dir] [fullId ref stamp]
 * With no state it shows what a first import or a rebuild would apply. With the stored state (the three app_meta
 * values schedule_full_id, schedule_state_ref, schedule_state_stamp) it shows the next incremental run.
 */
fun main(args: Array<String>) {
    val dir = File(args.getOrNull(0) ?: "/srv/rdm/in")
    val saved = if (args.size >= 4) {
        ScheduleImporter.Saved(args[1], args[2], LocalDateTime.parse(args[3]))
    } else {
        null
    }
    ScheduleImporter.dryRun(dir, saved)
}
