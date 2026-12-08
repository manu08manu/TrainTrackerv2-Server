package com.traintracker.server.reference

import java.nio.file.Files
import java.nio.file.StandardCopyOption

import com.traintracker.server.Config
import com.traintracker.server.database.AppDatabase
import com.traintracker.server.database.AssociationRecord
import com.traintracker.server.database.Schedules
import java.io.File
import java.io.FileInputStream
import java.time.LocalDate
import java.time.format.DateTimeFormatter
import java.util.zip.GZIPInputStream
import org.jetbrains.exposed.v1.jdbc.batchInsert
import org.jetbrains.exposed.v1.jdbc.transactions.transaction
import java.io.FileOutputStream
import java.util.zip.GZIPOutputStream
import org.jetbrains.exposed.v1.core.and
import org.jetbrains.exposed.v1.core.eq
import org.jetbrains.exposed.v1.core.inList
import org.jetbrains.exposed.v1.jdbc.select
import org.jetbrains.exposed.v1.jdbc.deleteWhere
import org.json.JSONArray
import org.json.JSONObject
import org.slf4j.LoggerFactory

private val log = LoggerFactory.getLogger("ScheduleParser")

/** One stop of a schedule, as stored in the schedules table. */
data class ScheduleStop(
    val uid: String,
    val headcode: String,
    val tsc: String = "",
    val stpIndicator: Char,
    val tiploc: String,
    val crs: String?,
    val scheduledTime: String,
    val scheduledArrival: String? = null,
    val scheduledDeparture: String? = null,
    val platform: String?,
    val isPass: Boolean,
    val stopType: String,
    val originTiploc: String,
    val destTiploc: String,
    val originCrs: String?,
    val destCrs: String?,
    val scheduleStartDate: String = "",
    val scheduleEndDate: String = "",
    val sequence: Int = 0,
    val daysRun: String = "1111111",
    val wttArrival: String? = null,
    val wttDeparture: String? = null
)

/** Inserts stops into schedules; call inside a transaction. */
fun insertStops(
    stops: List<ScheduleStop>,
    isVstp: Boolean,
    scheduleDate: (ScheduleStop) -> String,
): Int {
    if (stops.isEmpty()) return 0
    val eligible = if (isVstp) stops else withoutVstpKeys(stops)
    if (eligible.isEmpty()) return 0
    Schedules.batchInsert(eligible, ignore = true) { s ->
        this[Schedules.isVstp] = isVstp
        this[Schedules.uid] = s.uid
        this[Schedules.headcode] = s.headcode
        this[Schedules.tsc] = s.tsc
        this[Schedules.stpIndicator] = s.stpIndicator
        this[Schedules.tiploc] = s.tiploc
        this[Schedules.crs] = s.crs
        this[Schedules.scheduledTime] = s.scheduledTime
        this[Schedules.scheduledArrival] = s.scheduledArrival
        this[Schedules.scheduledDeparture] = s.scheduledDeparture
        this[Schedules.wttArrival] = s.wttArrival
        this[Schedules.wttDeparture] = s.wttDeparture
        this[Schedules.platform] = s.platform
        this[Schedules.isPass] = s.isPass
        this[Schedules.stopType] = s.stopType
        this[Schedules.originTiploc] = s.originTiploc
        this[Schedules.destTiploc] = s.destTiploc
        this[Schedules.originCrs] = s.originCrs
        this[Schedules.destCrs] = s.destCrs
        this[Schedules.scheduleStartDate] = s.scheduleStartDate
        this[Schedules.scheduleEndDate] = s.scheduleEndDate
        this[Schedules.scheduleDate] = scheduleDate(s)
        this[Schedules.stopSequence] = s.sequence
        this[Schedules.daysRun] = s.daysRun
    }
    return eligible.size
}

/** A schedule key belongs to one source so a route cannot mix stops from both feeds. */
private fun withoutVstpKeys(stops: List<ScheduleStop>): List<ScheduleStop> {
    val protectedKeys = stops.map { it.uid }.distinct().chunked(500).flatMap { uids ->
        Schedules.select(Schedules.uid, Schedules.stpIndicator, Schedules.scheduleStartDate)
            .where { (Schedules.uid inList uids) and Schedules.vstpOrPossibleLegacyVstp() }
            .map { Triple(it[Schedules.uid], it[Schedules.stpIndicator], it[Schedules.scheduleStartDate]) }
    }.toHashSet()
    return stops.filter { Triple(it.uid, it.stpIndicator, it.scheduleStartDate) !in protectedKeys }
}

object ScheduleParser {

    /** One schedule location, read from either the full-schedule or the VSTP JSON layout. */
    private class RawLocation(
        val type: String,   // LO, LI or LT; "" when the schedule leaves it blank
        val tiploc: String,
        val publicDep: String,
        val publicArr: String,
        val wttDep: String,
        val wttArr: String,
        val pass: String,
        val platform: String?,
    )

    private fun platformOf(loc: JSONObject): String? =
        loc.optString("CIF_platform", "").trim().ifEmpty { loc.optString("platform", "").trim() }.ifEmpty { null }

    private fun fullScheduleLocation(loc: JSONObject) = RawLocation(
        type = loc.optString("location_type", ""),
        tiploc = loc.optString("tiploc_code", "").trim(),
        publicDep = loc.optString("public_departure", "").trim(),
        publicArr = loc.optString("public_arrival", "").trim(),
        wttDep = loc.optString("departure", "").trim(),
        wttArr = loc.optString("arrival", "").trim(),
        pass = loc.optString("pass", "").trim(),
        platform = platformOf(loc),
    )

    private fun vstpLocation(loc: JSONObject): RawLocation {
        fun time(key: String) = loc.optString(key, "").trim().replace(" ", "")
        return RawLocation(
            type = when (loc.optString("CIF_activity", "").trim()) {
                "TB" -> "LO"
                "TF" -> "LT"
                else -> "LI"
            },
            tiploc = loc.optJSONObject("location")?.optJSONObject("tiploc")?.optString("tiploc_id", "")?.trim() ?: "",
            publicDep = time("public_departure_time"),
            publicArr = time("public_arrival_time"),
            wttDep = time("scheduled_departure_time"),
            wttArr = time("scheduled_arrival_time"),
            pass = time("scheduled_pass_time"),
            platform = platformOf(loc),
        )
    }

    fun parseVstpSchedule(sched: JSONObject): List<ScheduleStop> = parseSchedule(sched, LocalDate.now(), vstp = true)

    /**
     * Stops of a schedule valid today. Cancellations ('C') and deletes give no stops. A VSTP schedule must also
     * run on today's weekday and keeps the default days_run; a full-schedule entry stores its own days_run.
     */
    internal fun parseSchedule(sched: JSONObject, today: LocalDate, vstp: Boolean): List<ScheduleStop> {
        val stpIndicator = sched.optString("CIF_stp_indicator", "").firstOrNull() ?: return emptyList()
        if (stpIndicator == 'C') return emptyList()
        if (sched.optString("transaction_type", "") == "Delete") return emptyList()
        val validFromStr = sched.optString("schedule_start_date", "")
        val validToStr = sched.optString("schedule_end_date", "")
        val validFrom = parseDate(validFromStr) ?: return emptyList()
        val validTo = parseDate(validToStr) ?: return emptyList()
        // VSTP: valid today only. Full schedules: anything not yet expired.
        if (vstp) {
            if (today.isBefore(validFrom) || today.isAfter(validTo)) return emptyList()
        } else if (validTo.isBefore(today)) {
            return emptyList()
        }
        val daysRunRaw = sched.optString("schedule_days_runs", "")
        if (vstp && (daysRunRaw.length < 7 || daysRunRaw[today.dayOfWeek.value - 1] != '1')) return emptyList()
        val daysRun = if (vstp) "1111111" else daysRunRaw.ifEmpty { "1111111" }
        val uid = sched.optString("CIF_train_uid", "").trim()
        if (vstp && uid.isEmpty()) return emptyList()
        val segArray = sched.optJSONArray("schedule_segment")
        val seg = (if (segArray != null && segArray.length() > 0) segArray.optJSONObject(0) else sched.optJSONObject("schedule_segment"))
            ?: return emptyList()
        val headcode = seg.optString("signalling_id", "").trim()
        if (headcode.isEmpty()) return emptyList()
        val tsc = seg.optString("CIF_train_service_code", "").trim()
        val locs = seg.optJSONArray("schedule_location") ?: return emptyList()
        if (locs.length() == 0) return emptyList()

        val locations = List(locs.length()) { i -> locs.optJSONObject(i)?.let { if (vstp) vstpLocation(it) else fullScheduleLocation(it) } }
        val originTiploc = locations.lastOrNull { it?.type == "LO" }?.tiploc ?: ""
        val destTiploc = locations.lastOrNull { it?.type == "LT" }?.tiploc ?: ""
        val originCrs = CorpusLookup.crsFromTiploc(originTiploc)
        val destCrs = CorpusLookup.crsFromTiploc(destTiploc)

        return locations.mapIndexedNotNull { i, loc ->
            if (loc == null || loc.tiploc.isEmpty()) return@mapIndexedNotNull null
            val schedArr = formatHHMM(loc.publicArr.ifEmpty { loc.wttArr }).ifEmpty { null }
            val schedDep = formatHHMM(loc.publicDep.ifEmpty { loc.wttDep }).ifEmpty { null }
            val schedTime = when {
                loc.type == "LO" -> schedDep ?: ""
                loc.type == "LT" -> schedArr ?: ""
                loc.publicDep.isNotEmpty() -> formatHHMM(loc.publicDep)
                loc.publicArr.isNotEmpty() -> formatHHMM(loc.publicArr)
                loc.pass.isNotEmpty() -> formatHHMM(loc.pass)
                loc.wttDep.isNotEmpty() -> formatHHMM(loc.wttDep)
                loc.wttArr.isNotEmpty() -> formatHHMM(loc.wttArr)
                else -> ""
            }
            if (schedTime.isEmpty() && loc.type != "LT") return@mapIndexedNotNull null
            ScheduleStop(
                uid = uid,
                headcode = headcode,
                tsc = tsc,
                stpIndicator = stpIndicator,
                tiploc = loc.tiploc,
                crs = CorpusLookup.crsFromTiploc(loc.tiploc),
                scheduledTime = schedTime,
                scheduledArrival = schedArr,
                scheduledDeparture = schedDep,
                platform = loc.platform,
                isPass = loc.type == "LI" && loc.publicDep.isEmpty() && loc.publicArr.isEmpty() && loc.pass.isNotEmpty(),
                stopType = loc.type.ifEmpty { "LI" },
                originTiploc = originTiploc,
                destTiploc = destTiploc,
                originCrs = originCrs,
                destCrs = destCrs,
                scheduleStartDate = validFromStr,
                scheduleEndDate = validToStr,
                sequence = i,
                daysRun = daysRun,
                wttArrival = formatHHMM(loc.wttArr).ifEmpty { null },
                wttDeparture = formatHHMM(loc.wttDep).ifEmpty { null },
            )
        }
    }

    internal fun parseDate(raw: String): LocalDate? = try {
        when {
            raw.isEmpty() -> null
            raw.contains('-') -> LocalDate.parse(raw.substringBefore('T'), DateTimeFormatter.ISO_LOCAL_DATE)
            raw.contains('/') -> LocalDate.parse(raw, DateTimeFormatter.ofPattern("dd/MM/yyyy"))
            raw.length == 6 -> LocalDate.parse(raw, DateTimeFormatter.ofPattern("yyMMdd"))
            else -> null
        }
    } catch (e: Exception) {
        null
    }

    /** "1234", "1234H" or "12:34..." -> "12:34"; anything else -> "". */
    private fun formatHHMM(raw: String): String {
        val s = raw.trimEnd('H', 'h').trim()
        return when {
            s.length >= 4 && s.all { it.isDigit() } -> "${s.substring(0, 2)}:${s.substring(2, 4)}"
            s.contains(':') && s.length >= 5 -> s.substring(0, 5)
            else -> ""
        }
    }
}


private val cifLog = LoggerFactory.getLogger("CifScheduleParser")

/** Imports one full CIF, then applies daily CIF transactions directly to the schedule tables. */
internal object CifScheduleParser {
    private data class ScheduleKey(val uid: String, val start: String, val stp: Char)
    private data class ScheduleBlock(val basic: String, val locations: List<String>)

    fun importFull(file: File): Int {
        val tiplocs = HashMap<String, Pair<String, String>>(16_000)
        val associations = mutableListOf<String>()
        forEachCifLine(file) { line ->
            when (line.take(2)) {
                "TI" -> applyTiploc(tiplocs, line)
                "AA" -> associations.add(line)
            }
        }
        if (tiplocs.isEmpty()) error("${file.name} contains no TI records")
        saveTiplocs(tiplocs)
        LocationData.onSchedule(tiplocs.keys.toSet())
        writeAssociationSource(associations)

        ScheduleCancellations.begin()
        val today = LocalDate.now()
        val stops = mutableListOf<ScheduleStop>()
        var count = 0
        forEachSchedule(file) { block ->
            if (block.basic.length < 80 || block.basic[2] == 'D') return@forEachSchedule
            val schedule = toJson(block) ?: return@forEachSchedule
            if (block.basic[79] == 'C') ScheduleCancellations.collect(schedule)
            else stops.addAll(ScheduleParser.parseSchedule(schedule, today, vstp = false))
            if (stops.size >= 5_000) count += flushStops(stops, today)
        }
        count += flushStops(stops, today)
        ScheduleCancellations.persist()
        AppDatabase.replaceAssociations(associations.mapNotNull { parseAssociation(it, today) })
        cifLog.info("Full CIF import: $count stops, ${associations.size} association records")
        return count
    }

    fun applyUpdate(file: File): Int {
        val tiplocs = loadTiplocs()
        val associationUpdates = mutableListOf<String>()
        forEachCifLine(file) { line ->
            when (line.take(2)) {
                "TI", "TA", "TD" -> applyTiploc(tiplocs, line)
                "AA" -> associationUpdates.add(line)
            }
        }
        saveTiplocs(tiplocs)
        LocationData.onSchedule(tiplocs.keys.toSet())

        val changes = LinkedHashMap<ScheduleKey, ScheduleBlock>()
        forEachSchedule(file) { block -> scheduleKey(block.basic)?.let { changes[it] = block } }
        transaction {
            for (key in changes.keys) {
                Schedules.deleteWhere {
                    (Schedules.uid eq key.uid) and
                        (Schedules.scheduleStartDate eq key.start) and
                        (Schedules.stpIndicator eq key.stp) and Schedules.cifOwned()
                }
            }
        }

        val today = LocalDate.now()
        val stops = mutableListOf<ScheduleStop>()
        var count = 0
        for ((key, block) in changes) {
            val basic = block.basic
            if (key.stp == 'C') {
                val delete = basic[2] == 'D'
                ScheduleCancellations.applyCifUpdate(
                    key.uid, key.start,
                    if (delete) null else ScheduleParser.parseDate(field(basic, 15, 21))?.toString(),
                    if (delete) null else field(basic, 21, 28),
                    basic[2]
                )
            } else if (basic[2] != 'D') {
                toJson(block)?.let { stops.addAll(ScheduleParser.parseSchedule(it, today, vstp = false)) }
            }
            if (stops.size >= 5_000) count += flushStops(stops, today)
        }
        count += flushStops(stops, today)
        updateAssociationSource(associationUpdates, today)
        cifLog.info("${file.name}: ${changes.size} schedule changes, $count stops applied")
        return count
    }

    fun loadTiplocs(): MutableMap<String, Pair<String, String>> {
        val out = HashMap<String, Pair<String, String>>(16_000)
        val file = Config.SCHEDULE_TIPLOCS_CACHE
        if (file.isFile) file.forEachLine { l -> l.split('\t').takeIf { it.size == 3 }?.let { out[it[0]] = it[1] to it[2] } }
        return out
    }

    private fun saveTiplocs(tiplocs: Map<String, Pair<String, String>>) {
        val target = Config.SCHEDULE_TIPLOCS_CACHE
        val tmp = File(target.path + ".tmp")
        tmp.writeText(tiplocs.toSortedMap().entries.joinToString("") { "${it.key}\t${it.value.first}\t${it.value.second}\n" })
        Files.move(tmp.toPath(), target.toPath(), StandardCopyOption.REPLACE_EXISTING)
    }

    /** One TI/TA/TD line. A TA may rename the TIPLOC (new code at cols 72-79). */
    private fun applyTiploc(directory: MutableMap<String, Pair<String, String>>, line: String) {
        val code = tiploc(line) ?: return
        val detail = field(line, 18, 44) to field(line, 53, 56)
        when (line.take(2)) {
            "TD" -> directory.remove(code)
            "TI" -> directory[code] = detail
            "TA" -> {
                val renamed = field(line, 72, 79)
                if (renamed.isNotEmpty() && renamed != code) directory.remove(code)
                directory[renamed.ifEmpty { code }] = detail
            }
        }
    }

    /** Reruns a batch that lost a race with a live writer (SQLITE_BUSY*). Safe: the insert is INSERT OR IGNORE, and a failed transaction commits nothing. */
    private fun <T> retryBusy(block: () -> T): T {
        for (attempt in 1..30) {
            try {
                return block()
            } catch (e: Exception) {
                val busy = generateSequence<Throwable>(e) { it.cause }.any { it.message?.contains("SQLITE_BUSY") == true }
                if (!busy || attempt == 30) throw e
                Thread.sleep(minOf(500L * attempt, 5_000L))
            }
        }
        error("unreachable")
    }

    private fun flushStops(stops: MutableList<ScheduleStop>, today: LocalDate): Int {
        if (stops.isEmpty()) return 0
        val count = retryBusy { transaction { insertStops(stops, isVstp = false) { today.toString() } } }
        stops.clear()
        return count
    }

    private fun toJson(block: ScheduleBlock): JSONObject? {
        val bs = block.basic
        if (bs.length < 80) return null
        val start = ScheduleParser.parseDate(field(bs, 9, 15)) ?: return null
        val end = ScheduleParser.parseDate(field(bs, 15, 21)) ?: return null
        val locations = JSONArray()
        for (line in block.locations) {
            if (line.length < 10) continue
            val type = line.take(2)
            if (type !in setOf("LO", "LI", "LT")) continue
            val loc = JSONObject()
                .put("location_type", type)
                .put("tiploc_code", field(line, 2, 9))
            when (type) {
                "LO" -> {
                    time(loc, "departure", field(line, 10, 15))
                    time(loc, "public_departure", field(line, 15, 19), public = true)
                    optional(loc, "platform", field(line, 19, 22))
                }
                "LI" -> {
                    time(loc, "arrival", field(line, 10, 15))
                    time(loc, "departure", field(line, 15, 20))
                    time(loc, "pass", field(line, 20, 25))
                    time(loc, "public_arrival", field(line, 25, 29), public = true)
                    time(loc, "public_departure", field(line, 29, 33), public = true)
                    optional(loc, "platform", field(line, 33, 36))
                }
                "LT" -> {
                    time(loc, "arrival", field(line, 10, 15))
                    time(loc, "public_arrival", field(line, 15, 19), public = true)
                    optional(loc, "platform", field(line, 19, 22))
                }
            }
            locations.put(loc)
        }
        if (locations.length() == 0 && bs[79] != 'C') return null
        val segment = JSONObject()
            .put("signalling_id", field(bs, 32, 36))
            .put("CIF_train_service_code", field(bs, 41, 49))
            .put("schedule_location", locations)
        return JSONObject()
            .put("transaction_type", if (bs[2] == 'D') "Delete" else "Create")
            .put("CIF_train_uid", field(bs, 3, 9))
            .put("CIF_stp_indicator", bs[79].toString())
            .put("schedule_start_date", start.toString())
            .put("schedule_end_date", end.toString())
            .put("schedule_days_runs", field(bs, 21, 28))
            .put("schedule_segment", segment)
    }

    private fun time(json: JSONObject, key: String, value: String, public: Boolean = false) {
        if (value.isNotEmpty() && (!public || value != "0000")) json.put(key, value)
    }

    private fun optional(json: JSONObject, key: String, value: String) {
        if (value.isNotEmpty()) json.put(key, value)
    }

    private fun forEachSchedule(file: File, consume: (ScheduleBlock) -> Unit) {
        var basic: String? = null
        var locations = mutableListOf<String>()
        fun flush() {
            basic?.let { consume(ScheduleBlock(it, locations)) }
            basic = null
            locations = mutableListOf()
        }
        forEachCifLine(file) { line ->
            when (line.take(2)) {
                "BS" -> { flush(); basic = line }
                "AA", "TI", "TA", "TD", "HD", "ZZ" -> flush()
                else -> if (basic != null) locations.add(line)
            }
        }
        flush()
    }

    private fun forEachCifLine(file: File, consume: (String) -> Unit) {
        GZIPInputStream(FileInputStream(file)).bufferedReader(Charsets.UTF_8).useLines { lines -> lines.forEach(consume) }
    }

    private fun field(line: String, start: Int, end: Int): String =
        line.substring(start.coerceAtMost(line.length), end.coerceAtMost(line.length)).trim()

    private fun tiploc(line: String): String? = if (line.length < 9) null else field(line, 2, 9).ifEmpty { null }

    private fun scheduleKey(bs: String): ScheduleKey? {
        if (bs.length < 80) return null
        val uid = field(bs, 3, 9)
        val start = ScheduleParser.parseDate(field(bs, 9, 15))?.toString() ?: return null
        return ScheduleKey(uid, start, bs[79])
    }

    private fun associationKey(line: String): String? = if (line.length < 80) null else listOf(
        field(line, 3, 9), field(line, 9, 15), field(line, 15, 21), field(line, 37, 44),
        line[44].toString(), line[45].toString(), line[46].toString(), line[79].toString()
    ).joinToString("|")

    private fun parseAssociation(line: String, today: LocalDate): AssociationRecord? {
        if (line.length < 80 || line[2] == 'D') return null
        val start = ScheduleParser.parseDate(field(line, 15, 21)) ?: return null
        val end = ScheduleParser.parseDate(field(line, 21, 27)) ?: return null
        val days = field(line, 27, 34)
        if (today.isBefore(start) || today.isAfter(end) || days.length != 7 || days[today.dayOfWeek.value - 1] != '1') return null
        val main = field(line, 3, 9)
        val assoc = field(line, 9, 15)
        val location = field(line, 37, 44)
        if (main.isEmpty() || assoc.isEmpty() || location.isEmpty()) return null
        return AssociationRecord(main, assoc, location, field(line, 34, 36), line[79], line[36].takeIf { it != ' ' })
    }

    private fun readAssociationSource(): List<String> {
        val file = Config.SCHEDULE_ASSOCIATIONS_CACHE
        if (!file.isFile) error("CIF association cache missing; reimport the full CIF")
        return GZIPInputStream(FileInputStream(file)).bufferedReader(Charsets.UTF_8).use { it.readLines() }
    }

    private fun writeAssociationSource(lines: Iterable<String>) {
        val target = Config.SCHEDULE_ASSOCIATIONS_CACHE
        val tmp = File(target.path + ".tmp")
        GZIPOutputStream(FileOutputStream(tmp)).bufferedWriter(Charsets.UTF_8).use { out -> lines.forEach { out.append(it).append('\n') } }
        Files.move(tmp.toPath(), target.toPath(), StandardCopyOption.REPLACE_EXISTING)
    }

    private fun updateAssociationSource(updates: List<String>, today: LocalDate) {
        val records = LinkedHashMap<String, String>()
        readAssociationSource().forEach { line -> associationKey(line)?.let { records[it] = line } }
        updates.forEach { line ->
            val key = associationKey(line) ?: return@forEach
            if (line[2] == 'D') records.remove(key) else records[key] = line
        }
        writeAssociationSource(records.values)
        AppDatabase.replaceAssociations(records.values.mapNotNull { parseAssociation(it, today) })
    }
}
