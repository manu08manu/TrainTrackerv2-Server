package com.traintracker.server.rdm

import java.io.BufferedReader
import java.io.File
import java.io.InputStreamReader
import java.util.zip.GZIPInputStream

/** Opens UTF-8 text sources, transparently decompressing .gz files. */
fun openUtf8Text(file: File): BufferedReader {
    val raw = file.inputStream().buffered(1 shl 16)
    val stream = if (file.name.endsWith(".gz", ignoreCase = true)) GZIPInputStream(raw, 1 shl 16) else raw
    return BufferedReader(InputStreamReader(stream, Charsets.UTF_8), 1 shl 16)
}
