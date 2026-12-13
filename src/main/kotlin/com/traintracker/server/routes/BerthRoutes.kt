package com.traintracker.server.routes

import com.traintracker.server.Config
import io.ktor.http.ContentType
import io.ktor.server.http.content.staticFiles
import io.ktor.server.response.respondText
import io.ktor.server.routing.Route
import io.ktor.server.routing.get
import java.io.File

private val BERTH_WEB = File("${Config.DATA_DIR}/berth-diagrams/web")

/**
 * Berth diagram pages and assets, read from disk on every request so regenerated diagrams show up without a restart.
 * Live data (/berths/api/state) is still proxied by Caddy to the separate live berth service.
 */
fun Route.berthRoutes() {
    // Area deep links (/berths/D6 and /berths/D6/) are client-side routes handled by index.html
    get(Regex("/berths/[A-Z0-9]{2}/?")) {
        call.respondText(File(BERTH_WEB, "index.html").readText(), ContentType.Text.Html)
    }
    staticFiles("/berths", BERTH_WEB, index = "index.html")
}
