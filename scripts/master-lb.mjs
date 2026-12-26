#!/usr/bin/env node
import fs from "node:fs"
import http from "node:http"
import https from "node:https"
import crypto from "node:crypto"
import { URL } from "node:url"

const HOST = process.env.HOST || "127.0.0.1"
const PORT = Number(process.env.PORT || 8787)
const PROXY_KEY = process.env.PROXY_KEY || ""
const UPSTREAM_TIMEOUT_MS = Number(process.env.UPSTREAM_TIMEOUT_MS || 180_000)
const LANES_FILE = process.env.LANES_FILE || ""
const ROTATE_REQUEST_DIR = process.env.ROTATE_REQUEST_DIR || ""
const USAGE_ERROR_PATTERN = /usage|free[\s._-]*tier/i

function normalizeLanes(parsed) {
  if (!Array.isArray(parsed) || parsed.length === 0) {
    throw new Error("lanes list must be a non-empty JSON array of { name, url, key? }")
  }
  return parsed.map((entry, idx) => {
    if (!entry || typeof entry.url !== "string" || !entry.url.trim()) {
      throw new Error(`lanes[${idx}] is missing a valid url`)
    }
    const parsedUrl = new URL(entry.url.trim())
    if (parsedUrl.protocol !== "http:" && parsedUrl.protocol !== "https:") {
      throw new Error(`lanes[${idx}] must use http or https`)
    }
    return {
      name: String(entry.name || `lane-${idx + 1}`),
      url: entry.url.trim().replace(/\/+$/, ""),
      key: typeof entry.key === "string" ? entry.key : "",
      requests: 0,
      errors: 0,
      lastStatus: null,
      lastLatencyMs: null,
    }
  })
}

function parseLanes() {
  if (LANES_FILE) {
    const rawFile = fs.readFileSync(LANES_FILE, "utf8")
    return normalizeLanes(JSON.parse(rawFile))
  }
  const raw = process.env.LANES_JSON
  if (raw) {
    return normalizeLanes(JSON.parse(raw))
  }

  const urls = (process.env.LANE_URLS || "")
    .split(",")
    .map((s) => s.trim())
    .filter(Boolean)
  if (urls.length === 0) {
    throw new Error("Set LANES_FILE, LANES_JSON, or LANE_URLS with at least one lane URL")
  }
  return normalizeLanes(
    urls.map((url, idx) => ({
      name: `lane-${idx + 1}`,
      url,
      key: process.env.LANE_KEY || PROXY_KEY || "",
    })),
  )
}

const HOP_BY_HOP = new Set([
  "connection",
  "keep-alive",
  "proxy-authenticate",
  "proxy-authorization",
  "te",
  "trailer",
  "transfer-encoding",
  "upgrade",
  "host",
])

function safeEqual(a, b) {
  const ab = Buffer.from(String(a ?? ""))
  const bb = Buffer.from(String(b ?? ""))
  if (ab.length !== bb.length) return false
  return crypto.timingSafeEqual(ab, bb)
}

function extractCallerKey(req) {
  const auth = req.headers.authorization
  if (typeof auth === "string") {
    const m = auth.match(/^Bearer\s+(.+)$/i)
    if (m) return m[1].trim()
  }
  const apiKey = req.headers["x-api-key"]
  if (typeof apiKey === "string") return apiKey.trim()
  return ""
}

function authorized(req) {
  if (!PROXY_KEY) return true
  const caller = extractCallerKey(req)
  return safeEqual(caller, PROXY_KEY)
}

function json(res, status, obj) {
  const body = JSON.stringify(obj)
  res.writeHead(status, {
    "content-type": "application/json; charset=utf-8",
    "content-length": Buffer.byteLength(body),
  })
  res.end(body)
}

function readRequestBody(req, maxBytes = 20 * 1024 * 1024) {
  return new Promise((resolve, reject) => {
    const chunks = []
    let total = 0
    req.on("data", (chunk) => {
      total += chunk.length
      if (total > maxBytes) {
        reject(Object.assign(new Error("request body too large"), { statusCode: 413 }))
        req.destroy()
        return
      }
      chunks.push(chunk)
    })
    req.on("end", () => resolve(Buffer.concat(chunks)))
    req.on("error", reject)
  })
}

function isUsageLimitError(status, bodyText) {
  return status >= 400 && USAGE_ERROR_PATTERN.test(bodyText || "")
}

function readUpstreamBody(stream, maxBytes = 2 * 1024 * 1024) {
  return new Promise((resolve, reject) => {
    const chunks = []
    let total = 0
    stream.on("data", (chunk) => {
      total += chunk.length
      if (total > maxBytes) {
        stream.destroy(new Error(`upstream error body exceeded ${maxBytes} bytes`))
        return
      }
      chunks.push(chunk)
    })
    stream.on("end", () => resolve(Buffer.concat(chunks)))
    stream.on("error", reject)
  })
}

function forwardToLane(lane, method, pathWithQuery, incomingHeaders, bodyBuf) {
  return new Promise((resolve, reject) => {
    const target = new URL(pathWithQuery, lane.url + "/")
    const mod = target.protocol === "https:" ? https : http

    const headers = {}
    for (const [k, v] of Object.entries(incomingHeaders)) {
      if (v === undefined) continue
      const lower = k.toLowerCase()
      if (HOP_BY_HOP.has(lower)) continue
      if (lower === "content-length") continue
      headers[lower] = v
    }

    if (lane.key) {
      headers.authorization = `Bearer ${lane.key}`
      if (headers["x-api-key"]) headers["x-api-key"] = lane.key
    }
    if (bodyBuf && bodyBuf.length > 0) {
      headers["content-length"] = String(bodyBuf.length)
    }

    const req = mod.request(
      target,
      {
        method,
        headers,
        timeout: UPSTREAM_TIMEOUT_MS,
      },
      (res) => resolve(res),
    )

    req.on("timeout", () => {
      req.destroy(new Error(`upstream timeout after ${UPSTREAM_TIMEOUT_MS}ms`))
    })
    req.on("error", reject)

    if (bodyBuf && bodyBuf.length > 0) req.write(bodyBuf)
    req.end()
  })
}

export function createBalancerServer(initialLanes) {
  let lanes = initialLanes
  let nextIdx = 0
  let totalRequests = 0
  const quarantined = new Map() // lane name -> url that hit a usage/free-tier error
  const rotationRequested = new Map() // lane name -> url already reported to the workflow

  function clearStaleState() {
    for (const map of [quarantined, rotationRequested]) {
      for (const [name, url] of map) {
        const lane = lanes.find((l) => l.name === name)
        if (!lane || lane.url !== url) map.delete(name)
      }
    }
  }

  function setLanes(nextLanes) {
    lanes = nextLanes
    nextIdx = 0
    clearStaleState()
  }

  function requestLaneRotation(lane, reason) {
    if (!ROTATE_REQUEST_DIR) return
    if (rotationRequested.get(lane.name) === lane.url) return
    rotationRequested.set(lane.name, lane.url)
    try {
      fs.mkdirSync(ROTATE_REQUEST_DIR, { recursive: true })
      const safe = lane.name.replace(/[^a-zA-Z0-9._-]/g, "_")
      const file = `${ROTATE_REQUEST_DIR}/${safe}.request`
      const tmp = `${file}.${process.pid}.tmp`
      const payload = { lane: lane.name, url: lane.url, reason, requestedAt: new Date().toISOString() }
      fs.writeFileSync(tmp, JSON.stringify(payload) + "\n")
      fs.renameSync(tmp, file)
      console.log(`master-lb requested lane rotation for ${lane.name}: ${reason}`)
    } catch (err) {
      rotationRequested.delete(lane.name)
      console.error(`master-lb could not request rotation for ${lane.name}: ${err.message}`)
    }
  }

  function quarantineLane(lane, reason) {
    quarantined.set(lane.name, lane.url)
    requestLaneRotation(lane, reason)
  }

  function pickOrder() {
    const current = lanes.filter((l) => quarantined.get(l.name) !== l.url)
    if (current.length === 0) return []
    const start = nextIdx % current.length
    nextIdx = (nextIdx + 1) % current.length
    const order = []
    for (let i = 0; i < current.length; i++) {
      order.push(current[(start + i) % current.length])
    }
    return order
  }

  function responseHeaders(upstreamRes, lane, attempt) {
    const outHeaders = {}
    for (const [k, v] of Object.entries(upstreamRes.headers)) {
      if (v === undefined) continue
      if (HOP_BY_HOP.has(k.toLowerCase())) continue
      outHeaders[k] = v
    }
    outHeaders["x-zen-lane"] = lane.name
    if (attempt > 0) outHeaders["x-zen-lane-failover"] = "true"
    return outHeaders
  }

  function sendBufferedResponse(res, upstreamRes, status, bodyBuf, lane, attempt) {
    const outHeaders = responseHeaders(upstreamRes, lane, attempt)
    outHeaders["content-length"] = String(bodyBuf.length)
    res.writeHead(status, outHeaders)
    res.end(bodyBuf)
  }

  const server = http.createServer(async (req, res) => {
    const reqPath = req.url || "/"

    if (req.method === "GET" && reqPath === "/health") {
      return json(res, 200, {
        ok: true,
        role: "master-lb",
        strategy: "round-robin",
        totalRequests,
        lanes: lanes.map((l) => ({
          name: l.name,
          url: l.url,
          requests: l.requests,
          errors: l.errors,
          lastStatus: l.lastStatus,
          lastLatencyMs: l.lastLatencyMs,
          down: quarantined.get(l.name) === l.url,
        })),
      })
    }

    if (!authorized(req)) {
      return json(res, 401, { error: "unauthorized" })
    }

    let bodyBuf
    try {
      bodyBuf = req.method === "GET" || req.method === "HEAD" ? Buffer.alloc(0) : await readRequestBody(req)
    } catch (err) {
      return json(res, err.statusCode || 400, { error: err.message })
    }

    totalRequests += 1
    const order = pickOrder()
    if (order.length === 0) {
      return json(res, 503, { error: "no active lanes", detail: "all lanes are relaunching after usage/free-tier errors" })
    }
    let lastError = null

    for (let attempt = 0; attempt < order.length; attempt++) {
      const lane = order[attempt]
      const t0 = Date.now()
      lane.requests += 1
      let upstreamRes
      try {
        upstreamRes = await forwardToLane(lane, req.method, reqPath, req.headers, bodyBuf)
      } catch (err) {
        lane.errors += 1
        lane.lastStatus = 0
        lane.lastLatencyMs = Date.now() - t0
        lastError = `${lane.name}: ${err.message}`
        const reason = `network error: ${err.message}`
        console.log(`master-lb: ${lane.name} ${reason}; requesting relaunch`)
        quarantineLane(lane, reason)
        if (attempt + 1 < order.length) continue
        return json(res, 502, { error: "all lanes failed", detail: lastError })
      }

      const status = upstreamRes.statusCode || 502
      lane.lastStatus = status
      lane.lastLatencyMs = Date.now() - t0
      if (status >= 500) lane.errors += 1

      if (status >= 400) {
        let errBuf
        try {
          errBuf = await readUpstreamBody(upstreamRes)
        } catch (err) {
          lane.errors += 1
          lastError = `${lane.name}: ${err.message}`
          if (attempt + 1 < order.length) continue
          return json(res, 502, { error: "all lanes failed", detail: lastError })
        }

        if (isUsageLimitError(status, errBuf.toString("utf8"))) {
          lane.errors += 1
          const reason = `usage/free-tier error (HTTP ${status})`
          lastError = `${lane.name}: ${reason}`
          console.log(`master-lb: ${lastError}; ending ${lane.name} and requesting relaunch`)
          quarantineLane(lane, reason)
          if (attempt + 1 < order.length) continue
          return sendBufferedResponse(res, upstreamRes, status, errBuf, lane, attempt)
        }

        // Retry on the next lane for transient gateway failures.
        if (status >= 502 && status <= 504 && attempt + 1 < order.length) {
          lastError = `${lane.name}: HTTP ${status}`
          continue
        }

        return sendBufferedResponse(res, upstreamRes, status, errBuf, lane, attempt)
      }

      const outHeaders = responseHeaders(upstreamRes, lane, attempt)

      res.writeHead(status, outHeaders)
      const onClose = () => upstreamRes.destroy()
      res.on("close", onClose)
      upstreamRes.pipe(res)
      upstreamRes.on("end", () => res.off("close", onClose))
      upstreamRes.on("error", () => {
        res.off("close", onClose)
        if (!res.writableEnded) res.destroy()
      })
      return
    }

    return json(res, 502, { error: "all lanes failed", detail: lastError || "no lanes available" })
  })

  server.setLanes = setLanes
  return server
}

const isMain = import.meta.url === `file://${process.argv[1]}`
if (isMain) {
  const lanes = parseLanes()
  const server = createBalancerServer(lanes)

  if (LANES_FILE) {
    let lastMtime = 0
    try {
      lastMtime = fs.statSync(LANES_FILE).mtimeMs
    } catch {}
    const reloadLanes = (reason) => {
      try {
        const next = normalizeLanes(JSON.parse(fs.readFileSync(LANES_FILE, "utf8")))
        server.setLanes(next)
        console.log(`master-lb reloaded ${next.length} lanes (${reason}):`)
        for (const l of next) console.log(`  - ${l.name}: ${l.url}`)
      } catch (err) {
        console.error(`master-lb failed to reload ${LANES_FILE}: ${err.message}`)
      }
    }
    setInterval(() => {
      try {
        const mtime = fs.statSync(LANES_FILE).mtimeMs
        if (mtime !== lastMtime) {
          lastMtime = mtime
          reloadLanes("file updated")
        }
      } catch {}
    }, 3000).unref()
    process.on("SIGHUP", () => reloadLanes("SIGHUP"))
  }

  server.listen(PORT, HOST, () => {
    console.log(`master-lb listening on http://${HOST}:${PORT} (${lanes.length} lanes, round-robin)`)
    for (const l of lanes) {
      console.log(`  - ${l.name}: ${l.url}`)
    }
  })
}
