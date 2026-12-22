export default {
  async fetch(request, env) {
    const origin = (env.ORIGIN_URL || "").trim().replace(/\/+$/, "")
    const incomingUrl = new URL(request.url)

    if (!origin) {
      return new Response(
        JSON.stringify({ ok: false, error: "master-lane is offline (ORIGIN_URL not set)" }),
        {
          status: 503,
          headers: { "content-type": "application/json; charset=utf-8" },
        },
      )
    }

    let originUrl
    try {
      originUrl = new URL(origin)
    } catch {
      return new Response(
        JSON.stringify({ ok: false, error: "invalid ORIGIN_URL configured" }),
        {
          status: 502,
          headers: { "content-type": "application/json; charset=utf-8" },
        },
      )
    }

    const targetUrl = new URL(incomingUrl.pathname + incomingUrl.search, originUrl)
    const headers = new Headers(request.headers)
    headers.set("host", originUrl.host)
    headers.delete("cf-connecting-ip")
    headers.delete("cf-ipcountry")
    headers.delete("cf-ray")
    headers.delete("cf-visitor")

    const init = {
      method: request.method,
      headers,
      redirect: "manual",
    }
    if (request.method !== "GET" && request.method !== "HEAD") {
      init.body = request.body
    }

    return fetch(targetUrl.toString(), init)
  },
}
