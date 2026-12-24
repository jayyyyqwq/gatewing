# 0004. Separate the public and admin listeners

Reload and backend metrics are operator functions. Sharing a public listener would require careful routing and authorization rules around every management endpoint.

Keep management on a dedicated numeric loopback address. Let Go handle HTTP framing and use a separate HTTP server for each listener. Bind both before serving and drain both on shutdown.

An operator needs local access or an authenticated management tunnel. The process does not expose a remote admin API.
