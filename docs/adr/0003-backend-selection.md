# 0003. Select upstreams using routing cost and affinity

Round robin distributes requests evenly when backend costs are similar. Queue length and latency matter once one backend starts taking longer. Some traffic also needs key affinity.

Default to power of two choices with EWMA latency and current in-flight requests. Offer round robin for a simple baseline and bounded-load consistent hashing for affinity with spillover. Every strategy excludes unavailable backends and previously tried backends.

The current two-choice picker scans the backend list to sample eligible hosts. The number of backends affects selection cost. Use the picker benchmark to compare algorithms at the intended pool size.
