# Solution

## What was broken and why

The webhook ingestion had three issues. First, `event_id` was indexed but not unique, and the application used a check-then-insert flow. Under concurrent redelivery, multiple requests could pass the existence check before either inserted the event, causing duplicate events and double-counted account statistics. I fixed this by enforcing a unique constraint on `event_id` in Postgres and making the insert operation idempotent, so only the request that successfully inserts a new event continues processing.

Second, recording processing used the HTTP request context inside an asynchronous goroutine. Once the HTTP request completed or its context was cancelled, the background recording work could be cancelled before `recording_processed` was updated. I detached the background work from request cancellation and added error logging for failed recording processing.

Third, recording work ran in an in-memory goroutine without being tracked during application shutdown. A deployment could therefore terminate the process while recording work was still in flight. I added a `sync.WaitGroup` to track active recording jobs and made service shutdown wait for them within the existing shutdown timeout.

## Deduplication strategy

I chose PostgreSQL as the source of truth for deduplication because `event_id` is already persisted there and must be unique for correctness. A database-level uniqueness constraint protects against concurrent requests, unlike an application-level `EventExists` check which has a race between checking and inserting. Redis could be used for a distributed deduplication cache, but it would add another consistency mechanism while Postgres already provides the required atomic guarantee.

## At 10,000 webhooks/second

At higher throughput, I would move expensive processing out of the synchronous ingestion path and introduce a durable queue or stream between webhook ingestion and downstream processing. The HTTP layer would validate and durably record the event, acknowledge quickly, and workers would process calls and recordings asynchronously with controlled concurrency, retries, and backpressure. I would also review PostgreSQL connection-pool sizing, indexing, batching, and partitioning based on measured load.