# Changelog

## Unreleased

* Emit `[:db_connection, :checkout]` with the wait time (and the error when the checkout failed or exited), and `[:db_connection, :checkin]` with the use time, from the process that holds the connection
* Add the `:label` start option, given in those events' metadata
* The checkout event of a checkout whose deadline passes while it waits in the queue has `timed_out: true`
* `handle_close` gets the exception under `:raised` when describing or encoding a prepared query raised
* Add the optional `discard/2` callback, called in the client with a state the pool can no longer receive
* `get_connection_metrics` reports `checked_out_conn_count`, the connections handed to clients and not yet back. Its counts leave out connections whose process has exited, count a connection an ownership proxy holds in the proxy's row only, and never sum to more than the pool size
* `get_connection_metrics` counts a connection the pool is pinging, and one given back that the pool has not taken in yet, as ready, so while every connection is connected the ready and checked out counts sum to the pool size. A pinged connection keeps its holder and gives it back to the pool like a checkin
* Under `DBConnection.Ownership`, `get_connection_metrics` no longer calls the ownership proxies, so it no longer stalls the ownership manager while a proxy waits for a connection from a busy pool
* Emit `[:db_connection, :pool, :init]` once when a pool starts, from the pool process, with the pid and the `:pool_module` to read it with `get_connection_metrics(pool, pool: pool_module)`. Under `DBConnection.Ownership` the ownership manager emits it, and the connection pool it starts does not
* `handle_prepare` gets `prepare_then: :execute` or `prepare_then: :declare` when the query is executed, or declared as a cursor, right after it is prepared

## v2.10.3 (2026-11-24)

* Do not accept MFArgs within enumerable protocol implementations. This is not a vulnerability in DBConnection but it is included as a hardening fix. We advise users to upgrade (CVE-2026-133555)
* Allow `:configure` callbacks to return `{:error, exception}` to skip connecting and apply the configured backoff
* Ignore stale ownership deadline timeouts
* Reject checkouts after deadline
* Wrap user options on struct to avoid leakage to logs

## v2.10.2 (2026-07-06)

* Ensure pool connections terminate synchronously when the pool manager shuts down
* Ensure transaction is reset before the pool is checked in

## v2.10.1 (2026-05-09)

* Ensure `:max_lifetime` works on connections that have been idle
* Always distribute `:disconnect_all` over the given limit, even for idle connections

## v2.10.0 (2026-04-24)

* Add `:max_lifetime` to connection
* Fix watcher blocking during slow pool termination
* Fix owner unallow using wrong ref when switching owners
* Add label (repo name) to ownership errors
* Wrap options into a sensitive data struct when crossing process boundaries

## v2.9.0 (2026-01-10)

* Enhancements
  * Whenever possible, have error messages that include a PID also include ancestors and one of process label, name, or initial call
  * Allow clients to retry when specified
  * Remove sensitive options before calling `after_connect`

## v2.8.1 (2025-06-24)

* Enhancements
  * Automatically set and read process labels in error reports

## v2.8.0 (2025-06-24)

* Enhancements
  * Allow `unallow_existing` as an opt to `ownership_allow/4`
  * Improve ETS performance by enabling descentralized counters
  * Increase default queue interval to 2000ms

## v2.7.0 (2024-07-02)

* Enhancements
  * Add API for retrieving pool metrics
  * Include a built-in listener that emits telemetry events

* Bug fixes
  * Discard EXIT messages from trapped exits

## v2.6.0 (2023-10-15)

* Enhancements
  * Call `disconnect` on terminate
  * Allow `handle_begin` callbacks to return query for logging purposes
  * Add `:connection_listeners_tag`
  * Add `DBConnection.available_connection_options/0`
  * Add `DBConnection.available_start_options/0`

## v2.5.0 (2023-04-10)

* Internal changes
  * No longer depend on `connection`

## v2.4.3 (2022-11-22)

* Bug fixes
  * Fix bug where `disconnect_all/2` interval would be disabled above 4294ms
  * Add `:idle_limit` to limit the amount of disconnections on a ping

## v2.4.2 (2022-03-03)

* Enhancements
  * Add `DBConnection.connection_module/1`

## v2.4.1 (2021-10-14)

* Enhancements
  * Add `DBConnection.disconnect_all/2`

## v2.4.0 (2021-04-02)

* Enhancements
  * Add telemetry events for connection errors
  * Use `:rand` default algorithm
  * Allow decentralized lookups on DBConnection.Ownership

## v2.3.1 (2020-11-25)

* Enhancements
  * Add `:connection_listeners` to `DBConnection.start_link/2`
  * Allow connection `~> 1.0`

## v2.3.0 (2020-10-14)

This release requires Elixir v1.7+.

* Bug fixes
  * Fix deprecation warnings related to the use of `System.stacktrace()`

## v2.2.2 (2020-04-22)

* Bug fixes
  * Make sure all idle connections in the pool are pinged on each idle interval

## v2.2.1 (2020-02-04)

* Enhancements
  * Remove warnings

## v2.2.0 (2019-12-11)

* Enhancements
  * Add `:idle_time` to `DBConnection.LogEntry`
  * Ping all stale connections on idle interval
  * Add `crash_reason` to relevant Logger error reports
  * Ping all stale connections on idle interval. One possible downside of this approach is that we may shut down all connections at once and if there is a request around this time, the response time will be higher. However, this is likely better than the current approach, where we ping only the first one, which means we can have a pool of stale connections. The current behaviour is the same as in v1.0

## v2.1.1 (2019-07-17)

* Enhancements
  * Reduce severity in client exits to info
  * Improve error message on redirect checkout

* Bug fixes
  * Make sure ownership timeout is respected on automatic checkouts

## v2.1.0 (2019-06-07)

* Enhancements
  * Require Elixir v1.6+
  * Include client stacktrace on check out timeouts
