# Exchange simulator: after a restart the virtual clock resumes at the last stored event, not where it stopped

## Behaviour

The exchange simulator (image `exchange-simulator:dev`, virtual clock mode) persists its virtual clock in its SQLite
store (`/var/lib/exchange/exchange.db`, table `virtual_clock`), but only on three occasions: a reset, a recover, and an
explicit clock change. During normal running the stored value is never updated. When the container is stopped and
started again, the clock is recovered from the stored state and resumes at roughly the time of the last stored event,
not at the simulated time it had reached when it stopped.

At a high clock speed this can move the simulated time back by many hours. If the last stored event lies before the
trading session's open, the restarted exchange reports its market as closed and rejects orders `MARKET_CLOSED`, quotes
nothing new, and does so until the (repeated) session open is reached again.

## Reproduction

1. Run the exchange simulator with a virtual clock at a high speed (for example 1440x) and a trading session
   (09:30-16:00 America/New_York).
2. Let the clock run past a business day's close (the end-of-day events, such as `SettlementCompleted`, are stored),
   then into the next business day's session, without placing any order after the session opens.
3. Shortly after the session opens, stop and start the container (`docker restart`, or `docker stop` and
   `docker start`).
4. Read `GET /api/clock` before the stop and after the start.

Expected: the clock resumes at (or after) the simulated time it showed before the stop.
Actual: the clock resumes at about the occurred-at time of the last stored event - in our run Sunday 19:00 New York
instead of Monday 09:30 - and the market stays closed until the session opens again (about 36 real seconds at 1440x).

If an order reaches the exchange after the session opens and before the stop, the clock resumes near that order's
time instead, which is why the behaviour depends on traffic timing and is easy to miss.

## Evidence

- After the restart, the `virtual_clock` row held `2030-01-14T00:00:00.000299Z` (Sunday 19:00 New York), the time of
  the last `SettlementCompleted` batch before the stop, while the live clock had been at Monday 09:30 New York when the
  container was stopped. The row was not updated afterwards, although orders were processed and the live clock moved
  on by weeks of simulated time.
- In the binary, `simulator_kit::outbox::save_virtual_clock` is reached only from `Exchange::reset`,
  `Exchange::recover`, and `Store::commit_clock`, which is called from `Exchange::change_clock`. Nothing calls it
  periodically or on shutdown.
- Timeline of the observed run (wall clock): fault at the session open 05:18:04.1; container stopped 05:18:04.5;
  started again 05:18:45 with the clock at Sunday 19:11 New York; orders rejected `MARKET_CLOSED` from 05:18:44 to
  05:19:14; session open again at 05:19:18; quotes back at 05:19:21.
- A control run, where orders reached the exchange within milliseconds of the session open, resumed at about 09:30
  with no rewind.
- The exchange also ignores SIGTERM (it is stopped by Docker's 10 s stop timeout), so a shutdown hook would currently
  not run either.

## Impact

- Simulated time moves backwards across a restart, which no real exchange does. Consumers that follow the simulator's
  clock (calendar, sessions, business-day closes) see a session close and reopen that never happened.
- Orders resubmitted after the restart are rejected `MARKET_CLOSED`, and no fresh market data is published, for a
  period that depends on how far the clock rewound - in fault-injection tests this looks like a recovery defect in the
  consumer rather than in the simulator.
- Results of restart fault tests depend on whether an order happened to be stored between the session open and the
  stop, so the same test can pass or fail with traffic timing alone.

## Suggested fix

Any of these would keep the clock monotonic across a restart:

1. Persist the virtual clock periodically (for example every second of wall time) and on SIGTERM; and handle SIGTERM
   so a `docker stop` shuts down cleanly instead of being killed after the stop timeout.
2. On start, restore the clock from the stored reading plus the wall time elapsed since it was stored, times the speed
   (persist the wall time alongside the simulated time), so the simulated time keeps running while the container is
   down - or, if that is not wanted, at least never resumes earlier than the stored reading.
3. At minimum, recover the clock as the later of the stored clock row and the newest stored event's time, and
   document the behaviour in the OpenAPI description of `/api/clock`.
