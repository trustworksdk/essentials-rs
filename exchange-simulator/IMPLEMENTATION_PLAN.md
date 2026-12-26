# exchange-simulator — implementation plan for the remaining work

**Status:** agreed 2026-10-14 (decisions D1, D2 and D5 settled, plus the priority question in D4). D3 and the rest of D4 must be settled before Milestones 3 and 4.
**Inputs:**
- [`rust_exchange_simulator_plan.md`](rust_exchange_simulator_plan.md) (§10 milestones, §11 risks)
- [`milestone_1_domain_schema_events.md`](milestone_1_domain_schema_events.md) (open choices, implementation progress)
- [`bench/README.md`](bench/README.md) (baseline)

Milestone 1 is done (steps 1–6 plus the containerized acceptance test). This plan covers what is left: Milestone 1
loose ends, then Milestones 2–4 broken into steps the size of the Milestone 1 steps. Each step ends the same way:

- **Gates:** `cargo fmt --check`, `cargo clippy --all-targets --features e2e -D warnings`,
  `RUSTDOCFLAGS="-D warnings" cargo doc --no-deps`, `cargo test -j 2`, and the `e2e` test.
- **Checks:** repeat runs of any new timing-sensitive suite, and mutation checks for the step's key guarantees.
- **Record:** an entry in the milestone's progress section (delivered, decisions, deviations), then a commit after
  review.

Sizes: **S** is under a step of Milestone 1, **M** about one, **L** two or more.

## Milestone 1 wrap-up

| # | Task | Size | Notes |
|---|---|---|---|
| 1.1 | Commit the containerized acceptance test; push `exchange-simulator-m1`; open a PR to `main` | S | |
| 1.2 ✅ | Investigate the 57–180 ms commit spikes | S | **Done 2026-10-14.** The cause is the disk, not SQLite. `bench checkpoint` replaces SQLite's auto-checkpoint with an identical observed one: checkpoint commits peak at 8.1 ms, and every commit over 10 ms is an ordinary one. Raw fsync on the same VM disk stalls for 141–950 ms on its own. Checkpoints still cost about 10 % of durable time and most of the p99, so 4.3 is re-scoped. Turning auto-checkpointing off halves throughput. Results: `bench/results/2026-10-14-checkpoint.md`. |
| 1.3 | Backlog from plan §3/§5 that Milestone 1 skipped ✅ (1.3a–d) | M | Instrument `enabled` flag (a disabled instrument rejects orders); participant settlement metadata (free-form JSON, carried into `TradeExecuted`); HMAC-SHA256 webhook signing (`X-Signature`, a per-subscription secret); an optional serialized-delivery flag per subscription (one in-flight delivery per subscription, in `sequence` order). All four are needed soon (D5), so they come before Milestone 2; split into 1.3a signing, 1.3b ordered delivery, 1.3c instrument `enabled`, 1.3d participant metadata. Each 1.3 item adds a migration to the schema, starting with `002`, so Milestone 2's settlement migration takes the next free number. |

### Progress

**1.3a — HMAC webhook signing ✅ (2026-10-14).**
- **Delivered:**
  - Migration `002_webhook_signing.sql` adds `webhook_subscriptions.secret`: nullable, 16–256 characters (CHECK),
    and validated by the API as well.
  - `POST /api/webhooks` accepts an optional `secret`. Responses never include it and show `signed` instead
    (`SubscriptionView`).
  - The worker serializes the envelope once and signs and sends those exact bytes. It adds `X-Signature-Timestamp`
    (attempt time) and `X-Signature: sha256=hex(HMAC-SHA256(secret, "{timestamp}.{body}"))` (`webhooks::signing`,
    using RustCrypto `hmac` 0.13 and `sha2` 0.11).
  - The README documents verification, with a Python example.
- **Tests:**
  - A signing vector computed with Python's `hmac` module.
  - An end-to-end test with signed and unsigned receivers: each attempt verifies, using the `hmac` crate directly,
    over the raw bytes received. The retry body is byte-identical, unsigned subscriptions carry no signature headers,
    the secret is never listed, a short secret gets 400, and the secret survives a restart.
  - Upgrading a version-1 database keeps existing subscriptions unsigned.
- **Mutation checks**, each made a test fail: the timestamp left out of the MAC; sent bytes different from the signed
  ones; the secret not stored; the length check skipped.
- **Decisions:**
  - The secret is client-supplied, as GitHub and Stripe do it, rather than generated, so tests can know it.
  - It is stored in plain text in SQLite, which is acceptable for a simulator. Rotation is not supported yet:
    register a new subscription.
  - Signing stays opt-in per subscription, so existing consumers keep working.
- `/health` `schemaVersion` is now 2.

**1.3b — ordered delivery ✅ (2026-10-14).**
- **Delivered:**
  - Migration `003_ordered_delivery.sql` adds `webhook_subscriptions.ordered`, plus a partial index on unfinished
    deliveries by `(subscription_id, event_sequence)`.
  - `POST /api/webhooks` accepts `"ordered": true`, and responses show it.
  - Ordering is enforced in the claim query alone: an ordered subscription's only claimable delivery is its unfinished
    one with the lowest sequence. While that one is leased, or backing off after a failure, nothing else for the
    subscription is due. That gives at most one in flight, sent in order, with no worker-side state.
  - The worker now claims again until a claim comes back empty, rather than stopping after a partial batch. Otherwise
    each next ordered event would wait a full poll interval.
  - `register_webhook` takes a `NewSubscription` struct instead of a growing argument list.
- **Tests:**
  - Store level, with an ordered and an unordered subscription: only the ordered head is claimable; a leased or
    backing-off head blocks the rest; after a dead letter the next event is claimable.
  - End to end: a slow receiver (15 ms per request) failing two attempts, 11 events, an ordered and an unordered
    subscriber. The ordered one never had two requests at once, received the events in `sequence` order, and was
    attempted exactly twice more than the event count. The unordered one received everything.
  - The webhook suite was repeated five times without failure.
- **Mutation checks**, each made a test fail: the ordering predicate ignored; the head computed over finished
  deliveries; an in-flight head not blocking; the flag not stored.
- **Decisions:**
  - After a dead letter, an ordered subscription *continues* with the next event, leaving a visible gap in
    `sequence`, rather than blocking for good.
  - Ordered throughput is one claim-POST-record round trip per event. It has not been measured; batching consecutive
    events per request is a possible later improvement.
  - The early-return change to the worker loop is a performance change. No test fails without it, because the tests'
    20 ms poll hides it.
- `/health` `schemaVersion` is now 3. The README shows it as `<n>`, so it no longer goes stale.

**1.3c — instrument `enabled` flag ✅ (2026-10-14).**
- **Delivered:**
  - Migration `004_instrument_enabled.sql` adds `instruments.enabled` (default 1), and `Instrument` gets an `enabled`
    field.
  - Registration accepts `enabled` (default `true`). `PATCH /api/instruments/{id}` with `{ "enabled": bool }` (only
    that field) toggles it durably: the store first, then the book, through the exchange thread.
  - `OrderBook::set_enabled` bumps the book version, so updates planned before a toggle are stale.
  - A disabled book turns every incoming order into a recorded rejection before matching, with the new
    `RejectReason::InstrumentDisabled` (`INSTRUMENT_DISABLED`): sequenced, stored `REJECTED`, `OrderRejected` emitted,
    `201`. Cancels still work and resting orders stay.
  - Instrument listings and the book snapshot show `enabled`.
- **Tests:**
  - Book level: limit and market orders rejected with nothing traded or rested; resting orders kept; cancel works;
    trading resumes; toggling makes earlier plans stale.
  - Store and coordinator: the flag survives restart (also when set at registration); the rejection and its event are
    stored; the rejected order's sequence is not reused; unknown instrument.
  - API: halt, reject, cancel, restart, resume; `400` for a bad body or a field other than `enabled`; `404` for an
    unknown instrument.
- **Mutation checks**, each made a test fail: the disabled check removed; no version bump; the toggle not persisted;
  registration ignoring `enabled`. The last one first survived, since tests only looked at the in-memory instrument,
  and a restart assertion was added to catch it.
- **Decisions:**
  - Orders on a halted instrument are *recorded rejections*, not input errors: a halt is a business outcome that
    consumers should see as an `OrderRejected` event.
  - Resting orders are kept, not cancelled, on a halt.
  - Toggling emits no event; an `InstrumentStatusChanged` event type would be a contract addition, left for later.
- The schema test now names its columns, so later migrations do not break it. `/health` `schemaVersion` is now 4.

**1.3d — participant settlement details ✅ (2026-10-14).**
- **Delivered:**
  - Migration `005_participant_settlement.sql` adds `participants.settlement`. It is nullable, and the database
    checks that it is a JSON *object* (`json_valid` and `json_type = 'object'`). `Participant` gets a `settlement`
    field.
  - `POST /api/participants` accepts it and echoes it back; the coordinator also checks that it is an object of at
    most 4 KiB.
  - The coordinator keeps participants' details in memory (loaded at startup) and passes a lookup to
    `events::for_update`. `TradeExecuted` therefore carries `buyerSettlement` and `sellerSettlement` as of execution
    time, `null` when absent, with no database read on the hot path.
  - New payload fields are additive, so the event `schemaVersion` stays 1.
- **Tests:**
  - Payload with and without details.
  - Details durable across restart and present in `TradeExecuted` before and after it.
  - A non-object or oversized value rejected and not stored.
  - The database refuses a non-object.
  - API registration echo, `400` for a string, array or number, and the replayed trade event carrying the details.
- **Mutation checks**, each made a test fail: buyer and seller details swapped; not persisted; dropped on recovery;
  the object check skipped; the size check skipped.
- **Decisions:**
  - Details are a snapshot taken at registration. There is no update endpoint yet; the plan's API table has none, and
    changing them would need to settle whether past trades are affected (they are not: events are immutable).
  - Still no `GET /api/participants`.
- `ExchangeError::InvalidParticipant` now carries a reason. `/health` `schemaVersion` is now 5.

## Milestone 2 — settlement simulation

**Goal:** an optional settlement engine. It turns each `TradeExecuted` into a settlement lifecycle under T+N rules on a
virtual clock, with seeded outcome distributions. It publishes lifecycle events through the existing outbox and
webhooks, and keeps simulator-originated and externally reported outcomes explicitly apart.

**Architecture** (proposal):
- **A consumer of the event log.** The engine reads `TradeExecuted` from `events` by sequence cursor; the cursor is
  stored in a new `consumer_offsets` table. Matching stays untouched and settlement is replayable. The matching core
  never waits for settlement.
- **A pure state machine plus a driver**, the same split as `OrderBook` and `Exchange`. The state machine plans
  transitions. The driver commits them, with their events and outbox rows, in one transaction through the single
  writer thread (a new dispatcher command).
- **Order-independent outcomes.** Each instruction's outcome is drawn from an RNG seeded by
  `(simulation seed, execution_id)`, so it does not depend on processing order or restarts.
- **Explicit authority.** Lifecycle events carry `source: "settlement-simulator"`. Externally reported outcomes (if
  D1 says so) carry `source: "external"` and are stored separately. The simulator never merges the two into one
  status.

| # | Step | Size | Delivers |
|---|---|---|---|
| 2.1 ✅ | Virtual clock and test-control API | M | A `VirtualClock` implementing `Clock` (set, advance, freeze), selected by config. Test-control routes under `/test/…`: `GET/POST /test/clock` (now, advance by, set to). They are mounted only when `test_control.enabled=true` (default false), on the same port. Every timestamp the service uses goes through the clock: order timestamps, `occurredAt`, delivery due times. Milestone 3 needs this too. |
| 2.2 ✅ | Settlement domain, migration, event contracts | M | `SettlementInstruction` (execution ID, intended settlement date, status, attempt, outcome history). Statuses `PENDING → SETTLED \| FAILED \| REJECTED`, plus `DELAYED`, `CORRECTED`, `CANCELLED`. A business-day T+N calculator that skips weekends (D2: no holiday calendars for now). Events: `SettlementPending`, `SettlementCompleted`, `SettlementFailed`, `SettlementRejected`, `SettlementDelayed`, `SettlementCorrected`, `SettlementCancelled`, with schemas documented the way `TradeExecuted` is. The pure state machine and its tests come first, as matching did. |
| 2.3 ✅ | Settlement driver and configuration | M | `settlement.mode: external \| simulated \| both` (`external` = today's behaviour). Settings: `settlement_days`, outcome probabilities, delay distribution, seed. The driver consumes trades, creates instructions, and fires due transitions when the virtual or real clock passes them. It restarts from the stored cursor and pending instructions. |
| 2.4 ✅ | Combined mode and inbound external outcomes | S–M | Agreed (D1). `POST /api/settlements/{executionId}/outcomes` stores an external outcome (`source: external`) beside the simulated lifecycle. `GET /api/settlements/{executionId}` shows both streams side by side. |
| 2.5 ✅ | Tests and acceptance | M | Deterministic: the same seed and the same clock moves give identical lifecycles across restarts. T+2 across a weekend. Failure, delay and correction scenarios. In combined mode, an external consumer and the simulator act on the same trade without conflict. Extend the `e2e` test to cover a simulated settlement driven by clock moves. |

**Acceptance:** with mode `both`, the seed fixed and the virtual clock frozen, one trade gives `SettlementPending` at
once and `SettlementCompleted` (or the seeded failure) exactly when the clock reaches T+2. Webhooks carry
`source: "settlement-simulator"` and the execution ID as correlation ID. A restart in the middle neither changes nor
duplicates the outcome.

### Milestone 2 progress

**2.1 — virtual clock and test-control API ✅ (2026-10-14).**
- **Delivered:**
  - `clock` module: `Clock`, `SystemClock`, `FixedClock` (moved from `engine`), and `VirtualClock`. It can be set,
    advanced, frozen or resumed; it never moves backwards; clones share its state.
  - Config `clock.mode: system | virtual` (plus `start` and `running`), and `test_control.enabled` (default false).
  - Migration `006_virtual_clock.sql` stores the clock's reading and running flag. Each change is persisted through
    the writer thread, and recovery resumes from the stored reading, never jumping back to the configured start.
  - Routes `GET /test/clock` and `POST /test/clock/{advance,set,freeze,resume}`, merged into the router only when
    test control is enabled. Errors: `409 clock_not_virtual`, `409 clock_backwards`, `400` for bad input.
- **Refactors:**
  - `ExchangeOptions` gained `Default`.
  - Event and outbox writing is now `store::write_events(tx, events, Outbox)`, reusable by settlement.
  - `NewEvent` carries its `source`.
- **Deviation from this plan's 2.1 text ("every timestamp goes through the clock"):** webhook delivery scheduling
  (`next_attempt_at`, leases, `delivered_at`, claim release at startup) uses **real time**. Only domain timestamps
  use the configured clock. Under simulated time, retries would either fire at once (due dates in the "past") or
  never (frozen clock), and a clock jump would expire in-flight leases and duplicate deliveries.
- **Tests:**
  - `VirtualClock` unit tests.
  - `tests/clock.rs` (5): virtual time stamps orders, trades and events; forward-only, freeze and resume; restart
    resumes; the system clock refuses changes; the routes are absent when disabled.
  - Webhooks: with simulated time in 2100 and a 30-day jump mid-delivery, the retry still waits its real-time
    backoff and nothing is delivered twice.
- **Mutation checks**, each made a test fail: deliveries due on simulated time; claims on simulated time (which first
  survived; arrival times were then recorded and the retry gap asserted); the stored clock not restored; clock
  changes not persisted; `set` allowed backwards.

**2.2 — settlement domain, migration, event contracts ✅ (2026-10-14).**
- **Delivered:**
  - `settlement` module:
    - `calendar::add_business_days`: Mon–Fri; a weekend trade counts from Monday.
    - `SettlementStatus`: the seven statuses, as a wire enum (`wire_enum!` is now shared inside the crate).
    - `Instruction`, and `SettlementPolicy` (seed, `settlement_days`, five probabilities, `max_delay_days`,
      `max_delays`, `correction_days`) with validation.
    - `TradeFacts::from_event`: reads a canonical `TradeExecuted`.
    - `format_amount`, and `draw`: a SplitMix64 hash of (seed, trade sequence, attempt, purpose) giving [0, 1).
  - `SettlementSimulator` is a pure plan-then-apply state machine, like `OrderBook`:
    - It holds open instructions in a queue ordered by (due at, trade sequence).
    - `plan(trades, now)` takes in new trades past the cursor, then runs every due transition in global time order,
      so one instruction may move several times in a single step.
    - The plan carries the new trade cursor.
  - Seven event types (`SettlementPending`, `…Completed`, `…Failed`, `…Rejected`, `…Delayed`, `…Corrected`,
    `…Cancelled`) with `source: "settlement-simulator"`, documented in the README. `EVENT_TYPES` is now a slice, so
    webhooks can subscribe to them.
  - Migration `007_settlement.sql`: `settlement_instructions` (with a due index), `consumer_offsets`, and an index on
    `events(aggregate_id)`.
- **Semantics (decided here; nothing needed the user):**
  - Due times are 00:00 UTC on the intended settlement date; T+0 is due at the trade itself.
  - Event `occurredAt` is the scheduled instant, so the same clock moves give the same timestamps whatever the tick
    timing.
  - One draw at each due date decides the outcome, with cancel, fail and delay as cumulative thresholds; settle is
    the rest.
  - Delays are 1..=`max_delay_days` business days, at most `max_delays` times; after that the instruction must
    resolve.
  - Corrections are scheduled at settlement, `correction_days` business days later, and move the amount by one tick
    per unit (a simulated price correction).
  - An amount that does not fit `i64` minor units is rejected (`AMOUNT_OUT_OF_RANGE`).
- **Tests:**
  - `tests/settlement.rs` (12):
    - T+2 pending then settled, with scheduled stamps; cursor skipping.
    - Every outcome; delay dates and the cap; a delay across a weekend; correction; T+0; amount overflow.
    - The same outcomes whether time moves in one jump or in five-hour steps, and different ones for another seed.
    - A simulator restored from storage continues identically.
    - Outcome rates within 2 % of their probabilities over 5,000 trades.
    - Planning does not mutate, and events come in global time order.
  - Unit tests for the calendar, the draws (uniform within 1 %, sensitive to every input), amounts and policy
    validation.
- **Mutation checks**, each made a test fail: weekends counted as business days; transitions processed a day early;
  delays uncapped; wall-clock stamps; cancel and fail thresholds mixed up; `apply` losing the queue.

**2.3 — settlement driver and configuration ✅ (2026-10-14).**
- **Delivered:**
  - A `settlement:` config section: `mode` (`external` default, `simulated`, `both`), `tick_interval_ms`, and the
    policy fields. `SettlementConfig::simulator_policy()` is `Some` only for `simulated` and `both`. An invalid
    policy stops startup.
  - The simulator lives on the exchange thread (`Exchange.settlement`), so there is still one SQLite writer. It is
    restored from `open_settlements()` and the `consumer_offsets` cursor.
  - `Exchange::settlement_tick()` reads `TradeExecuted` events past the cursor in pages of 500, plans, and commits
    via `Store::commit_settlement` (instruction upserts, events, outbox rows and cursor in one transaction) before
    applying. It wakes the delivery worker and updates `settlement_open_instructions`.
  - `change_clock` runs a tick before it replies, so `POST /test/clock/advance` returns with every transition due by
    the new time already done.
  - `App` runs a settlement ticker task every `tick_interval_ms` that shares the delivery worker's shutdown signal.
    `App::shutdown` stops all background tasks before draining the exchange thread.
- **Tests:**
  - `tests/settlement_flow.rs` (6):
    - T+2 is processed by the clock change itself, with scheduled stamps, source and correlation.
    - A restart mid-lifecycle neither re-takes trades nor loses delayed instructions; everything resolves exactly
      once.
    - External mode simulates nothing.
    - Webhook subscribers receive `SettlementPending` and `SettlementCompleted`.
    - Two fresh runs with the same seed, orders and clock moves give identical lifecycles, covering at least four
      kinds of outcome.
    - An invalid policy stops startup.
  - `tests/recovery.rs`: a failed settlement commit leaves no events and no cursor change; the retry takes the trade
    in exactly once.
  - The new flow suite was repeated three times without failure.
- **Mutation checks**, each made a test fail: no tick on a clock change; the cursor not persisted; open instructions
  not restored; event source ignored by the writer; the plan not applied after commit.
- **Decisions:**
  - Intake starts from the beginning of the event log, so enabling simulation on an existing database settles past
    trades too, with past dates and immediately.
  - Ticks are periodic and run after clock changes, not after every trade, which keeps the trading hot path free of
    settlement writes.

**2.4 — combined mode and inbound external outcomes ✅ (2026-10-14).**
- **Delivered:**
  - Migration `008_settlement_reports.sql` adds `settlement_reports`: a status CHECK, a unique
    `(execution_id, reference)`, and `details` as a JSON object.
  - `Exchange::report_settlement(NewReport)`:
    - It is accepted only when `external_outcomes` is set (modes `external` and `both`).
    - It validates the reference length and that `details` is an object of at most 4 KiB, and that the execution
      exists.
    - It is idempotent by reference: `NewReport::repeats` compares `occurredAt` only when the retry gives one.
    - It commits the report and a `SettlementOutcomeReported` event (`source: "external"`, aggregate and correlation
      = execution ID) in one transaction.
  - Routes: `POST /api/settlements/{id}/outcomes` (`201`, or `200` with `duplicate`); `GET /api/settlements/{id}`
    (`simulated`, `simulatedEvents`, `external` side by side); `GET /api/settlements?status=&limit=`.
  - `Store::events_for(aggregate, source)` uses the aggregate index from 007.
- **Tests:**
  - `tests/settlement_reports.rs` (5):
    - In `both` mode, an external `SETTLED` and a simulated `FAILED` stay apart: neither overwrites the other, the
      external report emits no `SettlementCompleted`, and the simulated history holds no external events.
    - Idempotency: a repeat, a repeat with the same `occurredAt`, a conflicting status or time, reports without a
      reference; restart survival.
    - `simulated` mode refuses reports with `409`.
    - Validation: unknown execution, bad status, missing status, non-object details, reference length, unknown
      fields, bad UUID.
    - Listing by status.
  - The `/health` test now derives the expected schema version from the files in `migrations/`, so it no longer
    needs editing per migration.
- **Mutation checks**, each made a test fail: the mode check removed; `occurredAt` ignored in idempotency; a
  duplicate answered `201`; the external source mislabelled; the simulated history not filtered by source.
- **Decisions:**
  - External reports get their own event type rather than reusing `Settlement*` types with another source, so a
    subscriber to `SettlementCompleted` only ever sees the simulator's verdict.
  - No state ordering is imposed on external reports.
  - In `external` mode reports are accepted too: there they are the only lifecycle record.

**2.5 — tests and acceptance ✅ (2026-10-14).**
- **Delivered**, covering the parts of the 2.5 list earlier steps had not:
  - `tests/settlement_flow.rs` (+4):
    - Settlement happens *exactly* when the clock reaches 00:00 UTC on the date: one second before Monday nothing
      happens, and a Thursday trade waits over the weekend.
    - A correction lands on the configured business day with a one-tick amount change.
    - The same script with two restarts in the middle gives the same lifecycle as without.
    - An external consumer receives `TradeExecuted` by webhook and reports `SETTLED` back over real HTTP while the
      simulator settles the same trade; each source's events stay its own.
  - `tests/e2e.rs`: `milestone_2_settlement_in_containers` runs the plan's Milestone 2 acceptance on the real image
    with MockServer:
    - Combined mode on a frozen virtual clock.
    - `SettlementPending` delivered with `source: "settlement-simulator"` and the execution ID as correlation ID.
    - A `docker restart` mid-lifecycle: the clock resumes, and the trade is not taken in again.
    - `POST /test/clock/advance` by 2 days settles it once, at `2030-01-09T00:00:00Z`.
    - An external report is published as `external:SettlementOutcomeReported`.

    The image build now runs once per test binary (`std::sync::Once`).
- **Found:** `App::shutdown` waits for every router clone to drop, because each holds a handle to the exchange
  thread. A test that served the router on an extra port hung on stop until it aborted that server first. `main` is
  unaffected, since its server finishes before shutdown. The constraint is documented at the call site.
- **Stability:** the settlement suites passed three runs in a row and the e2e suite two, with no leftover containers
  or networks.

### Milestone 2 status

Steps 2.1–2.5 are done.
- **Acceptance met** (plan: "with mode `both`, the seed fixed and the virtual clock frozen…"):
  - One trade gives `SettlementPending` at once.
  - `SettlementCompleted` comes exactly when the clock reaches T+2, or the seeded failure instead.
  - Webhooks carry `source: "settlement-simulator"` and the execution ID as correlation ID.
  - A restart in the middle neither changes nor duplicates the outcome.

  All of it is checked in-process and in containers.
- **Deviation:** delivery scheduling runs on real time (see 2.1).
- **Open for later:**
  - Holiday calendars (D2).
  - An `InstrumentStatusChanged` event.
  - Participant detail updates.
  - Simulator intake from "now" instead of from the start of the log, if wanted.
  - Reproducible *IDs* across runs (now decision D6, step 3.0). Today outcomes, dates and timestamps are
    reproducible, but event and execution IDs are random UUIDv7.

## Milestone 3 — scenarios and fault injection

**Goal:** reproducible test runs. These are YAML scenarios with ordered commands, clock moves and assertions; seeded
random markets; and faults injected into *delivered copies* of events, never into canonical ones.

| # | Step | Size | Delivers |
|---|---|---|---|
| 3.0 ✅ | Reproducible IDs (D6) | M | Config `ids: { mode: random \| deterministic, seed }`, default `random`. In `deterministic` mode every ID is a UUIDv8 built from a keyed hash of `(seed, kind, natural key)`. The keys already follow from the command order: order → its sequence; execution → (taker order sequence, fill index); event → its event sequence (the single writer knows the next one, and checks it against SQLite after insert); webhook delivery → (subscription, event sequence); subscription → its ordinal; external report → (execution, ordinal). No extra counters are stored, so a restart continues identically. Acceptance: the same commands, seed and clock moves give a byte-identical `/api/events` log and identical API responses (only real-time delivery fields differ), including with restarts in between. |
| 3.1 ✅ | Scenario DSL and runner | L | YAML: `seed`, `instruments`, `participants`, `subscriptions`, then `steps:` (`order`, `cancel`, `advance_clock`, `expect` on order state, trades, events, book, deliveries). It runs against an in-process service with a virtual clock and deterministic IDs. Per D3, both a CLI (`exchange-simulator scenario run file.yaml`, exit code = verdict) and `POST /test/scenarios` (test control only; returns the verdict and each failed expectation). Both use one runner. Example scenarios go in `scenarios/`. |
| 3.2 ✅ | Random market generator | M | Seeded distributions from plan §6: arrival rate, buy probability, market-order and cancellation probabilities, and price and size distributions per instrument. It generalizes the `bench` workload. Reproducibility comes from the seed plus deterministic sequencing: one generator feeds commands in order, under the virtual clock. |
| 3.3 ✅ | Delivery fault policies | M | Per-subscription policy, configured under `/test/…` or in a scenario: missing fields, explicit nulls, invalid values (a JSON-path list or a random choice by probability), duplicates, delays, out-of-order (hold and release). Faults apply to the outgoing copy only. A new `webhook_attempts` table records each attempt with the mutation applied, so a test can assert on what was actually sent. |
| 3.4 ✅ | Reset and replay controls | S | `POST /test/reset` clears all state (test mode only). `POST /test/webhooks/{id}/redeliver?after=` re-enqueues deliveries from a sequence. Dead letters can be listed and retried. |
| 3.5 ✅ | Tests and acceptance | M | A scenario suite in CI: the same file and seed give byte-identical event logs over two runs. Each fault type is visible at the receiver and absent from `/api/events`. Reset gives a clean state. |

### Milestone 3 progress

**3.0 — reproducible IDs ✅ (2026-10-15).**
- **Delivered:**
  - `ids` module: `IdScheme::{Random, Deterministic { seed }}`. Deterministic IDs are UUIDv8 from
    SHA-256(`"exchange-simulator/ids/v1"`, seed, kind, length-prefixed natural key), with one function per kind:
    `order`, `execution`, `event`, `delivery`, `subscription`, `report`. It replaces the old `IdGenerator`,
    `UuidV7Ids` and `SequentialIds`.
  - `MatchContext` carries the scheme, and an execution ID is (taker sequence, fill index).
  - Config `ids: { mode: random | deterministic, seed }`, default `random`.
  - **Event sequences come from the writer.** `Exchange.next_event_sequence` starts at max(`MAX(sequence)`,
    `sqlite_sequence`) + 1 and moves on only after a successful commit. Events are built unstamped, then
    `NewEvent::stamp` gives each its sequence and the ID derived from it, and they are inserted with explicit
    sequences. Delivery IDs derive from (subscription, event sequence).
  - **Settlement intake moved into the trade's transaction** (revising 2.3's tick-based intake). `commit_and_apply`
    plans intake for the trade's executions and commits trade, events, settlement instructions, settlement events
    and cursor together. Recovery runs one settlement step before serving, to catch up trades from before the
    simulator was on. The ticker remains for due transitions under a running clock.
  - `Store::commit` takes an optional `SettlementWrite`. Event and settlement writing are shared helpers.
- **Tests:**
  - `ids` unit tests: stable and seed-dependent; one ID pinned to a value computed independently with Python's
    hashlib; no collisions across kinds and keys; random mode gives distinct v7s.
  - `tests/reproducible.rs` (3), over a script touching every ID kind and all three event sources:
    - Two runs are byte-identical in `/api/events`, trades, webhooks, settlements, the book, every order and
      settlement detail, the delivery IDs and every command response.
    - The same holds with two restarts in the middle.
    - Random mode differs only in IDs.
  - Event IDs equal `ids.event(sequence)`, and sequences have no gaps.
  - The settlement failure test now covers both paths: a failed intake rolls the whole trade back; a failed tick
    leaves transitions due. Neither leaves a gap in the sequence.
  - The reproducibility suite was repeated five times without failure.
- **Mutation checks**, each made a test fail: random execution IDs; random delivery IDs; random subscription IDs;
  intake left to the ticker (the log order then varied); the sequence counter not advanced.
- **Decisions:**
  - A trade whose settlement intake cannot be written is not committed either. Trade and intake are one unit, and
    both live in the same database.
  - In simulated modes, the trade transaction grows by one instruction row and one event per execution. The
    benchmark runs in `external` mode, so its numbers are unaffected.
  - Hash-derived IDs are not time-ordered. Nothing relies on ID order: lists order by sequence or rowid.

**3.1 — scenario DSL and runner ✅ (2026-10-15).**
- **Delivered:**
  - `scenario` module: `Scenario::parse` (YAML via `serde-saphyr`; JSON works too), a containment matcher, and one
    runner, `scenario::run(&Scenario, &Config) -> Report`.
  - Setup: `seed`, `start`, `settlement` (any policy field), `instruments`, `participants`, `webhooks` (the plan's
    `subscriptions`), all as API request bodies.
  - Steps: `order`, `cancel`, `advance_clock`, `set_clock`, `report_settlement`, `set_instrument`, and `expect` on an
    order, a book, a settlement, or a filter over trades, events or deliveries, with `count`. Command steps can check
    their own response (`status`, `matches`).
  - References: `as: name` names an order, `name#i` is its `i`-th execution.
  - Every step runs even after a failure. The report lists each step with its failures; step 0 is the setup.
  - **Sandbox:** each run starts a fresh in-process `App` from the service's configuration, with a temporary
    database, a frozen virtual clock at `start`, deterministic IDs from `seed`, test control on and
    `simulationId` = the scenario name. Commands go through the router (`tower::oneshot`), so a scenario exercises
    the real API. The sandbox is removed afterwards.
  - **CLI:** `exchange-simulator scenario run <file>... [--json]`. Exit 0 if all pass, 1 if any fails, 2 for an
    unreadable or invalid file. `serve` (or no arguments) runs the service as before.
  - **API:** `POST /test/scenarios` (test control only): `200` with the report, `400 invalid_scenario` with the
    parse error and its line.
  - **`GET /test/deliveries`:** every webhook delivery, with its URL, event, status and attempts. It backs the
    `deliveries` expectation and is there for tests generally.
  - Examples in `scenarios/`: the Milestone 1 acceptance trade, T+2 settlement over a weekend with an external report,
    and trading rules (self-trade, market remainder, idempotent client order IDs, cancels, a halt).
  - A README section on scenarios.
- **Tests:**
  - Unit tests: parsing (the documented example; errors with location, unknown steps, typos, wrong expectation
    targets) and the matcher (paths, arrays, numbers by value).
  - `tests/scenarios.rs` (6):
    - Every example passes.
    - A deliberately wrong scenario reports exactly the expected failures per step, and the steps after them run.
    - The same scenario gives an identical report and the deterministic event ID twice.
    - The CLI's exit codes and its `--json` output.
    - The API gives the same report as the CLI runner, leaves the live service's state untouched, answers `400` to
      a bad scenario, and `404` with test control off.
    - Deliveries against a real local consumer: `DELIVERED` on the first attempt, `DEAD` after five for a failing
      one, and a failing `wait_ms: 100` expectation reported as such. The consumer got the deterministic event ID.
  - The suite was repeated five times without failure.
- **Mutation checks**, each made a test fail: random IDs in the sandbox; no wait on deliveries; missing fields
  ignored by the matcher; stopping at the first failure; CLI exit 0 on failure; the sandbox on the base database
  path; no default `instrumentId`.
- **Decisions:**
  - **`deliveries` expectations wait** (`wait_ms`, default 5000). Delivery runs on real time (2.1), so it is the
    only state that changes without a command. Every other expectation is checked once. `wait_ms` anywhere else is a
    parse error.
  - **Sandboxes, not the live service.** `POST /test/scenarios` never touches the running service's state, so it
    is safe to call against a shared test deployment, and API and CLI give identical reports. Running a scenario
    *against* the live state could come later with reset (3.4).
  - **The API answers `200` for a failed scenario.** The verdict is `passed` in the body; `4xx` is reserved for a
    scenario that cannot be read.
  - Matching is containment: named fields must be equal, others are ignored, arrays match element by element and in
    full length. Numbers compare by value.
  - `http-body-util` and `tower` moved from dev-dependencies to dependencies, since the runner drives the router
    in-process.
- **Deviations:**
  - The plan names the setup list `subscriptions`; the file uses `webhooks`, after the API resource.
  - Besides the plan's steps there are also `set_clock`, `report_settlement` and `set_instrument`, so the
    Milestone 2 behaviour can be scripted too.

**3.2 — random market generator ✅ (2026-10-15).**
- **Delivered:**
  - `market` module: `MarketConfig`, which `validate`s with errors naming the field, and a pure `generate()`
    iterator of `MarketCommand { at_micros, action: Submit | Cancel { submit_index } }`.
  - The distributions from plan §6:
    - Poisson arrivals in simulated time (`orders_per_second`; 0 puts every command at one instant).
    - Buy, market-order and cancellation probabilities. A cancel picks a random earlier limit order, never one
      twice.
    - Participants as a count (`P01`…) or a list.
    - Per instrument: an arrival `weight`, limit prices around `mid_ticks` with `width_ticks` and `skew_ticks`
      (buys below the mid, sells above), `uniform` or `normal`, and quantities as uniform whole lots.
  - **Its own RNG (SplitMix64).** It is written out in the module, so a dependency upgrade can never change a
    recorded stream. Probabilities always draw, so changing one does not shift the rest of the stream.
  - **Scenario `market` step.** It registers the market's participants (existing ones are fine), then sends each
    command in order, first setting the virtual clock to its arrival time (start + offset, so no drift builds up).
    Cancels address orders by their submit index, through the IDs returned. The seed defaults to the scenario's.
    Exchange rejections and refused cancels of orders that have meanwhile filled are summarized, not failures; any
    other refusal is a failure, with at most 10 reported. The step's summary (orders, rejections, executions,
    cancels, refusals, final clock) is part of the report.
  - **Event-log fingerprint in every scenario report:** the count and SHA-256 of `/api/events` as JSON lines.
    Equal fingerprints mean byte-identical logs. 3.5's acceptance can use it directly.
  - **The bench workload is now this generator,** with a configuration matching the old one. The stream differs
    from the hand-written one, but the shape is the same (0.89 executions and 3.27 events per order against about
    0.9 and 3.3). Noted in `bench/README.md`.
  - `scenarios/random-market.yaml`: 600 commands on two instruments (one normal, one with lots of 10), with cancels
    and simulated settlement with failures, then a week forward.
  - A README section on random markets.
- **Tests:**
  - `market` unit tests (6):
    - The same seed gives the same stream; another seed gives another.
    - The stream's first three commands are pinned. The first was recomputed independently in Python.
    - The draws follow the configured shares, bounds, lots and skew: every uniform tick is used, about 68 % of a
      normal falls within 1σ, the mean arrival gap is 1/rate, and the gaps' coefficient of variation is about 1.
    - Cancels name earlier limit orders, each once.
    - No rate means one instant; named participants work.
    - Invalid configurations name the field.
  - `tests/scenarios.rs` (+3):
    - The random market passes, and two runs give identical reports and event-log fingerprints. Another seed gives
      a different market that still passes.
    - The clock ends about two minutes in, as 600 commands at 5/s should.
    - The summary's execution count equals the trades and `TradeExecuted` events.
    - A market on an unknown instrument reports 10 failures plus a "further failures" line.
    - Two logs of equal length differing only in their last event get different fingerprints.
  - The scenario suite was repeated five times without failure.
- **Mutation checks**, each made a test fail:
  - generator: seed ignored; normal drawn as uniform; skew sign flipped; no cancellations; evenly spaced arrivals
    with the same draws;
  - runner: clock not moved; a refused cancel counted as a failure; the scenario seed not used as the default; a
    fingerprint over the first event only.
- **Decisions:**
  - **The generator does not react to the exchange.** The stream depends only on the configuration, which is what
    makes a market reproducible from its seed. A cancel can therefore name an order that has meanwhile filled, and
    the exchange refuses it (counted as refused).
  - **Prices move around a fixed mid.** There is no drift or random walk of the mid yet; it can be added as a price
    option later.
  - **No market endpoint of its own.** Markets run as scenario steps, so they come through both the CLI and
    `POST /test/scenarios`. A market against the live service waits for reset (3.4), if it is wanted at all.
- **Deviation:** the plan's example config has `instruments: 100` as a count. Here instruments are listed (each
  needs its registration and distributions), so many instruments mean a long list.

**3.3 — delivery fault policies ✅ (2026-10-15).**
- **Delivered:**
  - `webhooks::faults`: `FaultPolicy` with `missing`, `nulls` and `invalid` (listed JSON paths, or one random leaf
    field), `duplicateProbability`, `delay` and `outOfOrder`, each with a probability. `validate` errors name the
    field. `plan()` turns a policy into a `FaultPlan` for one attempt.
  - **Reproducible decisions.** Each is drawn from SplitMix64 seeded by SHA-256(policy seed, delivery ID, attempt).
    With deterministic IDs the same deliveries get the same faults on every run and across restarts. Every draw is
    always made, so adding one fault leaves the others' decisions unchanged.
  - **Worker:**
    - a hold returns a new `DeliveryOutcome::Held { at }`;
    - a delay sleeps in the request's slot;
    - the damaged body (or the canonical one) is serialized once, signed and sent, and sent twice for a duplicate;
    - the first response decides the outcome;
    - headers stay canonical.
  - **Migration 009:**
    - `webhook_subscriptions.fault_policy` (JSON) holds the policy;
    - `webhook_deliveries.held` marks a delivery as held once, so it is never held again;
    - the new `webhook_attempts` table has one row per request sent (a duplicate adds one) and one per hold, with
      the attempt number, outcome (`SENT`/`HELD`), faults applied, the body when a fault changed it, HTTP status,
      error and time.
  - **A hold uses no attempt.** It sets the delivery back to `PENDING` with `next_attempt_at` = now + `holdMs`, so
    later events are claimed and overtake it. Rows are written in `record_deliveries`, in the same transaction as the
    outcome.
  - **Test control:**
    - `PUT`/`DELETE /test/webhooks/{id}/faults` (through the exchange thread; `404` for an unknown subscription);
    - `GET /test/attempts?subscriptionId=`;
    - `GET /api/webhooks` shows a subscription's policy when it has one.
  - **Scenarios:**
    - a `faults` key on webhook entries;
    - a `set_faults: { url, faults }` step (`null` clears);
    - an `attempts` expectation, which waits like `deliveries`;
    - `all: true` on list expectations: every item matches, and there is at least one. It is used to wait for the
      outbox to drain.
  - A README section on fault injection.
- **Tests:**
  - `faults` unit tests (5):
    - Listed paths are removed, nulled or made invalid, and missing paths are skipped.
    - Decisions are reproducible per delivery and attempt, change with the seed and on a retry, and fire at the
      configured rates.
    - A random field fault removes exactly one leaf.
    - A hold sends nothing and happens once.
    - Adding a fault does not change the others.
    - Invalid policies name the field.
  - `tests/faults.rs` (6), against a real receiver:
    - **Field faults:** the received body is exactly the configured damage, while `/api/events` keeps the canonical
      event. The signature covers the damaged bytes, and `/test/attempts` records the faults and the same body.
    - **Duplicates and delays:** two identical requests as one attempt, at least 300 ms late, with no body stored.
      The delivery is `DELIVERED` after 1 attempt.
    - **Holds:** a held trade is overtaken by a later one, and the hold uses no attempt.
    - **Restarts:** the policy survives a restart, and a held delivery is not held again after one.
    - **Validation:** invalid policies, unknown fields, `outOfOrder` on an ordered subscription, an unknown
      subscription, and test control off are all refused.
    - **Reproducibility:** a scenario with a random market and random faults, run twice, sends byte-identical copies,
      damage and duplicates included.
  - `tests/scenarios.rs` (+1): `all` fails on an empty list and on a partial match.
  - The fault, scenario and webhook suites were repeated five times without failure.
- **Mutation checks**, each made a test fail:
  - the canonical body sent instead of the damaged one;
  - the hold not remembered;
  - a hold counted as an attempt;
  - no duplicate;
  - no delay;
  - the fault generator ignoring the delivery ID;
  - holds allowed on ordered subscriptions;
  - the signature over the canonical body;
  - only faulted attempts recorded;
  - `all` passing on an empty list.
- **Decisions:**
  - **Faults are decided per attempt.** A retry draws anew, as a flaky network would.
  - **Every attempt is recorded,** faults or not, but the body only when a fault changed it. That makes
    `webhook_attempts` the record of what was sent. It costs one more row per attempt in the transaction that
    already records the outcome; the cost on webhook throughput is not yet measured (4.1/4.6).
  - **A duplicate is the same attempt,** with identical bytes and headers. The first response decides the outcome.
  - **A signed subscription signs the damaged bytes.** The consumer then sees a valid signature over a faulty event,
    which tests payload validation rather than signature checks. A forged-signature fault could come later.
  - **A delay sleeps in place.** It holds up the worker's batch, like a slow network, so it is capped at 10 s, well
    inside the claim lease. Holds are the way to reorder.
  - **Holds are refused on ordered subscriptions,** since an ordered subscription by definition never reorders.
- **Deviation:** the plan says "configured under `/test/…` or in a scenario". Both are there, but the policy lives
  on the subscription itself rather than in a separate test-control store. That way it survives restarts and is
  visible in `GET /api/webhooks`.

**3.4 — reset and replay controls ✅ (2026-10-16).**
- **Delivered:**
  - **`POST /test/reset`** (`204`) runs `Exchange::reset` on the exchange thread.
    - `Store::reset` empties every table found in `sqlite_master`, so tables added later are covered too, plus
      `sqlite_sequence`. It does this in one transaction with deferred foreign-key checks.
    - The in-memory state is then as on an empty database: no books, participants or subscriptions, sequences from
      1, and a fresh settlement simulator with the same policy.
    - The virtual clock goes back to its first reading, through a new `VirtualClock::reset`, the one way it can move
      backwards.
  - **Reset epoch:** a counter that each reset bumps. Delivery jobs and results carry it, and `record_deliveries`
    drops results claimed before a reset. Without it, a late result could land on a new delivery with the same
    deterministic ID, and its attempt row would fail the foreign-key check.
  - **`POST /test/webhooks/{id}/redeliver?after=`** upserts a pending delivery, with no attempts and not held, for
    every event after `after` of the types the subscription wants. Events from before the subscription existed are
    included, so this also replays history to a new consumer. It returns `{ queued }` and wakes the worker.
  - **Dead letters:**
    - `GET /test/deliveries` gains `subscriptionId` and `status` filters (`status=DEAD` lists the dead letters).
    - `POST /test/dead-letters/retry` with an optional `{ subscriptionId, deliveryIds }` resets dead deliveries to
      pending with a fresh attempt budget and returns `{ retried }`.
  - **Scenario steps:** `reset` (it also forgets order and webhook references), `register` (instruments,
    participants and webhooks mid-scenario, as in the setup), `redeliver` and `retry_dead_letters`.
  - A README section on reset and redelivery.
- **Tests:** `tests/reset.rs` (5):
  - **Reset:** after a script touching every kind of state (registration, a webhook, a trade, settlement at T+2, an
    external report), a reset empties every table. The APIs show nothing and the clock is back at its start. Running
    the same script again gives a byte-identical `/api/events`, and a restart afterwards keeps it.
  - **Stale results:** a delivery in flight during a reset reaches the consumer, but its result is dropped: only the
    new attempt is recorded, and the new delivery shows 1 attempt.
  - **Redelivery:** it covers events from before the subscription and goes out in order. Repeating it from a
    sequence re-sends only the later events, with fresh attempt counts. A sequence at the end queues nothing. An
    unknown subscription is `404`, and a bad `after` is `400`.
  - **Dead letters:** they are listed per status and subscription and retried per subscription, per ID or all.
    Others stay dead. A bad status is `400`, an unknown subscription `404`, unknown fields `400`, and with test
    control off it is `404`.
  - **Scenarios:** one that resets halfway and repeats its first half ends with the same event-log fingerprint as
    one that ran the first half only. References are forgotten on reset.
  - The reset, fault and webhook suites were repeated five times without failure.
- **Mutation checks**, each made a test fail:
  - stale results kept;
  - the epoch not advanced;
  - the autoincrement counter not reset;
  - the clock not reset;
  - the settlement simulator kept;
  - the books kept;
  - redelivery keeping attempts;
  - redelivery including `after` itself;
  - retry touching more than dead letters;
  - retry ignoring the subscription;
  - scenario references kept after a reset.
- **Decisions:**
  - **A reset clears everything except the configuration.** Subscriptions and their fault policies go too, and the
    clock goes back to its first reading. Metrics counters are not reset.
  - **A reset does not interrupt a request in flight,** so the consumer may still get it. Only its result is
    discarded.
  - **Redelivery is a fresh delivery** (attempts 0, not held). The old attempts stay in `webhook_attempts`, ordered
    by their ID.
  - **No new migration** was needed: the epoch lives in memory, and a restart cannot have claims from before a
    reset, since startup releases all claims.
- **Note:** this time the e2e suite took 96 s (17 s before). The result was unchanged; the extra time was most likely
  the image build.

**3.5 — tests and acceptance ✅ (2026-10-16).**
- **Delivered:**
  - **`tests/milestone3.rs`**, the acceptance in process:
    - **The scenario suite:** every file in `scenarios/` is run twice through the CLI, as separate processes, with
      `--json`. All pass, and the two runs give identical reports, event-log fingerprints included.
    - **Faults:** seven subscriptions on one deterministic service: clean, `missing`, `nulls`, `invalid`,
      duplicate, delay and out-of-order, all fed the same two trades.
      - Each fault is visible at a real receiver: only the price differs for the field faults; the duplicate
        subscription gets each trade twice; delayed copies arrive at least 300 ms after the clean ones; and the
        held first trade arrives after the second.
      - The clean subscription gets the canonical events.
      - `/api/events` is byte-identical to a reference run with no subscriptions at all, so the faults are absent
        from the log.
    - **Reset:** it empties the tables, and the same commands then give the reference log again.
  - **`scenarios/faults-and-reset.yaml`:** a self-contained fault and reset scenario. Its consumer is unreachable,
    and it checks the damaged copies in `/test/attempts` against the intact canonical event, then that a reset
    leaves no events, trades, deliveries or attempts.
  - **`tests/e2e.rs` `milestone_3_scenarios_in_containers`:**
    - The image's CLI runs the suite twice, from a read-only mount with `--network none`.
    - A running container runs each file through `POST /test/scenarios`.
    - Every report equals the local build's, and the container's own state stays empty.
  - **The scenario CLI logs to stderr.** Its stdout carries the reports, so `--json` output stays parseable at any
    `RUST_LOG`. The service still logs to stdout, which the container tests wait on.
  - README: Testing covers Milestone 3; a fault-injection note explains how delays and holds interact.
- **Tests:**
  - The in-process tests above, plus the e2e test.
  - `tests/scenarios.rs` now names the Milestone 1 file instead of taking the alphabetically first one.
  - The acceptance and scenario suites were repeated five times without failure.
- **Mutation checks**, each made an acceptance test fail: random IDs in the sandbox; no delay; no holds; invalid
  values written as null; a reset that keeps events.
- **Finding:** a delay holds up its whole delivery batch, and with it the recording of a hold in the same batch.
  Since a hold counts from its decision, a hold no longer than a concurrent delay has no effect (seen in the
  acceptance test with 400 ms each). This is documented: make `holdMs` longer than any delay. Running delays outside
  the batch could be revisited with the group-commit work in 4.2.
- **Deviation, CI not enabled yet (decision of 2026-10-16):** the repository has no CI. A workflow was drafted but
  left out on request. Until CI is enabled, the suite runs locally through `cargo test` (`tests/milestone3.rs`) and
  the e2e tests. A later workflow should run the step gates, `cargo test`, the scenario suite through the CLI, and
  the e2e tests.

### Milestone 3 status

Steps 3.0–3.5 are done.
- **Acceptance met** (plan: "the same file and seed give byte-identical event logs over two runs. Each fault type is
  visible at the receiver and absent from `/api/events`. Reset gives a clean state"). It is checked in process and in
  containers. CI is not enabled yet, by decision.
- **Open for later:**
  - Enabling CI for the scenario suite and the gates.
  - A price drift (random walk) for random markets.
  - A forged-signature fault.
  - The cost of recording every attempt, to be measured in 4.1 and 4.6.
  - Delays that do not hold up their batch.

## Milestone 4 — performance

**Goal:** measured, explained throughput against 1k–10k orders/s, with durable mode and an explicit non-durable mode.
The baseline says the per-order fsync is the limit (≈4–5k/s on the devcontainer disk; matching runs at 2.9M/s). So
the order below deliberately puts group commit before sharding.

| # | Step | Size | Delivers |
|---|---|---|---|
| 4.1 ✅ | Latency breakdown and an open-loop load generator | M | New histograms for queue wait (enqueue → start) and acknowledgement latency (enqueue → reply). The bench gains a target-rate, open-loop mode that avoids coordinated omission, reporting achieved rate, latency at that rate, and 503 counts. |
| 4.2 ✅ | Group commit | M–L | The writer drains up to N queued commands (or waits up to T µs) and plans them in order on the books. It commits them in one transaction and replies to each after the commit. If the commit fails, all plans are dropped and every caller gets the error; nothing is applied. Ordering and determinism are unchanged. Expected: several times today's durable throughput. |
| 4.3 ✅ | Background checkpointing | S | Turn off automatic WAL checkpointing on the writer *only together with* a background connection that runs `PRAGMA wal_checkpoint(PASSIVE)` when the WAL passes a size threshold. Without that, the WAL grows without bound and throughput halves (1.2). Target: the roughly 10 % of durable time and the p99 now spent in checkpoint commits. The occasional > 10 ms spikes come from the disk (1.2), and this will not remove them. Measure with `bench checkpoint`. |
| 4.4 ✅ | Explicit non-durable modes | S | `persistence.mode: durable \| fast \| memory` (D4).<br>• **`fast`**: WAL with `synchronous=NORMAL`. Every commit still reaches the database file, and fsync happens only at checkpoints. All state survives a process or container restart (books, events, outbox, settlement instructions, simulator cursor, virtual clock), so settlement keeps working across restarts. Only a host or node crash, or power loss, can lose the last commits, and the database is never corrupted. (`synchronous=OFF` was rejected: it can corrupt the database on a host crash.)<br>• **`memory`**: an in-memory SQLite database for pure throughput runs. Nothing survives a restart (orders, trades, pending settlements, undelivered webhooks), so settlement works only while the process runs.<br>`/health` and `/metrics` report the mode, and responses carry a header in non-durable modes. The README documents the trade-offs, including that durability in Kubernetes also needs a persistent volume (`emptyDir` loses everything when the pod is rescheduled, even in `durable` mode). |
| 4.5 ⏭ | Instrument-sharded matching (only if 4.1 shows matching as a bottleneck) | M | **Skipped (D7).** Matching workers per instrument shard in front of the single writer. Measured in 4.1–4.4: matching takes about 0.5 µs of the exchange thread's roughly 46 µs per order; the rest is SQLite writes. Revisit only if a later profile shows matching as the limit. |
| 4.6 | Containerized benchmark and load report | M | There is no single target machine (D4): deployments are mostly Docker Compose or Kubernetes, and their hardware varies. So the benchmark runs as containers: the service image plus a load-generator container, with explicit CPU and memory limits and a named storage backing (volume or storage class). It ships as a compose profile and as a Kubernetes Job manifest. Each report records its environment: limits, storage, measured fsync latency, and node type where known. It compares `durable`, `fast` and `memory`, with and without outbox and webhooks, across instrument counts. Figures against the 1k–10k target are quoted per environment, never as one universal number. Extended by D7 into the sub-steps below; Docker Compose comes first. |
| 4.6a ✅ | Webhook subscriptions declared in config | M | `webhooks.subscriptions`: a list of `{ name, url, event_types, secret \| secret_env \| secret_file, ordered, enabled }`. At startup, and after `/test/reset`, the service reconciles them by `name`: creates the missing ones and updates changed ones. Ones removed from the config are disabled, not deleted, so their history stays. Config-declared subscriptions are marked `source: config` and are read-only through the API; API-created ones work as before. A migration adds `name` (unique) and `source`. |
| 4.6b ✅ | Webhook maintenance API | M | Under `/api/webhooks/{id}`: `GET` with delivery stats (pending, in flight, delivered, dead, oldest pending); `PATCH` (url, eventTypes, ordered, enabled); `DELETE` (pending deliveries are dropped, history kept); `POST …/secret` to rotate the secret, with a grace period during which both signatures are sent; `GET …/deliveries?status=` for deliveries and dead letters with their last error; `POST …/redeliver?after=` and `POST …/dead-letters/retry`. The `/test` equivalents stay as aliases. |
| 4.6c ✅ | Usage guide and Compose setup | M | A `docs/` guide for operators and client developers: Compose quick start, configuration reference, writing a webhook receiver (signature check, idempotency by `eventId`, ordering, retries, dead letters, secret rotation), maintenance and troubleshooting, and benchmarking. A runnable Compose example with a sample receiver and config-declared subscriptions. The README stays the API reference and links to the guide. |
| 4.6d | Containerized benchmark and load report | M | As described for 4.6 above: the bench in a container beside the service, with CPU and memory limits and a named volume, as a Compose profile first and a Kubernetes Job manifest after. The report takes its environment from the container's cgroup limits (added in 4.4), and runs across modes, webhooks on and off, and instrument counts. |

### Milestone 4 progress

**4.1 — latency breakdown and an open-loop load generator ✅ (2026-10-16).**
- **Delivered:**
  - **Two new histograms,** labelled by `command`:
    - `exchange_command_queue_wait_seconds`: enqueue to start on the exchange thread.
    - `exchange_command_ack_seconds`: enqueue until the caller has the answer.
    - Each queued command now carries its enqueue `Instant`. The command name comes from the request itself
      (`Request::name`), so the caller can label the acknowledgement before the exchange thread sees the request.
    - The latency buckets now apply to every `_seconds` histogram, not just `*duration_seconds`.
  - **`bench open-loop`:**
    - For each target rate in `--rates` it runs for `--seconds`. Order `i` is due at `start + i / rate` and is sent
      then, whatever the earlier responses. Latency is measured from the due time, so coordinated omission is
      avoided.
    - Each row reports: the achieved rate, the latency of accepted orders, 503s and other failures, the
      generator's own lag, and the server-side breakdown per order (mean and p99 bucket bound of queue wait,
      exchange-thread time, commit and acknowledgement), taken from `/metrics` before and after the run.
    - New flags: `--queue-capacity` and `--max-in-flight`.
  - **The closed-loop `http` rows** carry the same breakdown. Their service setup is shared with `open-loop`
    (`Service`).
  - **Docs:** README metrics list; `bench/README.md` gains an open-loop section with results in
    `bench/results/2026-10-16-open-loop-*.md`.
- **Results (devcontainer):**
  - **VM disk, fsync about 300 µs:** 2,000/s held at p99 7 ms; saturated at about 3,850/s.
  - **tmpfs:** 15,000/s held at p99 25 ms; at 20,000/s about 15,050/s accepted and 39,010 of 200,000 refused with
    503.
  - **Breakdown:** below capacity the service accounts for under 1 ms of the 1–2 ms p50. At capacity the
    exchange thread still takes about 250 µs per order (commit 230 µs), and the queue wait grows to hundreds of
    milliseconds. The commit is the limit, which supports doing group commit (4.2) before sharding (4.5).
- **Tests:**
  - A dispatcher unit test: a request held 100 ms in the queue records exactly one queue wait of at least 100 ms
    and one acknowledgement, which covers the wait plus the execution.
  - The metrics integration test (`tests/webhooks.rs`) checks that both histograms are exposed with HELP text and
    latency buckets.
  - The dispatcher tests were repeated five times without failure. All gates pass, e2e included.
- **Mutation checks**, each made a test fail:
  - queue wait measured from the start of execution;
  - queue wait recorded without its `command` label;
  - acknowledgement not recorded;
  - acknowledgement shortened, so it no longer covers wait plus execution;
  - latency buckets only for `*duration_seconds` again.
- **Decisions:**
  - **The acknowledgement is measured at the caller,** when the answer arrives, so it includes the hand-back
    from the exchange thread. A caller that gives up (for example when the HTTP client disconnects) records none.
    A command refused with 503 records neither histogram; `exchange_command_queue_rejections_total` counts it.
  - **`open-loop` is not part of `all`,** like `checkpoint`: it runs 10 s per rate.
  - **At `--max-in-flight` the generator waits** rather than dropping orders. The wait counts as latency, so
    results stay honest, and `generator lag` shows it.
- **Deviation:** the generator still runs in the service's process and Tokio runtime, as the `http` rows did.
  Step 4.6 moves it into its own container.
- **Finding:** the VM disk is slower than on 2026-10-14: fsync took 300–500 µs, against 200 µs then. The first run
  on a cold disk also stalled the whole process (p99 452 ms at 500/s, against 4.4 ms on the rerun). Compare figures
  only within one report.

**4.2 — group commit ✅ (2026-10-16).**
- **Delivered:**
  - **`Exchange::begin_group` / `commit_group`.**
    - In a group, each order or cancellation is planned on the books, written, and applied to memory in turn, so the
      next command sees it.
    - Its writes run in a SAVEPOINT inside the group's `BEGIN IMMEDIATE` transaction. `Store::commit` now always
      uses a savepoint; on its own that is one transaction, exactly as before.
    - The group becomes durable at one `COMMIT`. Metrics and the delivery worker's wake-up are deferred until then.
  - **If the `COMMIT` fails:**
    - SQLite rolls the group back.
    - `Exchange::reload` rebuilds the books, both sequences and the settlement simulator from storage.
    - `ExchangeError::GroupCommit` tells every caller in the group that nothing was stored (HTTP 500).
    - If even the reload fails, the exchange thread panics rather than run with memory and storage apart.
  - **A failed statement inside a group** rolls back to that command's savepoint, so only that command fails, as
    without groups.
    - If SQLite instead rolled back the whole transaction (as it can on disk full or I/O errors), the next command
      refuses to write, so it does not commit on its own. The group's `COMMIT` then fails and reloads.
  - **The dispatcher (`GroupCommit`):**
    - After taking an order or a cancellation, the thread keeps taking queued orders and cancellations, up to
      `max_commands`. While the queue is empty it waits until `max_wait` after the group opened.
    - Any other request ends the group, then runs: a snapshot, a registration, a delivery claim.
    - Answers are held until the commit. A failed commit answers every caller with the error.
    - `max_commands: 1` keeps the old path, with no group at all.
  - **Config:** `exchange.group_commit: { max_commands: 256, max_wait_us: 0 }`, so it is on by default.
  - **Metrics:**
    - `exchange_commit_duration_seconds` is now per commit group (the `COMMIT`).
    - New: `exchange_group_commit_commands`, the commands per group.
    - Per command, `exchange_command_duration_seconds` covers planning and writing, but not the shared commit.
  - **Bench:**
    - `--group-commit N` and `--group-wait-us N`.
    - Grouped durable rows (the `Exchange` group API, groups of N).
    - The breakdown shows the commits and the average group size.
  - **Docs:** README (config, model, metrics); `bench/README.md` gains a group-commit section; results are in
    `bench/results/2026-10-16-group-commit-*.md`.
- **Results (devcontainer):**
  - **VM disk (fsync 208–266 µs):**
    - The open loop holds 12,000 orders/s at p99 11 ms and saturates at about 15,600/s. With group commit off, the
      same day saturated at 3,725/s.
    - HTTP with 32 clients: 13,060/s (4,850/s on 2026-10-14). With a webhook consumer: 9,650/s.
    - `Exchange` alone in groups of 256: 20,700/s, against 2,200–2,800/s.
  - **Groups follow the load:** 3.5 orders at 2,000/s, 19 at 12,000/s, and 92 at saturation. Latency at low load is
    unchanged.
  - **tmpfs:** saturation at about 19,000/s. The exchange thread then spends about 46 µs per order on planning and
    SQL writes, and the commit about 4 µs.
  - **Against the plan's expectation** ("several times today's durable throughput"): met, 4–9×, depending on the row.
- **Tests:**
  - **`tests/recovery.rs` (3 new):**
    - A group is invisible to another connection until its commit, and each command sees the one before it (a trade
      against an order in the same group, then cancelling it). There are no event-sequence gaps, and a restart
      rebuilds the same book.
    - A failed group `COMMIT`, forced through a deferred foreign-key violation that a temp trigger plants, changes
      neither memory nor storage. This is with the settlement simulator on. A retry gets the same sequences, and the
      trade is taken into settlement exactly once.
    - A failed write inside a group fails only that command. It consumes no sequence, and the others commit.
  - **Dispatcher unit tests (3 new), with commands queued before the thread starts:**
    - 330 orders and cancellations give identical answers and a byte-identical event log with grouping off and in
      groups of 64. A commit hook counts 6 commits against one per stored command.
    - With a commit hook that delays each commit by 30 ms, every caller finds its order stored when it hears back.
    - A failing group answers both of its callers with `GroupCommit`. A snapshot queued behind them ended the group
      and sees an empty book, and the next order gets sequence 1.
  - The metrics integration test checks `exchange_group_commit_commands`.
  - The existing suites (reproducibility, scenarios, faults, reset, e2e) pass with group commit on by default.
  - The dispatcher, recovery, reproducibility, Milestone 3, webhook and reset suites were repeated five times
    without failure.
- **Mutation checks**, each made a test fail:
  - answering before the commit;
  - a failed group answering with each command's own result;
  - a snapshot run inside the group;
  - `max_commands` ignored;
  - no reload after a failed commit;
  - a reload that keeps the last sequence;
  - a reload that keeps the settlement simulator;
  - `Store::commit` opening a transaction instead of a savepoint.

  A no-op control mutation passed.
- **Decisions:**
  - **Memory runs ahead of storage inside a group.** It is never observable: answers are held, and every request
    that reads or changes other state ends the group first. A failed commit reloads memory from storage, rather than
    undoing book changes, which could not restore FIFO positions. A reload is rare and costs a book rebuild.
  - **Only orders and cancellations are grouped.** They are the hot path; everything else keeps its own transaction.
  - **`max_wait_us` defaults to 0.** A group takes what is already queued and never waits, so latency at low load does
    not change. A wait would only help when commands arrive just after a commit, and it adds that wait to every
    group's first order.
  - **Default `max_commands` is 256.** At saturation groups reached 92 on the VM disk and about 253 on tmpfs, close
    to the cap. A larger cap mainly lengthens the latency of the orders at the front of a group.
- **Finding for 4.5 (sharded matching):** with the fsync amortized, the exchange thread's limit is about 46 µs of
  work per order, mostly SQLite statements (order, executions, about 3.3 events with JSON payloads, outbox rows).
  Matching is about 0.5 µs. Sharding matching would not raise throughput; cheaper writes would. 4.5 stays
  measure-first, and the measurement now argues against it.

**4.3 — background checkpointing ✅ (2026-10-16).**
- **Delivered:**
  - **`persistence/checkpoint.rs`:**
    - The writer registers a WAL hook that only records the WAL size (in a thread-local, since rusqlite's hook is a
      plain `fn`). Registering it turns off SQLite's automatic checkpoint on the writer.
    - A `checkpoint` thread with its own connection runs `PRAGMA wal_checkpoint(PASSIVE)` when asked. Requests made
      during a run coalesce into one more.
  - **`Store::checkpoint_in_background(busy_timeout, pages)` and `Store::request_checkpoint_if_due()`.** The exchange
    thread calls the latter after every request or commit group.
    - It asks for a background checkpoint each time the WAL has grown by `pages`.
    - At 4× `pages` the writer checkpoints itself, once a background checkpoint on the current WAL has left at most
      `pages / 4` to copy, or regardless at 8×. A generation counter makes the writer ignore background results from
      before a WAL restart.
    - Dropping the store stops the thread after its current checkpoint. The writer closes first, so the checkpointer's
      connection, the last one, removes the WAL.
  - **Config:** `database.checkpoint: background | inline` (default `background`) and `database.checkpoint_pages`
    (default 1000). A database without a file keeps the automatic checkpoint.
  - **Metrics:** `exchange_wal_checkpoints_total{by,outcome}`, `exchange_wal_checkpoint_duration_seconds{by}` and
    `exchange_wal_frames`.
  - **Bench:** `--checkpoint background|inline`. `bench checkpoint` gains the background row, with counts of
    background and writer checkpoints, their duration and the WAL size.
  - **Docs:** README (config, model, metrics); a `bench/README.md` section; results in
    `bench/results/2026-10-16-background-checkpoint-vm-disk.md` and
    `bench/results/2026-10-16-checkpoint-*-open-loop-vm-disk.md`.
- **Results (VM disk, fsync about 200 µs):**
  - **Per-order commits** (`bench checkpoint`, 50k orders, three runs):
    - Background: p99 0.45–0.51 ms against 1.38–1.51 ms inline, about 3× lower.
    - p50 rises by 20–25 µs, throughput falls 6–8 %, and p99.9 goes from 2.1–2.2 to 2.7–2.9 ms.
    - The WAL stays at 16 MiB, against 4 MiB inline.
  - **The service with group commit (open loop):**
    - 12,000/s: p99 8.0–9.3 ms against 11.6–14.0 ms inline.
    - 16,000/s: p50 about 4.1 ms against 6.8–9.5 ms, and p99 17–20 ms against 22–70 ms.
  - Spikes above 10 ms remain, from the disk, as 1.2 predicted.
- **Tests:**
  - **`tests/checkpoint.rs` (4):**
    - With background checkpoints from 100 pages, 400 orders leave the WAL under 2.5 MiB, checkpoints complete, and
      a restart sees every order and execution.
    - With a threshold that is never reached, the WAL grows past 8 MiB, so the writer does not checkpoint by itself.
    - Inline mode stays under 6 MiB.
    - Through the service, the dispatcher's requests keep the WAL under 2.5 MiB.
    - The bounds sit between measured sizes: 0.5–1.2 MB background, 4.2 MB inline, 19 MB with no checkpoint.
  - **Unit tests (3):**
    - With the background thread stopped, the writer still bounds the WAL at its cap.
    - 2000 writes cause at most 100 background checkpoints (917 without the throttle).
    - The writer's own checkpoint triggers when little is left to copy, never on a result from an earlier WAL, and
      always at the cap.
  - All suites pass with background checkpointing on by default. The checkpoint, recovery, reproducibility,
    Milestone 3, webhook, reset and library suites were repeated five times without failure, and the checkpoint
    suite 40 more times after the fix below.
- **Mutation checks**, each made a test fail:
  - the hook not registered (the writer auto-checkpoints);
  - requests ignored;
  - `complete` reported as `partial`;
  - the dispatcher never requesting;
  - the service ignoring `background`;
  - no throttle;
  - no writer checkpoint;
  - the writer only at the cap;
  - no cap;
  - the generation ignored;
  - a lenient remainder.
- **Found and fixed along the way:**
  - **The WAL rarely restarts by itself under load.** A restart needs a checkpoint to have copied every frame before
    the next commit. Under constant commits a background checkpoint loses that race, and the first version's
    checkpoint test failed once in 55 runs with a 3.3 MB WAL. Hence the writer's own checkpoint.
  - **Asking after every commit past the threshold** kept the background thread checkpointing nonstop: 36,500
    checkpoints per 50k orders, with p50 up about 40 %. Asking once per threshold of growth brought that down to
    about 660.
- **Decisions:**
  - **`background` is the default,** since the service runs with group commit, where it clearly wins. Per-order
    commits trade 6–8 % throughput and p99.9 for a 3× lower p99; `inline` remains for that case.
  - **The writer's own checkpoint is the price of a bounded WAL.** It runs about once per 4000 pages, and since the
    background has already copied most frames, it copies little. Its fsync of the database file is what remains in
    p99.9. A `RESTART` or `TRUNCATE` checkpoint from the background connection would block the writer anyway.
  - **WAL size:** about 16 MiB with the defaults, against 4 MiB inline. The plan's concern was unbounded growth
    (1.2: 2.2 GiB per 50k orders with checkpoints off). It is bounded, and the cap is twice that size.

**4.4 — explicit non-durable modes ✅ (2026-10-16).**
- **Delivered:**
  - **`database.mode: durable | fast | memory`** (`persistence::PersistenceMode`, default `durable`), opened by
    `persistence::open_mode`:
    - `durable`: WAL, with `synchronous=FULL` now set explicitly rather than inherited from SQLite's default.
    - `fast`: WAL with `synchronous=NORMAL`.
    - `memory`: SQLite's `memdb` VFS under a fresh name per start (`persistence::memory_location`), with
      `synchronous=OFF`. The writer, the API reader and test helpers share it, and it disappears with the last
      connection. Background checkpointing is skipped.
  - **`database.memory_max_mib`** (default 4096) replaces `memdb`'s 1 GiB cap through
    `sqlite3_file_control(SQLITE_FCNTL_SIZE_LIMIT)`. This is the crate's first `unsafe` block (see Decisions).
  - **Reporting:**
    - `GET /health` includes `persistence`.
    - `/metrics` has `exchange_persistence_mode{mode}`, 1 for the active mode and 0 for the others.
    - In `fast` and `memory` mode every response, test-control and 404s included, carries
      `Exchange-Persistence: <mode>`.
    - A warning is logged at startup in non-durable modes.
  - **`App::database_location()`:** the file path, or the in-memory URI, for tools and tests that read the database
    directly.
  - **Bench:**
    - `--persistence durable|fast|memory`, named in the report header.
    - Non-durable rows are prefixed with their mode.
    - The per-order rows report the database size.
  - **Docs:** a README section on persistence modes (trade-offs, RAM sizing, and Kubernetes `emptyDir` and Docker
    volumes); a `bench/README.md` section; results in `bench/results/2026-10-16-persistence-*.md`.
- **Results (VM disk):**
  - **`Exchange`, one commit per order:** durable 2,380/s, fast 7,210/s, memory 26,400/s.
  - **Groups of 256:** 22,900, 23,500 and 34,500/s.
  - **HTTP, 32 clients:** 13,950, 16,770 and 22,380/s.
  - **Open-loop saturation:** about 16,400, 18,600 and 25,000/s.
  - **Database size:** 2.6 KiB per order (3.7 KiB with an outbox subscriber to every event type).
- **Tests:**
  - **`tests/persistence_modes.rs` (5):**
    - Each mode opens with its promised journal and sync settings.
    - The in-memory database is shared with a read-only reader, gone after the last connection, separate per
      location, and writes no files.
    - The size cap holds at 4 MiB, and a larger configured cap replaces SQLite's default.
    - Durable responses carry no header.
    - `fast` mode reports itself in `/health` and in a header on every kind of response. Trades, the book and the
      event log are identical after a restart.
    - `memory` mode trades and settles at T+2 under the virtual clock while running, writes no file, and is empty
      after a restart.
  - **`tests/persistence_metrics.rs` (1),** in its own binary because the gauge is process-wide: the gauge is right
    in each mode.
  - The existing `/health` test expects `persistence: durable`.
  - The two new suites were repeated five times without failure.
- **Mutation checks**, each made a test fail:
  - `fast` keeping `FULL`;
  - no memory cap;
  - one shared memory name;
  - no header;
  - a header in durable mode too;
  - the gauge set before the recorder;
  - `/health` always durable;
  - `memory` mode using the file path.
- **Found and fixed:** the mode gauge was set before `App::start` installed the metrics recorder, so the first
  service in a process lost it. The recorder is now installed first. The isolated gauge test caught this, and its
  mutation check confirms it.
- **Decisions:**
  - **The key is `database.mode`, not the plan's `persistence.mode` (deviation).** It sits beside `database.path`
    and the checkpoint settings it governs.
  - **`memory` uses SQLite's `memdb` VFS, not `:memory:`.** `:memory:` gives each connection its own database, and
    the service has three connections. `memdb` has no WAL, so reads and the writer take turns, which is documented.
  - **`unsafe` for the size limit.** rusqlite exposes no safe call for `SQLITE_FCNTL_SIZE_LIMIT` (its own code has
    it as a TODO). The alternative, a compile-time `SQLITE_MEMDB_DEFAULT_MAXSIZE` through `LIBSQLITE3_FLAGS`, would
    depend silently on the build environment. The block is a few lines, has a `SAFETY` comment, and runs once per
    start.
  - **The header is `Exchange-Persistence`.** It is on every response, so a client sees it whichever endpoint it
    uses.
- **Finding, memory limits:** one `memory` run at 30,000/s collapsed (2,170/s, p99 87 s). The devcontainer is
  limited to **8 GiB** (`docker stats` showed 98 %), about 4 GiB of it held at rest by rust-analyzer, the VS Code
  server and dockerd. `/proc/meminfo` shows the VM's 15.6 GiB instead, so the bench header understated the pressure.
  The header now also reports the cgroup memory and CPU limits, which 4.6 needs anyway. Reruns with rust-analyzer
  idle saturated normally.
- **Finding:** with group commit, `fast` gains little over `durable` at the service level (about 15 % at
  saturation). `memory` is what lifts the ceiling, to about 25k/s. The next limit is the exchange thread's
  per-order work and the in-process HTTP stack (4.2, 4.6).

**4.5 — skipped (D7, 2026-10-16).** 4.1–4.4 measured matching at about 0.5 µs of the exchange thread's roughly 46 µs
per order. Sharding it would not raise throughput.

**4.6a — webhook subscriptions declared in config ✅ (2026-10-16).**
- **Delivered:**
  - **Config:** `webhooks.subscriptions`, a list of `{ name, url, event_types, secret | secret_env | secret_file,
    ordered, enabled, paused }` (`config::SubscriptionConfig`). Unknown keys are refused.
    `SubscriptionConfig::resolve` reads the secret from the value, an environment variable or a file (whitespace
    trimmed). Setting more than one source is an error.
  - **`Exchange::reconcile_webhooks`** runs at recovery and after a reset, by name:
    - It creates missing subscriptions and updates changed ones in place (same ID, pending deliveries kept, new URL
      used from the next claim).
    - It disables configuration-owned subscriptions that are no longer declared, keeping their history.
    - It leaves API subscriptions alone, and fails if a declared name belongs to one.
    - `webhooks::validate_declared` checks names (1–64 of `[A-Za-z0-9._-]`, unique). Every entry goes through the
      same validation as `POST /api/webhooks`, and errors name the entry. An invalid configuration stops startup.
  - **Migration 010:** `name` (unique where set), `source` (`api` | `config`) and `paused`.
  - **Paused versus disabled:**
    - A paused subscription still gets a delivery for each matching event, but the claim query skips it
      (`s.paused = 0`).
    - A disabled one gets none.
    - The claim query now also skips disabled subscriptions (`s.enabled = 1`). Until now nothing could disable a
      subscription, so their pending deliveries would have been sent.
  - **API:** subscriptions show `paused` and `source`, and `name` when declared.
  - **Scenarios:** the sandbox clears `webhooks.subscriptions`, so sandbox events never reach real consumers.
  - **Docs:** a README section "Declared subscriptions" and a commented example in `config/default.yaml`.
- **Tests:**
  - **`tests/webhook_config.rs` (4):**
    - A declared subscription is created with `source: config`, signed with a `secret_file` secret (trailing newline
      ignored) and delivered.
    - A paused subscription holds its two deliveries, and a disabled one records none.
    - **A restart with a changed configuration:**
      - It updates `trades` in place (same ID, new URL and event types).
      - It disables the removed `orders`.
      - It unpauses `later`, whose held deliveries then reach its new URL.
      - It creates `fresh` and leaves the API subscription byte-identical.
    - A reset removes API subscriptions and brings declared ones back.
    - Seven invalid declarations each stop startup with a message naming the problem.
  - **Unit tests:** the YAML overlay parses, and a typo is refused; secrets resolve from a value, a variable or a
    file, with a clear error for a missing file; the scenario sandbox has no declared subscriptions.
  - The new and the webhook, reset and scenario suites were repeated five times without failure. All gates pass,
    e2e included.
- **Mutation checks**, each made a test fail:
  - paused deliveries sent;
  - no reconcile after a reset;
  - removed subscriptions left enabled;
  - updates not stored;
  - the secret file not trimmed;
  - duplicate names allowed;
  - the sandbox inheriting subscriptions;
  - several secret sources accepted.
- **Decisions:**
  - **`paused` is new and separate from `enabled`.** The user asked for webhook clients that are easy to maintain:
    pausing a consumer for maintenance must not lose events, while turning one off (or removing it from the
    configuration) must not let a backlog grow without limit. So `paused` holds deliveries, and `enabled: false`
    records none.
  - **Removed means disabled, not deleted.** History, attempts and dead letters stay inspectable (4.6b). Declaring
    the name again re-enables the same subscription.
  - **Declared subscriptions are changed only through the configuration file and a restart.** Hot reload was left
    out; under Compose, a restart is one command.
  - **Lists cannot be set through `EXCHANGE__…` environment variables** (a limit of the `config` crate), so the
    documented route is a mounted YAML file.

**4.6b — webhook maintenance API ✅ (2026-10-16).**
- **Delivered** (`api/webhooks.rs`, which also takes over registration and listing from `api/mod.rs`):
  - **`GET /api/webhooks/{id}`:** the subscription with `deliveries: { pending, inFlight, delivered, dead,
    oldestUnfinished }` (`Store::delivery_stats`).
  - **`PATCH /api/webhooks/{id}`:** `url`, `eventTypes`, `ordered`, `enabled`, `paused` (`Exchange::update_webhook`),
    validated as for `POST`. Unpausing wakes the worker.
  - **`DELETE /api/webhooks/{id}`:** a soft delete (`deleted` column). The subscription is hidden from the API (unless
    `?includeDeleted=true`) and treated as unknown by every operation. `wants()` and the claim query skip it, so its
    pending deliveries and retries stop. Rows stay because deliveries reference them, and deterministic subscription
    IDs count every subscription ever created.
  - **`POST /api/webhooks/{id}/secret` `{ secret, graceSeconds }`** (default 3600, at most a week):
    - The previous secret is kept with an expiry (`previous_secret`, `previous_secret_until`).
    - The claim query returns it only while it is valid.
    - The worker then sends `X-Signature: sha256=<new>, sha256=<previous>`.
  - **Config-driven secret changes** get the same grace (`webhooks.secret_grace_seconds`, default 3600). A restart
    with an unchanged secret keeps the running grace period rather than starting a new one.
  - **`GET /api/webhooks/{id}/deliveries?status=&after=&limit=`** (paged, at most 1000), with `nextAttemptAt` and
    `deliveredAt`.
  - **`POST /api/webhooks/{id}/dead-letters/retry`** and **`POST /api/webhooks/{id}/redeliver?after=`**. The `/test`
    routes share the handlers and views.
  - **Configuration-owned subscriptions:** only `paused` can be changed. Anything else, a delete or a rotation gets
    `409 managed_by_configuration`, with a message saying to edit the file. The API pause lasts until a restart
    reapplies the file.
  - **Migration 011:** `previous_secret`, `previous_secret_until`, `deleted`.
  - **Docs:** README sections "Maintaining a subscription" and rotation, an updated Python verification example
    (accepts any listed signature), and the new config key.
- **Tests:** `tests/webhook_maintenance.rs` (4):
  - **Dead letters:** two deliveries go dead after five attempts. The stats and `?status=DEAD` show them with the
    error, and paging by `after` and `limit` works. One is retried by ID and the rest all at once, and a redelivery
    through the regular API works. Bad status, limit or query keys are `400`; unknown IDs are `404`.
  - **One subscription changed step by step:**
    - It is moved, and the failing delivery goes to the new URL.
    - It is paused: two deliveries are held, then sent in order.
    - It is narrowed to other event types, then disabled and re-enabled.
    - Invalid changes are refused and change nothing.
    - It is deleted while a delivery is mid-retry. That retry never goes out, the subscription is hidden, every
      operation on it is `404`, and its history is kept.
  - **Rotation:**
    - During the grace period both signatures are sent, the new one first.
    - With `graceSeconds: 0` only the new one is sent.
    - A 1-second grace expires.
    - An unsigned subscription becomes signed.
    - Invalid requests are refused.
  - **Declared subscriptions:**
    - URL, enable, delete and rotate requests get `409` naming the subscription.
    - An API pause holds deliveries until a restart reapplies the configuration.
    - A secret changed in the configuration signs with both secrets, and a second restart keeps the same grace
      deadline.
  - The maintenance, config, webhook and reset suites were repeated five times without failure. All gates pass, e2e
    included.
- **Mutation checks**, each made a test fail:
  - config subscriptions editable;
  - a config pause refused;
  - the previous secret never sent;
  - a grace period that never ends;
  - retries of a deleted subscription sent;
  - the grace period restarted on every restart;
  - deleted subscriptions listed;
  - only the new signature sent.

  Not caught, as expected: unpausing without waking the worker. The poll interval delivers anyway, so it only adds
  latency.
- **Decisions:**
  - **Rotation sends both signatures in one header** (`sha256=<new>, sha256=<previous>`), the pattern Stripe uses,
    rather than a second header. Outside a grace period the header is unchanged, so existing receivers are
    unaffected. Receivers that want to support rotation check every value; the README example does.
  - **The service does not generate secrets.** The crate has no cryptographic RNG (only `fastrand`), and the
    consumer must know the secret to verify it anyway. The client supplies it.
  - **Delete is soft.** A hard delete would have to remove deliveries and attempts, losing history, and would break
    the deterministic subscription ordinal.
  - **An API pause on a declared subscription is temporary by design.** It covers incidents without editing files;
    the file stays the source of truth.

**4.6c — usage guide and Compose setup ✅ (2026-10-16).**
- **Delivered:**
  - **`docs/`, the usage guide** (the README stays the API reference and now links to it):
    - `README.md`: an index.
    - `getting-started.md`: the Compose example step by step (trade, watch deliveries, watch a retry), then adding the
      simulator to your own Compose project, including where a consumer's URL points (same network, another project,
      the host).
    - `configuration.md`:
      - how settings are layered, including that the image's environment variables beat the file;
      - persistence modes;
      - webhook settings, with a table of how long a consumer may be down for each `max_attempts`;
      - settlement;
      - four recipes.
    - `webhook-receivers.md`:
      - the delivery contract and five rules for a correct receiver;
      - verification in Python, Java (with a Spring Boot sketch) and Node.js;
      - secret rotation for both kinds of subscription;
      - catching up and replay;
      - testing with fault injection.
    - `operations.md`:
      - declared versus API-created subscriptions, pausing, consumer lag, dead letters and replay;
      - monitoring, with the series worth an alert;
      - a troubleshooting table;
      - backups, upgrades and reset.
    - `benchmarking.md`: how to measure, a summary of the figures, and the memory-limit caveat (extended in 4.6d).
  - **`examples/compose`:**
    - `compose.yaml`: the exchange built from the workspace and a `python:3.13-slim` receiver, one shared Docker
      secret, a volume, health checks, and `EXCHANGE_PORT`, `RECEIVER_PORT` and `EXCHANGE_IMAGE` overrides.
    - `exchange.yaml`: declares `settlement` (ordered `TradeExecuted`) and `orders` (the order lifecycle), both
      signed through `secret_file`.
    - `receiver.py` (standard library only): it verifies signatures, deduplicates by `eventId`, logs one line per
      event, and lists what it received at `/received`. It can be switched to fail with `/control?status=`.
  - **`examples/receivers`:** `verify.py`, `Verify.java` and `verify.mjs`. Each holds the verification function plus
    a self-check against the signature already pinned in `signing.rs`: a valid signature, a rotation's second value,
    a changed body, another secret, and an old timestamp.
- **Tests:**
  - **`tests/e2e.rs`, the Compose example:** `the_compose_example_delivers_verified_webhooks` runs it under its own
    project name and ports:
    - the two declared subscriptions come up signed;
    - a trade's five events arrive, all verified;
    - with the receiver failing, the delivery is retried, and once accepted it is not taken for a duplicate;
    - after a container restart the subscriptions are unchanged and deliveries continue;
    - `down -v` cleans up.
  - **`tests/e2e.rs`, the snippets:** `the_signature_snippets_verify_in_their_runtimes` runs the three files in
    `python:3.13-slim`, `node:24-slim` and `eclipse-temurin:21-jdk` with no network.
  - **`config::tests::documented_configuration_examples_parse`:** every YAML configuration block in the README, the
    guide and the example parses as an overlay, with known event types and http URLs (7 blocks).
  - All relative links and anchors in the README, the guide and the example READMEs were checked with a script. The
    two new e2e tests passed three runs in total and left no containers or volumes behind.
- **Mutation checks**, each made a test fail:
  - the receiver marking retries as duplicates (see Found);
  - a documented example with an unknown event type;
  - a documented example with an invalid mode.
- **Found and fixed:** the first version of the sample receiver remembered an `eventId` on arrival, even when it
  answered with an error. A retry then counted as a duplicate, and a consumer built the same way would have dropped
  the retried event. It now records an event only when it acknowledges it. The guide states this as part of rule 2.
- **Decisions:**
  - **The demo secret is committed** (`examples/compose/secrets/webhook-secret.txt`), marked as a demo value in the
    example's README and the compose file. That way `docker compose up` works without setup.
  - **The receiver uses only Python's standard library** in `python:3.13-slim`, so nothing extra is built.
  - **Verification code is maintained as runnable files.** The guide quotes them, and the e2e suite runs them, so the
    documented code is tested code.
- **Deviation:** none from the 4.6c entry. The Kubernetes Job manifest remains part of 4.6d.

## Milestone 5 — back-office counterparties (draft, 2026-10-17)

**Context:** the exchange simulator backs a trading demo app. The app is a showcase for an internal CQRS and
event-sourcing framework: it models a trading account domain with event sourcing. The demo is front office today
(place orders, see fills, watch settlement). Back-office features will follow: deposits and withdrawals, settlement,
reconciliation.

**Principle (D8):** the simulators play only the outside parties: exchange, clearinghouse, payment gateway. Client
cash balances, positions, buying power, and the reconciliation of the firm's books belong to the demo's own
event-sourced domain; that is what the showcase demonstrates. So no simulator keeps a positions or cash ledger.
Clearing obligations are computed from the day's trades, not from stored balances.

**Goal:**
- settlement that completes within a short demo;
- realistic settlement cycles (T+1 by default, per market where it differs);
- end-of-day clearing statements to reconcile against;
- a payment gateway for deposits and withdrawals, with the same character as the exchange: an asynchronous API,
  signed webhooks, seeded outcomes and faults, the virtual clock.

| # | Step | Size | Delivers |
|---|---|---|---|
| 5.1 | Settlement cycle: T+1 by default, per market where it differs | S | `settlement.settlement_days` defaults to 1. T+1 is the cycle in the US, Canada and Mexico since May 2024, and the EU, UK and Switzerland move to it on 2027-10-11. A per-instrument override (`settlementDays` on the instrument, or a per-MIC table in config) lets a market keep T+2, e.g. XCSE until 2027-10-11. Tests and docs that assume T+2 by default are updated. |
| 5.2 | Accelerated virtual clock for short demos | M | `clock.speed`: simulated seconds per real second while the virtual clock runs (default 1; 1440 makes a day pass in a minute). Everything on domain time follows: order and event timestamps, T+N business days and weekends, and end-of-day cutoffs (5.3). Webhook retries, leases and timeouts stay on real time. With `clock.mode: virtual`, `running: true` and `speed: 1440`, a T+1 trade settles about a minute after it executes, with no clock calls. Speed is also settable at runtime (D11). The guide gets a "demo setup" recipe. The demo app must take dates from event timestamps, not its own clock. |
| 5.3 | End-of-day clearing statements | L | At a configurable cutoff on the domain clock (e.g. 17:30 in the market's time zone, business days only), one statement per participant: the day's cleared trades, and their net obligations per instrument and settlement date (securities and cash, computed from the trades). Delivered as a webhook event (`ClearingStatementIssued`) and by `GET /api/clearing/statements?date=&participant=` (JSON, maybe CSV). Settlement events reference the statement and obligation they settle. **Reconciliation breaks** are opt-in and seeded, in the style of the webhook faults: a trade left out, a quantity or price changed, a trade that does not exist, or a statement issued late. The canonical trades never change. The granularity depends on D9. |
| 5.4 | Payment gateway simulator (5.4a: extract the shared crate, D10; 5.4b: the gateway) | L | A new workspace member, not a mode of the exchange. **API:** initiate a deposit or withdrawal for an account, with an idempotency key, amount and currency. **Webhooks:** signed `PaymentPending`, then `PaymentCompleted`, `PaymentFailed`, or later `PaymentReturned` (a reversal after completion). **Outcomes:** seeded probabilities and delays on the domain clock. **Statements:** an end-of-day bank statement for reconciliation. It reuses the exchange simulator's outbox, webhook delivery and maintenance, fault injection, scenarios, virtual clock and persistence modes. Where to share that code is D10. |
| 5.5 | Tests, acceptance and guide | M | A demo-shaped acceptance on an accelerated clock: deposit, trade, T+1 settlement, statement, reconciliation inputs, a withdrawal, with and without breaks. The guide gets a back-office chapter: how the demo's domain consumes trades, settlements, statements and payments, and what each break looks like. |

**Order within the milestone:** 5.1 and 5.2 first. They help the front-office demo now (short demos that settle) and
are small. Then 5.3 and 5.4 when back-office work starts, in the order the demo needs them. 5.5 runs alongside.

### Milestone 5 progress

**5.1 — settlement cycle: T+1 by default, per market where it differs ✅ done (2026-10-17)**
- **Delivered:**
  - `settlement.settlement_days` defaults to 1 (was 2), in `config/default.yaml` and in `SettlementPolicy::default`.
  - `settlement.market_settlement_days`: a table by MIC (D12), e.g. `{ XCSE: 2 }`, or
    `EXCHANGE__SETTLEMENT__MARKET_SETTLEMENT_DAYS__XCSE=2`. Keys are uppercased when the policy is built, because
    environment variables arrive lowercased. Each key must be a valid MIC and each cycle at most 30 days; startup
    refuses anything else.
  - The cycle is chosen at intake from the instrument's `mic` in the `TradeExecuted` snapshot, so it is a function of
    the event log (reproducible, unaffected by later instrument changes). `SettlementPending.settlementDays` reports
    the cycle actually applied.
  - Scenarios can set `settlement.market_settlement_days` too (it replaces the service's table).
  - README (keys table, Settlement section with the T+1 dates), `docs/configuration.md` (per-market example; the
    simulated-settlement recipe no longer pins T+2), `config/default.yaml` comments.
- **Tests:**
  - `the_cycle_is_t_plus_1_unless_the_market_has_its_own` and MIC/limit validation (unit).
  - `a_market_with_its_own_cycle_keeps_it` (machine): XCSE at T+2, another MIC and no MIC at T+1.
  - `config::tests::market_settlement_cycles_come_from_the_file_and_the_environment`: file and environment layers
    combine, and the lowercased environment key matches.
  - `a_trade_settles_on_t_plus_1_by_default` and `a_trade_on_a_t_plus_2_market_settles_when_the_clock_gets_there`
    (service, the latter with a lowercase key).
  - Updated for T+1: the machine tests (dates one day earlier; the weekend case now trades on a Friday), the weekend
    and correction flow tests, the Milestone 2 e2e (advance one day), and comments. The `settlement-t-plus-2`
    scenario now demonstrates the per-market table (`mic: XCSE`, `market_settlement_days: { XCSE: 2 }`) and keeps its
    dates.
- **Mutation checks**, each made a test fail: intake ignoring the table; keys not uppercased; the MIC read from the
  wrong place in the payload.
- **Decisions:** D9, D11 and D12 settled (see Decisions). The shipped table is empty: XCSE is on T+2 in reality until
  2027-10-11, but the plan's default is T+1 everywhere, and the configuration comment shows how to keep T+2.
- **Deviation:** none. The scenario `settlement` section gained `market_settlement_days`, so scenarios can cover the
  new key like every other policy key.

**5.2 — accelerated virtual clock for short demos ✅ done (2026-10-17)**
- **Delivered:**
  - `clock.speed`: simulated seconds per real second while the virtual clock runs, default 1, more than 0 and at
    most 1 000 000. `VirtualClock` keeps the speed in its state; a speed change re-anchors at the current reading,
    so time already passed is kept, and a frozen clock stays frozen. Speed 1 keeps the exact real-time arithmetic.
  - Startup refuses an out-of-range speed, and any speed other than 1 with `clock.mode: system`.
  - Runtime control through test control only (D11): `POST /test/clock/speed { "speed": 1440 }`, `400
    invalid_clock_speed` out of range, `409 clock_not_virtual` on the system clock. `GET /test/clock` and every clock
    response report `speed`. A reset goes back to the configured speed.
  - Scenario sandboxes run at speed 1, whatever the service's configuration (their clock is frozen anyway).
  - README (keys table, test-control table, a Speed bullet, restart and reset behaviour), `config/default.yaml`, and a
    "Short demo" recipe in `docs/configuration.md`: `virtual`, `running: true`, `speed: 1440`, simulated settlement;
    the demo app must take dates from event timestamps, not its own clock.
  - Nothing else needed to change: order and event stamps, T+N and weekends already come from the exchange clock,
    and the settlement tick (real time) fires whatever became due, stamped with its scheduled instant. Webhook
    retries, leases and timeouts were already on real time.
- **Tests:**
  - `a_fast_clock_moves_speed_times_real_time_and_keeps_its_reading_on_a_change` (unit): bounds on the reading
    against real elapsed time × speed, a change keeps the reading, bad speeds refused, speed does not move a frozen
    clock.
  - `a_fast_clock_speeds_up_domain_time_and_its_speed_can_change` (API): speed reported, time moves an hour per real
    second, runtime change, 400s, reset restores the configured speed.
  - `a_restart_on_a_fast_clock_continues_from_the_latest_stamp`, `startup_refuses_a_speed_it_cannot_honour`, and the
    system clock refusing a speed change.
  - `on_a_fast_running_clock_a_t_plus_1_trade_settles_without_clock_calls` (service, 108 000×: Monday 09:00 to Tuesday
    00:00 in half a second): settles at exactly 00:00, with every event stamp in order.
  - The clock, settlement-flow and clock unit suites passed 5 repeat runs.
- **Mutation checks**, each made a test fail: the speed ignored; a speed change without re-anchoring; a reset keeping
  the runtime speed; recovery ignoring the latest stamp; the system-clock speed check removed.
- **Found and fixed:** a running virtual clock's stored reading is only written at startup and on clock changes, so
  after a restart the clock resumed from that stale reading and stamped new events *before* ones already recorded.
  This was true at speed 1 too (by the real time since the last change), but at 1440× it means hours or days
  backwards. Recovery now continues from the later of the stored reading and the latest `occurredAt` the exchange
  or the simulator stamped (`Store::latest_clock_stamp`; external reports carry the reporter's own time and are left
  out). The mutation check showed the test clock 2 h 22 min backwards without the fix.
- **Decisions:**
  - **The speed is configuration, not stored state.** A restart runs at `clock.speed` again; a speed changed through
    `/test/clock/speed` lasts until a restart or reset. Storing it like `running` would make a changed `clock.speed`
    silently ignored after a restart, and a showcase deployment (D11: no `/test`) could only undo that by deleting its
    volume. No migration was needed.
  - **Upper bound 1 000 000** (about 11.5 simulated days per real second): at that speed a 250 ms settlement tick
    already spans about three simulated days, so faster runs should use `/test/clock/advance` instead.
- **Deviation:** none from the 5.2 entry.

**5.3 — end-of-day clearing statements ✅ done (2026-10-17)**
- **Delivered:**
  - `src/clearing`: a clearinghouse with no ledger (D8). `clearing.enabled` (off by default), `cutoff` (`HH:MM`) and
    `time_zone` (IANA, through `chrono-tz` 0.10.4, which bundles the zone data, so the image needs no tzdata).
    Cutoffs are business days only and follow daylight saving.
  - At each cutoff: one statement per participant that traded in the window `[previous business day's cutoff,
    cutoff)` (D9: per participant, mapping-agnostic). It lists the participant's side of each trade and nets
    obligations per instrument and intended settlement date: `securitiesNet` and `cashNetMinor`/`cashNet`, positive
    meaning receive. Across a day, obligations net to zero.
  - Delivered as `ClearingStatementIssued` (`source: clearinghouse`, aggregate ID the statement ID), through the
    regular outbox and webhooks. Served by `GET /api/clearing/statements?date=&participant=` and
    `GET /api/clearing/statements/{id}`.
  - IDs are natural keys: `CS:<date>:<participant>` and `<statementId>:<instrument>:<settlementDate>`. Settlement
    events (and `/api/settlements`) carry `clearing: { businessDate, buyer, seller }` with both sides' statement and
    obligation from intake on, before the statement exists.
  - Seeded breaks under `clearing.breaks`: `omit`, `alter` (quantity or price ±1), `phantom` (a copy under an
    execution ID that does not exist) and `late` (1..=`max_late_minutes` of domain time). A broken statement nets what
    it lists. Trades and the log never change. `GET /test/clearing/breaks` lists each break with the canonical and
    the reported value, including late statements still waiting.
  - `Exchange::tick` (was `settlement_tick`) runs everything due on domain time in time order. Before each cutoff
    or late statement, the settlement transitions due by that instant run first, so a large clock move gives a
    time-ordered log. Statements carry their scheduled instant, like settlement events.
  - Persistence (migration 012): `clearing_statements` (body, breaks, issued, event sequence), `clearing_cursor`,
    and a `clearing` column on settlement instructions. Waiting statements survive restarts. Cutoffs passed while
    the service was down are issued at startup; a reset starts clearing again from the reset clock.
  - Scenarios: a `clearing:` section, and `scenarios/clearing-statements.yaml` (now part of the suite and of the e2e
    run in the image).
  - README Clearing section (format, breaks, API, test route, keys), `docs/configuration.md` Clearing section and a
    back-office demo recipe, `config/default.yaml`.
- **Tests:**
  - Unit (`clearing::tests`): cutoffs through DST, business-date assignment at the boundary and over weekends and
    time zones, netting (including zero-sum across participants), references, each break kind with the statement
    and its record agreeing, seeded reproducibility, validation.
  - `tests/clearing.rs`: issue exactly at the cutoff, the API and filters, 404/400, the event payload equal to the
    API, webhook deliveries; a seven-day clock move with settlement in time order (no weekend statements, Friday
    after the cutoff dated Monday); late and omitted breaks across a restart; a cutoff passed while down issued once;
    reset; off by default; invalid time zone, cutoff and probability refuse startup.
  - `tests/recovery.rs`: a trade stamped after a cutoff but committed before the tick that handles it goes on the
    next statement, and one move past a settlement instant and a cutoff gives events in time order.
  - The configuration-examples test now covers `clearing:` blocks and validates their policy (11 blocks).
  - The clearing, checkpoint, scenario and Milestone 3 suites passed 6 repeat runs.
- **Mutation checks**, each made a test fail: an inclusive cutoff boundary; a window that ignores weekends;
  statements before the settlement transitions due by their instant; the trade cursor jumping to the latest event;
  late statements issued early; waiting statements dropped at restart; the cursor not restored; the settlement trade
  date not following the clearing date; the cash sign flipped; an altered line not repriced.
- **Found and fixed:**
  - **A trade after the cutoff settled before its statement.** The first version kept the settlement trade date as
    the UTC date of execution, so a Monday 18:00 trade was on Tuesday's statement but settled T+1 at Tuesday 00:00,
    before that statement was issued. The scenario showed it. With clearing enabled, the trade date is now the
    clearing business date in both places, as at a real exchange, where late trades are dated the next business day.
    Without clearing nothing changes.
  - **An index on `events(event_type, occurred_at)` made the hot path slower.** The checkpoint test's WAL bound
    failed 1 in 8 runs with it and 0 in 8 without. A window now reads events after the last trade sequence the
    previous window took (a primary-key range), which is correct because exchange stamps never go backwards (5.2).
- **Decisions:**
  - **One clearing time zone** for the clearinghouse, not one per market: a single statement per participant per day
    covers all its markets.
  - **Statements only for participants that traded in the window.** Participants have no registration time, so
    "registered by the cutoff" is not reproducible on a running clock.
  - **Breaks are configuration** (and a scenario section), not a runtime test route like webhook faults: a showcase
    deployment without `/test` can still have them (D11). Their records are readable under `/test` only.
  - The ticker that ran only with the simulator now also runs with clearing, at `settlement.tick_interval_ms`.
- **Deviations:**
  - **No CSV.** The plan said "JSON, maybe CSV". JSON only for now, since every consumer so far reads the webhook.
  - **Statements are stamped at their scheduled instant.** On a running clock a statement can follow events
    stamped up to one tick after it, as settlement events can (documented).

**5.4a — extract the shared crate (D10) ✅ done (2026-10-17)**
- **Delivered:** a new workspace member, `simulator-kit` (with a README), that `exchange-simulator` depends on. No
  behaviour change. Moved, with history where a file moved whole:
  - `clock` (the virtual clock, `ClockConfig`, `wall_now`), `rng` (the SplitMix64 `Rng` from `market`), `matcher`
    (scenario "contains" matching);
  - `ids`: `IdScheme` with the outbox kinds (event, delivery, subscription) and a public `derive`. The exchange's
    kinds (order, execution, report) are the `ExchangeIds` extension trait;
  - `events`: `NewEvent` and `EventEnvelope`. Event types, sources and payloads stay in the exchange;
  - `persistence`: persistence modes, connection setup, `migrate` over the caller's migration list, background WAL
    checkpoints, column conversions (`sql`). The exchange keeps its migrations and wrappers with the old signatures;
  - `outbox`: the SQL for events, subscriptions, deliveries, attempts, redelivery, dead letters and the stored
    virtual clock, as free functions on a connection, plus `SCHEMA` (the shared tables as they stand). The
    exchange's `Store` methods delegate, so its call sites did not change;
  - `webhooks`: types, signing, faults, `WebhooksConfig`, the `DeliveryWorker` over a `DeliveryBackend` trait, and
    `WebhookHub`, which holds the subscriptions and all their maintenance logic (lifted from `Exchange`: register,
    reconcile declared ones, update, delete, rotate, faults, claim, record, redeliver, retry);
  - `api`: `ApiError`, and the `/api/webhooks` and `/test` webhook routes over a `WebhookBackend` trait.
  - The exchange implements `DeliveryBackend` for its `Dispatcher` and `WebhookBackend` for its `AppState`, and
    re-exports `clock` and `webhooks` under their old paths. `ExchangeError` keeps its variants: a `WebhookError`
    converts into them, so every HTTP status, error code and message is unchanged.
- **Tests:**
  - The existing suites pass unchanged, apart from imports of the `ExchangeIds` trait in two places: 231 test
    functions before, 233 run plus the 5 e2e tests now. The e2e run builds the image from the workspace with the
    new member.
  - New: `the_migrations_build_the_shared_outbox_schema` (the exchange's migrated tables equal `SCHEMA`, comments and
    whitespace aside); the kit's ID derivation pinned with a value computed independently in Python, which also
    reproduces the exchange's existing pin; `SCHEMA` creates usable tables; the worker waits out an overloaded
    writer and then gives up; the dispatcher reports an overloaded or stopped exchange to the worker as such.
  - The webhook, fault, maintenance, config, MockServer and checkpoint suites passed 3 repeat runs.
- **Mutation checks**, each made a test fail: `SCHEMA` drifting from the migrations; a hub refusal mapped to the
  wrong exchange error; the test webhook routes not mounted; the outbox stamping the wrong schema version; the ID
  derivation's domain changed; an overloaded exchange reported as a failure; the worker giving up on the first
  overload. Two of these first survived: the schema-version mutation had been applied to one write path only, and
  no test covered the worker waiting out an overloaded writer (true before the extraction too). The new tests cover
  the second.
- **Decisions:**
  - **The exchange's hash domains stay** (`exchange-simulator/ids/v1`, `exchange-simulator/faults/v1`), so its IDs and
    fault streams are unchanged. The gateway shares them; its IDs live in its own database.
  - **Metric names stay**, `exchange_` prefix included on the checkpoint and persistence-mode gauges, so dashboards
    keep working. Renaming them would be a behaviour change for a later step.
  - **Store methods delegate** to the kit instead of the exchange calling the kit directly: no call-site churn.
  - **The scenario runner stays in the exchange.** Its steps are exchange commands; only the matcher is shared. The
    gateway's scenarios (5.4b) decide how much of the runner to share.
  - `/api/webhooks` handlers moved to the kit with the exchange's file (`git mv`).
- **Deviation:** the D10 entry listed the parts to move; the scenario matcher was added (pure, 100 lines, needed by
  any simulator's scenarios), and `ClockConfig` and `WebhooksConfig` moved with the clock and webhooks.

**5.4b — payment gateway simulator ✅ done (2026-10-17)**
- **Delivered:** a new workspace member, `payment-gateway` (with a README), built on `simulator-kit`.
  - **API:** `POST /api/payments` (`idempotencyKey`, `type` `DEPOSIT`/`WITHDRAWAL`, the demo's opaque `accountId`, the
    counterparty `bankAccount` with a mod-97-checked IBAN, `amount` as a decimal string, `currency`, `reference`);
    a repeated key with the same details returns the payment with `duplicate: true`, with different details `409
    idempotency_conflict`. `GET /api/payments/{id}`, `GET /api/payments?accountId=&status=&after=&limit=`,
    `GET /api/events`, `/health`, `/metrics`.
  - **Lifecycle:** `PENDING`, then after a seeded delay per type (domain time) `COMPLETED`, booked on the firm's
    account, or `FAILED` with a reason. A completed payment may be `RETURNED` 1..=`max_return_days` business days
    later, which books the reversal. Draws are a function of the seed and the payment's sequence.
  - **Events:** `PaymentPending`, `PaymentCompleted`, `PaymentFailed`, `PaymentReturned` (`source:
    payment-gateway`) and `BankStatementIssued` (`source: bank`), in the shared envelope and outbox.
  - **Statements (D14):** at the cutoff on business days, one per currency the account has booked anything in,
    `BS:<date>:<currency>`: entries with end-to-end IDs (the idempotency keys), opening balance (configured plus all
    earlier bookings), credits, debits, closing balance. Payment transitions due by a cutoff run before it, as in the
    exchange's clearing.
  - **Breaks (D16):** omitted entry, amount off by one minor unit, phantom entry, late statement; seeded, listed under
    `/test/statements/breaks`. A broken statement is consistent with itself; the next day opens at the true balance.
  - **Shared parts:** webhooks and their maintenance API, signing, faults, declared subscriptions, the virtual clock
    with speed, persistence modes and deterministic IDs all come from the kit. `/test` has the clock routes, reset,
    statement breaks and the kit's webhook test routes.
  - **Kit additions:** `calendar` (business days, and the cutoff calendar that was the exchange's
    `ClearingCalendar`, now a type alias there) and `rng::draw` (moved from the exchange's settlement module). The
    exchange re-exports both; its error messages are unchanged.
- **Tests:** 28 in the gateway:
  - unit tests for IBANs, amounts, currencies, the lifecycle (delays, credits and debits, returns on business days,
    failure rates, seeding), statements (balances, directions, each break, no sign change), and configuration;
  - `tests/payments.rs`: pending then completed on the clock, idempotency, validation, failures and returns, a
    restart, deterministic IDs giving the same log twice (and in time order over a week), signed webhooks verified
    on the raw body plus maintenance, clock/reset/health, invalid configuration;
  - `tests/statements.rs`: balances carried from day to day and a second currency, returns as reversals over a week
    in time order (Copenhagen cutoff, Friday after the cutoff dated Monday), late and broken statements across a
    restart, statements off, reset.
  - The gateway suite passed 5 repeat runs; all 261 tests of the three crates pass, and the exchange e2e passed
    after the kit changes.
- **Mutation checks**, each made a test fail: the opening balance ignoring earlier bookings; a statement before the
  transitions due by its cutoff; a transition page spanning more than a day; idempotency ignoring the amount;
  withdrawals credited; IBANs unchecked; late statements lost at restart; failures never drawn.
- **Found and fixed:**
  - **Events could leave time order when a payment takes over a day.** A page of due transitions could create a
    return due before later items of the same page (for example, a three-day withdrawal and a deposit returned the
    next day). Pages now span less than a day: a return is at least a business day after its completion, so it
    always falls after the page. `a_return_due_before_a_slow_payment_completes_comes_first_in_the_log` covers it.
  - Two test mistakes, fixed in the tests: a signature checked against re-serialized JSON (receivers must verify
    the raw body, as the guide says), and a Friday payment placed before the Copenhagen cutoff.
- **Decisions:**
  - **One writer behind a mutex** instead of the exchange's dispatcher thread: the gateway has no hot path or group
    commit, so commands and ticks run on the gateway under a lock, off the async runtime.
  - **No balance checks** on withdrawals. Whether a client may withdraw is the demo's decision (D8).
  - **Statements per currency**, from the first booking in it. A currency with no movements that day still gets its
    statement, because a bank statement shows the balance.
  - **WAL checkpoints stay SQLite's automatic ones** (no `database.checkpoint` setting): the gateway writes little.
  - Payment IDs come from the kit's `derive` with the kind `payment`.
- **Deviations:** none from the 5.4 entry and D13–D16. Scenarios are deferred (D15). The Docker image and a
  Compose example move to 5.5, with the demo-shaped acceptance that runs both services.

**5.5 — tests, acceptance and guide ✅ done (2026-10-17)**
- **Delivered:**
  - **`payment-gateway/Dockerfile`** (and its `.dockerignore`), the same layout as the exchange's: non-root user, a
    volume at `/var/lib/gateway`, JSON logs, a health check on `/health`, port 8081.
  - **`examples/back-office`:** Compose with the exchange (simulated T+1 settlement, clearing at 17:30 Copenhagen time),
    the gateway (payments that always complete, bank statements at the same cutoff, a DKK opening balance) and the
    sample receiver, one ordered signed subscription per service. Both clocks start frozen at Monday 08:00 at speed
    1440 (`SPEED` overrides it) and are resumed together. `compose.breaks.yaml` turns on every break kind in both
    statements. README with a `curl` walkthrough.
  - **The sample receiver** now keeps each event's body in `/received`, so a reconciliation can work from what the
    demo actually received. It stays standard-library only.
  - **`docs/back-office.md`**, a new guide chapter: the parties and their events, taking dates from events, trading
    and settlement (T+1, clearing references), reconciling clearing statements (steps, and the D9 mapping question),
    payments (credit on completion, reserve withdrawals yourself, returns), reconciling bank statements, a table of
    every break and how it shows, and running the example. Linked from the guide index, the README's Clearing
    section and the gateway README.
- **Acceptance:** `the_back_office_demo_reconciles_on_an_accelerated_clock` (`tests/e2e.rs`) builds both images and
  plays the demo app over two business days at 4320×: six deposits and nine trades on Monday, two withdrawals on
  Tuesday morning, on the gateway's clock. From the webhooks the receiver got (all verified):
  - **Without breaks:** reconciling the clearing and bank statements against the trades and payments finds nothing;
    the day's obligations net to zero; every `SettlementCompleted` is T+1 and names obligations on the statements;
    Tuesday's bank statement opens at Monday's closing and lists the two withdrawals as debits.
  - **With breaks:** the reconciliation's findings equal the breaks `/test/clearing/breaks` and
    `/test/statements/breaks` list, one for one, and each of phantom, late and missing-or-changed occurs in both.
  - It takes about 95 seconds, images aside. It passed three runs and left no containers or volumes behind; the
    full e2e suite (6 tests) passed too.
- **Mutation checks** on the acceptance, each made it fail: the gateway listing withdrawals without their sign (the
  clean reconciliation finds both Tuesday entries changed); settlement events without their clearing references.
- **Tests:** the example configurations parse and validate (`exchange.yaml` in the documented-examples test, now
  13 blocks; `gateway.yaml` in a new gateway test). All relative links and anchors in the docs, READMEs and example
  READMEs were checked with a script.
- **Decisions:**
  - **D15 — no shared scenario runner.** The acceptance runs both services as the demo would, through Compose, and
    reconciles from the webhooks. A YAML scenario format for two services would add a second way to express the
    same thing. The exchange keeps its runner, and the gateway has none.
  - **Separate clocks, resumed together**, not a shared clock service: each simulator stays independent, and
    the drift (a fraction of a simulated minute) does not matter to reconciliation, which uses each statement's own
    window.
  - **Test control is on in the example**, because resuming the clocks and listing breaks need it. The example and
    its README call it a demo environment.
- **Deviation:** none from the 5.5 entry. The gateway image and Compose example, moved here from 5.4b, are done.

### Milestone 5 status

Done on 2026-10-17: 5.1 (T+1, per-market cycles), 5.2 (accelerated clock), 5.3 (clearing statements), 5.4a
(`simulator-kit`), 5.4b (payment gateway) and 5.5 (back-office acceptance and guide). Decisions D8–D16 are recorded
below. Still on hold from Milestone 4: 4.6d (the containerized benchmark), until the user asks for it.

## Milestone 6 — a live market for the trading demo (draft, 2026-10-18)

**Context:** the trading demo is expanding. Its requirements on the simulators are in
[`SIMULATOR_REQUIREMENTS.md`](SIMULATOR_REQUIREMENTS.md) (SR-1 to SR-28). Decisions cited there as D3, D8, D10, D18 and
D20 are the **demo's** decisions, not this plan's; this plan writes them demo-D3, demo-D8 and so on.

**Principle:** the demo never pushes prices into the exchange. The exchange produces a reference price per instrument,
quotes around it with a built-in liquidity provider, and publishes market data that the demo consumes, as a broker
consumes an exchange feed. Every new behaviour is off by default (price source `none`, no liquidity, no sessions), so
existing tests, scenarios and deployments are unchanged.

**Goal:**
- a market with prices and depth before any client connects (fixed, synthetic, replayed or live Finnhub prices);
- a counterparty for the demo's orders, since all of them come from one participant (demo-D8);
- a live market-data feed, and durable end-of-day facts (closing prices, business day closed) in the event log;
- the exchange's clock observable and controllable without test control, and followed by the payment gateway.

Every step that adds a route or an event also updates `openapi.yaml`; the contract tests (`tests/openapi.rs`) enforce
it.

| # | Step | Demo phase | Size | Delivers |
|---|---|---|---|---|
| 6.1 | Instruments in configuration, instrument events | 0 | M | **SR-5, SR-28.** `instruments:` in the config file, reconciled at startup by id the way webhook subscriptions are (4.6a), and restored by `POST /test/reset`. New instrument fields `referenceSymbol`, `priceSource` and `liquidity` (the last two are stored here and used from 6.2 and 6.7), accepted by the API as well. `InstrumentListed` (all of `Instrument`) for every listing, declared ones included, and `InstrumentUpdated` for every change, `enabled` included. |
| 6.2 | Price sources: `none`, `fixed`, `synthetic` | 0 | M | **SR-1, SR-3.** A reference price per instrument from a pluggable source, with a global default and per-instrument overrides. `synthetic` is a seeded geometric Brownian motion on simulated time (initial price, drift, volatility, tick interval), rounded to the tick size and never at or below zero, built on `simulator-kit::rng`. Changing `priceSource` through `PATCH /api/instruments/{id}` takes effect without a restart. The reference price is readable from a first cut of `GET /api/marketdata[/{id}]` (reference price, source kind, `sourceTimestamp`), which 6.8 completes. Reference ticks are not events. |
| 6.3 | Participant filter on webhook subscriptions | 0 | S | **SR-19.** An optional `participants` list on a subscription, in config and through the API. Order lifecycle events go out only for those participants' orders; trade, settlement and clearing events when either side is listed. Events without a participant (instrument, clock, end-of-day) always go out. |
| 6.4 | Operator clock API, `ClockChanged` | 1 | M | **SR-24, SR-25, D17.** `GET /api/clock` (`mode`, `running`, `speed`, `now`), always mounted. Speed, freeze and resume under `/api/clock`, behind `clock.operator_control` and independent of `test_control.enabled`; `set`, `advance` and `reset` stay under `/test`. A `ClockChanged` event (`mode`, `running`, `speed`, `now`, `effectiveAt` in real time) for every speed change, freeze, resume and set, from either API. Built in `simulator-kit`, so the gateway gets it too. |
| 6.5 | `BusinessDayClosed` | 1 | S | **SR-26.** At the clearing cutoff of every business day, `businessDate`, `cutoffAt` and `nextBusinessDate`, also on days without trades and whether or not `clearing.enabled` is on. Ordered before that day's `ClearingStatementIssued` (and `ClosingPriceIssued`, 6.11). Days skipped by a clock jump each get their event, in order. |
| 6.6 | Payment gateway for the demo | 2 | M | **SR-21, SR-22, SR-27.** USD is already accepted; the example and Compose configs gain a USD opening balance. Forced outcomes under test control (`completed`, `failed` with a reason, `returned` after a delay) for one payment, through `POST /test/payments/{id}/outcome` (D20). `clock.mode: follow`: the gateway reads the exchange's `GET /api/clock` at startup and follows its `ClockChanged` events. SR-23 (memory mode) is already done: the gateway has `durable`, `fast` and `memory` since 5.4b. |
| 6.7 | Liquidity provider | 3 | L | **SR-6, SR-7, SR-8, SR-10, D18.** A participant created by the simulator (`LP` by default), quoting a ladder around the reference price per instrument: `levels`, `spread_bps`, `level_step_ticks`, `level_quantity` (optionally growing with depth), `requote_threshold_ticks`. Prices rounded away from the reference price. Re-quoting happens atomically inside the exchange thread. Refill after `refill_delay` (simulated time); inventory skew by `skew_bps_per_lot`; at `max_inventory` the side that would increase it is not quoted. It never trades with itself. `liquidity.emit_order_events` (default off) keeps its order lifecycle out of the event log and webhooks; its trades, settlement and clearing are always emitted. Metrics for quotes, re-quotes and fills. |
| 6.8 | Market-data snapshot and stream | 3 | L | **SR-12, SR-13.** The full snapshot: reference price and staleness, best bid and ask with quantity, last trade, session volume, a per-instrument `mdSequence`. Server-sent events at `GET /api/marketdata/stream?instruments=`: `quote`, `trade` (anonymous prints) and `reference`, each with `mdSequence`, conflated per instrument and kind to `conflation_interval_ms`. The exchange thread publishes into a bounded, conflating channel and never waits on a consumer; a consumer that falls behind is conflated harder, then closed. Not in the event log, not on webhooks. |
| 6.9 | Finnhub source, stale policy | 3 | L | **SR-2, SR-9, D19.** The trades websocket per `referenceSymbol`, seeded and refreshed from the REST quote endpoint. The key from a secret file or environment variable, never logged, returned or used in a metric label. Reconnect with backoff and jitter, re-subscribe after reconnect; a source that is down never stops the exchange. Ticks applied at the virtual clock's time with the provider's `sourceTimestamp`, conflated to `max_updates_per_second`. Prices older than `stale_after` are marked stale; the provider keeps, widens or pulls its ladder per instrument (SR-9). Symbol and call limits are checked at startup where possible, else logged and counted. Tests run against a local mock websocket and REST server, never the real network. |
| 6.9a | Trade and settlement dates on executions | 3 | M | **SR-29** (added to the requirements 2026-10-19, planned before 6.10 at the user's request). `tradeDate` and `intendedSettlementDate` on `TradeExecuted`, the fill events, the order result and `GET /api/trades`, from the business-day calendar whether or not clearing runs and the market cycle in every settlement mode; identical on every event and response that carries them, the settlement events and clearing lines included. |
| 6.10 | Trading sessions, time in force | 3 | M | **SR-16, SR-17.** Opening and closing times per MIC in local time on business days (`none`, always open, stays the default). Outside a session new orders are rejected with `MARKET_CLOSED`, and the provider applies its closed-market policy. `timeInForce`: `DAY` (default when sessions are on), `GTC`, `IOC`. `DAY` orders open at the close get `OrderExpired`; an `IOC` remainder is cancelled with `IOC_REMAINDER`. |
| 6.11 | `ClosingPriceIssued` | 4 | S | **SR-14.** At the cutoff, after `BusinessDayClosed`, one event per traded instrument: `instrumentId`, `businessDate`, `closingPrice` (last trade, else the reference price), `basis` (`LAST_TRADE` or `REFERENCE`) and the day's volume. Reproducible: two seeded synthetic runs give a byte-identical event log, closing prices included (the SR-3 acceptance). |
| 6.12 | Liquidity runtime control | 5 | M | **SR-11.** `GET /api/liquidity[/{instrumentId}]` (settings, inventory, current ladder, source, staleness) and `PATCH /api/liquidity/{instrumentId}` for any setting, the price source and `mode` (`on`/`off`) included. A scenario step for it, so scenarios can drain liquidity, widen spreads, or switch an instrument from `finnhub` to `synthetic` at the close. |
| 6.13 | Replay source and recorder | 6 | M | **SR-4.** Replays `(timestamp, referenceSymbol, price, volume)` rows (CSV or JSON lines) on the virtual clock, offset to the clock's start, optionally looping. In `finnhub` mode an optional recorder appends every applied tick in the replay format. Recordings stay local and are gitignored; vendor data is never committed. |
| 6.14 | Market-data metrics, load profile with the provider | 6 | M | **SR-15, SR-20.** Per-instrument reference updates, staleness, subscribers, messages sent and conflated, streams closed for back-pressure; source health (connected, reconnects, rate-limit hits). A bench run with the provider on and a replayed source, reporting order-ack latency with and without the provider at the same client order rate. |
| 6.15 | Cancel by client order id | 3 | S | **SR-30** (added to the requirements 2026-10-21, after the milestone was done). `DELETE /api/orders?participantId=…&clientOrderId=…`: the order is resolved inside the exchange thread (where submission's idempotency check resolves it), then cancelled exactly as `DELETE /api/orders/{id}` cancels it: the same `OrderResult`, the same `OrderCancelled`, `409 order_not_active` for a second cancel, `404` for an unknown `clientOrderId` within the participant. Both query parameters are required (`400` otherwise), since client order ids are unique per participant only. `openapi.yaml` gains the operation. |
| 6.16 | The execution on every fill event | 3 | S | **SR-31** (added to the requirements 2026-10-22). `OrderPartiallyFilled` and `OrderFilled` name the execution they report for both sides: `executionId` (now always present), `lastQuantity`, `lastPriceTicks` and `lastPrice`. An incoming order that trades against several resting orders gets one fill event per execution, in execution order, each with its running totals after that execution. The event `schemaVersion` stays 1 (additive); the API documents go to 0.3.0. |
| 6.17 | The business day on `OrderExpired` | 3 | S | **SR-32** (added to the requirements 2026-10-22, done on the 6.16 branch at the user's request). `OrderExpired` carries `businessDate`: the business day whose end expired the order, the date `BusinessDayClosed` names for that cutoff, or on a market with a session the session's date. Decided when the expiry is scheduled, from the same calendar. |
| 6.18 | Value dates on payments | 2 | S | **SR-33** (added to the requirements 2026-10-22). `valueDate` on the gateway's payment payload: the business date of the latest booking (the completion's, then the return's) on the bank's calendar, set when the payment completes or is returned, stored with it, and equal to the statement entry's. `null` before a booking; required on `PaymentCompleted` and `PaymentReturned`. Payments stored before the column are dated at startup. |
| 6.19 | Event-log reads by several types | 6 | S | **SR-34.** `eventType` repeated or comma-separated on both services' `GET /api/events` (an unknown type stays `400`), and an `Event-Log-Scanned-Through` header on every answer: the highest sequence the read looked at, so a filtered reader continues from there. |
| 6.20 | Holidays, one calendar for both simulators | 4 | L | **SR-35.** Holidays on the shared business-day calendar (`simulator_kit::calendar`): `clearing.holidays` on the exchange (no `BusinessDayClosed`, clearing statement or `ClosingPriceIssued` on a holiday; trade and settlement dates skip it), `sessions.<MIC>.holidays` defaulting to them, `GET /api/calendar?from=&to=`. The gateway's `calendar.mode: follow` reads the exchange's calendar for its statements, value dates and return delays; `own` keeps today's. |
| 6.21 | Trade corrections and busts | after 5 | L | **SR-36 (LATER)**, implemented 2026-10-22 at the user's request. `TradeCorrected`/`TradeBusted`, `OrderFillCorrected`/`OrderFillBusted` with the order's new running totals and the execution's SR-31 fields; settlement follows; operator calls and seeded probabilities. |
| 6.22 | Exchange fees | after 5 | M | **SR-37 (LATER)**, implemented 2026-10-22 at the user's request. Maker/taker basis points with a minimum, per participant (the provider may be exempt); fees on `TradeExecuted`, the fill events (`lastFee`), the order result and the clearing statement (`feesNet`). |
| 6.23 | Corporate actions | after 5 | L | **SR-38 (LATER)**, implemented 2026-10-22 at the user's request. Cash dividends (`CorporateActionAnnounced`, `DividendPaid` from settled shares at the record date) and splits (`SplitApplied`, resting orders and the reference price adjusted), from configuration or an operator call. |
| 6.24 | Participant filter on the event log | 6 | S | **SR-39** (added to the requirements 2026-10-23). `participant` on the exchange's `GET /api/events`, repeated or comma-separated as `eventType`, with a subscription's participant rule (an event naming a listed participant, or naming none); `Event-Log-Scanned-Through` covers the filtered read. The gateway refuses it, as it refuses subscription `participants`. The API documents go to 0.6.0. |

**Not planned:** SR-18 (FX reference rates) is marked LATER and waits for the demo's FX phase. SR-36 to SR-38 are
LATER too, but were done as 6.21–6.23 at the user's request (2026-10-22).

**Order within the milestone:** by demo phase, as in the table: 6.1–6.3, then 6.4–6.5, then 6.6, then 6.7–6.10
(6.7 and 6.8 before 6.9, so the provider and the feed are tested on synthetic prices before a live source is added),
then 6.11, 6.12, 6.13–6.14.

### Milestone 6 progress

**6.1 — instruments in configuration, instrument events ✅ done (2026-10-18)**
- **Delivered:**
  - `instruments:` in the config file: the fields of `POST /api/instruments` in snake_case, IDs unique.
    `Exchange::reconcile_instruments` runs at recovery and after a reset, after the declared webhook subscriptions,
    so a declared subscription receives the listings.
  - `referenceSymbol` on instruments: optional, 1 to 64 printable ASCII characters without spaces (`BINANCE:BTCUSDT`
    fits). Migration 013 adds the column. Accepted by `POST /api/instruments`, the config and
    `PATCH /api/instruments/{id}`.
  - The PATCH body now takes `enabled`, `referenceSymbol`, or both; absent fields stay, `null` clears the reference
    symbol, an empty body is a `400`. `Exchange::update_instrument` takes an `InstrumentChange`.
  - `InstrumentListed` and `InstrumentUpdated` (`source: exchange`, aggregate ID the instrument ID, no correlation ID).
    Each is committed in one transaction with the instrument row and its webhook deliveries. The payload is the whole
    instrument after the change; `InstrumentUpdated` adds `changes`, the wire names of the fields that changed.
  - `openapi.yaml`, the README and `docs/configuration.md` (a new Instruments section) are updated.
  - New suite `tests/instruments.rs` (6 tests), domain unit tests for the reference symbol and `InstrumentChange`.
- **Decisions:**
  - **Configuration wins at each start**, as for declared subscriptions (4.6a). A declared instrument can still be
    changed through the API (unlike a declared subscription, which is read-only there), since scenarios and SR-11
    need runtime changes. The next start restores the configured values, with an `InstrumentUpdated`.
  - **Fields other than `enabled` and `reference_symbol` never change once listed.** A declared value that differs
    from the listed instrument stops startup with an error naming the field. Changing a tick or lot size under
    resting orders would corrupt them.
  - **An instrument removed from the configuration stays listed.** Orders and trades refer to it; disabling it
    silently would be a surprise. Delisting can come later if the demo needs it.
  - **A change that alters nothing publishes nothing.** `PATCH {"enabled": true}` on an enabled instrument answers
    `200` with no event, so the log holds only facts.
- **Deviation:** the plan's 6.1 row also stored `priceSource` and `liquidity`. They are left to 6.2 and 6.7, which
  give them real types; an opaque placeholder could not be described by the strict OpenAPI schemas.
- **Consequence for existing tests:** every test that registers an instrument now has an `InstrumentListed` at
  sequence 1. Five tests that counted events or delivery sequences were adjusted (`recovery.rs` ×2, `webhooks.rs`,
  `scenarios.rs`, `openapi.rs`, the last now exercises real changes so `InstrumentUpdated` occurs).
- **Mutation checks**, each made a test fail: configuration not winning over an API change; immutable fields not
  checked; reset not relisting declared instruments; a no-op change publishing; instruments reconciled before
  webhook subscriptions; a payload field renamed; the reference symbol not read back from storage.

**6.2 — price sources `none`, `fixed`, `synthetic` ✅ done (2026-10-18)**
- **Delivered:**
  - `src/pricing`: `PriceSourceSpec` (the configured source, every field optional) and `PriceSources`, the running
    sources the exchange owns. `priceSource` on instruments: API (`POST`, `PATCH`, responses), configuration and the
    instrument events, and `changes` can name `priceSource`. `price_sources.seed` and `price_sources.default` in the
    configuration.
  - `synthetic`: a seeded geometric Brownian motion, stepped on a grid of `tickIntervalMs` (at least 100) from the
    instant the source was set. Prices are rounded to the nearest tick, never below one; the walk itself is not
    rounded.
  - Migration 014 stores the instrument's own source (JSON) and when it started (`price_source_since`). Recovery
    restarts each source with its stored start, and recomputes the walk from it.
  - `GET /api/marketdata` and `GET /api/marketdata/{instrumentId}`: the reference price, its source kind and
    `sourceTimestamp`, through the exchange thread (a read request).
  - A declared instrument whose listing or update fails now stops startup with an error naming it
    (`ExchangeError::DeclaredInstrument`).
  - `openapi.yaml`, the README (a Price sources section and the market-data routes), `docs/configuration.md` and
    `config/default.yaml`.
  - Tests: `tests/price_sources.rs` (6), unit tests in `src/pricing` (8) and a YAML config test.
- **Decisions:**
  - **The walk is independent of when it is read.** It is stepped one interval at a time, catching up on every read,
    so a `GET` (or none) never changes the path. Aggregating a gap into one draw would be faster but would make the
    path depend on the reads. Measured cost: 30 simulated days of one-second steps, 2.6 million steps, takes about
    50 ms per instrument in a release build.
  - **`drift` and `volatility` are annualized**, over a year of 365.25 simulated days, the usual GBM convention.
  - **Defaults merge field by field.** `price_sources.default` can set the kind and walk parameters once; each
    instrument then needs only its `initial_price`. Fields a kind does not use are ignored, so switching kinds
    needs no clean-up.
  - **A switch to `synthetic` with no initial price continues from the current reference price**, which is stored as
    the source's `initialPrice`, so the walk reproduces after a restart. With no current price either, it is a `400`.
  - **Seeds derive from `price_sources.seed` and the instrument ID** (FNV-1a), so adding an instrument changes no
    other instrument's path.
  - **Reference ticks are not events**, as planned. They are not in the log, so the event log of a reproducible run
    is unchanged until closing prices (6.11).
  - `Instrument` loses `Eq` (the spec holds `f64`s); nothing relied on it.
- **Deviation:** none from the 6.2 row.
- **Note:** a changed `price_sources.default` applies at the next start, and the walks that rely on it are recomputed
  from their start with the new parameters, so their prices jump. Documented in the configuration guide.
- **Mutation checks**, each made a test fail: catching up in one aggregated draw (a path that depends on reads); the
  source's start not used at recovery; a switch to `synthetic` not filling the initial price; the default ignored;
  no one-tick floor; a seed that ignores the instrument; `priceSource` missing from the event payload.

**6.3 — participant filter on webhook subscriptions ✅ done (2026-10-18)**
- **Delivered:**
  - `participants` on subscriptions (1 to 100 IDs, sorted, without duplicates): `POST` and `PATCH /api/webhooks`
    (`null` removes it), declared subscriptions (`participants:` under `webhooks.subscriptions`), and responses
    when set. Built in `simulator-kit`, so both services share the code and the documented schema
    (`ParticipantFilter`).
  - The kit learns an event's participants from a function the service passes to `WebhookHub::load` (`Parties`).
    The fan-out (`write_events`), the delivery wake-up and redelivery all apply the filter. A subscription receives
    an event when it has no filter, when the event involves no participant, or when a listed participant is among
    the event's.
  - The exchange's function reads the payload's `participantId`, `buyerId` and `sellerId`. That covers order events,
    trades, settlement events and clearing statements. `SettlementOutcomeReported` gains `buyerId` and `sellerId`, so
    an outcome report reaches the stacks of the execution's two sides.
  - The payment gateway passes no function and refuses a filter with a `400`; payments have no participants.
  - Storage: the `participants` column on `webhook_subscriptions`, as `simulator_kit::outbox::PARTICIPANT_FILTER`.
    The gateway runs it as its migration 3; the exchange as migration 015, a file with the same statement, which the
    shared-schema test keeps equal.
  - Both `openapi.yaml` documents (the shared webhook part stays identical), the README, the configuration guide
    (a two-stack recipe), `config/default.yaml` and the gateway README.
  - Tests: `tests/participant_filter.rs` (3) and a gateway test.
- **Decisions:**
  - **Order events follow the order's own participant only.** A filter for A receives A's `OrderAccepted` and
    fills, and the `TradeExecuted` with B, but not B's order events, as SR-19 states.
  - **Events that involve no participant always pass** (instrument events now; the clock and end-of-day events of
    6.4 and 6.5 later), so each stack still learns the market's shared facts.
  - **The filter is read from the stored payload at redelivery**, so no participant column is needed on `events`.
    The function is pure, so fan-out and redelivery always agree.
  - **A declared subscription's filter is owned by the configuration**, like its other fields (`409` through the
    API).
- **Deviation:** none from the 6.3 row. The `SettlementOutcomeReported` payload change is additive.
- **Mutation checks**, each made a test fail: events involving no participant filtered out; the filter ignored;
  redelivery ignoring the filter; trades' sides not read; the outcome report without `buyerId`; the gateway
  accepting a filter; a declared filter not reconciled; `PATCH` ignoring `participants`.

**6.4 — operator clock API, `ClockChanged` ✅ done (2026-10-19)**
- **Delivered:**
  - The clock moved into `simulator-kit`: `ClockState`, `ClockChange` with `apply`, `VirtualClock::anchor`,
    `changed_event`, and `api::clock` with a `ClockBackend` trait. `router` mounts `GET /api/clock` always, plus
    `POST /api/clock/speed`, `/freeze` and `/resume` with `clock.operator_control` (D17). `test_router` mounts
    `/test/clock*` as before. Both services implement the trait and lost their copies of the clock handlers.
  - `ClockChanged` (aggregate ID `clock`, the service's own `source`): `change`, `mode`, `running`, `speed`, `now`
    (the reading at the change) and `effectiveAt` (the real time of it). Both come from the clock's anchor, the exact
    pair every change records, so a follower's `now + (real time − effectiveAt) × speed` has no skew, even at
    1,000,000×. Committed in one transaction with the stored reading. Both services emit it; it is in both
    services' event types, and in the back-office example's gateway subscription.
  - Both `openapi.yaml` documents: the `/api/clock` routes, `ClockChangedPayload` (shared, identical) and a
    `ClockChangedEvent` per service. The README has a new "The clock API" section; the configuration guide's demo
    recipe now uses the operator routes; both default configs have `operator_control: false`.
  - Tests: `tests/operator_clock.rs` (4); both contract tests exercise the operator routes.
- **Decisions:**
  - **What became due on the way comes first.** A clock move runs everything due by the new time, then commits
    `ClockChanged`. The log stays in time order, which several existing tests check. The first version committed
    the event first and broke them.
  - **`effectiveAt` is `null` while the clock is frozen.** A follower then reads `now` and needs no real time, and
    real time stays out of the byte-identical log of a reproducible run on a frozen clock (D6). The first version
    always carried it and broke the reproducibility tests.
  - **Changes that alter nothing publish nothing:** freezing a frozen clock, resuming a running one, the same speed.
  - **A reset publishes nothing.** It empties the log; a follower reads `GET /api/clock` after one.
  - **A speed set at runtime still lasts until a restart**, as before; the configuration's speed then applies.
- **Deviation:** none from the 6.4 row.
- **Mutation checks**, each made a test fail: no-op changes publishing; real time while frozen; `effectiveAt` off by
  a minute (the follower test); the operator routes mounted without the switch; `ClockChanged` committed before what
  became due (the time-order test); the gateway publishing nothing.
- **Known limit:** on a running, very fast clock, an item that falls due between the change and the run of due work
  can be stamped a little after `ClockChanged`'s `now`. A frozen clock, the reproducible setup, is exact.

**6.5 — `BusinessDayClosed` ✅ done (2026-10-19)**
- **Delivered:**
  - `BusinessDayClosed` (`source: exchange`, aggregate ID the business date, `occurredAt` the cutoff): `businessDate`,
    `cutoffAt`, `nextBusinessDate` and `timeZone`. Emitted at the cutoff of every weekday, whether or not clearing
    is enabled and whether or not anything traded.
  - The business-day calendar is `clearing.cutoff` in `clearing.time_zone` (`Config::business_calendar`), the same
    one clearing uses. Closing keeps its own cursor, in a new table (migration 016), since it runs without clearing
    too. A new database or a reset starts at the current business day, as clearing does.
  - `Exchange::tick` takes the earliest of the next close and the next clearing instant. At the same cutoff the day
    closes first, then its statements are issued, each after the settlement transitions due by then. A clock move
    past several cutoffs closes each day in turn. Cutoffs passed while the service was down close at startup, once.
  - The background domain ticker now always runs (it ran only with settlement simulation or clearing), so a running
    clock closes days with no request.
  - `openapi.yaml` (`BusinessDayClosedEvent`), the README (a Business days section), the configuration guide and the
    back-office guide (start end-of-day work on `BusinessDayClosed`).
  - Tests: `tests/business_days.rs` (6); `tests/clock.rs` now expects the two closes its clock move passes.
- **Decisions:**
  - **One calendar.** Business days and clearing share `clearing.cutoff` and `clearing.time_zone`. The settings keep
    their names; the configuration guide says they define the business days too. A separate `business_day` section
    would allow a calendar that disagrees with clearing, which SR-26's ordering rules out.
  - **`ExchangeOptions::business_days` is optional** (default `None`), so engine-level tests that build an
    `Exchange` directly are unchanged; the service always sets it.
  - **The gateway gets no business-day event.** SR-26 asks it of the exchange, and the gateway's statements have
    their own cutoff.
- **Deviation:** none from the 6.5 row.
- **Mutation checks**, each made a test fail: statements before the close; the cursor not stored; the first day
  skipped; no background ticker without clearing; a reset keeping the cursor. The last one first survived: the reset
  test's clock happened to restart where the stale cursor was right. A new test resets after closing days, so the
  clock goes back past them, and it fails.

**6.6 — payment gateway for the demo ✅ done (2026-10-19)**
- **Delivered:**
  - **SR-21:** the back-office example's gateway has a USD opening balance next to DKK; USD was already accepted.
  - **SR-22, D20:** `POST /test/payments/{id}/outcome` with `COMPLETED`, `FAILED` (with `reason`) or `RETURNED` (with
    `returnAfterSeconds`), and an optional `delaySeconds`. The outcome is stored with the payment (gateway migration
    4, `forced_outcome`) and replaces its seeded draws in `PaymentPolicy::transition`, so it holds across a restart.
    A pending payment takes any outcome; a completed one not yet returned takes only `RETURNED`; a final one is
    `409 payment_settled`.
  - **SR-27:** `clock.mode: follow` with `clock.follow.url` and `poll_interval_ms` (default 250), in the kit's
    `ClockConfig`. A background task reads the exchange's `GET /api/clock`, corrects the reading by half the round
    trip, and `Gateway::follow` takes its speed, running state and reading. A change of speed or running state, or
    a jump of over a simulated minute, publishes `ClockChanged` with `change: follow`; `follow` joins the shared
    `ClockChangedPayload` enum in both documents. The gateway's own clock routes answer `409 clock_follows`. The
    exchange refuses `follow` mode at startup.
  - The back-office example follows: the gateway's clock follows the exchange's, so the walkthrough and the e2e
    test resume only the exchange's clock. The example README, the back-office guide, the gateway README (forced
    outcomes, following) and its default configuration are updated.
  - Tests: gateway `tests/forced_outcomes.rs` (4) and `tests/follow.rs` (4, against a stand-in clock server), a
    unit test of forced transitions, the gateway contract test for the new route, and an exchange test refusing
    `follow`.
  - SR-23 (memory mode) was already done.
- **Decisions:**
  - **Follow by polling `GET /api/clock`, not by consuming `ClockChanged`.** The exchange's initial running state
    from configuration is never an event, so the clock endpoint is needed anyway, and polling needs no inbound
    endpoint or signature check on the gateway. The cost is a lag of up to one poll interval: at 1440×, 250 ms is
    six simulated minutes. The example polls every 100 ms.
  - **Never backwards.** When the followed clock is behind, because it slowed or froze between reads or was reset,
    the gateway holds its reading and logs once. Moving back would break the gateway's own time order. Resetting
    both services together is documented.
  - **Small corrections publish nothing**, so a running follower does not write an event per poll.
  - **The forced outcome is test-only state.** It is not in the payment view or events, which stay as the bank would
    show them.
- **Deviation:** the 6.6 row said the gateway would "follow its `ClockChanged` events"; it reads `GET /api/clock`
  only, for the reason above.
- **Mutation checks**, each made a test fail: a forced failure ignored; a forced completion still returned; the
  forced outcome not stored (the restart test); a following clock accepting changes; a follower moving backwards.
  Two first attempts were malformed (one did not compile, one could not move the clock back) and were redone.

**6.7 — liquidity provider ✅ done (2026-10-19)**
- **Delivered:**
  - `src/liquidity`: `LiquiditySpec` (every field optional, merged field by field with `liquidity.default`, then
    built-in defaults with `mode: off`) and `LiquiditySettings::ladder`, a pure function from reference price,
    inventory and settings to the ladder. Spread from the skewed mid, rounded away from it (with a millionth-of-a-tick
    tolerance, see below); levels stepping out; quantities in whole lots growing per level; the side that would grow
    the position dropped at `max_inventory`.
  - `liquidity` on instruments: API, configuration, events, storage (migration 017), `changes`. `liquidity:` in the
    configuration: `participant_id` (default `LP`), `emit_order_events` (default `false`), `default`.
  - In the exchange (`Provider`): the provider's orders are ordinary limit orders, so matching, storage, settlement and
    clearing apply unchanged; it is registered as a participant the first time it quotes. `maintain_liquidity` runs
    after every client order and cancellation, after instrument changes and on every tick. `requote` decides from the
    reference move against `requote_threshold_ticks`, a refill due after `refill_delay_ms` of simulated time, or a
    reason to pull (mode off, disabled, no reference). It replaces the ladder by cancelling the old orders and placing
    the new ones in one commit group: its own, or the caller's when one is open. A ladder identical to the resting one
    is left alone.
  - `commit_and_apply` drops the provider's order events before stamping when `emit_order_events` is off, and
    accounts its inventory from every execution it is party to. Metrics: `exchange_liquidity_quotes_total`,
    `_requotes_total`, `_fills_total`.
  - `openapi.yaml` (`Liquidity` schema), the README (Liquidity provider), the configuration guide, `config/default.yaml`.
  - Tests: `tests/liquidity.rs` (11), unit tests in `src/liquidity` (5), a YAML config test.
- **Decisions:**
  - **Re-quoting runs on commands, not on a timer alone.** After every order or cancellation the touched instrument
    is maintained; the tick handles time (reference moves, refill delays). On a frozen clock the provider's actions
    depend only on the commands, so a run reproduces byte for byte (tested), which a timer-driven re-quote would
    break.
  - **The provider's orders live in the orders table** even when their events are not published. Executions
    reference both orders, and recovery needs the book. D18 holds: its state is not stored, the inventory is
    recomputed from its trades (`Store::net_positions`) and the first quote after a restart replaces whatever ladder
    survived.
  - **Registered lazily**, at its first quote, so an exchange without liquidity has no extra participant.
  - **Floating-point tolerance.** `10000 × 1.003` is `10029.999999999998` in floating point. Without a tolerance a
    short provider's bid came out one tick low; the test for SR-8 caught it.
- **Deviation:** SR-9 (the stale and closed-market policy) is part of 6.9, as planned. Here the ladder is pulled only
  for mode off, disabled trading or a missing reference price.
- **Mutation checks**, each made a test fail: the provider's order events published; the inventory sign flipped; the
  re-quote threshold ignored; the refill delay ignored; a disabled instrument still quoted; the inventory not
  recovered; no maintenance after a client order; no inventory limit. Two first survived and exposed gaps in the
  tests. Every test had the provider selling, so a new test has clients selling to it. The "disabled" case also
  cleared the settings, so the ladder was pulled for `mode: off`; it now disables only, and asserts that no
  provider order is refused one by one.

**6.8 — market-data snapshot and stream ✅ done (2026-10-19)**
- **Delivered:**
  - `src/market_data`: per instrument `State` (what was last published, the last trade, the session volume, prints
    not yet published) and `State::publish`, which diffs the current top of book and reference price against what
    was last published and returns the messages: prints first, then `quote`, then `reference`, each with the next
    `mdSequence`. Each message is serialized once and shared by every subscriber (`Arc<Message>`).
  - In the exchange: `publish_market_data` after every order and cancellation (after the provider's re-quote), after
    instrument listings and changes, and on every tick; prints recorded in `commit_and_apply`. `Exchange::market_data`
    builds the snapshot, publishing pending changes first so its `mdSequence` lines up with the stream. At startup
    `load_market_data` rebuilds each instrument's last trade and its volume on the current business date from the
    executions table (`Store::trade_summary`).
  - `GET /api/marketdata[/{id}]` returns the full snapshot (reference with `stale`, `bestBid`/`bestAsk` with
    quantity, `lastTrade`, `sessionVolume`, `mdSequence`). `GET /api/marketdata/stream?instruments=` serves server-sent
    events (`event:` kind, `id:` `mdSequence`, `data:` JSON) from a tokio broadcast channel, filtered and conflated
    per subscriber; `400` for an unknown instrument or query field.
  - `market_data:` in the configuration: `conflation_interval_ms` (default 0, off) and `stream_buffer` (default 1024).
    Metrics: `exchange_market_data_messages_total{kind}`, `_catch_ups_total`, `_streams_closed_total`.
  - `Reference` gains `stale`, always `false` until a live source can be stale (6.9).
  - `openapi.yaml` (the stream operation; `MarketData` completed; `MarketDataQuote`, `MarketDataTrade`,
    `MarketDataReference` for the event bodies), the README, the configuration guide, `config/default.yaml`.
  - Tests: `tests/market_data.rs` (8), one in `tests/recovery.rs` (a failed group commit). `tests/openapi.rs`
    exercises the stream and validates every event's `data` against its kind's schema; `tests/price_sources.rs`
    asserts the full snapshot.
- **Decisions:**
  - **Published at command boundaries, as a diff against what was last published.** Not from individual book
    updates, so a half-replaced ladder or a partly matched order never reaches the feed, and a command that leaves
    the top of book unchanged sends no `quote`. On a frozen clock the feed depends only on the commands.
  - **Nothing is published before it is durable.** Inside a commit group (the dispatcher's normal path) the touched
    instruments are noted and published after `commit_group`. A failed commit reloads the books and rebuilds the last
    trade and volume from storage, so the group's trades never reach the feed or the snapshot. A subscriber sees the
    group's net change: its prints, then one quote.
  - **`mdSequence` is per instrument and in memory.** The feed is not durable, so it starts again from 0 with the
    service; a subscriber resynchronises from the snapshot. The last trade and session volume do survive, rebuilt
    from executions.
  - **The session is the business date** of the business-day calendar (`clearing.cutoff`, 6.5), so `sessionVolume`
    resets at the same cutoff that issues `BusinessDayClosed`.
  - **Slow subscribers:** the plan row's "conflated harder, then closed" is a two-stage rule. More than half of
    `stream_buffer` behind, the backlog collapses at once to the latest message per instrument and kind; a whole
    buffer behind (the broadcast channel's lag), the stream is closed. The exchange thread's `send` never waits.
  - **Trades conflate too** (latest print per interval). The plan said "conflated per instrument and kind"; prints
    left out stay in `/api/trades` and the event log.
  - **Message bodies are built with `serde_json::json!`** in `src/market_data` rather than `Serialize` structs in
    `api::model`, because the same body is shared by the snapshot and the stream and serialized once per message.
    `MarketDataView` in `api::model` is gone.
  - Conflation defaults to off, so tests and scenarios see every message; a browser client sets 100–500 ms.
- **Mutation checks**, each made a test fail: the quote republished unchanged; prints never published; no publish
  after a cancellation; the session volume never reset; market data not rebuilt at startup; the instrument filter
  ignored; no catch-up; a lagging subscriber not closed; conflation ignored; no publish on the tick; the snapshot not
  publishing pending changes first; publishing inside an open group; a rolled-back trade kept as the last trade.
  Three first survived and exposed gaps:
  - The cancellation test ran with background ticks, which publish every instrument every 250 ms and covered for
    the missing publish. It now runs without ticks.
  - No test read the snapshot while a change was still unpublished. A new one moves a synthetic walk with no tick
    running.
  - Reviewing the group path showed the feed published before `commit_group`, so a failed commit's trades would
    have been streamed. Fixed as above, with a test and two more mutations.

**6.9 — Finnhub source, stale policy ✅ done (2026-10-19)**
- **Delivered:**
  - `src/pricing/finnhub`: the feed task. It connects to the trades websocket (`{ws_url}/?token=`), subscribes and
    unsubscribes as the wanted symbols change, seeds every newly subscribed symbol from the REST quote endpoint
    (`X-Finnhub-Token` header), and refreshes any symbol quiet for `refresh_after_ms`. A batch of trades gives each
    symbol its latest trade. It reconnects with exponential backoff, each wait a random 50–100 % of the
    step, resetting after a connection that lasted, and subscribes everything again. REST calls are limited per
    sliding minute; HTTP 429, an unknown symbol (`c: 0`) and other failures are logged and counted, never fatal.
    `ApiKey` has a redacted `Debug` and scrubs the key from every logged error.
  - `PriceSourceKind::Finnhub`. The symbol is `referenceSymbol`, else `symbol`. `LiveFeed` is shared with the
    exchange: the latest price per symbol behind a mutex, plus the wanted set, which `PriceSources` keeps equal to
    the running live sources' symbols. The exchange adopts a new price at most `max_updates_per_second` times per
    instrument (the latest wins), rounds it to the tick, and marks the reference stale when nothing has arrived for
    `stale_after_ms` of real time. `sourceTimestamp` is the provider's.
  - SR-9: liquidity settings `stalePolicy` (`keep`, `widen`, `pull`; default `pull`) and `staleWidenFactor` (1–100,
    default 2). A change in staleness is a reason to re-quote. The snapshot's new `liquidity` field (`off`,
    `no-reference`, `quoting`, `kept`, `widened`, `pulled`) shows what the provider did when it last quoted.
  - Changing `referenceSymbol` restarts a live source (only a live one; a synthetic walk keeps its path).
  - `price_sources.finnhub` in the configuration; the feed runs only with a key (`api_key_file`, else
    `FINNHUB_API_KEY`). Metrics:
    `exchange_price_feed_connected`, `_reconnects_total`, `_updates_total{via}`, `_rest_calls_total{outcome}`.
  - New dependency `tokio-tungstenite` 0.30.0 (2026-07-11), with `rustls-tls-webpki-roots`. The service's normal
    dependencies enable only rustls's aws-lc backend, so `wss://` needs no explicit crypto provider.
  - `openapi.yaml`, the README (Finnhub live prices, stale policy), the configuration guide, `config/default.yaml`.
  - Tests: `tests/finnhub.rs` (8) against a local websocket and REST mock that checks the key as Finnhub does
    (D19), unit tests in `src/pricing/finnhub` (2). `tests/openapi.rs` now sends every liquidity field.
- **Decisions:**
  - **Free-tier limits** checked on 2026-10-19 against Finnhub's pricing page (D19): 60 REST calls a minute and 50
    websocket symbols, plus a 30 calls/second cap on all plans. They are the defaults for `rest_calls_per_minute`
    and `max_symbols`. The free tier is for personal, non-commercial use; the README and configuration guide say so.
  - **Staleness measures the source, not the market.** It is real time since anything arrived, websocket or REST.
    In a closed market the REST refresh keeps a price fresh while its `sourceTimestamp` stays at the last trade, so
    `stale_after_ms` must be longer than `refresh_after_ms` (checked at startup).
  - **Detectable limits are refused.** Exceeding `max_symbols`, or a `finnhub` source without a key, is a startup
    error for a declared instrument and a `400` from the API. Two instruments may share a symbol. The REST rate is
    only known at run time: skipped, logged, counted.
  - **The exchange never waits on the feed.** It reads the shared latest price on its own schedule, as for synthetic
    prices, so conflation and staleness are decided on the exchange thread.
  - **The key arrives as `FINNHUB_API_KEY`** (user decision, 2026-10-19): both `compose.yaml` and
    `examples/compose/compose.yaml` pass it through from the host's environment, empty when unset, which reads as
    no key. `api_key_file` stays as the alternative and wins when set. The environment lookup is a parameter of
    `FinnhubConfig::live_with`, so a unit test covers it without touching the process environment.
  - **`stalePolicy` defaults to `pull`**, the conservative choice: no quotes around a price nobody can vouch for.
  - **`liquidity` in the market data is recorded when the provider quotes**, not computed when the snapshot is read.
    Computing it showed `quoting` before the ladder was in the book; the tests caught that.
- **Changes outside the step:**
  - `openapi.yaml` declared the liquidity `mode` as `enum: [on, off]`, which YAML reads as booleans, so a client
    validating against the document would refuse `"mode": "on"`. Quoted, and the contract test now sends liquidity.
  - The dispatcher test `queue_wait_and_acknowledgement_latency_are_measured_from_enqueueing` asserted
    `ack >= wait + duration`. It failed twice in this step's runs: the caller records the acknowledgement once the
    reply wakes it, while the exchange thread records the duration after sending it. It now asserts `ack >= wait`.
- **Mutation checks**, each made a test fail: conflation ignored; never stale; no REST seed for a new subscription;
  no refresh of quiet symbols; no REST rate limit; REST without the key header; unwanted symbols recorded; the key
  not redacted; the symbol limit unchecked; `stale_after_ms` not checked against `refresh_after_ms`; a new
  `referenceSymbol` not restarting the source; `widen` ignored; `pull` ignored; a change in staleness not causing a
  re-quote; the provider's state not recorded at its quote; the liquidity `mode` enum unquoted again. Four first
  survived and exposed gaps:
  - The mock accepted any token. It now checks the key as Finnhub does (401, or a refused handshake).
  - The quiet-symbol check fires at once on connect and seeded every symbol, so the explicit seed was never tested.
    It matters for a symbol added later; the `referenceSymbol` test now runs with a 15 s check interval.
  - No test changed the REST quote under a silent websocket (a closed market). One does now.
  - With ticks running, the next tick recorded the provider's state anyway. A test without ticks reads the snapshot
    right after the first quote.
- **Not done here:** manual acceptance of SR-2 against the real Finnhub needs a key from the user (D19).

**6.9a — trade and settlement dates on executions ✅ done (2026-10-19)**
- **Delivered:**
  - `Execution` carries `trade_date` and `intended_settlement_date`. `settlement::TradeDating` (the business-day
    calendar and the settlement cycles) dates a command once; `MatchContext::dates` hands the result to the book,
    which stamps every fill. Stored with the execution (migration 018).
  - `tradeDate` and `intendedSettlementDate` on `TradeExecuted`, on both fill events (the maker's carries its
    `executionId`; the taker's the dates its executions share), on `Trade` (`GET /api/trades` and the order result).
  - The settlement simulator and the clearinghouse take the dates from the `TradeExecuted` payload
    (`TradeFacts::dates`) instead of computing their own. Only trades from before this step, whose events lack the
    dates, are still dated the old way.
  - At startup, executions without dates (stored before migration 018) are dated on the current calendar.
  - `openapi.yaml` (`TradeDate`, `IntendedSettlementDate`, required on `Trade`, `TradeExecuted` and the fill events),
    the README (Trade dates), the back-office guide.
  - Tests: `tests/trade_dates.rs` (4): SR-29's three acceptance cases, the two dates equal on `TradeExecuted`, both
    fill events, `GET /api/trades`, the order result, `SettlementPending` and both clearing statement lines; without
    clearing, in external and simulated mode, with a T+2 market; a changed cycle dating new trades only; the startup
    backfill. `tests/events.rs` asserts the
    payloads.
- **Decisions:**
  - **Stored, not computed on read.** A trade's dates must not move when the cutoff or a cycle is changed later; the
    settlement instructions already store theirs. A configuration change dates new trades only.
  - **Without clearing, settlement now dates by the business-day calendar too.** Before, the simulator used the UTC
    date of execution when clearing was off. SR-29 says the business-day rule does not depend on `clearing.enabled`,
    so a trade after the cutoff now belongs to the next business day in every configuration.
  - **The taker's fill event carries the dates** although it names no `executionId`: all executions of one command
    share them, being dated at one instant on one instrument.
  - **`schemaVersion` stays 1:** additive fields, as for `referenceSymbol` and `liquidity` before.
- **Note:** the requirement text reached this branch inside commit 3427344 (ports and with-your-app), committed by
  mistake with that work; its content is unchanged.
- **Mutation checks**, each made a test fail: the book ignoring the context's dates; dating ignoring the calendar;
  dating ignoring the market cycle; the service giving no calendar; the settlement simulator ignoring the execution's
  dates; fill events without dates; the taker's fill without dates; the settlement date stored as the trade date; no
  backfill at startup; the clearinghouse ignoring the execution's dates. Two first survived and exposed gaps. Settlement
  ignoring the dates was hidden by clearing, whose calendar gave the old path the same answer; a test now runs the
  simulator without clearing. Clearing ignoring the dates gives the same answer under one configuration;
  `a_changed_cycle_dates_new_trades_only` moves a market from T+1 to T+2 between a trade and its statement.

**6.10 — trading sessions, time in force ✅ done (2026-10-20)**
- **Delivered:**
  - `sessions:` in the configuration: per MIC, `open` and `close` local time in a `time_zone`, on weekdays
    (`simulator_kit::calendar::DailySession`, daylight saving followed). `src/sessions::TradingSessions` answers
    whether a market is open and when a `DAY` order accepted at a given instant expires.
  - Outside the session a client order is recorded as `REJECTED` with `MARKET_CLOSED` (`MatchContext::market_closed`,
    like `INSTRUMENT_DISABLED`); cancellations keep working; the liquidity provider's own orders are exempt.
  - `timeInForce` (`DAY`, `GTC`, `IOC`) on orders: request, `Order`, order event payloads, stored (migration 019).
    Left out, `DAY` on a market with a session and `GTC` otherwise; a market order is always `IOC` (`DAY` or `GTC` on
    one is a `400`). An `IOC` remainder is cancelled with `IOC_REMAINDER`.
  - `DAY` expiry: a schedule of resting `DAY` orders by expiry instant, run by the tick in time order with
    settlement, business-day closes (before them) and clearing. Each expiry is its own commit, status `EXPIRED`
    (remainder kept), `OrderExpired` stamped at the close. Rebuilt from the stored orders at recovery and after a
    failed group commit; an entry whose order is gone by then is dropped.
  - SR-9's closed-market half: liquidity settings `closedPolicy` and `closedWidenFactor` (default `pull`, 2), taking
    precedence over the stale policy; opening and closing are reasons to re-quote. The snapshot gains `session`.
  - The shared migration runner accepts `-- foreign_keys: off` migrations (SQLite's table-rebuild procedure),
    checked with `PRAGMA foreign_key_check` before commit. Migration 019 uses it to widen the orders table's status
    CHECK.
  - `openapi.yaml` (`TimeInForce`, `OrderExpired`, the new reasons and status, `session`, the closed policy), the
    README (Trading sessions and time in force), the configuration guide, `config/default.yaml`.
  - Tests: `tests/sessions.rs` (5), the contract test (a `DAY` order expiring at the cutoff, `IOC`, a refused market
    `GTC`), unit tests for `DailySession`, `TradingSessions`, the runner (3) and the 019 upgrade.
- **Decisions:**
  - **A market without a session is always open**, and an instrument without a MIC too: existing setups are
    unchanged, and `GTC` stays their default.
  - **`DAY` on a market without a session ends with the business day** (`clearing.cutoff`), so `DAY` means "this
    trading day" everywhere instead of being refused or silently `GTC`.
  - **Market orders are always `IOC`**; they never rested, and a `DAY` or `GTC` market order is refused rather than
    reinterpreted.
  - **`EXPIRED` is its own status**, as FIX `OrdStatus=C`, not a cancellation, which needed the table rebuild and so
    the runner change.
  - **The provider is not a client**: its orders bypass `MARKET_CLOSED`, so `widen` and `keep` work outside the
    session. A closed market takes precedence over a stale price.
  - **No session events**: the snapshot's `session` shows the state, and `OrderExpired` and the provider's re-quote
    mark the close. Holidays, half days and auctions are not modelled.
- **Mutation checks**, each made a test fail (all 16 on the first run): the market never closed; the provider not
  exempt; an `IOC` order resting; an `IOC` remainder reported as `MARKET_REMAINDER`; `DAY` not the default with a
  session; a market order taking any time in force; no expiry scheduled on submission; expiries not rebuilt at
  recovery; an expiry stamped when the clock move ran instead of at the close; expiries after the business day
  closes; the closed policy ignored; a close not causing a re-quote; sessions on weekends; `close_after` not strictly
  after; `DAY` never ending without a session; the snapshot always `open`.

**6.11 — `ClosingPriceIssued` ✅ done (2026-10-20)**
- **Delivered:**
  - At each business day's cutoff, in the same commit as `BusinessDayClosed` and right after it, one
    `ClosingPriceIssued` per instrument in ID order: `instrumentId`, `businessDate`, `closingPrice`,
    `closingPriceTicks`, `currency`, `basis` (`LAST_TRADE` or `REFERENCE`), `volume`. Aggregate the instrument,
    correlation the business date, `occurredAt` the cutoff. Exactly once with the business-day cursor.
  - `Store::day_trading`: per instrument, the last trade and the volume in the day's window.
  - `PriceSources::reference_at`: a reference price as of a past instant without moving the source; a synthetic walk
    already beyond it is replayed from its start in a copy.
  - `openapi.yaml` (the event and its schema), the README (Business days), the back-office guide.
  - Tests: `tests/closing_prices.rs` (2): both bases, the day's window (a trade after the cutoff counts the next
    day), order after `BusinessDayClosed`, exactly once across a restart; two seeded runs over three days with
    synthetic prices and the liquidity provider giving a byte-identical event log (SR-3's acceptance, closing prices
    included). A unit test for `reference_at`.
- **Decisions:**
  - **One per instrument that traded or has a reference price**, not only per traded instrument: the plan row says
    "per traded instrument" but also gives the reference price as the fallback, which only an untraded instrument
    needs. A portfolio can then be valued on a quiet day. An instrument with neither gets none, rather than carrying
    an old trade forward under a basis the requirement does not name.
  - **The reference price is read as of the cutoff.** A synthetic walk only steps forward, so a read on a running
    clock between the cutoff and the tick that handles it would otherwise move the closing price.
- **Mutation checks**, each made a test fail (all 6 on the first run): no closing prices; closing prices before
  `BusinessDayClosed`; trades ignored (always the reference); the window starting at the beginning of time; the first
  trade instead of the last; the reference read from the current walk. The last is caught by the unit test only: the
  race it guards against (a read on a running clock between the cutoff and its tick) cannot be staged reliably in an
  integration test, since a frozen clock's moves tick in the same command.

**6.12 — liquidity runtime control ✅ done (2026-10-20)**
- **Delivered:**
  - `GET /api/liquidity[/{instrumentId}]` (`src/api/liquidity.rs`): per instrument the provider's participant, its
    resolved settings and the instrument's own, its state, inventory, the reference it quoted around, its ladder (best
    first), the price source, the reference price with source and staleness, and the session.
  - `PATCH /api/liquidity/{instrumentId}`: settings field by field (`LiquiditySpec::patched`; `null` clears a field)
    and optionally `priceSource`. Merged on the exchange thread (`Exchange::patch_liquidity`), then applied through
    `update_instrument`, so it is stored, published as `InstrumentUpdated`, and re-quoted at once.
  - Scenario step `set_liquidity` and expectation target `liquidity`; `scenarios/liquidity-control.yaml` drains the
    ladder with a market order larger than it, refills it, widens the spread, switches the provider off and on, and
    moves the instrument from a fixed to a synthetic price.
  - `openapi.yaml` (`LiquidityStatus`, `LiquidityPatch`), the README, the scenario step table.
  - Tests: `tests/liquidity_control.rs` (4), the contract test (all three operations), the scenario through
    `tests/scenarios.rs`.
- **Decisions:**
  - **Field-by-field merge on its own endpoint**, unlike `PATCH /api/instruments`, which replaces `liquidity` as a
    whole: a scenario "widens the spread" without restating every other setting.
  - **Merged on the exchange thread**, so concurrent patches never lose each other's fields.
  - **A declared instrument gets its configuration back at the next start**, as every declared field does (6.1);
    runtime control is for the running service.
- **Fixed on the way:** a settings change alone did not re-quote the ladder. `requote` only re-quoted on a reference
  move, a refill, or a change in staleness or session, so a new `spreadBps` waited for the price to move. The
  provider now remembers the settings it quoted with, and a change re-quotes at once. The 6.7 tests did not see it:
  their settings changes also pulled the ladder.
- **Mutation checks**, each made a test fail: a settings change not re-quoting; a patch replacing instead of merging;
  an empty patch accepted; the price source ignored; the inventory shown as 0; bids worst first; no reference shown;
  the own settings shown as the resolved ones. (One first did not compile and was rewritten.)

**6.13 — replay source and recorder ✅ done (2026-10-20)**
- **Delivered:**
  - `src/pricing/replay`: `Replay` loads a file of `(timestamp, referenceSymbol, price, volume)` rows, CSV (`.csv`,
    header required) or JSON lines, with errors naming the line; `price_at(symbol, elapsed)` is the symbol's last row
    by then, `None` before its first, looping with a gap when asked. `Recorder` appends rows on its own thread.
  - Price source kind `replay`: the instrument plays its `referenceSymbol` (else `symbol`) from when its source
    starts; `sourceTimestamp` is when the row played. Refused without a file or without rows for the symbol.
  - `price_sources.replay` (`file`, `loop`, `loop_gap_ms`) and `price_sources.finnhub.record_to`: every adopted live
    price (after conflation, only on the exchange's own reads, never on `reference_at` copies) is recorded with the
    exchange's time and the trade's volume (now kept on `LivePrice`).
  - `recordings/` and `*.recording.{csv,jsonl}` are gitignored.
  - `openapi.yaml` (the kind), the README (Replay, Recording), the configuration guide, `config/default.yaml`.
  - Tests: `tests/replay.rs` (5): the clock anchor and a symbol before its first row, looping, SR-4's acceptance (at
    speed 60 the prices seen follow the recorded path; replaying a session with the provider and client orders twice
    gives a byte-identical event log, closing prices included), and the refusals. `tests/finnhub.rs` records a
    session from the mock and replays its path. Unit tests in `src/pricing/replay` (4).
- **Decisions:**
  - **Anchored where the source starts**, which is the clock's start for instruments listed at startup (SR-4's
    wording); a switch to `replay` mid-run then starts at the file's first row instead of somewhere inside it.
  - **`sourceTimestamp` is when the row played** on the exchange's clock, not the recorded time: a looping replay
    would otherwise go back in time.
  - **The recorder stamps the exchange's time** of adoption, so a recording replays the path the exchange actually
    used, conflation included.
  - **One file for all replayed instruments**, chosen by symbol, as recordings hold every symbol of a session.
- **Mutation checks**, each made a test fail (all 7 on the first run): the replay ignoring the clock; no loop; nothing
  recorded; any symbol accepted; `sourceTimestamp` fixed at the start; a row playing just after its time; no CSV
  header check.

**6.14 — market-data metrics, load profile with the provider ✅ done (2026-10-20)**
- **Delivered:**
  - **SR-15, per instrument** (label `instrument`): `exchange_reference_updates_total` (each new reference price
    published), `exchange_reference_stale` (1 while stale) and `exchange_reference_age_seconds` (simulated time
    since `sourceTimestamp`, as of the last publication); `exchange_market_data_messages_total` gains `instrument`;
    new `exchange_market_data_subscribers`, `exchange_market_data_sent_total{instrument,kind}` and
    `exchange_market_data_conflated_total{instrument,kind}`; `exchange_market_data_streams_closed_total` gains
    `instrument`. Every series now has a `# HELP` line, the provider's and the feed's included.
  - **Source health** was already there from 6.9 (`exchange_price_feed_connected`, `…_reconnects_total`,
    `…_updates_total{via}`, `…_rest_calls_total{outcome}`); rate-limit hits are the `rate_limited` (own limit) and
    `throttled` (HTTP 429) outcomes, now documented as such.
  - **SR-20:** `bench provider` runs the open loop at each `--rates` rate twice on the same workload: without, then
    with the provider quoting ACME around a generated, seeded replay file (a row every 100 ms, looping). The provider
    rows add its reference moves, re-quotes, orders placed and fills. Results in `bench/README.md` (two runs at
    1,000/2,000/4,000 orders/s, VM disk): about 40–50 µs more exchange-thread time per order; invisible in the ack up
    to 2,000/s; at 4,000/s client p50 +0.3–0.6 ms and p99 +2.5–5 ms, no refusals.
  - The README's `GET /metrics` list (now complete), alerts in `docs/operations.md`, `docs/benchmarking.md`.
  - Tests: `tests/market_data.rs` (3 new): subscribers per instrument and under each instrument of a multi-instrument
    stream, released on close; published, sent and conflated counts; a stream closed for falling behind; reference
    updates (a fixed price is one update), staleness and age. `tests/finnhub.rs`: the stale gauge goes to 1 and back,
    and updates count prices, not staleness changes.
- **Decisions:**
  - **Streams are labelled by the instruments they asked for**, `all` without a filter, and a multi-instrument
    stream counts under each, so a per-instrument dashboard sees every stream that carries the instrument. Summing
    over labels therefore overcounts streams; the README says so.
  - **"Reference updates" are new prices**, not every `reference` message: a change in staleness is visible on the
    stale gauge instead.
  - **Conflation is counted where it happens, in the subscriber,** so a subscriber that reads nothing has skipped
    nothing yet; its backlog is in the channel, and is either collapsed (counted) or closes the stream (counted).
  - **The bench stresses re-quoting** (re-quote on every tick of movement, refill at once) rather than modelling a
    quiet market, so the figure is an upper bound for these settings. Re-quotes come mostly from refills after fills
    (about 0.2 per client order), not from reference moves.
- **Mutation checks**, each made a test fail (all 9): every publication counted as an update; staleness never set;
  age always 0; a subscriber never released; subscribers always under `all`; conflated messages not counted as sent;
  every conflation counted, replacement or not; closed streams not labelled per instrument; published messages
  without the instrument label. (One mutation's pattern first missed after formatting and was rerun.)

**6.15 — cancel by client order id ✅ done (2026-10-21)**
- **Delivered:**
  - `DELETE /api/orders?participantId=…&clientOrderId=…` (SR-30). `CancelTarget` (`Order(id)` or `Client`) travels
    to the exchange thread with the cancel; `Exchange::order_id_of` resolves a client order ID within its
    participant with the lookup submission's idempotency check uses, then the cancel runs as a cancel by ID does. The
    same `OrderResult`, the same `OrderCancelled`, `409 order_not_active` for a second cancel.
  - `ExchangeError::UnknownClientOrderId`, answered `404 not_found` like an unknown order ID.
  - `openapi.yaml` (`cancelOrderByClientOrderId`), the README.
  - Tests: `tests/api.rs` `cancel_by_client_order_id` (SR-30's acceptance: cancelled by `C`, the same answer and
    `OrderCancelled` as a cancel by ID, a second cancel answering as a second cancel by ID, unknown `404`, another
    participant's order with the same client ID untouched, `400` without either parameter); a dispatcher test that
    queues the order and its cancel by client ID in one commit group and finds them answered from that group;
    `tests/openapi.rs` covers the operation's responses.
- **Decisions:**
  - **`participantId` is required** (settled with the user 2026-10-21): client order IDs are unique per participant
    only, and the API has no authentication to say who is calling.
  - **Resolved on the exchange thread, not by a read before dispatch.** A cancel queued right behind its order sees
    it, even inside the same open commit group, which is the race SR-30 describes.
  - **Cancels by client ID join commit groups** as cancels by ID do.
  - **Not done:** the scenario `cancel` step still names orders by scenario reference only; SR-30 does not ask for
    more.
- **Gates:** fmt, clippy, doc, `cargo test -j 2` all green. `tests/market_data.rs` flaked once
  (`subscribers_and_messages_sent_and_conflated_are_counted_per_instrument`, and once
  `the_snapshot_publishes_what_moved_since_the_last_tick_first`); it flakes on `main` as well (1 run in 6), so it is
  not this step's.
- **Mutation checks**, each made a test fail (all 4): a client order ID never found; an unknown client order ID
  answered `409`; cancels left out of commit groups; the lookup ignoring the participant.

**6.16 — the execution on every fill event ✅ done (2026-10-22)**
- **Delivered:**
  - `OrderPartiallyFilled` and `OrderFilled` carry, for both sides, the execution they report: `executionId` (before
    only on a resting order's), `lastQuantity`, `lastPriceTicks` and `lastPrice` (SR-31), next to `tradeDate` and
    `intendedSettlementDate`. `events::fill_payload` builds every fill payload; `order_payload` no longer takes an
    execution ID.
  - An incoming order gets one fill event per execution instead of one after them all. Each follows its
    `TradeExecuted` and the resting order's fill event, and carries the order's running totals after that execution
    (status `PARTIALLY_FILLED`). The last one carries the order's resulting state, as the single event did. A market
    or IOC remainder's `OrderCancelled` still comes last.
  - `openapi.yaml`: the four fields on `OrderEventPayload`, required on both fill events. The README's event table
    and event order.
  - Tests: `tests/events.rs` `every_fill_event_names_its_execution` (SR-31's first two acceptance cases, at the
    builder) and the sweep test's new order; `tests/fill_executions.rs` (all three acceptance cases through the API:
    the fill events, `TradeExecuted` and `OrderResult.executions[]` agree on ID, quantity and price).
- **Decisions:**
  - **Event order per execution: `TradeExecuted`, the resting order's fill, the incoming order's fill.** SR-31 asks
    for the incoming order's events in execution order; interleaving them puts every fill event next to its trade.
  - **`schemaVersion` stays 1:** the fields are additive, as before (6.3, 6.9a). A consumer that relied on one fill
    event per incoming order sees more of them, which it already had to handle for resting orders.
  - **The API documents go to 0.3.0** (both simulators, the five places the contract test checks, and the example
    consumer's pom), since the exchange document changed. The payment gateway's document changes in its version
    only.
  - The liquidity provider's filter (`emit_order_events: false`) drops its fill events by `participantId` as before.
- **Deviation:** `tests/faults.rs` `random_faults_are_reproducible_in_a_scenario` now uses fault seed 4 instead of 3.
  Delivery IDs derive from event sequences, so the extra fill events re-draw every fault. With seed 3 the scenario
  drew no `duplicate`, which its `expect` step needs (it failed twice in a row, so this was not a flake). What the test
  checks, two identical runs, is unchanged.
- **Gates:** fmt, clippy (`-D warnings`), doc, `cargo test -j 1 -p exchange-simulator` (all 40 targets) green; the
  payment gateway's `tests/openapi.rs` green after its rendition was rewritten for 0.3.0.
- **Mutation checks**, each made a test fail (all 6): the incoming order's running totals not advanced; its
  intermediate status left `OPEN`; one incoming fill event after all executions (the old behaviour); `lastPriceTicks`
  from the order's limit price; `lastQuantity` as the running total; every incoming fill event naming the first
  execution.

**6.17 — the business day on `OrderExpired` ✅ done (2026-10-22)**
- **Delivered:**
  - `OrderExpired` carries `businessDate` (SR-32). `TradingSessions::day_expiry` returns the business day with the
    expiry instant: with a session, the session's local date of the close; without one, the business date the order
    was accepted in on the business-day calendar (`Config::business_calendar`, the calendar `BusinessDayClosed`
    uses), whose cutoff is the expiry. The expiry queue keeps the date, and `Command::Expire { business_date }` hands
    it to the event builder, so recovery, which rebuilds the queue from the stored orders, dates expiries the same way.
  - `openapi.yaml`: `businessDate` on `OrderEventPayload`, required on `OrderExpired`. The README's event table.
  - Tests: `tests/sessions.rs` `an_expired_order_names_the_business_day_that_ended` (SR-32's acceptance, with a
    17:30 Los Angeles cutoff that falls on the next day in UTC), `businessDate` asserted in both existing expiry tests,
    and `sessions.rs` unit cases after the close and for a session whose close is past midnight UTC.
- **Decisions:**
  - **The date is decided when the expiry is scheduled, not derived from the expiry instant.** At the cutoff instant
    the calendar already answers the next business day, which is SR-32's point: the date takes the calendar.
  - **No version bump of its own:** the documents are already at 0.3.0 on this branch and 0.3.0 is not published.
- **Gates:** fmt, clippy (`-D warnings`), doc, `cargo test -j 1 -p exchange-simulator` green except
  `tests/market_data.rs` (`subscribers_and_messages_sent_and_conflated_are_counted_per_instrument`), the known flake
  (1 run in 6 on `main`): it failed 2 of 10 runs here and passed the other 8, and neither the market-data code nor
  its tests use the fill or expiry events.
- **Mutation checks**, each made a test fail (all 5): the session's date taken in UTC; the cutoff's date taken from
  the expiry instant on the calendar; the cutoff's UTC date; `businessDate` left out; the event dated by the close's
  UTC date (survived the first test set, where every close fell on the same UTC date, hence the Los Angeles cutoff).

**6.18 — value dates on payments ✅ done (2026-10-22)**
- **Delivered:**
  - `valueDate` on the gateway's payment payload (SR-33): `PaymentPolicy` holds the bank's business-day calendar
    (`Config::business_calendar`, `statement.cutoff` in `statement.time_zone`, now built whether or not statements
    run), and a completion or return sets `Payment::value_date` to the business date of its booking. Stored in
    `payments.value_date` (migration 005, `/health` `schemaVersion` 5); `store::date_undated_payments` dates the
    completed and returned payments stored before it at startup.
  - `openapi.yaml`: `valueDate` on `PaymentFields` (nullable, always present), a date on `PaymentCompleted` and
    `PaymentReturned` (`Booked`). The gateway README, the back-office guide.
  - Tests: `tests/statements.rs` `completed_and_returned_payments_carry_their_bookings_value_dates` (SR-33's
    acceptance: completed after Tuesday's cutoff, valued Wednesday as its Wednesday statement entry; the return
    valued Thursday as its entry; `GET /api/payments` and `/{id}` show the latest) and
    `payments_stored_before_they_carried_value_dates_are_dated_at_startup`.
- **Decisions:**
  - **Stored, not derived when shown:** a later calendar change (SR-35's follow mode, a configuration edit) must not
    move a value date away from the statement entry already drafted for it.
  - **The API documents go to 0.4.0** for this branch (6.18–6.20): 0.3.0 is on `main` and installed locally.
- **Gates:** fmt, clippy (`-D warnings`), doc, `cargo test -j 1 -p payment-gateway` (all 8 targets) green; the
  exchange's `tests/openapi.rs` green after its rendition was rewritten for 0.4.0 (its code is unchanged).
- **Mutation checks**, each made a test fail (all 4): the completion left undated; the return keeping the
  completion's date; the completion dated by its UTC date; no dating at startup.

**6.19 — event-log reads by several types ✅ done (2026-10-22)**
- **Delivered:**
  - `simulator_kit::api::events` (SR-34): `EventRead::parse` reads `after`, `limit` and `eventType` from the raw query,
    `eventType` repeated or comma-separated (`form_urlencoded`, already in the tree through `url`; axum's `Query`
    cannot collect repeated keys), each type checked against the service's `EVENT_TYPES`; `response` adds the
    `Event-Log-Scanned-Through` header. `outbox::read_events` returns an `EventPage` with `scanned_through`. Both
    services' `GET /api/events` use them; the exchange's `EventQuery` is gone.
  - `scanned_through` is the last returned event's sequence when the page is full, else the log's head when the read
    began (or `after`, if further). Without a filter that is the last returned event's sequence, or the head when none
    is returned, as SR-34 says.
  - Both `openapi.yaml`: `eventType` an array (`style: form`, `explode: true`, commas described), the header on `200`.
    Both READMEs, the webhook receivers guide.
  - Tests: `tests/event_reads.rs` (SR-34's acceptance on the exchange: two types in sequence order, repeated, comma
    and encoded-comma forms; a read past the last match returns none with the header at the head; a full page; an
    unfiltered empty read; unknown types `400`), the gateway's
    `events_are_read_by_several_types_with_how_far_the_read_looked`, and the parser's unit tests in the kit.
- **Decisions:**
  - **The head is read before the page and bounds it.** Read after, an event committed between the two queries would
    lie below the reported head but outside the page, and a reader continuing from the header would skip it.
  - **No index on `event_type`:** a filtered read walks the log by sequence. An index would add a write to every event
    on the exchange's hot path and a migration in both services; with the header, a reader scans each stretch once.
  - **Deviation:** SR-34 says an unknown type is a `400` "as today". It was not: an unknown type matched nothing and
    answered `200 []`. It is a `400` now, as SR-34 asks. Unknown query parameters stay `400`.
- **Gates:** fmt, clippy (`-D warnings`), doc for the kit, the gateway and the exchange; `cargo test -j 1` of the kit
  (`--all-features`), the gateway (8 targets) and the exchange (41 targets) green.
- **Mutation checks**, each made a test fail (all 5): scanned through the last returned event only; a full page
  claiming the head; no comma separation; a repeated `eventType` replacing the earlier; unknown types accepted. The
  head being read before the page is not mutation-checked: the race it closes cannot be staged deterministically.

**6.20 — holidays, one calendar for both simulators ✅ done (2026-10-22)**
- **Delivered:**
  - `simulator_kit::calendar::BusinessDays` (SR-35): weekdays less holidays, shared cheaply (`Arc`), with
    `is_business_day`, `add_business_days`, `next_business_day` and `previous_business_day`. It replaces the
    weekday-only free functions, so no caller can count business days without the holidays. `CutoffCalendar` and
    `DailySession` carry one (`with_days`) and are `Clone`, no longer `Copy`.
  - Exchange: `clearing.holidays` (`Config::business_days`), on the business calendar, the settlement policy
    (`SettlementPolicy::business_days`: trade dating, intake, delays and corrections), clearing and the sessions;
    `sessions.<MIC>.holidays` overrides them per market (`[]` trades every weekday). Business days, clearing
    statements and closing prices iterate with the calendar's `next_business_day`, so a holiday is never closed.
    `GET /api/calendar?from=&to=` (at most 3700 days): `cutoff`, `timeZone`, `businessDays` with `cutoffAt`,
    `holidays`.
  - Gateway: `calendar.mode: own | follow` (`calendar.follow.url`, else `clock.follow.url`). In `follow` the gateway
    reads the exchange's clock, then its calendar from about a year before to nine years after, at startup, before
    recovery, retrying every second until the exchange answers; payments (value dates, return delays) and statements
    use it. `App::start` is now `async` for that read. Statements and return delays count business days with the
    calendar's holidays in both modes.
  - The `back-office` and `with-your-app` examples set `calendar.mode: follow`. Both `openapi.yaml` (the exchange's
    `getCalendar`, `BusinessCalendar`), both READMEs, both default configurations.
  - Tests: the kit's `holidays_are_not_business_days` and `a_holiday_has_no_cutoff_and_closes_no_session`;
    `tests/holidays.rs` (SR-35's exchange acceptance with Thursday 2030-01-10 a holiday and T+1: a Wednesday trade
    settles Friday, also in its `SettlementPending`; no `BusinessDayClosed`, `ClosingPriceIssued` or clearing statement
    for Thursday; XCSE closed on Thursday, XNAS with `holidays: []` trading, its Thursday trade dated Friday and
    settling Monday; the calendar endpoint and its `400`s); the gateway's
    `following_the_exchanges_calendar_skips_its_holidays` (against a stand-in exchange: completed Wednesday, valued
    Wednesday, returned one business day later on Friday, no statement for Thursday, the exchange's cutoff and time
    zone over the gateway's own), and the missing follow URL refused at startup.
- **Decisions:**
  - **The calendar is read once, at startup, and the gateway waits for it.** A gateway that started on its own
    calendar and switched later could date the same day two ways. Holidays change only with an exchange restart, so
    the gateway is restarted after changing them (documented).
  - **The gateway's return delay still counts from the completion's UTC date**, as before, now skipping holidays; only
    SR-35's holiday rule was asked for.
  - **A session inherits `clearing.holidays`**, as SR-35 says, rather than having none by default.
  - **No cross-service test:** the gateway's test uses a stand-in exchange serving `/api/calendar` in the shape the
    exchange's contract test checks against the document.
- **Gates:** fmt, clippy (`-D warnings`), doc for the kit, the gateway and the exchange; `cargo test -j 1` of the kit
  (`--all-features`), the gateway (8 targets) and the exchange (42 targets) green.
- **Mutation checks**, each made a test fail (all 7): holidays counted as business days; `clearing.holidays` not
  read; settlement counting weekdays only; sessions not inheriting the holidays; the gateway's payments, and
  separately its statements, keeping its own calendar in follow mode; the calendar endpoint listing holidays outside
  the range (survived the first test, which had no holiday outside it; Christmas was added).

**6.21 — trade corrections and busts ✅ done (2026-10-22)**
- **User decisions (2026-10-22):** a bust, or a correction lowering the quantity, does not reinstate the orders:
  their filled quantity drops, the quantity is recorded as busted, and nothing goes back on the book; a `FILLED` order
  whose fills are all busted becomes `CANCELLED`. Corrections may move the price to any tick and the quantity only
  down.
- **Delivered:**
  - `POST /api/trades/{executionId}/correction` (`priceTicks`, `quantity`, `reason`) and `/bust` (`reason`) (SR-36),
    through the dispatcher (`Request::AdjustTrade`, outside commit groups) to `Exchange::adjust_trade`. One commit
    (`Store::commit_trade_adjustment`): the execution corrected in place or marked `BUSTED` (`executions.status`,
    migration 020), both orders' `busted_quantity` and status, the events, the settlement instruction's answer, and the
    execution's scheduled adjustment removed.
  - `Order::busted_quantity`: `filledQuantity` is quantity − remaining − busted; `bustedQuantity` on every order
    payload and `Order` view. A resting order's state is amended in the book (`OrderBook::amend`), its remainder and
    place untouched. `Trade` gains `status` (`EXECUTED`, `CORRECTED`, `BUSTED`).
  - Events `TradeCorrected`/`TradeBusted` (aggregate the execution) and per order `OrderFillCorrected`/
    `OrderFillBusted` with the order's running totals and SR-31's execution fields (`previousLast*` on a correction);
    correlation ID the execution; the provider's order events filtered as before.
  - `SettlementSimulator::adjust`: a bust cancels the instruction (`SettlementCancelled`, `TRADE_BUSTED`); a
    correction recomputes the amount (`SettlementCorrected`, `TRADE_CORRECTED`, `previousQuantity`,
    `previousPriceTicks`), keeping the status and due transition, a settled instruction becoming `CORRECTED`. Rejected,
    failed and cancelled instructions are left alone.
  - Clearing drafts from each execution's current state (corrected values, busted ones left out); issued statements
    are not reissued. The provider's inventory moves back by the busted quantity; its net positions skip busted
    executions.
  - Seeded: `trades.seed`, `correct_probability`, `bust_probability`, `max_correction_days`. Drawn per execution at
    the trade and stored with it (`trade_adjustments`), due at a seeded instant before the cutoff
    `max_correction_days` business days after the trade date, run by the tick in time order (before that instant's
    business-day close), reasons `SIMULATED_BUST` and `SIMULATED_CORRECTION` (one tick).
  - `openapi.yaml` (two operations, `TradeAdjustment`, four events and webhooks, the settlement reasons), the README,
    the default configuration. The API documents go to 0.5.0 for this branch (6.21–6.23).
  - Tests: `tests/trade_corrections.rs` (SR-36's acceptance: a bust's orders, events to both members, the cancelled
    settlement, `409` after; a correction on the trade, the fills and the settlement amount, a quantity correction,
    the `400`s and `404`; statements drafted after a correction and not reissued after a bust; seeded busts and
    corrections across a restart, within their window); the contract test corrects and busts a trade.
- **Decisions:**
  - **Market data and closing prices are not adjusted:** the last trade and session volume keep the original prints.
  - **A correction keeps a pending instruction pending**: only its amount changes; SR-36 asks only that settlement
    follows.
  - **Seeded corrections move the price by one tick** (down unless that leaves no price); seeded busts and corrections
    never touch the quantity.
- **Gates:** fmt, clippy (`-D warnings`), doc, `cargo test -j 1 -p exchange-simulator` (43 targets) green; the
  schema test lists `trade_adjustments`. The gateway's contract test green at 0.5.0 (its code is unchanged).
- **Mutation checks**, each made a test fail (all 8): the orders keeping their fills; a fully busted `FILLED` order
  staying filled; the resting order not amended in the book (survived until the test also checked the later fill's
  event, since storage alone was right); settlement not following; statements using the original trade, and keeping
  busted ones; the quantity allowed to go up; seeded adjustments never scheduled.

**6.22 — exchange fees ✅ done (2026-10-22)**
- **Delivered:**
  - `crate::fees::FeeSchedule` (`fees:`, SR-37): `maker_bps`, `taker_bps`, `minimum` (major units of the instrument's
    currency), `participants` overriding rates field by field, `exempt`. A side pays its rate of the execution's value
    (price ticks × tick size × quantity), rounded half up, at least the minimum; the resting order's side is the maker,
    the incoming order's the taker. Free by default.
  - `Execution::buyer_fee_minor` and `seller_fee_minor` (migration 021), set as the trade is committed and repriced by a
    correction (the later of the two orders stays the taker); a busted execution pays none.
  - `buyerFee`/`sellerFee` (`amount`, `amountMinor`, `currency`) on `TradeExecuted`, `TradeCorrected` and every
    `Trade`; `fee` (the order's own side's) in an order result's executions; `lastFee` on every fill event, the
    correction and bust ones included.
  - Clearing: each statement line's `fee`/`feeMinor`, each obligation's `feesNet`/`feesNetMinor`, the sum of its
    lines' fees, from the `TradeExecuted` payload and the execution's current fees. Statements stored before 6.22
    read with zero fees (`serde(default)`).
  - `openapi.yaml` (`Fee`, the fields above), the README's Fees section, the default configuration.
  - Tests: `tests/fees.rs` (SR-37's acceptance: the fees on the fill events, `TradeExecuted`, the result and the
    statement, summing to `feesNet`; the minimum, a participant's own rate, an exempt participant, fees apart from
    `cashNet`; a correction repricing them) and the schedule's unit tests.
- **Decisions:**
  - **Fees are not part of the settlement cash:** `cashNet` and the settlement instruction's amount stay the trade's
    value, as a clearinghouse bills fees separately; `feesNet` is reported beside them.
  - **No negative rates (rebates):** SR-37 does not ask for them.
- **Gates:** fmt, clippy (`-D warnings`), doc, `cargo test -j 1 -p exchange-simulator` (44 targets) green after
  `tests/events.rs`'s exact `TradeExecuted` payload gained the (zero) fees.
- **Mutation checks**, each made a test fail (all 6): no minimum; nobody exempt; maker and taker swapped for the
  buyer; `lastFee` from the other side; `feesNet` not summed; a correction keeping the old fees.

**6.23 — corporate actions ✅ done (2026-10-22)**
- **User decision (2026-10-22):** holdings are contractual: a participant's net quantity over its executions that are
  not busted and settle on or before the date in question, the same in every settlement mode.
- **Delivered:**
  - `crate::corporate_actions` (SR-38): `ActionSpec` (configuration and API), `CorporateAction` validated and keyed
    `CA:<instrument>:<kind>:<date>`, `holdings` (scaled by splits applied after each execution, without losing a
    fraction between splits), `split_price` (to the nearest tick, at least one) and `split_quantity` (rounded down).
  - Stored in `corporate_actions` (migration 022) with `Store::commit_corporate_action`; `POST`/`GET
    /api/corporate-actions`; `corporate_actions:` in the configuration, announced once at startup and after a reset.
  - The tick pays a dividend at 00:00 UTC on its pay date (`DividendPaid` per positive holding at the record date) and
    applies a split at 00:00 UTC on its effective date: resting orders scaled and rebuilt in time priority
    (`OrderBook::replace_resting`), one left with nothing cancelled; `PriceSources::apply_split` scales published prices
    of sources that are not live, restored at startup from the applied splits; the provider re-quotes; `SplitApplied`
    per participant with holdings or resting orders, listing its adjusted orders.
  - `openapi.yaml` (two operations, `CorporateAction`, three events and webhooks), the README, the default
    configuration.
  - Tests: `tests/corporate_actions.rs` (SR-38's acceptance: a dividend on 100 settled shares paid as 100 × the amount,
    a holder settling after the record date and a short seller paid nothing; a 2:1 split doubling a resting order and
    halving its price, the book, the reference price across a restart, `SplitApplied`; the `400`, `409` and `422`;
    configured actions announced once across a restart), the module's unit tests; the contract test announces, pays
    and applies them.
- **Decisions:**
  - **Due at 00:00 UTC** on the pay or effective date, as settlement is: before that day's trading.
  - **`SplitApplied` lists the participant's adjusted orders** so a member that tracks orders by events sees the
    change; there is no separate order event.
  - **Not adjusted:** trades already made, settlement instructions, market data prints and closing prices before the
    split.
  - **Deviation:** the contract test found nothing wrong with a `$ref` to a missing response component until a call
    exercised it; the operation now uses the existing `Unprocessable`.
  - **Deviation:** installing 0.5.0 (`api-specs/check.sh`) failed: the split ratio's `examples` keyword is OpenAPI 3.1
    only and passed into the 3.0 rendition, which openapi-generator rejects. Replaced by a description; both clients
    compile from the 3.0 renditions again. `check.sh` belongs in the gates of any step that changes a document.
- **Gates:** fmt, clippy (`-D warnings`, after naming `AppliedSplit` for a complex type), doc, `cargo test -j 1 -p
  exchange-simulator` (45 targets) green.
- **Mutation checks**, each made a test fail (all 8): holdings ignoring the settlement date; short holders paid; the
  amount not per share; prices not split; the reference not split when applied, and not after a restart; configured
  actions announced at every start; the book not rebuilt.

**6.24 — participant filter on the event log ✅ done (2026-10-23)**
- **Delivered:**
  - `simulator_kit::webhooks::involves`, the participant filter's rule, now shared by `Subscription::involves` and
    the event-log read (SR-39), so the two cannot drift apart.
  - `simulator_kit::api::events`: `EventRead::parse` reads `participant`, repeated or comma-separated, each ID 1 to 64
    characters and not blank, at most 100 (the limits of a subscription's `participants`); `EventRead::filter` builds
    an `outbox::EventFilter` from the service's `Parties` and is a `400` where the service has none.
  - `outbox::read_events` takes an `EventFilter` (types, participants). With participants the rows are read lazily
    without an SQL limit, filtered by the service's `Parties`, and the read stops at the page's last event;
    `scanned_through` keeps its SR-34 meaning (the last returned event's sequence on a full page, else the head).
  - The exchange's `GET /api/events` passes `events::parties`; the gateway's refuses `participant`.
  - The exchange's `openapi.yaml` (the `participant` parameter), its README and the webhook receivers guide, the
    gateway README. The API documents go to 0.6.0 (both crates, both documents, `api-specs/pom.xml`, the example
    consumer); both 3.0 renditions regenerated.
  - Tests: `tests/event_reads.rs` `a_member_reads_only_its_own_statements_and_continues_past_the_others` (SR-39's
    acceptance: `participant=DEMO-BROKER&eventType=ClearingStatementIssued` returns the firm's statement and not its
    counterparties', the header at the head, and the next read from it returns nothing) and
    `the_participant_filter_follows_the_subscription_rule` (against the unfiltered log: events naming no participant
    kept, repeated, comma and encoded-comma forms, a full page and its continuation, `400`s); the gateway's events
    test refuses `participant`; unit tests for the parser and `read_events` in the kit.
- **Decisions:**
  - **Filtered in Rust, not SQL:** the participants come from the service's `Parties` function, the one webhook
    filters use. A `json_extract` clause would repeat that function in SQL and could drift from it. The read walks the
    log by sequence, as SR-34's type filter already does, and the header spares a reader scanning a stretch twice.
  - **Commas separate IDs, as for `eventType`.** A participant ID containing a comma cannot be filtered by; no
    configured or test participant has one.
  - **The acceptance test's counterparty is an ordinary member (`C`), not `LP`:** `LP` is the built-in provider's ID,
    whose API orders are not published and follow the provider's quoting, so a test cannot trade as it through the
    API. The filter does not depend on who the other member is.
- **Gates:** fmt, clippy (`-D warnings`), doc for the kit, the gateway and the exchange; `cargo test -j 1` of the kit
  (`--all-features`, 45 tests), the gateway (8 targets) and the exchange (45 targets, 344 tests) green;
  `M2_DIR=$HOME/.m2 api-specs/check.sh` green (0.6.0 installed to `~/.m2`, both clients compile).
- **Mutation checks**, each made a test fail (all 9): events naming no participant dropped; the SQL limit kept with a
  participant filter; the participant filter ignored in `read_events`; no comma separation; a repeated `participant`
  replacing the earlier; no 100-ID bound; a participant filter accepted without `Parties`; the exchange's store
  dropping the filter; the gateway not refusing it.

### Milestone 6 status

All steps of the milestone are done (6.1–6.14 with 6.9a, 2026-10-18 to 2026-10-20). Not planned: SR-18 (FX, LATER).
SR-30 (cancel by client order id) was added on 2026-10-21 and done as step 6.15 the same day.
SR-31 (the execution on every fill event) and SR-32 (the business day on `OrderExpired`) were added on 2026-10-22
and done as steps 6.16 and 6.17 the same day.
SR-33 to SR-35 (value dates, multi-type event reads, holidays) were added on 2026-10-22 and done as steps 6.18–6.20
the same day; SR-36 to SR-38 (LATER) were done as 6.21–6.23 at the user's request, also on 2026-10-22.
SR-39 (participant filter on the event log) was added on 2026-10-23 and done as step 6.24 the same day.
Still on hold from Milestone 4: 4.6d (the containerized benchmark).

**SR-2 manual acceptance against the real Finnhub ✅ done (2026-10-20, D19).** `config/finnhub-market.yaml` (40
symbols), the key from `api_key_file` (outside the repository), the provider on with `stale_policy: pull`, at 07:30
New York time (US market closed, crypto trading). Within a minute: connected, all 40 instruments priced and none
stale, the provider quoting every one; the crypto pairs and pre-market MSFT followed the websocket (457 websocket
updates, BTCUSD 63 reference moves in a minute), the other stocks were seeded over REST with the previous close (77
REST calls, all `ok`, within 60 a minute). A client market order on BTCUSD filled against the provider. The key
appeared in no answer (`/api/marketdata`, `/api/instruments`, `/api/liquidity`, `/metrics`, `/health`) and not in the
log. Reconnects and staleness were not staged against the real service; the mock tests cover them.

## Beyond the milestones

**Running with an app in another project ✅ done (2026-10-19, requested by the user)**
- **User decision:** the other project uses images built on the same machine, referred to by tag.
- `scripts/build-images.sh` (workspace root) builds `exchange-simulator:<TAG>` and `payment-gateway:<TAG>` (default
  `dev`), both or one, from the workspace root.
- `examples/with-your-app`: both services from local images (`pull_policy: never`) next to a stand-in app (the
  sample receiver), with configs: a virtual clock in real time with operator control, three synthetic instruments
  quoted by the liquidity provider, simulated settlement and clearing, the gateway following the exchange's clock,
  both delivering signed webhooks to `app`. `EXCHANGE_PORT`, `GATEWAY_PORT`, `APP_PORT`, `EXCHANGE_IMAGE`,
  `GATEWAY_IMAGE` override.
- `docs/running-with-your-app.md`: build, try, move into your project (or keep a separate project on a shared
  network), secrets, clocks, ports. Linked from the guide index, getting started and the gateway README.
- **Checks:** both example configs parse in unit tests (one per crate); the e2e test
  `the_with_your_app_example_runs_from_local_images` brings it up healthy, trades against the provider, sees signed
  deliveries from both services, and freezes the clocks together. The script was run for real.
- **Found on the way:** the build script's image summary filtered on leading spaces that `docker image ls` strips;
  fixed with reference filters. A follower clock freezes up to one poll interval ahead of the exchange, since it
  never runs backwards (by design since 5.4b); the guide says so, and the test allows it.

**Configurable ports in containers ✅ done (2026-10-19, requested by the user)**
- `compose.yaml` maps `${EXCHANGE_PORT:-8080}:8080`, like the example Compose files (which already took
  `EXCHANGE_PORT` and `GATEWAY_PORT`).
- Both images' health checks read the port from `EXCHANGE__SERVER__BIND` / `GATEWAY__SERVER__BIND` (falling back to
  8080 / 8081), so overriding the bind inside the container no longer leaves the container unhealthy. Checked under
  the image's `dash` for an unset, an IPv4 and an IPv6 bind, and on the rebuilt image with the bind moved to 9090.
- The payment gateway's `GATEWAY_CONFIG` now treats empty as unset, as `EXCHANGE_CONFIG` does.

**Finnhub market file ✅ done (2026-10-19, requested by the user)**
- **Delivered:** `config/finnhub-market.yaml`, a configuration file for `EXCHANGE_CONFIG`: 40 instruments on
  `price_sources.default.kind: finnhub`. 37 are large US stocks and ETFs (19 on XNAS, 17 on XNYS, SPY on ARCX); 3
  are Binance crypto pairs (`BINANCE:BTCUSDT`, `ETHUSDT`, `SOLUSDT` as `reference_symbol`, listed in USD) that trade
  around the clock. 40 symbols stay within the free tier's 50. The liquidity provider is left off, with a commented
  block to turn it on. The image ships the file at `/etc/exchange/finnhub-market.yaml`, and `compose.yaml` passes
  `EXCHANGE_CONFIG` through.
- **Change:** an empty `EXCHANGE_CONFIG` now counts as unset (Compose passes an unset variable as empty); before,
  the service tried to open a file named `""`.
- **Checks:** a unit test loads the file over the defaults (40 instruments, each valid under the strict identifier
  policy, no symbol twice, within `max_symbols`); `tests/finnhub.rs` starts the service with it against the mock and
  sees every symbol subscribed. The image itself was not rebuilt.
- **Choices:** no ISINs (optional, and a wrong one would pass the check digit unnoticed); Walmart left out because
  its listing moved between exchanges recently; BRK.B left out over its dotted symbol.

**OpenAPI specifications ✅ done (2026-10-17, requested by the user)**
- **Delivered:** `exchange-simulator/openapi.yaml` and `payment-gateway/openapi.yaml`, OpenAPI 3.1, written by hand,
  served by each service at `GET /openapi.yaml`. Each describes every route, the `/test` routes under a
  `test-control` tag, every error response, and every event type in the top-level `webhooks` section with its
  payload schema. Response and event schemas are strict (`additionalProperties`/`unevaluatedProperties: false`).
  The webhook, clock and reset parts are identical in both documents.
- **Checks:** `simulator-kit` gains a `contract` feature (dev-dependency only: `jsonschema` =0.58.5, the newest
  release at least two weeks old, plus `serde-saphyr` and `regex`). Each service's `tests/openapi.rs`:
  - compares the routes mounted in its sources with the document's operations;
  - exercises every operation (`uncovered()` must be empty), validating each request expected to succeed and every
    response, its status included, against the document;
  - emits every event type and validates each against its `webhooks` schema;
  - in the exchange's suite, checks the shared paths and components are identical in the two documents.
  Both documents also pass `openapi-spec-validator` 0.7.1.
- **Mutation checks**, each made a test fail: a response field renamed; a `TradeExecuted` payload field renamed;
  an undocumented route; a required payment field dropped; an undocumented status (`202`); the shared part edited in
  one document only.
- **Change:** the gateway's `/health` now answers `503 {"status": "unavailable"}` when the database does not answer,
  as the exchange's does; it was a `500` error before.
- **Note:** the first build of the contract tests compiles `jsonschema`'s dependencies, which took about ten
  minutes in the devcontainer.

**Distributing the API specifications ✅ done (2026-10-21, requested by the user)**
- **Need:** a Java application consumes both simulators' APIs and should generate its clients from the specifications.
  Other users may generate clients in other languages.
- **User decisions:** a Maven artifact with the documents, the services still serving their own; one version for
  both simulators' APIs.
- **Delivered:**
  - `api-specs/`: `simulator-api-specs` (`dk.trustworks.simulators`), a jar holding both 3.1 documents and their 3.0
    renditions, taken from the crates as they are; `check.sh` (builds it, then generates and compiles both Java clients
    in `example-consumer/`), `publish.sh` (contract tests, `check.sh`, `mvn deploy` to GitHub Packages with
    `GITHUB_ACTOR`/`GITHUB_TOKEN` from the environment), and a README covering consumption, access and versioning.
    Maven runs in a container capped at 1.5 GiB; only Docker is needed.
  - `simulator_kit::openapi30`: the OpenAPI 3.0.3 rendition of a 3.1 document. Each crate commits it
    (`openapi-3.0.json`), and its contract tests fail when it is stale (`UPDATE_OPENAPI_30=1` rewrites it).
  - One version, 0.2.0: both crates, both documents' `info.version` and the pom. The exchange suite checks all four
    against its crate version; the gateway suite checks its own.
- **Found on the way:**
  - **openapi-generator (7.14) cannot build Java clients from the 3.1 documents.** Its 3.1 support is in beta: nullable
    `oneOf`s become wrapper classes over a `ModelNull` it never generates, and a required, nullable free-form object
    becomes a map helper with no value type. Normalizer options and rewriting the documents pattern by pattern did not
    get it to compile. From the 3.0 rendition it builds clean typed clients for both services, a model per webhook
    event included, with no 3.1 warnings. Hence the rendition.
  - **13 descriptions were cut short** (7 in the exchange's document, 6 in the gateway's): an unquoted comma in a flow
    mapping, `{ description: A, b c. }`, ends the description and makes the rest a key with a null value. JSON Schema
    ignores unknown keywords, so the contract tests passed. Quoted, and `Spec::from_yaml` now refuses such keys.
  - The participant's free-form settlement details are now the named schema `SettlementDetails`, referenced as
    "it or null" from `Participant` and `TradeExecuted`. The same API, written so generators read it.
- **Checks:** the converter's unit tests, the guard's test, both contract suites, `check.sh` (both clients compile from
  the built artifact), clippy and docs. **Mutation checks**, each made a test fail (all 4): the guard finding nothing;
  a nullable `oneOf` branch left in place; the pom's version differing; a document changed without its rendition.
- **Installed locally:** at the user's request, `M2_DIR=~/.m2 api-specs/check.sh` installed 0.2.0 into the
  devcontainer's `~/.m2`. Maven now runs as the calling user; the first runs ran as root and left root-owned files
  in the repository, now given back.
- **Not done:** nothing is published to GitHub Packages; that needs a token with `write:packages`
  (`api-specs/publish.sh`). No tag `simulators-v0.2.0` either.
- **Builds in this container:** the first rebuild after the version bump, at `-j 2` with two crates and a reloading
  rust-analyzer, filled the 8 GiB container. These checks then ran one crate at a time at `-j 1` under a memory
  watchdog, peaking under 6 GiB.

**Virtual clock rewinds across a restart ✅ done (2026-12-26, reported by the user)**
- **Report:** [`exchange-simulator-clock-rewind-issue.md`](exchange-simulator-clock-rewind-issue.md). A running virtual
  clock was saved only on a reset, a recovery and a clock change, so a restart resumed at the latest stamped event.
  On a fast clock with no traffic since the last end-of-day events that is hours back (Sunday 19:00 instead of Monday
  09:30 at 1440x), and the market stays closed until the session opens again.
- **Corrections to the report:** recovery already took the later of the saved reading and the latest stamp (its fix
  3). The exchange did handle SIGTERM; `docker stop` timed out because the server's graceful shutdown waits for
  every open connection, and a market-data SSE stream never ends on its own.
- **User decision (D21):** support both restart behaviours, `clock.restart: freeze | catch_up`, default `freeze`;
  fix the payment gateway in the same step, as it shares the clock code and the bug.
- **Delivered:**
  - `simulator_kit::clock`: `ClockRestart` (`clock.restart`) with `resume_at` (saved reading, latest stamp, and with
    `catch_up` the real time since the save at the saved speed, for a clock that was running), `StoredClock`,
    `CLOCK_SAVE_INTERVAL` (1 s).
  - `simulator_kit::outbox`: the shared migration `CLOCK_SAVES` (`virtual_clock.speed`, `saved_at`; NULL in older
    rows, which then cannot catch up); `save_virtual_clock` takes the clock and stamps the real time;
    `resume_virtual_clock`, the one recovery both services run.
  - Exchange: migration 023 (the same statements); `Exchange::save_clock` from the tick every second of real time
    while the clock runs, and from the exchange thread when it stops; recovery through the kit. The market-data
    stream ends when shutdown starts (`App::closing_on`, passed to `with_graceful_shutdown` in `main`), so a
    `docker stop` reaches the final save instead of being killed after its timeout.
  - Gateway: `CLOCK_SAVES` as its sixth migration; `Gateway::save_clock` from the tick and from `App::shutdown`; a
    following clock always resumes as `freeze` (the followed clock sets it at once).
  - Both default configurations and READMEs document `clock.restart`. The OpenAPI documents are unchanged: the
    behaviour is deployment configuration, not API, so the API version stays 0.6.0.
  - Tests: kit unit tests for `resume_at`, the setting's parsing, the save round trip and both restart behaviours;
    exchange `tests/clock.rs` (a quiet fast clock resumes where it stopped after a restart, the issue's regression;
    the periodic save; catching up a second down as an hour, and a frozen clock not catching up),
    `tests/market_data.rs` (a shutdown signal ends open streams); gateway `tests/payments.rs` (the periodic save and
    both behaviours across restarts).
- **Deviations:**
  - rustc 1.100 rejects `map_err` on the router's infallible error as unreachable code (`scenario/runner.rs`,
    already on main); replaced by an empty match so clippy passes.
  - The gateway's health test expects schema version 6.
  - **Found by the new tests:** recovery moved the configured clock to the saved reading before freezing it, so a
    configured running clock resumed a fraction of a millisecond (times the speed) past a frozen clock's reading.
    It is frozen first now (also in the old code, where it went unnoticed).
- **Gates:** fmt, clippy (`-D warnings`; the exchange with `--features e2e`), doc for the kit, the gateway and the
  exchange; `cargo test` of the kit (`--all-features`, 50 tests), the gateway (8 targets) and the exchange (`-j 1`,
  45 targets, 348 tests) green. No OpenAPI document changed, so `api-specs/check.sh` was not needed.
- **Mutation checks**, each made a test fail (all 9): no save in the exchange's tick; no save when the exchange
  thread stops; `catch_up` ignored; a frozen clock catching up; market-data streams not ended on shutdown; no save
  at the gateway's shutdown; no save in the gateway's tick; migration 023 differing from `CLOCK_SAVES`; the clock
  moved before it is frozen on recovery.
- **Not done:** the container itself was not rebuilt or stopped with `docker stop`; the shutdown path is covered
  in-process (`App::closing_on` and `App::shutdown`).

## Suggested order

1. Milestone 1 wrap-up: 1.1 now, then 1.2, then 1.3a–d.
2. 2.1 virtual clock and test control. Milestones 2 and 3 both depend on it.
3. Milestone 2, steps 2.2–2.5.
4. Milestone 3, steps 3.0–3.5.
5. Milestone 4, steps 4.1–4.6 (settlement before performance, D4). 4.5 skipped and 4.6 extended (D7). 4.6d (the
   containerized benchmark) is on hold until the user asks for it.
6. Milestone 5: 5.1 and 5.2 when the front-office demo needs short settlement cycles; 5.3–5.5 with the demo's
   back-office features.
7. Milestone 6, in the trading demo's phase order (6.1–6.14).

## Decisions

Settled on 2026-10-14:
- **D1 — combined settlement mode:** yes, there is an inbound API. External outcomes are stored with
  `source: external` beside the simulated lifecycle and never merged into it (step 2.4).
- **D2 — T+N calendar:** weekends only. Holiday calendars can come later.
- **D4 (priority part):** the plan's order holds: Milestone 2 settlement, then Milestone 3, then Milestone 4.
- **D5 — Milestone 1 backlog:** all four items are needed soon: HMAC signing, ordered delivery, instrument `enabled`,
  participant settlement metadata (1.3a–d).

Settled on 2026-10-15:
- **D3 — scenario runner surface:** both, a CLI and an API (step 3.1).
- **D4 (rest) — benchmark environment and fast mode:**
  - There is no fixed hardware: the service mostly runs in Docker Compose or Kubernetes, so the benchmark is
    containerized and reports per environment (4.6).
  - Fast mode can skip disk syncing or run fully in memory, as long as it is documented. The plan offers both: `fast`
    (`synchronous=NORMAL`), where settlement survives restarts, and `memory`, where everything, settlement included,
    lasts only while the process runs (4.4).
- **D6 — reproducible IDs:** event and execution IDs (in fact all IDs) must be stable and reproducible across runs.
  This is a new step, 3.0, the first of Milestone 3.

Settled on 2026-10-16:
- **D7 — client setup and maintenance (extends 4.6):** the service will mostly run under Docker Compose to begin
  with, so webhook clients must be easy to set up and maintain, and usage must be documented in detail.
  - Webhook subscriptions are declared in config and reconciled at startup by name (4.6a).
  - The regular API gains every maintenance operation: update, pause, delete, secret rotation, delivery inspection,
    retry and redelivery (4.6b).
  - Usage documentation is a separate guide under `docs/`; the README stays the API reference (4.6c).
  - 4.5 (instrument-sharded matching) is skipped. 4.1–4.4 showed matching is not the bottleneck.

Settled on 2026-10-17:
- **D8 — what the simulators own:** only the outside parties (exchange, clearinghouse, payment gateway). Client
  positions, cash balances, buying power and reconciliation live in the trading demo's event-sourced domain, which is
  the point of the showcase. Clearing obligations are computed from trades, so no simulator keeps a ledger.

Settled on 2026-10-17 (Milestone 5, second round):
- **D9 — how demo accounts map to exchange participants:** the simulator stays agnostic. Statements (5.3) are per
  participant, and the demo may map one participant per client account now and a firm clearing member later. The
  demo's domain must not assume a participant ID is an account ID.
- **D11 — controlling clock speed at runtime:** superseded by D17 (2026-10-18). Was: through the test-control API only (`/test/clock`). A showcase
  deployment sets `clock.speed` in its configuration instead of exposing a control switch.
- **D12 — per-market settlement cycles:** a table per MIC in configuration (`settlement.market_settlement_days`), no
  instrument field. Cycles are set per market in reality, and instrument payloads stay unchanged.

Settled on 2026-10-17 (Milestone 5, third round):
- **D10 — sharing code with the payment gateway:** extract a shared crate first. Before 5.4, the outbox, webhook
  delivery, signing, fault injection and maintenance, the virtual clock and the persistence-mode plumbing move into a
  new workspace member that both simulators depend on. That refactor is its own step (5.4a, no behaviour change, the
  exchange's whole suite as its gate); the gateway itself is 5.4b.

Settled on 2026-10-17 (5.4b, the payment gateway):
- **D13 — accounts:** a payment carries the demo's opaque `accountId` (never assumed to mean anything) and the
  counterparty's `bankAccount` (`iban`, `holderName`). There is no registration step; IBAN check digits are
  validated.
- **D14 — bank statement:** the bank's end-of-day statement of the firm's client-money account, per currency: every
  movement booked that day (deposit credits, withdrawal debits, returns), with opening and closing balances derived
  from all booked movements (and a configurable opening balance). As with clearing, it is computed from the
  gateway's own payments; there is no separate ledger.
- **D15 — gateway scenarios:** deferred to 5.5. 5.4b is tested through its API; 5.5's acceptance decides whether a
  shared scenario runner is worth extracting. Settled in 5.5: no shared runner; the back-office acceptance runs both
  services through Compose.
- **D16 — statement breaks:** opt-in and seeded, in the clearing style: a movement left out, an amount off by one minor
  unit, a movement that never happened, a statement issued late; listed under `/test`.

Settled on 2026-10-18 (Milestone 6, accepted as proposed):
- **D17 — clock control outside test control (supersedes D11):** SR-24 asks a showcase deployment to change speed
  without exposing reset and fault injection, which D11 cannot give. `GET /api/clock` is always mounted;
  speed, freeze and resume are also under `/api/clock`, behind a separate `clock.operator_control` switch (default
  off); `set`, `advance` and `reset` stay test-only. The `/test/clock` routes stay as they are.
- **D18 — the provider's orders and recovery:** with `emit_order_events` off, the provider's orders are not in the
  event log, so a restart cannot restore its ladder. After recovery or reset the provider re-quotes from the
  current reference price, with its inventory recomputed from its trades. Re-quoting is a pure function of the
  reference price, inventory and settings, so seeded runs stay reproducible (D6).
- **D19 — Finnhub access:** automated tests use a local mock of the websocket and REST endpoints only. Manual
  acceptance of SR-2 needs a key from the user, and the free-tier limits must be checked against Finnhub's current
  terms before the defaults are set.
- **D20 — forcing a payment outcome:** `POST /test/payments/{id}/outcome` rather than a test-only header on
  `POST /api/payments`, so the payment API and its OpenAPI description carry nothing test-only, and a test can force
  the outcome of a payment it did not create.

Settled on 2026-12-26:
- **D21 — where a restarted virtual clock resumes:** both behaviours, chosen by `clock.restart` in both simulators:
  `freeze` (the default: simulated time stood still while the service was down) or `catch_up` (it kept running at
  the clock's speed). Either way the clock never resumes before its saved reading or the latest event stamped from it.
