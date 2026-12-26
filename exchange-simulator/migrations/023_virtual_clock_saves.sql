-- Clock restart fix: the virtual clock's speed and the real time of its save, so a restart can catch up on the time it
-- was down (clock.restart: catch_up). NULL in a row saved before. The same statements as
-- simulator_kit::outbox::CLOCK_SAVES, which the payment gateway runs; the shared-schema test keeps them equal.
ALTER TABLE virtual_clock ADD COLUMN speed REAL CHECK (speed IS NULL OR speed > 0);
ALTER TABLE virtual_clock ADD COLUMN saved_at TEXT;
