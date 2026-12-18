SET LOCAL lock_timeout = '3s';
ALTER TABLE maestro_step_tag_permit
  ADD COLUMN IF NOT EXISTS priority TEXT DEFAULT NULL;   -- NULL means the step is not ranked by priority
