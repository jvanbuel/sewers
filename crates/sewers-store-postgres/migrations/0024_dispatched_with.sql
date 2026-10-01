-- What a task's latest attempt was dispatched with: its runner and
-- settings, the environment file's filled in as they were then (env
-- values redacted); NULL before its first attempt and once cleared.
ALTER TABLE task_instances ADD COLUMN dispatched_with JSONB;
