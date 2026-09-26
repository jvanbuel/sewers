-- What kind of failure a task's last error was (user, external, timeout,
-- task, unknown); NULL when it has none.
ALTER TABLE task_instances ADD COLUMN failure TEXT;
