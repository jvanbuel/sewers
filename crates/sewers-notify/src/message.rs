//! Slack messages (mrkdwn): one line per event, linking to the UI.

use sewers_core::NotificationEvent;

use crate::Event;

/// Errors are cut to this many characters.
const MAX_ERROR: usize = 300;

pub fn slack(e: &Event) -> String {
    let run = || {
        let id = e.run_id.as_deref().unwrap_or("?");
        match &e.url {
            Some(url) => format!("<{url}|{id}>"),
            None => format!("`{id}`"),
        }
    };
    let dag = e.dag.as_deref().unwrap_or("?");
    let partition = e
        .partition
        .as_ref()
        .map(|p| format!(" (partition `{p}`)"))
        .unwrap_or_default();
    match e.event {
        NotificationEvent::RunFailed => {
            let mut text = format!(":red_circle: Run {} of `{dag}`{partition} failed.", run());
            for t in e.failed_tasks.iter().take(5) {
                text += &format!(
                    "\n• `{}` (attempt {}){}",
                    t.task_id,
                    t.try_number,
                    error(t.error.as_deref())
                );
            }
            if e.failed_tasks.len() > 5 {
                text += &format!("\n…and {} more", e.failed_tasks.len() - 5);
            }
            text
        }
        NotificationEvent::RunSucceeded => {
            format!(
                ":large_green_circle: Run {} of `{dag}`{partition} succeeded.",
                run()
            )
        }
        NotificationEvent::TaskFailed => format!(
            ":red_circle: Task `{}` of run {} (`{dag}`{partition}) failed after {} attempt{}{}",
            e.task_id.as_deref().unwrap_or("?"),
            run(),
            e.try_number.unwrap_or(0),
            if e.try_number == Some(1) { "" } else { "s" },
            error(e.error.as_deref())
        ),
        NotificationEvent::BreakerOpened => {
            let pool = e.pool.as_deref().unwrap_or("?");
            let pool = match &e.url {
                Some(url) => format!("<{url}|{pool}>"),
                None => format!("`{pool}`"),
            };
            let until = e
                .reopens_at
                .map(|t| format!(" until {}", t.format("%Y-%m-%d %H:%M:%S UTC")))
                .unwrap_or_default();
            format!(
                ":warning: The breaker of pool {pool} opened: its tasks are held back{until}, as what it guards keeps failing."
            )
        }
    }
}

fn error(e: Option<&str>) -> String {
    let Some(e) = e else { return String::new() };
    let line = e.lines().next().unwrap_or("").trim_end();
    let mut short: String = line.chars().take(MAX_ERROR).collect();
    if line.chars().count() > MAX_ERROR {
        short.push('…');
    }
    format!(": {short}")
}

#[cfg(test)]
mod tests {
    use chrono::TimeZone;

    use super::*;
    use crate::FailedTask;

    fn event(kind: NotificationEvent) -> Event {
        let mut e = Event::new(kind, chrono::Utc::now());
        e.dag = Some("etl".into());
        e.run_id = Some("etl__1".into());
        e
    }

    #[test]
    fn messages() {
        let mut e = event(NotificationEvent::RunFailed);
        e.partition = Some("2026-09-01".into());
        e.url = Some("https://ui/runs/etl__1".into());
        e.failed_tasks = vec![FailedTask {
            task_id: "load".into(),
            try_number: 3,
            error: Some("exit status 1\nmore detail".into()),
            failure: None,
        }];
        assert_eq!(
            slack(&e),
            ":red_circle: Run <https://ui/runs/etl__1|etl__1> of `etl` (partition `2026-09-01`) failed.\n• `load` (attempt 3): exit status 1"
        );

        let e = event(NotificationEvent::RunSucceeded);
        assert_eq!(
            slack(&e),
            ":large_green_circle: Run `etl__1` of `etl` succeeded."
        );

        let mut e = event(NotificationEvent::TaskFailed);
        e.task_id = Some("load".into());
        e.try_number = Some(1);
        e.error = Some("x".repeat(400));
        let text = slack(&e);
        assert!(
            text.starts_with(
                ":red_circle: Task `load` of run `etl__1` (`etl`) failed after 1 attempt: xxx"
            ),
            "{text}"
        );
        assert!(text.ends_with("x…"), "{text}");

        let mut e = Event::new(NotificationEvent::BreakerOpened, chrono::Utc::now());
        e.pool = Some("wh".into());
        e.reopens_at = Some(chrono::Utc.with_ymd_and_hms(2026, 9, 1, 12, 0, 0).unwrap());
        assert_eq!(
            slack(&e),
            ":warning: The breaker of pool `wh` opened: its tasks are held back until 2026-09-01 12:00:00 UTC, as what it guards keeps failing."
        );
    }
}
