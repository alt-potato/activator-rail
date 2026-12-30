//! Times at which the server is restarted.

use std::iter::successors;
use std::time::Duration;

use jiff::ZonedDateTime;
use jiff::civil::{Time, Weekday};
use jiff::fmt::strtime;
use serde::{Deserialize, Deserializer, de::Error};
use tokio::time::sleep;

// The clock or the time zone may be changed during a longer wait.
const LONGEST_WAIT: Duration = Duration::from_secs(60);

/// Times such as "05:00" for every day or "Mon 05:00" for every week, in the host's time zone.
#[derive(Debug, Clone, Default)]
pub struct Times(Vec<(Option<Weekday>, Time)>);

fn parse(text: &str) -> Result<(Option<Weekday>, Time), jiff::Error> {
    let parsed = strtime::parse("%a %H:%M", text).or_else(|_| strtime::parse("%H:%M", text))?;
    Ok((parsed.weekday(), parsed.to_time()?))
}

impl<'de> Deserialize<'de> for Times {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Times, D::Error> {
        Vec::<String>::deserialize(deserializer)?
            .iter()
            .map(|text| parse(text))
            .collect::<Result<_, _>>()
            .map(Times)
            // The parser's own message would quote the file.
            .map_err(|_| D::Error::custom("a time must look like \"05:00\" or \"Mon 05:00\""))
    }
}

impl Times {
    fn first_after(&self, moment: &ZonedDateTime) -> Option<ZonedDateTime> {
        // The same weekday comes again after seven days.
        successors(Some(moment.date()), |day| day.tomorrow().ok())
            .take(8)
            .flat_map(|day| {
                self.0
                    .iter()
                    .filter(move |(weekday, _)| weekday.is_none_or(|it| it == day.weekday()))
                    .map(move |(_, time)| day.to_datetime(*time))
            })
            .filter_map(|due| due.to_zoned_datetime(moment.time_zone().clone()).ok())
            .filter(|due| due > moment)
            .min()
    }
}

/// Waits for each of the times in turn.
pub struct Schedule<N> {
    times: Times,
    now: N,
    /// Times up to this moment are over.
    handled: ZonedDateTime,
}

impl<N: Fn() -> ZonedDateTime> Schedule<N> {
    pub fn new(times: Times, now: N) -> Schedule<N> {
        let handled = now();
        Schedule {
            times,
            now,
            handled,
        }
    }

    /// Completes at the next of the times, or never if there are none.
    pub async fn next(&mut self) {
        loop {
            let current = (self.now)();
            // The clock may have been set back.
            self.handled = (&self.handled)
                .min(&current)
                .with_time_zone(current.time_zone().clone());
            let wait = match self.times.first_after(&self.handled) {
                Some(due) if due <= current => {
                    self.handled = current;
                    return;
                }
                Some(due) => Duration::try_from(current.duration_until(&due)).unwrap_or_default(),
                None => LONGEST_WAIT,
            };
            sleep(wait.min(LONGEST_WAIT)).await;
        }
    }
}

#[cfg(test)]
mod tests {
    use tokio::time::{Instant, timeout};

    use super::*;

    fn times(texts: &[&str]) -> Times {
        let texts: Vec<_> = texts.iter().map(|text| format!("{text:?}")).collect();
        let table = format!("times = [{}]", texts.join(", "));
        let mut table: std::collections::HashMap<String, Times> = toml::from_str(&table).unwrap();
        table.remove("times").unwrap()
    }

    fn at(text: &str) -> ZonedDateTime {
        text.parse().unwrap()
    }

    /// When the action runs within `hours` after `start`.
    async fn runs(times: Times, start: &str, hours: u64) -> Vec<String> {
        let (start, began) = (at(start), Instant::now());
        let now = || start.checked_add(began.elapsed()).unwrap();
        let mut schedule = Schedule::new(times, &now);
        let mut found = Vec::new();
        let limit = Duration::from_secs(hours * 60 * 60);
        let collecting = async {
            loop {
                schedule.next().await;
                found.push(now().strftime("%d %H:%M").to_string());
            }
        };
        let endless: Result<(), _> = timeout(limit, collecting).await;
        assert!(endless.is_err());
        found
    }

    #[tokio::test(start_paused = true)]
    async fn runs_every_day_at_each_time() {
        let times = times(&["17:30", "05:00"]);
        assert_eq!(
            runs(times, "2026-12-30T12:00[America/New_York]", 48).await,
            ["30 17:30", "31 05:00", "31 17:30", "01 05:00"]
        );
    }

    #[tokio::test(start_paused = true)]
    async fn runs_every_week_on_a_weekday() {
        // A Wednesday, after that day's time.
        let start = "2026-12-30T12:00[America/New_York]";
        assert_eq!(
            runs(times(&["Wed 05:00"]), start, 15 * 24).await,
            ["06 05:00", "13 05:00"]
        );
        assert_eq!(
            runs(times(&["Mon 05:00", "Thu 17:30"]), start, 8 * 24).await,
            ["31 17:30", "04 05:00"]
        );
    }

    #[tokio::test(start_paused = true)]
    async fn does_not_make_up_for_a_time_before_the_start() {
        let times = times(&["05:00"]);
        assert_eq!(runs(times, "2026-12-30T05:00:01[UTC]", 23).await, [""; 0]);
    }

    #[tokio::test(start_paused = true)]
    async fn no_times_never_run() {
        assert_eq!(
            runs(Times::default(), "2026-12-30T00:00[UTC]", 48).await,
            [""; 0]
        );
    }

    #[tokio::test(start_paused = true)]
    async fn runs_once_when_the_clocks_change() {
        let spring = "2026-03-08T00:00[America/New_York]";
        assert_eq!(runs(times(&["02:30"]), spring, 23).await, ["08 03:30"]);
        let autumn = "2026-11-01T00:00[America/New_York]";
        assert_eq!(runs(times(&["01:30"]), autumn, 24).await, ["01 01:30"]);
    }

    #[tokio::test(start_paused = true)]
    async fn runs_again_after_the_clock_was_set_back() {
        let began = Instant::now();
        let (fast, right) = (at("2026-12-30T12:00[UTC]"), at("2026-12-30T04:00[UTC]"));
        let now = || {
            let elapsed = began.elapsed();
            let start = if elapsed.as_secs() < 90 {
                &fast
            } else {
                &right
            };
            start.checked_add(elapsed).unwrap()
        };
        let mut schedule = Schedule::new(times(&["05:00"]), now);
        let limit = Duration::from_secs(2 * 60 * 60);
        assert!(timeout(limit, schedule.next()).await.is_ok());
        assert!(timeout(limit, schedule.next()).await.is_err());
    }
}
