// Input parsing, key space hints and partition layout for listing one day of
// S3 server access logs delivered with date-based partitioning:
//   [DestinationPrefix][SourceAccountId]/[SourceRegion]/[SourceBucket]/[YYYY]/[MM]/[DD]/[YYYY]-[MM]-[DD]-[hh]-[mm]-[ss]-[UniqueString]
use chrono::{DateTime, Datelike, NaiveDate, NaiveDateTime, Timelike};
use clap::ValueEnum;

/// how the log object key timestamp was produced (PartitionDateSource)
#[derive(Debug, Clone, Copy, PartialEq, ValueEnum)]
pub enum KeyFormat {
    /// key date is the event day, key time is always 00-00-00
    EventTime,
    /// key date and time is the log file delivery time
    DeliveryTime,
}

#[derive(Debug, Clone, Copy, PartialEq, PartialOrd, ValueEnum)]
pub enum Granularity {
    Day,
    Hour,
    Minute,
}

impl Granularity {
    fn secs(&self) -> i64 {
        match self {
            Granularity::Day => 86400,
            Granularity::Hour => 3600,
            Granularity::Minute => 60,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, ValueEnum)]
pub enum ManifestFormat {
    /// s3 uri, size, last modified, etag
    Full,
    /// s3 uri only
    UriOnly,
}

// the UniqueString part of log object keys is 16 upper case hex chars
const UNIQUE_STRING_ALPHABET: &[u8] = b"0123456789ABCDEF";
const UNIQUE_STRING_LEN: usize = 16;

/// split "s3://bucket/key" into (bucket, key)
pub fn parse_s3_uri(uri: &str) -> Result<(String, String), String> {
    let rest = uri.strip_prefix("s3://")
        .ok_or_else(|| format!("\"{}\" is not an s3:// uri", uri))?;
    let (bucket, key) = rest.split_once('/').unwrap_or((rest, ""));
    if bucket.is_empty() {
        return Err(format!("\"{}\" has no bucket name", uri));
    }
    Ok((bucket.to_string(), key.to_string()))
}

/// one day partition of the log delivery destination
#[derive(Debug, Clone)]
pub struct SourceDay {
    /// destination bucket holding the log objects
    pub bucket: String,
    /// full day prefix, always ends with "/"
    pub prefix: String,
    pub source_account_id: String,
    pub source_region: String,
    pub source_bucket: String,
    pub date: NaiveDate,
}

impl SourceDay {
    /// parse "s3://bucket/[DestinationPrefix]account/region/source-bucket/YYYY/MM/DD/"
    pub fn parse(uri: &str) -> Result<Self, String> {
        let (bucket, mut prefix) = parse_s3_uri(uri)?;
        if !prefix.ends_with('/') {
            prefix.push('/');
        }

        // the last 6 segments are fixed, anything before belongs to DestinationPrefix
        let segs: Vec<&str> = prefix.trim_end_matches('/').rsplitn(7, '/').collect();
        if segs.len() < 6 || segs[..6].iter().any(|s| s.is_empty()) {
            return Err(format!("\"{}\" does not end with {{account}}/{{region}}/{{bucket}}/YYYY/MM/DD/", uri));
        }
        let (dd, mm, yyyy) = (segs[0], segs[1], segs[2]);
        let valid_len = yyyy.len() == 4 && mm.len() == 2 && dd.len() == 2;
        let date = NaiveDate::parse_from_str(&format!("{}-{}-{}", yyyy, mm, dd), "%Y-%m-%d")
            .ok()
            .filter(|_| valid_len)
            .ok_or_else(|| format!("\"{}/{}/{}\" in \"{}\" is not a valid YYYY/MM/DD date", yyyy, mm, dd, uri))?;

        Ok(Self {
            bucket: bucket,
            prefix: prefix.clone(),
            source_bucket: segs[3].to_string(),
            source_region: segs[4].to_string(),
            source_account_id: segs[5].to_string(),
            date: date,
        })
    }

    fn date_str(&self) -> String {
        self.date.format("%Y-%m-%d").to_string()
    }

    /// (first, last) unix secs of the day
    pub fn day_range(&self) -> (i64, i64) {
        let start = self.date.and_hms_opt(0, 0, 0).unwrap().and_utc().timestamp();
        (start, start + 86400 - 1)
    }
}

/// build sorted key space hints that split one day prefix into segments for parallel list
///
/// delivery-time keys spread over the day, so split by key timestamp,
/// event-time keys all start with "YYYY-MM-DD-00-00-00-", so split by
/// the first 2 chars of UniqueString
pub fn build_hints(src: &SourceDay, key_format: KeyFormat, split: Granularity) -> Vec<String> {
    let base = format!("{}{}", src.prefix, src.date_str());
    let mut hints = Vec::new();
    match key_format {
        KeyFormat::DeliveryTime => {
            match split {
                Granularity::Day => {},
                Granularity::Hour => {
                    for h in 1..24 {
                        hints.push(format!("{}-{:02}", base, h));
                    }
                },
                Granularity::Minute => {
                    for m in 1..(24 * 60) {
                        hints.push(format!("{}-{:02}-{:02}", base, m / 60, m % 60));
                    }
                },
            }
        },
        KeyFormat::EventTime => {
            for &a in UNIQUE_STRING_ALPHABET {
                for &b in UNIQUE_STRING_ALPHABET {
                    if a == UNIQUE_STRING_ALPHABET[0] && b == UNIQUE_STRING_ALPHABET[0] {
                        // first segment starts from the very beginning
                        continue;
                    }
                    hints.push(format!("{}-00-00-00-{}{}", base, a as char, b as char));
                }
            }
        },
    }
    hints
}

/// timestamp of a "YYYY-MM-DD-hh-mm-ss-UniqueString" log object name, as unix secs,
/// None if the name is not in that format or UniqueString is not 16 chars of 0-9A-F
pub fn parse_key_timestamp(name: &str) -> Option<i64> {
    let b = name.as_bytes();
    // date time part plus "-" plus a UniqueString of 16 upper case hex chars
    if b.len() != 20 + UNIQUE_STRING_LEN {
        return None;
    }
    for (i, c) in b.iter().enumerate() {
        let ok = match i {
            4 | 7 | 10 | 13 | 16 | 19 => *c == b'-',
            0..=18 => c.is_ascii_digit(),
            _ => UNIQUE_STRING_ALPHABET.contains(c),
        };
        if !ok {
            return None;
        }
    }
    NaiveDateTime::parse_from_str(&name[..19], "%Y-%m-%d-%H-%M-%S")
        .ok()
        .map(|dt| dt.and_utc().timestamp())
}

/// truncate unix secs to the start of its partition
pub fn truncate_ts(ts: i64, group_by: Granularity) -> i64 {
    ts - ts.rem_euclid(group_by.secs())
}

// placeholders filled from the partition time, from coarse to fine
const TIME_PLACEHOLDERS: [(&str, Granularity); 5] = [
    ("YYYY", Granularity::Day),
    ("MM", Granularity::Day),
    ("DD", Granularity::Day),
    ("hh", Granularity::Hour),
    ("mm", Granularity::Minute),
];

// placeholders filled from the source day prefix
const SOURCE_PLACEHOLDERS: [&str; 3] = [
    "source_account_id", "source_region", "source_bucket",
];

#[derive(Debug, Clone, PartialEq)]
enum Segment {
    Text(String),
    Var(String),
}

/// hive style partition path, e.g. "dt={YYYY}-{MM}-{DD}/hour={hh}"
#[derive(Debug, Clone)]
pub struct PartitionTemplate {
    segments: Vec<Segment>,
}

impl PartitionTemplate {
    pub fn default_for(group_by: Granularity) -> String {
        let mut s = "dt={YYYY}-{MM}-{DD}".to_string();
        if group_by >= Granularity::Hour {
            s.push_str("/hour={hh}");
        }
        if group_by >= Granularity::Minute {
            s.push_str("/minute={mm}");
        }
        s
    }

    /// parse and check template, every time placeholder down to group_by is required,
    /// finer ones are rejected
    pub fn new(tpl: &str, group_by: Granularity) -> Result<Self, String> {
        let tpl = tpl.trim_matches('/');
        let mut segments = Vec::new();
        let mut rest = tpl;
        while let Some(start) = rest.find('{') {
            if start > 0 {
                segments.push(Segment::Text(rest[..start].to_string()));
            }
            let end = rest[start..].find('}')
                .ok_or_else(|| format!("unclosed \"{{\" in partition template \"{}\"", tpl))?;
            let name = &rest[start + 1..start + end];
            if !TIME_PLACEHOLDERS.iter().any(|(n, _)| *n == name) && !SOURCE_PLACEHOLDERS.contains(&name) {
                return Err(format!("unknown placeholder \"{{{}}}\" in partition template \"{}\"", name, tpl));
            }
            segments.push(Segment::Var(name.to_string()));
            rest = &rest[start + end + 1..];
        }
        if !rest.is_empty() {
            segments.push(Segment::Text(rest.to_string()));
        }
        if segments.iter().any(|s| matches!(s, Segment::Text(t) if t.contains('}'))) {
            return Err(format!("unmatched \"}}\" in partition template \"{}\"", tpl));
        }

        for (name, granularity) in TIME_PLACEHOLDERS {
            let used = segments.contains(&Segment::Var(name.to_string()));
            if granularity <= group_by && !used {
                return Err(format!("partition template \"{}\" must contain \"{{{}}}\" when group by {:?}", tpl, name, group_by));
            }
            if granularity > group_by && used {
                return Err(format!("partition template \"{}\" must not contain \"{{{}}}\" when group by {:?}", tpl, name, group_by));
            }
        }

        Ok(Self { segments: segments })
    }

    /// render partition path for partition start time in unix secs
    pub fn render(&self, ts: i64, src: &SourceDay) -> String {
        let dt = DateTime::from_timestamp(ts, 0).expect("partition time out of range");
        let mut out = String::new();
        for seg in &self.segments {
            match seg {
                Segment::Text(t) => out.push_str(t),
                Segment::Var(name) => {
                    let v = match name.as_str() {
                        "YYYY" => format!("{:04}", dt.year()),
                        "MM" => format!("{:02}", dt.month()),
                        "DD" => format!("{:02}", dt.day()),
                        "hh" => format!("{:02}", dt.hour()),
                        "mm" => format!("{:02}", dt.minute()),
                        "source_account_id" => src.source_account_id.clone(),
                        "source_region" => src.source_region.clone(),
                        "source_bucket" => src.source_bucket.clone(),
                        _ => unreachable!("placeholder checked on parse"),
                    };
                    out.push_str(&v);
                },
            }
        }
        out
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn src() -> SourceDay {
        SourceDay::parse("s3://amzn-s3-demo-bucket/logs/111122223333/us-east-1/src-bucket/2026/07/01/").unwrap()
    }

    #[test]
    fn test_parse_s3_uri() {
        assert_eq!(parse_s3_uri("s3://amzn-s3-demo-bucket/a/c").unwrap(), ("amzn-s3-demo-bucket".to_string(), "a/c".to_string()));
        assert_eq!(parse_s3_uri("s3://amzn-s3-demo-bucket").unwrap(), ("amzn-s3-demo-bucket".to_string(), "".to_string()));
        assert!(parse_s3_uri("s3:///a").is_err());
        assert!(parse_s3_uri("http://b/a").is_err());
    }

    #[test]
    fn test_parse_source_day() {
        let s = src();
        assert_eq!(s.bucket, "amzn-s3-demo-bucket");
        assert_eq!(s.prefix, "logs/111122223333/us-east-1/src-bucket/2026/07/01/");
        assert_eq!(s.source_account_id, "111122223333");
        assert_eq!(s.source_region, "us-east-1");
        assert_eq!(s.source_bucket, "src-bucket");
        assert_eq!(s.date, NaiveDate::from_ymd_opt(2026, 7, 1).unwrap());
        let (first, last) = s.day_range();
        assert_eq!(first, parse_key_timestamp("2026-07-01-00-00-00-0123456789ABCDEF").unwrap());
        assert_eq!(last, parse_key_timestamp("2026-07-01-23-59-59-0123456789ABCDEF").unwrap());

        // no DestinationPrefix and no trailing slash
        let s = SourceDay::parse("s3://amzn-s3-demo-bucket/111122223333/us-east-1/src-bucket/2026/07/01").unwrap();
        assert_eq!(s.prefix, "111122223333/us-east-1/src-bucket/2026/07/01/");
        assert_eq!(s.source_account_id, "111122223333");

        assert!(SourceDay::parse("s3://amzn-s3-demo-bucket/us-east-1/src-bucket/2026/07/01/").is_err());
        assert!(SourceDay::parse("s3://amzn-s3-demo-bucket/a/us-east-1/src-bucket/2026/02/30/").is_err());
        assert!(SourceDay::parse("s3://amzn-s3-demo-bucket/a/us-east-1/src-bucket/2026/7/1/").is_err());
    }

    #[test]
    fn test_build_hints() {
        let s = src();
        assert!(build_hints(&s, KeyFormat::DeliveryTime, Granularity::Day).is_empty());

        let h = build_hints(&s, KeyFormat::DeliveryTime, Granularity::Hour);
        assert_eq!(h.len(), 23);
        assert_eq!(h[0], format!("{}2026-07-01-01", s.prefix));
        assert_eq!(h[22], format!("{}2026-07-01-23", s.prefix));

        let h = build_hints(&s, KeyFormat::DeliveryTime, Granularity::Minute);
        assert_eq!(h.len(), 1439);
        assert_eq!(h[0], format!("{}2026-07-01-00-01", s.prefix));
        assert_eq!(h[1438], format!("{}2026-07-01-23-59", s.prefix));

        let h = build_hints(&s, KeyFormat::EventTime, Granularity::Minute);
        assert_eq!(h.len(), 255);
        assert_eq!(h[0], format!("{}2026-07-01-00-00-00-01", s.prefix));
        assert_eq!(h[254], format!("{}2026-07-01-00-00-00-FF", s.prefix));

        // hints must be sorted for KeySpaceHints
        for f in [KeyFormat::EventTime, KeyFormat::DeliveryTime] {
            let h = build_hints(&s, f, Granularity::Minute);
            let mut sorted = h.clone();
            sorted.sort();
            assert_eq!(h, sorted);
        }
    }

    #[test]
    fn test_key_timestamp() {
        let ts = parse_key_timestamp("2026-07-01-10-12-56-0123456789ABCDEF").unwrap();
        assert_eq!(ts, NaiveDate::from_ymd_opt(2026, 7, 1).unwrap()
            .and_hms_opt(10, 12, 56).unwrap().and_utc().timestamp());
        assert_eq!(truncate_ts(ts, Granularity::Minute) % 60, 0);
        assert_eq!(truncate_ts(ts, Granularity::Hour), ts - 12 * 60 - 56);
        assert_eq!(truncate_ts(ts, Granularity::Day), ts - 10 * 3600 - 12 * 60 - 56);
        assert!(parse_key_timestamp("2026-07-01").is_none());
        assert!(parse_key_timestamp("not-a-log-object-key").is_none());
        // no UniqueString
        assert!(parse_key_timestamp("2026-07-01-10-12-56").is_none());
        assert!(parse_key_timestamp("2026-07-01-10-12-56-").is_none());
        // wrong separator or field width
        assert!(parse_key_timestamp("2026-07-01-10-12-56_0123456789ABCDEF").is_none());
        assert!(parse_key_timestamp("2026-7-01-10-12-56-0123456789ABCDEF0").is_none());
        assert!(parse_key_timestamp("+026-07-01-10-12-56-0123456789ABCDEF").is_none());
        // out of range date time
        assert!(parse_key_timestamp("2026-13-01-10-12-56-0123456789ABCDEF").is_none());
        assert!(parse_key_timestamp("2026-07-01-24-00-00-0123456789ABCDEF").is_none());
        // UniqueString must be 16 chars of 0-9A-F
        assert!(parse_key_timestamp("2026-07-01-10-12-56-ABCD").is_none());
        assert!(parse_key_timestamp("2026-07-01-10-12-56-0123456789ABCDE").is_none());
        assert!(parse_key_timestamp("2026-07-01-10-12-56-0123456789ABCDEF0").is_none());
        assert!(parse_key_timestamp("2026-07-01-10-12-56-0123456789abcdeF").is_none());
        assert!(parse_key_timestamp("2026-07-01-10-12-56-0123456789ABCDEG").is_none());
        // empty name of a folder marker
        assert!(parse_key_timestamp("").is_none());
    }

    #[test]
    fn test_partition_template() {
        let s = src();
        let ts = parse_key_timestamp("2026-07-02-03-04-00-0123456789ABCDEF").unwrap();

        let t = PartitionTemplate::new(&PartitionTemplate::default_for(Granularity::Minute), Granularity::Minute).unwrap();
        assert_eq!(t.render(ts, &s), "dt=2026-07-02/hour=03/minute=04");

        let t = PartitionTemplate::new(&PartitionTemplate::default_for(Granularity::Day), Granularity::Day).unwrap();
        assert_eq!(t.render(ts, &s), "dt=2026-07-02");

        let t = PartitionTemplate::new("/{source_account_id}/{source_region}/{source_bucket}/{YYYY}/{MM}/{DD}/{hh}/", Granularity::Hour).unwrap();
        assert_eq!(t.render(ts, &s), "111122223333/us-east-1/src-bucket/2026/07/02/03");

        assert!(PartitionTemplate::new("dt={YYYY}-{MM}-{DD}", Granularity::Hour).is_err());
        assert!(PartitionTemplate::new("dt={YYYY}-{MM}-{DD}/hour={hh}", Granularity::Day).is_err());
        assert!(PartitionTemplate::new("dt={YYYY}-{MM}-{DD}/{foo}", Granularity::Day).is_err());
        assert!(PartitionTemplate::new("dt={YYYY}-{MM}-{DD}/{src_YYYY}", Granularity::Day).is_err());
        assert!(PartitionTemplate::new("dt={YYYY}-{MM}-{DD", Granularity::Day).is_err());
        assert!(PartitionTemplate::new("dt={YYYY}-{MM}-{DD}}", Granularity::Day).is_err());
    }
}
