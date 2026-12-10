// Collect listed log objects into time partitions and upload one manifest
// text file per non-empty partition.
use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{SystemTime, UNIX_EPOCH};
use chrono::{DateTime, SecondsFormat};
use log::{info, warn, error};
use tokio::sync::Semaphore;
use aws_sdk_s3::types::{ChecksumAlgorithm, CompletedMultipartUpload, CompletedPart};
use crate::core;
use crate::core::{DataMapContext, ObjectKey, ObjectProps, MatchResult};
use crate::logs::{self, KeyFormat, Granularity, ManifestFormat, PartitionTemplate, SourceDay};

pub struct ManifestOptions {
    pub source: SourceDay,
    pub key_format: KeyFormat,
    pub group_by: Granularity,
    pub manifest_format: ManifestFormat,
    pub template: PartitionTemplate,
    pub target_client: aws_sdk_s3::Client,
    pub target_bucket: String,
    /// empty or ends with "/"
    pub target_prefix: String,
    pub manifest_name: String,
    /// max S3 requests in flight, PutObject and UploadPart together
    pub upload_concurrency: usize,
    /// manifests larger than this are uploaded with multipart upload,
    /// in parts of this size
    pub multipart_threshold: usize,
    /// set to true if the run did not complete and upload every manifest
    pub failed: Arc<AtomicBool>,
}

// partition start time (unix secs) -> sorted object key -> props
type Partitions = BTreeMap<i64, BTreeMap<String, ObjectProps>>;

struct Collector {
    key_format: KeyFormat,
    group_by: Granularity,
    // source day prefix without the trailing "/", as decoded from object keys
    day_prefix: String,
    // (first, last) unix secs of the source day
    day_range: (i64, i64),
    partitions: Partitions,
    // objects not named "{day prefix}YYYY-MM-DD-hh-mm-ss-UniqueString"
    excluded: BTreeMap<String, ObjectProps>,
    objects: usize,
    // total size and (earliest, latest) LastModified of objects in manifests
    total_bytes: u64,
    last_modified_range: Option<(u64, u64)>,
    filtered: usize,
    out_of_day: usize,
}

impl Collector {
    fn new(key_format: KeyFormat, group_by: Granularity, src: &SourceDay) -> Self {
        Self {
            key_format: key_format,
            group_by: group_by,
            day_prefix: src.prefix.trim_end_matches('/').to_string(),
            day_range: src.day_range(),
            partitions: BTreeMap::new(),
            excluded: BTreeMap::new(),
            objects: 0,
            total_bytes: 0,
            last_modified_range: None,
            filtered: 0,
            out_of_day: 0,
        }
    }

    fn insert(&mut self, prefix: &String, name: &String, props: ObjectProps) {
        let key = ObjectKey::encode(prefix, name).as_str().to_string();

        // only log objects directly under the day prefix go into manifests,
        // this also drops the folder marker whose key is the day prefix itself
        let key_ts = if *prefix == self.day_prefix { logs::parse_key_timestamp(name) } else { None };
        let key_ts = match key_ts {
            Some(ts) => ts,
            None => {
                // retried list pages may deliver the same key again
                self.excluded.insert(key, props);
                return;
            },
        };

        // apply --filter if any
        if props.final_status_check() == MatchResult::Ignore {
            self.filtered += 1;
            return;
        }

        let ts = match self.key_format {
            KeyFormat::EventTime => props.last_modified() as i64,
            KeyFormat::DeliveryTime => key_ts,
        };

        // logs of the day delivered after the day ends go to its last partition,
        // so every partition stays under the source day
        let (first, last) = self.day_range;
        if ts < first || ts > last {
            self.out_of_day += 1;
        }
        let ts = ts.clamp(first, last);

        let partition = self.partitions.entry(logs::truncate_ts(ts, self.group_by)).or_default();
        // retried list pages may deliver the same key again
        let (size, lm) = (props.size(), props.last_modified());
        if partition.insert(key, props).is_none() {
            self.objects += 1;
            self.total_bytes += size;
            self.last_modified_range = Some(match self.last_modified_range {
                Some((first, last)) => (first.min(lm), last.max(lm)),
                None => (lm, lm),
            });
        }
    }
}

impl std::fmt::Display for Collector {
    fn fmt(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        write!(f, "partition count {}, object count {}, filtered out {}, out of day {}, excluded {}",
            self.partitions.len(), self.objects, self.filtered, self.out_of_day, self.excluded.len())
    }
}

// unix secs to RFC 3339 UTC, e.g. 2026-07-01T10:12:56Z
fn format_time(ts: u64) -> String {
    DateTime::from_timestamp(ts as i64, 0)
        .map(|dt| dt.to_rfc3339_opts(SecondsFormat::Secs, true))
        .unwrap_or_default()
}

fn format_line(out: &mut String, bucket: &str, key: &str, props: &ObjectProps, format: ManifestFormat) {
    out.push_str("s3://");
    out.push_str(bucket);
    out.push('/');
    out.push_str(key);
    if format == ManifestFormat::Full {
        out.push_str(&format!(",{},{},{}", props.size(), format_time(props.last_modified()), props.etag_string()));
    }
    out.push('\n');
}

// S3 allows at most 10000 parts in a multipart upload
const MAX_PARTS: usize = 10000;

/// upload one manifest, with a single PutObject up to threshold bytes,
/// with multipart upload above it; returns the number of parts, 0 for PutObject
async fn put_manifest(client: &aws_sdk_s3::Client, bucket: &str, key: &str, body: Vec<u8>,
        threshold: usize, sem: Arc<Semaphore>) -> Result<usize, String> {

    if body.len() <= threshold {
        let _permit = sem.acquire().await.map_err(|e| e.to_string())?;
        client.put_object()
            .bucket(bucket)
            .key(key)
            .content_type("text/plain")
            .body(body.into())
            .send()
            .await
            .map_err(|e| format!("PutObject {:?}", e))?;
        return Ok(0);
    }

    let part_size = threshold.max(body.len().div_ceil(MAX_PARTS));
    let create = client.create_multipart_upload()
        .bucket(bucket)
        .key(key)
        .content_type("text/plain")
        .checksum_algorithm(ChecksumAlgorithm::Crc32)
        .send()
        .await
        .map_err(|e| format!("CreateMultipartUpload {:?}", e))?;
    let upload_id = create.upload_id()
        .ok_or_else(|| "CreateMultipartUpload returned no upload id".to_string())?
        .to_string();

    let res = upload_parts(client, bucket, key, &upload_id, Arc::new(body), part_size, sem).await;
    let res = match res {
        Ok(parts) => {
            let n = parts.len();
            client.complete_multipart_upload()
                .bucket(bucket)
                .key(key)
                .upload_id(&upload_id)
                .multipart_upload(CompletedMultipartUpload::builder().set_parts(Some(parts)).build())
                .send()
                .await
                .map(|_| n)
                .map_err(|e| format!("CompleteMultipartUpload {:?}", e))
        },
        Err(e) => Err(e),
    };

    if res.is_err() {
        // do not leave uploaded parts behind
        if let Err(e) = client.abort_multipart_upload().bucket(bucket).key(key).upload_id(&upload_id).send().await {
            error!("Manifest Task - failed to abort multipart upload {} of s3://{}/{}, err: {:?}", upload_id, bucket, key, e);
        }
    }
    res
}

async fn upload_parts(client: &aws_sdk_s3::Client, bucket: &str, key: &str, upload_id: &str,
        body: Arc<Vec<u8>>, part_size: usize, sem: Arc<Semaphore>) -> Result<Vec<CompletedPart>, String> {

    let mut set = tokio::task::JoinSet::new();
    for (i, start) in (0..body.len()).step_by(part_size).enumerate() {
        let part_number = i as i32 + 1;
        let end = (start + part_size).min(body.len());
        let (client, bucket, key, upload_id) = (client.clone(), bucket.to_string(), key.to_string(), upload_id.to_string());
        let (body, sem) = (Arc::clone(&body), Arc::clone(&sem));
        set.spawn(async move {
            let _permit = sem.acquire().await.map_err(|e| e.to_string())?;
            let out = client.upload_part()
                .bucket(bucket)
                .key(key)
                .upload_id(upload_id)
                .part_number(part_number)
                .checksum_algorithm(ChecksumAlgorithm::Crc32)
                .body(body[start..end].to_vec().into())
                .send()
                .await
                .map_err(|e| format!("UploadPart {} {:?}", part_number, e))?;
            Ok::<CompletedPart, String>(CompletedPart::builder()
                .part_number(part_number)
                .set_e_tag(out.e_tag().map(|s| s.to_string()))
                .set_checksum_crc32(out.checksum_crc32().map(|s| s.to_string()))
                .build())
        });
    }

    let mut parts = Vec::new();
    while let Some(res) = set.join_next().await {
        match res {
            Ok(Ok(part)) => parts.push(part),
            Ok(Err(e)) => {
                set.abort_all();
                return Err(e);
            },
            Err(e) => {
                set.abort_all();
                return Err(format!("upload part task join error {:?}", e));
            },
        }
    }
    parts.sort_by_key(|p| p.part_number());
    Ok(parts)
}

async fn upload(opts: &ManifestOptions, partitions: Partitions) -> bool {
    let opts_source_bucket = Arc::new(opts.source.bucket.clone());
    let sem = Arc::new(Semaphore::new(opts.upload_concurrency));
    let mut set = tokio::task::JoinSet::new();
    let mut ok = true;
    let total = partitions.len();
    let mut uploaded = 0;

    for (ts, objects) in partitions.into_iter() {
        // also bounds the manifest bodies held in memory
        while set.len() >= opts.upload_concurrency {
            ok &= join_one(&mut set, &mut uploaded, total).await;
        }

        let key = format!("{}{}/{}", opts.target_prefix, opts.template.render(ts, &opts.source), opts.manifest_name);
        let client = opts.target_client.clone();
        let bucket = opts.target_bucket.clone();
        let format = opts.manifest_format;
        let threshold = opts.multipart_threshold;
        let src_bucket = Arc::clone(&opts_source_bucket);
        let sem = Arc::clone(&sem);
        set.spawn(async move {
            let mut body = String::new();
            for (k, props) in objects.iter() {
                format_line(&mut body, &src_bucket, k, props, format);
            }
            let size = body.len();
            match put_manifest(&client, &bucket, &key, body.into_bytes(), threshold, sem).await {
                Ok(0) => {
                    info!("Manifest Task - uploaded s3://{}/{} with {} objects, {} bytes", bucket, key, objects.len(), size);
                    true
                },
                Ok(parts) => {
                    info!("Manifest Task - uploaded s3://{}/{} with {} objects, {} bytes in {} parts", bucket, key, objects.len(), size, parts);
                    true
                },
                Err(e) => {
                    error!("Manifest Task - failed to upload s3://{}/{}, err: {}", bucket, key, e);
                    false
                },
            }
        });
    }

    while !set.is_empty() {
        ok &= join_one(&mut set, &mut uploaded, total).await;
    }
    ok
}

async fn join_one(set: &mut tokio::task::JoinSet<bool>, uploaded: &mut usize, total: usize) -> bool {
    match set.join_next().await {
        Some(Ok(true)) => {
            *uploaded += 1;
            if *uploaded % 100 == 0 {
                info!("Manifest Task - uploaded {}/{} manifests", uploaded, total);
            }
            true
        },
        Some(Ok(false)) => false,
        Some(Err(e)) => {
            error!("Manifest Task - upload task join error {:?}", e);
            false
        },
        None => true,
    }
}

pub async fn manifest_task(mut ctx: DataMapContext, opts: ManifestOptions) -> () {

    ctx.start();
    ctx.g_state.wait_to_start().await;

    info!("Manifest Task - started");

    let mut collector = Collector::new(opts.key_format, opts.group_by, &opts.source);
    let mut has_more_in_queue;
    let mut last_ts = SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_secs();

    loop {
        match ctx.data_map_channel.try_recv() {
            Ok(hash) => {
                for (prefix, items) in hash.into_iter() {
                    for (name, props) in items.into_iter() {
                        collector.insert(&prefix, &name, props);
                    }
                }
                has_more_in_queue = true;
            },
            Err(tokio::sync::mpsc::error::TryRecvError::Empty) => {
                has_more_in_queue = false;
            },
            Err(tokio::sync::mpsc::error::TryRecvError::Disconnected) => {
                warn!("Manifest Task - consumer recv channel disconnected");
                has_more_in_queue = false;
            },
        }

        if ctx.is_quit() {
            // a partial list must not overwrite manifests of a previous complete run
            error!("Manifest Task - force quit, NO manifest uploaded");
            opts.failed.store(true, Ordering::SeqCst);
            ctx.complete();
            return ();
        }

        if !ctx.all_list_tasks_is_running() && !has_more_in_queue {
            break;
        }

        let now = SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_secs();
        if now - last_ts > core::DEFAULT_TASK_HEARTBEAT_INTERVAL_SECS {
            info!("Manifest Task - {}", collector);
            last_ts = now;
        }
        if !has_more_in_queue {
            tokio::time::sleep(tokio::time::Duration::from_millis(10)).await;
        }
    }

    if ctx.g_state.is_list_failed() {
        error!("Manifest Task - list task failed, NO manifest uploaded");
        opts.failed.store(true, Ordering::SeqCst);
    } else {
        info!("Manifest Task - final stats {}", collector);
        let (lm_first, lm_last) = collector.last_modified_range
            .map_or(("-".to_string(), "-".to_string()), |(a, b)| (format_time(a), format_time(b)));
        info!("Manifest Task - manifest objects total size {} bytes, last modified earliest {}, latest {}",
            collector.total_bytes, lm_first, lm_last);
        if !collector.excluded.is_empty() {
            warn!("Manifest Task - {} objects excluded from manifests, key is not s3://{}/{}YYYY-MM-DD-hh-mm-ss-UniqueString:",
                collector.excluded.len(), opts.source.bucket, opts.source.prefix);
            for (key, props) in collector.excluded.iter() {
                let mut line = String::new();
                format_line(&mut line, &opts.source.bucket, key, props, ManifestFormat::Full);
                warn!("Manifest Task -   excluded {}", line.trim_end());
            }
        }
        info!("Manifest Task - uploading {} manifests to s3://{}/{}",
            collector.partitions.len(), opts.target_bucket, opts.target_prefix);
        if !upload(&opts, collector.partitions).await {
            error!("Manifest Task - some manifests failed to upload");
            opts.failed.store(true, Ordering::SeqCst);
        }
    }

    info!("Manifest Task - quit");
    ctx.complete();
    ctx.quit();
    ()
}

#[cfg(test)]
mod tests {
    use super::*;

    const DAY_PREFIX: &str = "p/111122223333/us-east-1/src/2026/07/01";

    fn src() -> SourceDay {
        SourceDay::parse(&format!("s3://amzn-s3-demo-bucket/{}/", DAY_PREFIX)).unwrap()
    }

    fn props(size: i64, lm: i64) -> ObjectProps {
        let obj = aws_sdk_s3::types::Object::builder()
            .key("k")
            .size(size)
            .last_modified(aws_sdk_s3::primitives::DateTime::from_secs(lm))
            .e_tag("\"d41d8cd98f00b204e9800998ecf8427e\"")
            .build();
        let mut p: ObjectProps = (&obj).into();
        p.set_dir(core::S3_TASK_CONTEXT_DIR_LEFT_LIST_MODE);
        p
    }

    #[test]
    fn test_collector_delivery_time() {
        let mut c = Collector::new(KeyFormat::DeliveryTime, Granularity::Hour, &src());
        let prefix = DAY_PREFIX.to_string();
        // LastModified is ignored when key has a timestamp
        assert_eq!(c.last_modified_range, None);
        c.insert(&prefix, &"2026-07-01-10-12-56-AAAAAAAAAAAAAAAA".to_string(), props(10, 300));
        c.insert(&prefix, &"2026-07-01-10-59-59-BBBBBBBBBBBBBBBB".to_string(), props(20, 100));
        c.insert(&prefix, &"2026-07-01-11-00-00-CCCCCCCCCCCCCCCC".to_string(), props(30, 200));
        // duplicate from a retried page
        c.insert(&prefix, &"2026-07-01-11-00-00-CCCCCCCCCCCCCCCC".to_string(), props(30, 200));
        // excluded and filtered objects are not counted
        c.insert(&prefix, &"readme.txt".to_string(), props(1000, 1));
        assert_eq!(c.objects, 3);
        assert_eq!(c.total_bytes, 60);
        assert_eq!(c.last_modified_range, Some((100, 300)));
        assert_eq!(c.partitions.len(), 2);
        let first = c.partitions.values().next().unwrap();
        assert_eq!(first.keys().cloned().collect::<Vec<_>>(),
            vec![format!("{}/2026-07-01-10-12-56-AAAAAAAAAAAAAAAA", DAY_PREFIX), format!("{}/2026-07-01-10-59-59-BBBBBBBBBBBBBBBB", DAY_PREFIX)]);
        assert_eq!(c.excluded.len(), 1);
    }

    #[test]
    fn test_collector_excluded() {
        for f in [KeyFormat::DeliveryTime, KeyFormat::EventTime] {
            let mut c = Collector::new(f, Granularity::Hour, &src());
            let prefix = DAY_PREFIX.to_string();
            c.insert(&prefix, &"2026-07-01-10-12-56-AAAAAAAAAAAAAAAA".to_string(), props(1, 0));
            // folder marker, key is the day prefix itself
            c.insert(&prefix, &"".to_string(), props(0, 0));
            c.insert(&prefix, &"".to_string(), props(0, 0));
            // not a log object name
            c.insert(&prefix, &"readme.txt".to_string(), props(1, 0));
            c.insert(&prefix, &"2026-07-01-10-12-56".to_string(), props(1, 0));
            c.insert(&prefix, &"2026-07-01-10-12-56-abcdefabcdefabcd".to_string(), props(1, 0));
            // log object name but not directly under the day prefix
            c.insert(&format!("{}/sub", DAY_PREFIX), &"2026-07-01-10-12-56-BBBBBBBBBBBBBBBB".to_string(), props(1, 0));
            assert_eq!(c.objects, 1);
            assert_eq!(c.excluded.keys().cloned().collect::<Vec<_>>(), vec![
                format!("{}/", DAY_PREFIX),
                format!("{}/2026-07-01-10-12-56", DAY_PREFIX),
                format!("{}/2026-07-01-10-12-56-abcdefabcdefabcd", DAY_PREFIX),
                format!("{}/readme.txt", DAY_PREFIX),
                format!("{}/sub/2026-07-01-10-12-56-BBBBBBBBBBBBBBBB", DAY_PREFIX),
            ]);
        }
    }

    #[test]
    fn test_collector_event_time() {
        let prefix = DAY_PREFIX.to_string();
        let name = |u: &str| format!("2026-07-01-00-00-00-{:0>16}", u);
        let at = |k: &str| logs::parse_key_timestamp(&format!("{}-0123456789ABCDEF", k)).unwrap();

        let mut c = Collector::new(KeyFormat::EventTime, Granularity::Minute, &src());
        c.insert(&prefix, &name("A"), props(1, at("2026-07-01-00-30-05")));
        c.insert(&prefix, &name("B"), props(1, at("2026-07-01-00-31-05")));
        // delivered after the day ends, goes to the last minute
        c.insert(&prefix, &name("C"), props(1, at("2026-07-02-03-00-00")));
        // never expected, goes to the first minute
        c.insert(&prefix, &name("D"), props(1, at("2026-06-30-23-00-00")));
        assert_eq!(c.out_of_day, 2);
        assert_eq!(c.partitions.keys().cloned().collect::<Vec<_>>(), vec![
            at("2026-07-01-00-00-00"), at("2026-07-01-00-30-00"),
            at("2026-07-01-00-31-00"), at("2026-07-01-23-59-00"),
        ]);

        for (g, last) in [(Granularity::Hour, "2026-07-01-23-00-00"), (Granularity::Day, "2026-07-01-00-00-00")] {
            let mut c = Collector::new(KeyFormat::EventTime, g, &src());
            c.insert(&prefix, &name("C"), props(1, at("2026-07-03-12-00-00")));
            assert_eq!(c.partitions.keys().cloned().collect::<Vec<_>>(), vec![at(last)]);
        }
    }

    #[test]
    fn test_format_line() {
        let p = props(123, logs::parse_key_timestamp("2026-07-01-10-12-56-0123456789ABCDEF").unwrap());
        let mut s = String::new();
        format_line(&mut s, "amzn-s3-demo-bucket", "a/k", &p, ManifestFormat::Full);
        assert_eq!(s, "s3://amzn-s3-demo-bucket/a/k,123,2026-07-01T10:12:56Z,d41d8cd98f00b204e9800998ecf8427e\n");
        let mut s = String::new();
        format_line(&mut s, "amzn-s3-demo-bucket", "a/k", &p, ManifestFormat::UriOnly);
        assert_eq!(s, "s3://amzn-s3-demo-bucket/a/k\n");
    }
}
