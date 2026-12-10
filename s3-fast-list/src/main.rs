mod error;
mod core;
mod data_map;
mod tasks_s3;
mod utils;
mod stats;
mod mon;
mod logs;
mod manifest;
use std::io::BufRead;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use clap::{Parser, Subcommand};
use chrono::{Local, SecondsFormat};
use log::{info, error};
use core::MB;
use core::RunMode;

#[derive(Parser)]
#[command(author, version, about, long_about = None)]
#[command(propagate_version = true)]
struct Cli {
    #[command(subcommand)]
    cmd: Commands,

    /// prefix to start with
    #[arg(short, long, default_value = "/", global=true)]
    prefix: String,

    /// worker threads for runtime
    #[arg(short, long, default_value_t = 10, global=true)]
    threads: usize,

    /// max concurrency tasks for list operation
    #[arg(short, long, default_value_t = 100, global=true)]
    concurrency: usize,

    /// input key space hints file [default: {region}_{bucket}_ks_hints.input]
    #[arg(short, long, global=true)]
    ks_file: Option<String>,

    /// object filter expresion
    #[arg(short, long, global=true)]
    filter: Option<String>,

    /// log to file [default: fastlist_{datetime}.log]
    #[arg(short, long, global=true)]
    log: bool,

    /// custom S3 endpoint URL
    #[arg(long = "endpoint-url", global=true)]
    endpoint: Option<String>,

    /// force path-style addressing (default when using --endpoint-url)
    #[arg(long, global=true)]
    force_path_style: bool,

    /// do not sign requests, access bucket anonymously (--region is recommended)
    #[arg(long, global=true)]
    no_sign_request: bool,

    /// log file path (implies --log) [default: fastlist_{datetime}.log]
    #[arg(long, global=true)]
    output_log_file: Option<String>,

    /// keyspace file output path [default: {region}_{bucket}_{datetime}.ks]
    #[arg(long, global=true)]
    output_ks_file: Option<String>,

    /// parquet file output path [default: {region}_{bucket}_{datetime}.parquet]
    #[arg(long, global=true)]
    output_parquet_file: Option<String>,
}

#[derive(Subcommand)]
enum Commands {

    /// fast list and export results
    List {
        /// source aws region (optional, uses AWS SDK defaults if not provided)
        #[arg(long)]
        region: Option<String>,

        /// source bucket to list
        #[arg(long)]
        bucket: String,
    },

    /// bi-dir fast list and diff results
    Diff {
        /// source aws region (optional, uses AWS SDK defaults if not provided)
        #[arg(long)]
        region: Option<String>,

        /// source bucket to list
        #[arg(long)]
        bucket: String,

        /// target aws region (optional, uses AWS SDK defaults if not provided)
        #[arg(long)]
        target_region: Option<String>,

        /// target bucket to list
        #[arg(long)]
        target_bucket: String,
    },

    /// fast list one day of date-based partitioned server access logs and upload manifests
    Logs {
        /// day prefix of log objects: s3://{bucket}/[{prefix}]{account}/{region}/{source-bucket}/YYYY/MM/DD/
        #[arg(long)]
        source: String,

        /// aws region of log bucket (optional, uses AWS SDK defaults if not provided)
        #[arg(long)]
        region: Option<String>,

        /// log object key format, event-time keys are grouped by LastModified,
        /// LastModified out of the source day goes to its first or last partition
        #[arg(long, value_enum)]
        key_format: logs::KeyFormat,

        /// time granularity of manifest partitions
        #[arg(long, value_enum, default_value = "hour")]
        group_by: logs::Granularity,

        /// time granularity to split the day for parallel list (delivery-time only)
        #[arg(long, value_enum, default_value = "minute")]
        split: logs::Granularity,

        /// manifest line content: "uri,size,last_modified,etag" or "uri"
        #[arg(long, value_enum, default_value = "full")]
        manifest_format: logs::ManifestFormat,

        /// destination of manifests: s3://{bucket}/[{prefix}]
        #[arg(long)]
        target: String,

        /// aws region of target bucket [default: same as --region, or AWS SDK defaults if neither provided]
        #[arg(long)]
        target_region: Option<String>,

        /// partition path under target, placeholders: {YYYY} {MM} {DD} {hh} {mm} {source_account_id} {source_region} {source_bucket}
        /// [default: dt={YYYY}-{MM}-{DD}[/hour={hh}[/minute={mm}]]]
        #[arg(long, verbatim_doc_comment)]
        partition_template: Option<String>,

        /// manifests larger than this many MiB are uploaded with multipart upload, in parts of this size
        #[arg(long, default_value_t = 16, value_parser = clap::value_parser!(u64).range(5..=5120))]
        multipart_threshold: u64,

        /// manifest object name in each partition [default: manifest.csv for full, manifest.txt for uri-only]
        #[arg(long)]
        manifest_name: Option<String>,
    },
}

fn init_logger(log: bool, output_log_file: &Option<String>) {
    let package_name = env!("CARGO_PKG_NAME").replace("-", "_");
    let loglevel_s = format!("{}=info", package_name);
    let loglevel = std::env::var("RUST_LOG").unwrap_or(loglevel_s);

    if log {
        // Use specified log file path or generate default with timestamp
        let logfile_s = match output_log_file {
            Some(path) => path.clone(),
            None => format!("fastlist_{}.log", Local::now().format("%Y%m%d%H%M%S"))
        };

        let logfile = std::fs::OpenOptions::new()
                                .write(true)
                                .create(true)
                                .append(true)
                                .open(&logfile_s)
                                .expect("unable to open log file");
        env_logger::Builder::new()
            .parse_filters(&loglevel)
            .target(env_logger::Target::Pipe(Box::new(logfile)))
            .init();
    } else {
        env_logger::Builder::new()
            .parse_filters(&loglevel)
            .init();
    }
}

fn exit_with_error(msg: &str) -> ! {
    error!("{}", msg);
    eprintln!("error: {}", msg);
    std::process::exit(2);
}

fn logs_main(cli: Cli) {
    let Commands::Logs { source, region, key_format, group_by, split, manifest_format,
            target, target_region, partition_template, manifest_name, multipart_threshold } = cli.cmd else {
        unreachable!();
    };

    let src = logs::SourceDay::parse(&source).unwrap_or_else(|e| exit_with_error(&e));
    let (target_bucket, mut target_prefix) = logs::parse_s3_uri(&target).unwrap_or_else(|e| exit_with_error(&e));
    if !target_prefix.is_empty() && !target_prefix.ends_with('/') {
        target_prefix.push('/');
    }
    let tpl_str = partition_template.unwrap_or_else(|| logs::PartitionTemplate::default_for(group_by));
    let template = logs::PartitionTemplate::new(&tpl_str, group_by).unwrap_or_else(|e| exit_with_error(&e));
    let manifest_name = manifest_name.unwrap_or_else(|| match manifest_format {
        logs::ManifestFormat::Full => "manifest.csv".to_string(),
        logs::ManifestFormat::UriOnly => "manifest.txt".to_string(),
    });
    if manifest_name.is_empty() || manifest_name.contains('/') {
        exit_with_error(&format!("invalid manifest name \"{}\"", manifest_name));
    }

    let ks_list = logs::build_hints(&src, key_format, split);
    let ks_hints = data_map::KeySpaceHints::new_from(&ks_list);

    info!("fast list tools v{} starting:", env!("CARGO_PKG_VERSION"));
    info!("  - mode Logs, threads {}, concurrent tasks {}", cli.threads, cli.concurrency);
    info!("  - source s3://{}/{}, key format {:?}", src.bucket, src.prefix, key_format);
    info!("  - group by {:?}, {} ks hints pairs", group_by, ks_hints.len());
    info!("  - target s3://{}/{}{}/{}", target_bucket, target_prefix, tpl_str.trim_matches('/'), manifest_name);
    if let Some(filter) = &cli.filter {
        info!("  - filter \"{}\"", filter);
    }

    let opt_force_path_style = cli.force_path_style || cli.endpoint.is_some();
    let failed = Arc::new(AtomicBool::new(false));

    let quit = Arc::new(AtomicBool::new(false));
    let q = quit.clone();
    ctrlc::set_handler(move || {
        q.store(true, Ordering::SeqCst);
    }).expect("failed to setting ctrl-c signal handler");

    let rt = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .worker_threads(cli.threads)
        .build()
        .unwrap();

    let f = failed.clone();
    rt.block_on(async {
        // list task, manifest task and mon task
        let g_state = core::GlobalState::new(quit, 3, 0);
        let mut set = tokio::task::JoinSet::new();
        let (data_map_channel, data_map_channel_rx) = tokio::sync::mpsc::unbounded_channel();

        let task_ctx = core::S3TaskContext::new(&src.bucket, region.as_deref(), cli.endpoint.as_deref(),
            opt_force_path_style, cli.no_sign_request, data_map_channel,
            core::S3_TASK_CONTEXT_DIR_LEFT_LIST_MODE, g_state.clone()
        );
        let prefix = src.prefix.clone();
        let concurrency = cli.concurrency;
        set.spawn_blocking(move || {
            tokio::runtime::Handle::current().block_on(async move {
                tasks_s3::flat_list_main_task(&task_ctx, &prefix, concurrency, ks_hints).await
            })
        });

        // manifests are always uploaded with a signed client
        let target_region = target_region.or(region);
        let target_client = core::build_s3_client(target_region.as_deref(), cli.endpoint.as_deref(),
            opt_force_path_style, false);
        let opts = manifest::ManifestOptions {
            source: src,
            key_format: key_format,
            group_by: group_by,
            manifest_format: manifest_format,
            template: template,
            target_client: target_client,
            target_bucket: target_bucket,
            target_prefix: target_prefix,
            manifest_name: manifest_name,
            upload_concurrency: concurrency,
            multipart_threshold: multipart_threshold as usize * MB,
            failed: f,
        };
        let data_map_ctx = core::DataMapContext::new(data_map_channel_rx, g_state.clone(), cli.filter, RunMode::List);
        set.spawn_blocking(move || {
            tokio::runtime::Handle::current().block_on(async move {
                manifest::manifest_task(data_map_ctx, opts).await
            })
        });

        let mon_ctx = core::MonContext::new(g_state.clone());
        set.spawn_blocking(move || {
            tokio::runtime::Handle::current().block_on(async move {
                mon::mon_task(mon_ctx).await
            })
        });

        while let Some(_) = set.join_next().await {
        }
        info!("All Tasks quit");
    });

    rt.shutdown_background();

    if failed.load(Ordering::SeqCst) {
        std::process::exit(1);
    }
}

fn main() {

    let cli = Cli::parse();

    // setup loglevel and log file
    // if output_log_file is set, it implies log=true
    init_logger(cli.log || cli.output_log_file.is_some(), &cli.output_log_file);

    if let Commands::Logs { .. } = &cli.cmd {
        return logs_main(cli);
    }

    let opt_mode;
    let opt_region;
    let opt_bucket;
    let opt_target_region;
    let opt_target_bucket;
    let opt_prefix = if cli.prefix == "/" { "".to_string() } else { cli.prefix };
    let opt_threads = cli.threads;
    let opt_concurrency = cli.concurrency;
    let opt_filter = cli.filter;

    // baseline count for all main tasks
    // data map task and mon task
    let mut g_tasks_count = 2;

    match &cli.cmd {
        Commands::List { region, bucket } => {
            opt_mode = RunMode::List;
            opt_region = region;
            opt_bucket = bucket;
            opt_target_region = None;
            opt_target_bucket = None;
            g_tasks_count += 1;
        },
        Commands::Diff { region, bucket, target_region, target_bucket } => {
            opt_mode = RunMode::BiDir;
            opt_region = region;
            opt_bucket = bucket;
            opt_target_region = Some(target_region);
            opt_target_bucket = Some(target_bucket);
            g_tasks_count += 2;
        },
        Commands::Logs { .. } => unreachable!(),
    }

    // extract endpoint and path style options
    let opt_endpoint = cli.endpoint;

    // Use path-style addressing if explicitly requested or if a custom endpoint is provided
    let opt_force_path_style = cli.force_path_style || opt_endpoint.is_some();

    // access buckets anonymously, no credentials loading and no request signing
    let opt_no_sign_request = cli.no_sign_request;

    // Extract output file options
    let opt_output_ks_file = cli.output_ks_file;
    let opt_output_parquet_file = cli.output_parquet_file;

    // gen dt string
    let dt_str = Local::now().to_rfc3339_opts(SecondsFormat::Secs, true);

    // prepare ks hints list
    let mut ks_list: Vec::<String> = Vec::new();

    // check ks hints from cli input
    let opt_ks_file = cli.ks_file;
    let ks_filename = if let Some(f) = opt_ks_file {
        f.to_string()
    } else {
        // default ks hints input filename - include region if provided
        if let Some(region) = &opt_region {
            format!("{}_{}_{}", region, opt_bucket, "ks_hints.input")
        } else {
            format!("{}_{}", opt_bucket, "ks_hints.input")
        }
    };

    // load ks hints if exists
    if let Ok(f) = std::fs::File::open(&ks_filename) {
        let lines = std::io::BufReader::with_capacity(50*MB, f).lines();
        ks_list = lines.map(|l| l.unwrap()).collect();
    }

    // sort input lexicographically
    ks_list.sort();
    // dedup
    ks_list.dedup();
    let ks_list_len = ks_list.len();

    let ks_hints = data_map::KeySpaceHints::new_from(&ks_list);
    let ks_hints_pairs_len = ks_hints.len();

    info!("fast list tools v{} starting:", env!("CARGO_PKG_VERSION"));
    info!("  - mode {:?}, threads {}, concurrent tasks {}", opt_mode, opt_threads, opt_concurrency);
    info!("  - start prefix {}", opt_prefix);
    if let Some(region) = &opt_region {
        info!("  - region {}", region);
    }
    if opt_filter.is_some() {
        info!("  - filter \"{}\"", opt_filter.as_ref().unwrap());
    }
    if let Some(endpoint) = &opt_endpoint {
        info!("  - using custom endpoint-url: {}", endpoint);
    }
    if opt_force_path_style {
        info!("  - using path-style addressing");
    }
    if ks_list_len == 0 {
        info!("  - NO ks hints found");
    } else {
        info!("  - loaded {} prefix from input file {}, assembly into {} of ks hints pairs", ks_list_len, ks_filename, ks_hints_pairs_len);
    }

    let quit = Arc::new(AtomicBool::new(false));
    let q = quit.clone();
    ctrlc::set_handler(move || {
        q.store(true, Ordering::SeqCst);
    }).expect("failed to setting ctrl-c signal handler");

    let rt = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .worker_threads(opt_threads)
        .build()
        .unwrap();

    rt.block_on(async {
        let g_state = core::GlobalState::new(quit, g_tasks_count, 0);
        let mut set = tokio::task::JoinSet::new();

        let (data_map_channel, data_map_channel_rx) = tokio::sync::mpsc::unbounded_channel();

        // init left task
        let prefix = opt_prefix.clone();
        let dir = if opt_mode == RunMode::BiDir {
            core::S3_TASK_CONTEXT_DIR_LEFT_DIFF_MODE
        } else {
            core::S3_TASK_CONTEXT_DIR_LEFT_LIST_MODE
        };
        let task_ctx = core::S3TaskContext::new(opt_bucket,
            opt_region.as_ref().map(|s| s.as_str()), opt_endpoint.as_ref().map(|s| s.as_str()),
            opt_force_path_style, opt_no_sign_request, data_map_channel.clone(), dir, g_state.clone()
        );
        set.spawn_blocking(move || {
            tokio::runtime::Handle::current().block_on(async move {
                tasks_s3::flat_list_main_task(&task_ctx, &prefix, opt_concurrency, ks_hints).await
            })
        });

        // init right task if bidir mode
        if opt_mode == RunMode::BiDir {
            let prefix = opt_prefix.clone();
            // Extract target_region from double-wrapped option
            let target_region_str = match opt_target_region.as_ref() {
                Some(inner_opt) => inner_opt.as_ref().map(|s| s.as_str()),
                None => None,
            };

            let task_ctx = core::S3TaskContext::new(opt_target_bucket.as_ref().unwrap(),
                target_region_str, opt_endpoint.as_ref().map(|s| s.as_str()), opt_force_path_style,
                opt_no_sign_request, data_map_channel, core::S3_TASK_CONTEXT_DIR_RIGHT_DIFF_MODE,
                g_state.clone()
            );
            let ks_hints = data_map::KeySpaceHints::new_from(&ks_list);
            set.spawn_blocking(move || {
                tokio::runtime::Handle::current().block_on(async move {
                    tasks_s3::flat_list_main_task(&task_ctx, &prefix, opt_concurrency, ks_hints).await
                })
            });
        }

        // init data map task
        let data_map_ctx = core::DataMapContext::new(data_map_channel_rx, g_state.clone(), opt_filter, opt_mode.clone());

        // Generate output filenames with region if provided
        let region_prefix = if let Some(region) = opt_region {
            format!("{}_", region)
        } else {
            "".to_string()
        };

        // Use custom KS file path if provided, otherwise generate default
        let filename_ks = match &opt_output_ks_file {
            Some(path) => path.clone(),
            None => format!("{}_{}_{}.ks", region_prefix, opt_bucket, dt_str)
        };

        // Use custom parquet file path if provided, otherwise generate default
        let filename_output = match &opt_output_parquet_file {
            Some(path) => path.clone(),
            None => {
                if opt_mode == RunMode::List {
                    format!("{}_{}_{}.parquet", region_prefix, opt_bucket, dt_str)
                } else {
                    let target_region_prefix = if let Some(Some(target_region)) = &opt_target_region {
                        format!("{}_", target_region)
                    } else {
                        "".to_string()
                    };
                    format!("{}_{}_{}_{}_{}.parquet", region_prefix, opt_bucket,
                        target_region_prefix, opt_target_bucket.as_ref().unwrap(), dt_str)
                }
            }
        };
        set.spawn_blocking(move || {
            tokio::runtime::Handle::current().block_on(async move {
                data_map::data_map_task(data_map_ctx, filename_ks, filename_output).await
            })
        });

        // init mon task
        let mon_ctx = core::MonContext::new(g_state.clone());
        set.spawn_blocking(move || {
            tokio::runtime::Handle::current().block_on(async move {
                mon::mon_task(mon_ctx).await
            })
        });

        while let Some(_) = set.join_next().await {
        }
        info!("All Tasks quit");
    });

    rt.shutdown_background();
}
