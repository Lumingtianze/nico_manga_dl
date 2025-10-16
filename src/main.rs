use anyhow::{bail, Result};
// S3/OSS 相关依赖仅在编译时启用 `oss` 功能时引入
#[cfg(feature = "oss")]
use {
    aws_config::meta::region::RegionProviderChain, aws_config::BehaviorVersion,
    aws_sdk_s3::config::Region, aws_sdk_s3::primitives::ByteStream,
};
use clap::Parser;
use futures::StreamExt;
use once_cell::sync::Lazy;
use regex::Regex;
use reqwest::{
    header::{HeaderMap, REFERER, USER_AGENT},
    Client,
    Url,
};
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;
use tokio::fs;
use tokio::sync::Mutex;
use tokio_stream;

// --- 命令行参数定义 ---
#[derive(Parser, Debug)]
#[clap(author, version, about, long_about = None)]
struct Cli {
    #[clap(short, long, value_name = "FILE", default_value = "config.toml")]
    config: PathBuf,
    #[clap(short, long)]
    daemon: bool,
    #[clap(long, value_name = "FILE_PATH")]
    log: Option<Option<PathBuf>>,
}

// --- 配置文件结构 ---
#[derive(Deserialize, Debug)]
#[serde(rename_all = "snake_case")]
struct Config {
    webp: bool,
    jpg: bool,
    download_concurrent_limit: usize,
    task_concurrent_limit: usize,
    subscriptions: Vec<String>,
    #[serde(default)]
    daemon: Option<DaemonConfig>,
    output: StorageConfig,
}
#[derive(Deserialize, Debug)]
#[serde(rename_all = "snake_case")]
struct DaemonConfig {
    interval_seconds: u64,
}
#[derive(Deserialize, Debug)]
#[serde(tag = "type", rename_all = "snake_case")]
enum StorageConfig {
    Local {
        path: String,
    },
    #[cfg(feature = "oss")]
    S3 {
        endpoint: String,
        bucket: String,
        region: String,
        access_key_id: String,
        secret_access_key: String,
        base_path: Option<String>,
    },
}

// --- 对象存储 ---
enum StorageClient {
    Local {
        root: PathBuf,
    },
    #[cfg(feature = "oss")]
    S3 {
        client: aws_sdk_s3::Client,
        bucket: String,
        base_path: String,
    },
}
impl StorageClient {
    async fn new(config: &StorageConfig) -> Result<Self> {
        match config {
            StorageConfig::Local { path } => Ok(StorageClient::Local {
                root: PathBuf::from(path),
            }),
            #[cfg(feature = "oss")]
            StorageConfig::S3 {
                endpoint,
                bucket,
                region,
                access_key_id,
                secret_access_key,
                base_path,
            } => {
                let region_provider = RegionProviderChain::first_try(Region::new(region.clone()));
                let creds = aws_sdk_s3::config::Credentials::new(
                    access_key_id,
                    secret_access_key,
                    None,
                    None,
                    "Static",
                );
                let sdk_config = aws_config::defaults(BehaviorVersion::latest())
                    .region(region_provider)
                    .credentials_provider(creds)
                    .endpoint_url(endpoint)
                    .load()
                    .await;
                let client = aws_sdk_s3::Client::new(&sdk_config);
                println!("[信息] S3/OSS 客户端初始化成功，目标存储桶: {}", bucket);
                Ok(StorageClient::S3 {
                    client,
                    bucket: bucket.clone(),
                    base_path: base_path.clone().unwrap_or_default(),
                })
            }
        }
    }
    async fn save(&self, key: &Path, data: Vec<u8>) -> Result<()> {
        match self {
            StorageClient::Local { root } => {
                let full_path = root.join(key);
                if let Some(parent) = full_path.parent() {
                    fs::create_dir_all(parent).await?;
                }
                fs::write(&full_path, data).await?;
            }
            #[cfg(feature = "oss")]
            StorageClient::S3 {
                client,
                bucket,
                base_path,
            } => {
                let full_key = Path::new(base_path).join(key);
                let stream = ByteStream::from(data);
                client
                    .put_object()
                    .bucket(bucket)
                    .key(full_key.to_string_lossy())
                    .body(stream)
                    .send()
                    .await?;
            }
        }
        Ok(())
    }
    async fn read_to_vec(&self, key: &Path) -> Result<Option<Vec<u8>>> {
        match self {
            StorageClient::Local { root } => {
                let full_path = root.join(key);
                if !fs::try_exists(&full_path).await? {
                    return Ok(None);
                }
                Ok(Some(fs::read(&full_path).await?))
            }
            #[cfg(feature = "oss")]
            StorageClient::S3 {
                client,
                bucket,
                base_path,
            } => {
                let full_key = Path::new(base_path).join(key);
                match client
                    .get_object()
                    .bucket(bucket)
                    .key(full_key.to_string_lossy())
                    .send()
                    .await
                {
                    Ok(resp) => Ok(Some(resp.body.collect().await?.into_bytes().to_vec())),
                    Err(sdk_err) => match sdk_err.into_service_error() {
                        e if e.is_no_such_key() => Ok(None),
                        e => Err(e.into()),
                    },
                }
            }
        }
    }
}

// --- API 结构体定义 ---
#[derive(Serialize, Deserialize, Debug, Default)] #[serde(rename_all = "camelCase")] struct DownloadLog { manga_id: u64, manga_title: String, chapters: HashMap<String, ChapterLog>, }
#[derive(Serialize, Deserialize, Debug, Clone)] struct ChapterLog { title: String, status: FormatStatus, }
#[derive(Serialize, Deserialize, Debug, Default, Clone, Copy)] struct FormatStatus { webp: bool, jpg: bool, }
#[derive(Deserialize, Debug)] struct SearchResponse { data: SearchData } #[derive(Deserialize, Debug)] struct SearchData { result: Vec<MangaInfo> } 

#[derive(Deserialize, Serialize, Debug, Clone)]
#[serde(rename_all = "snake_case")]
struct MangaInfo { 
    id: u64,
    meta: MangaMeta,
} 
#[derive(Deserialize, Serialize, Debug, Clone)] 
#[serde(rename_all = "snake_case")]
struct MangaMeta { 
    title: Option<String>, 
    description: Option<String>, 
    authors: Option<Vec<Author>>, 
    icon_url: Option<String>, 
    created_at: Option<u64>, 
    updated_at: Option<u64>, 
    share_url: Option<String>, 
    serial_status: Option<String>,
} 
#[derive(Deserialize, Serialize, Debug, Clone)] 
#[serde(rename_all = "snake_case")]
struct Author { 
    name: Option<String>, 
    thumbnail_url: Option<String> 
} 
#[derive(Deserialize, Debug)] struct EpisodesResponse { data: EpisodesData } #[derive(Deserialize, Debug)] struct EpisodesData { result: Vec<EpisodeInfo> } #[derive(Deserialize, Debug, Clone)] struct EpisodeInfo { id: u64, meta: EpisodeMeta, own_status: OwnStatus } #[derive(Deserialize, Debug, Clone)] struct EpisodeMeta { title: Option<String>, number: u32, is_playable: Option<bool> } #[derive(Deserialize, Debug, Clone)] struct OwnStatus { sell_status: Option<String> } #[derive(Deserialize, Debug)] struct FramesResponse { data: FramesData } #[derive(Deserialize, Debug)] struct FramesData { result: Vec<FrameInfo> } #[derive(Deserialize, Debug, Clone)] struct FrameInfo { meta: FrameMeta } #[derive(Deserialize, Debug, Clone)] struct FrameMeta { source_url: Option<String>, drm_hash: Option<String> }

// --- 核心功能函数 ---
// 用于清理 HTML 标签的正则表达式
static HTML_TAG_REGEX: Lazy<Regex> = Lazy::new(|| Regex::new("<[^>]*>").unwrap());

// 用于清理描述文本的辅助函数
fn clean_description(text: &str) -> String {
    // 移除所有 HTML 标签
    let no_html = HTML_TAG_REGEX.replace_all(text, "");
    // 移除换行符并去除首尾空格
    no_html.replace('\n', "").trim().to_string()
}

// 封装 HTTP 客户端的初始化逻辑
fn init_http_client() -> Result<Client> {
    let mut headers = HeaderMap::new();
    headers.insert(USER_AGENT, "Mozilla/5.0 (iPhone; CPU iPhone OS 17_7 like Mac OS X) AppleWebKit/605.1.15 (KHTML, like Gecko) Version/17.7 Mobile/15E148 Safari/604.1".parse()?);
    headers.insert(REFERER, "https://sp.manga.nicovideo.jp/".parse()?);
    
    Ok(reqwest::Client::builder()
        .default_headers(headers)
        .timeout(Duration::from_secs(60))
        .build()?)
}

fn decrypt_image_data(bytes: &[u8], key: &str) -> Result<Vec<u8>> { if key.len() < 16 { bail!("密钥源 '{}' 长度不足16", key); } let truncated_key = &key[..16]; let key_bytes = hex::decode(truncated_key)?; Ok(bytes.iter().zip(key_bytes.iter().cycle()).map(|(d, k)| d ^ k).collect()) }
fn is_valid_image(data: &[u8], ext: &str) -> bool { match ext { "jpg" | "jpeg" => data.len() > 2 && data.starts_with(&[0xFF, 0xD8, 0xFF]), "webp" => data.len() > 11 && data.starts_with(b"RIFF") && &data[8..12] == b"WEBP", _ => false, } }
fn sanitize_filename(name: &str) -> String { name.replace(&['/', '\\', ':', '*', '?', '"', '<', '>', '|'][..], "_") }

async fn download_episode_format(
    storage: &StorageClient,
    http_client: &reqwest::Client,
    semaphore: Arc<tokio::sync::Semaphore>,
    episode_id: u64,
    episode_title: &str,
    base_key: &Path,
    use_webp: bool,
) -> Result<bool> {
    let format_str = if use_webp { "WEBP" } else { "JPG" };
    let ext = if use_webp { "webp" } else { "jpg" };

    let frames_url = format!("https://api.nicomanga.jp/api/v1/app/manga/episodes/{}/frames?enable_webp={}", episode_id, use_webp);
    let frames_res = http_client.get(&frames_url).send().await?.json::<FramesResponse>().await?;
    let frames = frames_res.data.result;
    let expected_frame_count = frames.len();

    println!("[处理] '{}' ({}) 共有 {} 页。", episode_title, format_str, expected_frame_count);
    if expected_frame_count == 0 { return Ok(true); }

    let successful_downloads = Arc::new(Mutex::new(0));
    let errors = Arc::new(Mutex::new(Vec::new()));

    let frame_stream = tokio_stream::iter(frames.into_iter().enumerate());
    frame_stream.for_each_concurrent(None, |(i, frame)| {
        let http_client = http_client.clone();
        let base_key = base_key.to_path_buf();
        let successful_downloads = Arc::clone(&successful_downloads);
        let errors = Arc::clone(&errors);
        let semaphore = Arc::clone(&semaphore);
        let storage = &*storage;

        async move {
            let task = async {
                if let Some(url) = frame.meta.source_url {
                    let page_num = i + 1;
                    let file_key = base_key.join(format!("{:03}.{}", page_num, ext));

                    let _permit = semaphore.acquire().await.unwrap();
                    let img_bytes = http_client.get(&url).send().await?.bytes().await?;
                    
                    let final_bytes = if let Some(hash) = frame.meta.drm_hash {
                        decrypt_image_data(&img_bytes, hash.split('_').next().unwrap_or(""))?
                    } else {
                        img_bytes.into()
                    };

                    if !is_valid_image(&final_bytes, ext) {
                        bail!("第 {:03} 页不是有效的 {} 文件", page_num, ext.to_uppercase());
                    }
                    storage.save(&file_key, final_bytes.to_vec()).await?;

                    let mut count = successful_downloads.lock().await;
                    *count += 1;
                }
                Ok::<(), anyhow::Error>(())
            };

            if let Err(e) = task.await {
                let mut errors_guard = errors.lock().await;
                errors_guard.push(e);
            }
        }
    }).await;

    let final_count = *successful_downloads.lock().await;
    let final_errors = errors.lock().await;

    if !final_errors.is_empty() {
        eprintln!("[验证失败] '{}' ({}) 下载出现错误 (成功 {} / 预期 {})。", episode_title, format_str, final_count, expected_frame_count);
        final_errors.iter().for_each(|e| eprintln!("  - 失败原因: {}", e));
        return Ok(false);
    }
    
    if final_count != expected_frame_count {
        eprintln!("[验证失败] '{}' ({}) 下载未完成 (成功 {} / 预期 {})。", episode_title, format_str, final_count, expected_frame_count);
        return Ok(false);
    }

    println!("[验证成功] '{}' ({}) 所有页码已下载。", episode_title, format_str);
    Ok(true)
}

// 核心逻辑封装
async fn run_tasks(config: &Config, http_client: &reqwest::Client, storage: &Arc<StorageClient>) -> Result<()> {
    println!("--- 开始执行漫画下载任务 ---");

    let download_semaphore = Arc::new(tokio::sync::Semaphore::new(
        if config.download_concurrent_limit == 0 {
            tokio::sync::Semaphore::MAX_PERMITS
        } else {
            config.download_concurrent_limit
        },
    ));
    
    for keyword in &config.subscriptions {
        println!("\n========================================\n处理订阅: '{}'\n========================================", keyword);
        let search_url = format!("https://api.nicomanga.jp/api/v1/app/manga/contents?mode=keyword&sort=score&limit=5&q={}", keyword);
        let search_res = match http_client.get(&search_url).send().await?.json::<SearchResponse>().await {
            Ok(res) => res,
            Err(e) => { eprintln!("[错误] 搜索 '{}' 失败: {}", keyword, e); continue; }
        };
        
        if search_res.data.result.is_empty() { println!("[警告] 未能通过关键词 '{}' 找到任何漫画。", keyword); continue; }

        for manga_info in search_res.data.result {
            let mut manga_info = manga_info;
            let manga_title = manga_info.meta.title.clone().unwrap_or_else(|| "未知标题".to_string());
            println!("\n>>> 找到漫画: '{}' (ID: {})", manga_title, manga_info.id);
            let manga_key = PathBuf::from(sanitize_filename(&manga_title));
            let log_key = manga_key.join("download_log.json");

            let log_data = storage.read_to_vec(&log_key).await?;
            let log = Arc::new(Mutex::new(if let Some(data) = log_data {
                serde_json::from_slice(&data)?
            } else {
                DownloadLog { manga_id: manga_info.id, manga_title: manga_title.clone(), chapters: HashMap::new() }
            }));
            
            if let Some(desc) = &manga_info.meta.description {
                manga_info.meta.description = Some(clean_description(desc));
            }

            storage.save(&manga_key.join("info.json"), serde_json::to_string_pretty(&manga_info.meta)?.into_bytes()).await?;
            
            if let Some(icon_url) = &manga_info.meta.icon_url {
                let parsed_url = Url::parse(icon_url)?;
                let ext = Path::new(parsed_url.path()).extension().and_then(|s| s.to_str()).unwrap_or("jpg");
                let cover_key = manga_key.join(format!("cover.{}", ext));
                if storage.read_to_vec(&cover_key).await?.is_none() {
                    println!("[下载] 封面...");
                    storage.save(&cover_key, http_client.get(icon_url).send().await?.bytes().await?.to_vec()).await?;
                    println!("[保存] 封面成功");
                }
            }
            
            let episodes_url = format!("https://api.nicomanga.jp/api/v1/app/manga/contents/{}/episodes?sort=-episode_number", manga_info.id);
            let episodes_res = http_client.get(&episodes_url).send().await?.json::<EpisodesResponse>().await?;
            let free_episodes: Vec<_> = episodes_res.data.result.into_iter().filter(|ep| ep.meta.is_playable == Some(true) && matches!(ep.own_status.sell_status.as_deref(), Some("free") | Some("temporary_free"))).collect();
            println!("[信息] 找到 {} 个免费章节。", free_episodes.len());

            let chapter_tasks: Vec<_> = free_episodes.into_iter().map(|episode| {
                let storage = Arc::clone(&storage);
                let http_client = http_client.clone();
                let manga_key = manga_key.clone();
                let log = Arc::clone(&log);
                let download_semaphore = Arc::clone(&download_semaphore);

                async move {
                    let episode_id_str = episode.id.to_string();
                    let episode_title = episode.meta.title.clone().unwrap_or_else(|| format!("第{}话", episode.meta.number));
                    
                    let both_formats_enabled = config.webp && config.jpg;

                    let mut log_guard = log.lock().await;
                    let chapter_log = log_guard.chapters.entry(episode_id_str.clone()).or_insert_with(|| ChapterLog {
                        title: episode_title.clone(),
                        status: Default::default(),
                    });

                    let webp_needed = config.webp && !chapter_log.status.webp;
                    let jpg_needed = config.jpg && !chapter_log.status.jpg;
                    
                    let episode_base_key = manga_key.join(sanitize_filename(&episode_title));
                    let webp_save_key = if both_formats_enabled { episode_base_key.join("WEBP") } else { episode_base_key.clone() };
                    let jpg_save_key = if both_formats_enabled { episode_base_key.join("JPG") } else { episode_base_key };

                    drop(log_guard);

                    if !webp_needed && !jpg_needed {
                        if config.webp || config.jpg {
                             println!("[跳过] '{}' 所有已请求的格式均已在日志中标记完成。", episode_title);
                        }
                        return;
                    }

                    if webp_needed {
                        println!("[任务] 开始处理 '{}' (WEBP)", episode_title);
                        match download_episode_format(&storage, &http_client, Arc::clone(&download_semaphore), episode.id, &episode_title, &webp_save_key, true).await {
                            Ok(true) => {
                                let mut lg = log.lock().await;
                                if let Some(e) = lg.chapters.get_mut(&episode_id_str) { e.status.webp = true; }
                            }
                            Err(e) => eprintln!("[错误] 处理 '{}' (WEBP) 失败: {}", episode_title, e),
                            _ => {}
                        }
                    } else if config.webp {
                        println!("[跳过] '{}' (WEBP) 已在日志中标记完成。", episode_title);
                    }

                    if jpg_needed {
                        println!("[任务] 开始处理 '{}' (JPG)", episode_title);
                        match download_episode_format(&storage, &http_client, Arc::clone(&download_semaphore), episode.id, &episode_title, &jpg_save_key, false).await {
                            Ok(true) => {
                                let mut lg = log.lock().await;
                                if let Some(e) = lg.chapters.get_mut(&episode_id_str) { e.status.jpg = true; }
                            }
                            Err(e) => eprintln!("[错误] 处理 '{}' (JPG) 失败: {}", episode_title, e),
                            _ => {}
                        }
                    } else if config.jpg {
                        println!("[跳过] '{}' (JPG) 已在日志中标记完成。", episode_title);
                    }
                }
            }).collect();
            
            let task_limit = if config.task_concurrent_limit == 0 { None } else { Some(config.task_concurrent_limit) };
            tokio_stream::iter(chapter_tasks).for_each_concurrent(task_limit, |task| task).await;
            
            println!("[日志] 正在将下载记录写回存储...");
            let final_log = log.lock().await;
            storage.save(&log_key, serde_json::to_string_pretty(&*final_log)?.into_bytes()).await?;
            println!("[日志] 写回成功。");
        }
    }
    println!("\n--- 所有任务执行完毕！ ---");
    Ok(())
}

// --- 主任务及守护进程逻辑 ---
#[cfg(unix)]
async fn daemon_main_loop(config_path: PathBuf) -> Result<()> {
    let config_str = fs::read_to_string(&config_path).await?;
    let config: Config = toml::from_str(&config_str)?;
    let interval = config.daemon.as_ref().unwrap().interval_seconds;
    let storage = Arc::new(StorageClient::new(&config.output).await?);
    let http_client = init_http_client()?;
    loop {
        println!("\n--- [{}] 开始新一轮检查 ---", chrono::Local::now().to_rfc2822());
        if let Err(e) = run_tasks(&config, &http_client, &storage).await {
            eprintln!("[错误] 守护进程任务执行失败: {}", e);
        }
        tokio::time::sleep(Duration::from_secs(interval)).await;
    }
}

#[tokio::main]
async fn main() -> Result<()> {
    let cli = Cli::parse();
    let config: Config = toml::from_str(&fs::read_to_string(&cli.config).await?)?;
    if cli.daemon {
        #[cfg(unix)]
        {
            if config.daemon.is_none() {
                bail!("已通过命令行启用守护进程模式，但配置文件 '{}' 中缺少 [daemon] 配置节。", cli.config.to_string_lossy());
            }
            let default_log_path = std::env::temp_dir().join("nico_manga_dl.log");
            let log_file = match cli.log {
                Some(Some(path)) => std::fs::File::create(path)?,
                Some(None) => std::fs::File::create(default_log_path)?,
                None => std::fs::File::create("/dev/null")?,
            };
            let stderr = log_file.try_clone()?;
            let daemonize = daemonize::Daemonize::new()
                .pid_file("/tmp/.nico_manga_dl.pid")
                .working_directory("/")
                .stdout(log_file)
                .stderr(stderr);
            match daemonize.start() {
                Ok(_) => {
                    println!("已进入守护进程模式。");
                    if let Err(e) = daemon_main_loop(cli.config).await {
                       eprintln!("守护进程主循环异常退出: {}", e);
                    }
                }
                Err(e) => eprintln!("守护进程启动失败: {}", e),
            }
        }
        #[cfg(not(unix))]
        {
            bail!("守护进程模式 (-d, --daemon) 仅在 Unix-like 系统上受支持。");
        }
    } else {
        if !config.webp && !config.jpg {
            bail!("配置文件错误: `webp` 和 `jpg` 不能同时为 false, 必须至少启用一种图片格式。");
        }
        let storage = Arc::new(StorageClient::new(&config.output).await?);
        let http_client = init_http_client()?;
        
        run_tasks(&config, &http_client, &storage).await?;
    }
    Ok(())
}