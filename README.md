# NicoNico Manga Downloader (nico_manga_dl)

一个高效、异步的命令行工具，用于从 `sp.manga.nicovideo.jp` 下载漫画。支持并发下载、多种存储后端以及守护进程模式，专为自动化和长期运行而设计。

## ✨ 功能特性

-   **高性能下载**: 完全基于 `tokio` 异步运行时，支持高度并发的章节处理和图片下载。
-   **灵活配置**:
    -   通过简单的 `config.toml` 文件管理所有订阅和下载选项。
    -   支持同时下载 `WEBP` 和 `JPG` 两种格式，或任选其一。
    -   可自定义任务并发数和单个图片下载的并发限制。
-   **断点续传**:
    -   为每部漫画维护一个 `download_log.json` 下载记录。
    -   再次运行时会自动跳过已成功下载的章节，仅下载新增或失败的章节。
-   **多种存储后端**:
    -   **本地存储**: 将漫画直接保存到本地文件系统。
    -   **对象存储 (S3/OSS)**: （需启用 `oss` feature）支持将漫画直接上传到任何兼容 S3 API 的对象存储服务，如 AWS S3, MinIO, 阿里云 OSS 等。
-   **守护进程模式**: （仅限 Unix-like 系统）支持以 `-d` 或 `--daemon` 参数在后台持续运行，按配置的间隔时间自动检查和下载更新。
-   **内容处理**:
    -   自动处理和解密 DRM 图片。
    -   下载并保存漫画封面及 `info.json` 元数据信息。
    -   自动清理文件名中的非法字符。

## 🚀 快速开始

### 1. 安装

**从源码构建 (需要 Rust 环境):**

```bash
# 安装基础版本
./cargo install --path .

# 如果你需要 S3/OSS 支持，请启用 'oss' feature
./cargo install --path . --features oss```

### 2. 创建配置文件

将目录下的 `config.toml.sample` 重命名为 `config.toml`，并修改其中的订阅列表。

### 3. 运行

**单次运行:**

```bash
./nico_manga_dl
```

程序将读取 `config.toml`，检查所有订阅的漫画，并下载所有免费章节。

**使用守护进程模式 (后台持续运行):**

```bash
# 启动守护进程，日志将输出到 /tmp/nico_manga_dl.log
./nico_manga_dl --daemon --log

# 指定日志文件路径
./nico_manga_dl -d --log=/path/to/your/log/file.log
```

## ⚙️ 命令行参数

```
./nico_manga_dl [OPTIONS]

OPTIONS:
    -c, --config <FILE>    指定配置文件的路径 [默认: config.toml]
    -d, --daemon           以守护进程模式在后台运行 (仅限 Unix-like 系统)
        --log [FILE_PATH]  (与 --daemon 配合使用) 启用日志记录。
                           如果未提供路径，则默认为系统临时目录。
    -h, --help             打印帮助信息
    -V, --version          打印版本信息
```

## 🛠️ 从源码构建

1.  克隆本仓库。
2.  安装 [Rust](https://www.rust-lang.org/tools/install)。
3.  执行 `cargo build --release` (基础版) 或 `cargo build --release --features oss` (S3/OSS 版)。
4.  可执行文件位于 `target/release/nico_manga_dl`。
