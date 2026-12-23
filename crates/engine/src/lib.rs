pub mod checksum;
pub mod http;
pub mod limiter;
pub mod manager;
pub mod native_host;
pub mod ranges;
pub mod scheduler;
pub mod server_info;
pub mod storage;
pub mod store;
pub mod stream;
pub mod torrent;
pub mod types;
pub mod updater;
pub mod ytdl;

pub use manager::DownloadManager;
pub use native_host::{DEFAULT_EXTENSION_ID, NATIVE_HOST_NAME};
pub use storage::free_disk_space_bytes;
pub use store::default_data_dir;
pub use stream::find_ffmpeg;
pub use torrent::{
    bitfield_to_completed_ranges, detect_download_kind, infer_torrent_display_name, is_magnet_uri,
    is_torrent_source, parse_torrent_bytes, parse_torrent_file,
};
pub use types::*;
pub use ytdl::{
    YtdlInstallProgress, find_managed_ytdlp, find_ytdlp, get_ytdlp_version,
    install_or_update_ytdlp, is_ytdl_url, resolve_format_preset, ytdlp_bin_dir,
};
