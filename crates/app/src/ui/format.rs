pub fn format_bytes(bytes: u64) -> String {
    const UNITS: [&str; 5] = ["B", "KB", "MB", "GB", "TB"];
    let mut val = bytes as f64;
    let mut idx = 0usize;
    while val >= 1024.0 && idx < UNITS.len() - 1 {
        val /= 1024.0;
        idx += 1;
    }
    if idx == 0 {
        format!("{bytes} B")
    } else if val >= 100.0 {
        format!("{val:.1} {}", UNITS[idx])
    } else {
        format!("{val:.2} {}", UNITS[idx])
    }
}

/// Formats throughput with 1 steady decimal place (e.g. `32.4 MB/s`, `842.0 KB/s`)
/// so high-frequency ~10 Hz updates remain crisp and readable without hundredths-digit blur.
pub fn format_speed(bps: u64) -> String {
    if bps == 0 {
        return "0.0 KB/s".to_string();
    }
    const UNITS: [&str; 5] = ["B/s", "KB/s", "MB/s", "GB/s", "TB/s"];
    let mut val = bps as f64;
    let mut idx = 0usize;
    while val >= 1024.0 && idx < UNITS.len() - 1 {
        val /= 1024.0;
        idx += 1;
    }
    if idx == 0 {
        format!("{bps} B/s")
    } else {
        format!("{val:.1} {}", UNITS[idx])
    }
}

/// Formats throughput as decimal network bitrate (`0.0 Mbps`, `800.0 Kbps`, `125.0 Mbps`, `1.20 Gbps`).
pub fn format_bitrate(bps: u64) -> String {
    if bps == 0 {
        return "0.0 Mbps".to_string();
    }
    let bits = bps as f64 * 8.0;
    if bits < 1_000.0 {
        format!("{bits:.0} bps")
    } else if bits < 1_000_000.0 {
        format!("{:.1} Kbps", bits / 1_000.0)
    } else if bits < 1_000_000_000.0 {
        format!("{:.1} Mbps", bits / 1_000_000.0)
    } else {
        format!("{:.2} Gbps", bits / 1_000_000_000.0)
    }
}

/// Formats throughput with both byte-rate (`MB/s`) and bit-rate (`Mbps`).
pub fn format_speed_dual(bps: u64) -> String {
    format!("{} ({})", format_speed(bps), format_bitrate(bps))
}

pub fn format_eta(secs: Option<u64>) -> String {
    let Some(s) = secs else {
        return "--:--".to_string();
    };
    if s >= 86_400 {
        let d = s / 86_400;
        let h = (s % 86_400) / 3600;
        format!("{d}d {h}h")
    } else if s >= 3600 {
        let h = s / 3600;
        let m = (s % 3600) / 60;
        let rem = s % 60;
        format!("{h:02}:{m:02}:{rem:02}")
    } else {
        let m = s / 60;
        let rem = s % 60;
        format!("{m:02}:{rem:02}")
    }
}

pub fn format_percent(downloaded: u64, total: Option<u64>) -> f32 {
    match total {
        Some(t) if t > 0 => ((downloaded as f64 / t as f64) * 100.0).clamp(0.0, 100.0) as f32,
        _ => 0.0,
    }
}

pub fn format_ratio(ratio: f64) -> String {
    if !ratio.is_finite() || ratio <= 0.0 {
        "0.00".to_string()
    } else if ratio >= 100.0 {
        format!("{ratio:.0}")
    } else {
        format!("{ratio:.2}")
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn formats_speed_and_bitrate() {
        assert_eq!(format_speed(0), "0.0 KB/s");
        assert_eq!(format_bitrate(0), "0.0 Mbps");
        assert_eq!(format_speed_dual(0), "0.0 KB/s (0.0 Mbps)");

        assert_eq!(format_bitrate(100), "800 bps");
        assert_eq!(format_bitrate(100_000), "800.0 Kbps");
        assert_eq!(format_speed(10 * 1024 * 1024), "10.0 MB/s");
        assert_eq!(format_bitrate(12_500_000), "100.0 Mbps");
        assert_eq!(format_bitrate(150_000_000), "1.20 Gbps");
        assert_eq!(
            format_speed_dual(12_500_000),
            "11.9 MB/s (100.0 Mbps)"
        );
        assert_eq!(format_ratio(0.0), "0.00");
        assert_eq!(format_ratio(f64::NAN), "0.00");
        assert_eq!(format_ratio(1.254), "1.25");
        assert_eq!(format_ratio(120.4), "120");
    }
}
