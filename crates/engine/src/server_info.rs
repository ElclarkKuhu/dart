use crate::types::ServerInfo;
use reqwest::header::HeaderMap;
use std::net::SocketAddr;
use std::time::{Duration, Instant};

fn header_str<'a>(headers: &'a HeaderMap, name: &str) -> Option<&'a str> {
    headers
        .get(name)
        .and_then(|v| v.to_str().ok())
        .map(str::trim)
        .filter(|s| !s.is_empty())
}

fn normalize_iata(raw: &str) -> Option<String> {
    let trimmed = raw.trim();
    if trimmed.len() >= 3 && trimmed.as_bytes()[..3].iter().all(u8::is_ascii_alphabetic) {
        Some(trimmed[..3].to_ascii_uppercase())
    } else {
        None
    }
}

fn trailing_iata(token: &str) -> Option<String> {
    let (_, rhs) = token.trim().rsplit_once('-')?;
    let rhs = rhs.trim();
    if rhs.len() == 3 && rhs.bytes().all(|b| b.is_ascii_alphabetic()) {
        Some(rhs.to_ascii_uppercase())
    } else {
        None
    }
}

fn bunny_region_location(prefix: &str) -> Option<&'static str> {
    match prefix.to_ascii_uppercase().as_str() {
        "SG" => Some("Singapore"),
        "DE" => Some("Frankfurt"),
        "NL" => Some("Amsterdam"),
        "UK" | "GB" => Some("London"),
        "FR" => Some("Paris"),
        "JP" => Some("Tokyo"),
        "HK" => Some("Hong Kong"),
        "AU" => Some("Sydney"),
        "NY" => Some("New York"),
        "LA" => Some("Los Angeles"),
        "MI" => Some("Miami"),
        "CH" => Some("Zurich"),
        "SE" => Some("Stockholm"),
        "BR" => Some("Sao Paulo"),
        "IN" => Some("Mumbai"),
        "ZA" => Some("Johannesburg"),
        "KR" => Some("Seoul"),
        "TW" => Some("Taipei"),
        "CA" => Some("Toronto"),
        "PL" => Some("Warsaw"),
        "ES" => Some("Madrid"),
        "IT" => Some("Milan"),
        "NO" => Some("Oslo"),
        "FI" => Some("Helsinki"),
        _ => None,
    }
}

pub fn lookup_iata_location(code: &str) -> Option<&'static str> {
    match code.trim().to_ascii_uppercase().as_str() {
        // APAC & Middle East
        "SIN" => Some("Singapore"),
        "CGK" => Some("Jakarta"),
        "KUL" => Some("Kuala Lumpur"),
        "BKK" => Some("Bangkok"),
        "MNL" => Some("Manila"),
        "SGN" => Some("Ho Chi Minh City"),
        "HAN" => Some("Hanoi"),
        "HKG" => Some("Hong Kong"),
        "TPE" => Some("Taipei"),
        "NRT" | "HND" => Some("Tokyo"),
        "KIX" => Some("Osaka"),
        "ICN" => Some("Seoul"),
        "PVG" => Some("Shanghai"),
        "PEK" => Some("Beijing"),
        "CAN" => Some("Guangzhou"),
        "SZX" => Some("Shenzhen"),
        "SYD" => Some("Sydney"),
        "MEL" => Some("Melbourne"),
        "BNE" => Some("Brisbane"),
        "PER" => Some("Perth"),
        "AKL" => Some("Auckland"),
        "BOM" => Some("Mumbai"),
        "DEL" => Some("New Delhi"),
        "MAA" => Some("Chennai"),
        "BLR" => Some("Bengaluru"),
        "HYD" => Some("Hyderabad"),
        "CCU" => Some("Kolkata"),
        "DXB" => Some("Dubai"),
        "DOH" => Some("Doha"),
        "RUH" => Some("Riyadh"),
        "JED" => Some("Jeddah"),
        "KHI" => Some("Karachi"),
        "DAC" => Some("Dhaka"),
        "CMB" => Some("Colombo"),
        // Europe
        "LHR" => Some("London"),
        "MAN" => Some("Manchester"),
        "FRA" => Some("Frankfurt"),
        "MUC" => Some("Munich"),
        "DUS" => Some("Dusseldorf"),
        "HAM" => Some("Hamburg"),
        "BER" | "TXL" => Some("Berlin"),
        "AMS" => Some("Amsterdam"),
        "CDG" => Some("Paris"),
        "MRS" => Some("Marseille"),
        "LYS" => Some("Lyon"),
        "MAD" => Some("Madrid"),
        "BCN" => Some("Barcelona"),
        "MXP" => Some("Milan"),
        "FCO" => Some("Rome"),
        "ZRH" => Some("Zurich"),
        "VIE" => Some("Vienna"),
        "WAW" => Some("Warsaw"),
        "PRG" => Some("Prague"),
        "ARN" => Some("Stockholm"),
        "CPH" => Some("Copenhagen"),
        "OSL" => Some("Oslo"),
        "HEL" => Some("Helsinki"),
        "DUB" => Some("Dublin"),
        "BRU" => Some("Brussels"),
        "LIS" => Some("Lisbon"),
        "ATH" => Some("Athens"),
        "IST" => Some("Istanbul"),
        "OTP" => Some("Bucharest"),
        "SOF" => Some("Sofia"),
        "BUD" => Some("Budapest"),
        "KBP" => Some("Kyiv"),
        // Americas
        "IAD" => Some("Ashburn, VA"),
        "EWR" => Some("Newark, NJ"),
        "JFK" => Some("New York, NY"),
        "BOS" => Some("Boston, MA"),
        "ORD" => Some("Chicago, IL"),
        "ATL" => Some("Atlanta, GA"),
        "MIA" => Some("Miami, FL"),
        "DFW" => Some("Dallas, TX"),
        "IAH" => Some("Houston, TX"),
        "DEN" => Some("Denver, CO"),
        "PHX" => Some("Phoenix, AZ"),
        "LAX" => Some("Los Angeles, CA"),
        "SJC" => Some("San Jose, CA"),
        "SFO" => Some("San Francisco, CA"),
        "SEA" => Some("Seattle, WA"),
        "PDX" => Some("Portland, OR"),
        "SLC" => Some("Salt Lake City, UT"),
        "MSP" => Some("Minneapolis, MN"),
        "DTW" => Some("Detroit, MI"),
        "PHL" => Some("Philadelphia, PA"),
        "CLT" => Some("Charlotte, NC"),
        "YYZ" => Some("Toronto"),
        "YUL" => Some("Montreal"),
        "YVR" => Some("Vancouver"),
        "YYC" => Some("Calgary"),
        "MEX" => Some("Mexico City"),
        "QRO" => Some("Queretaro"),
        "GRU" => Some("Sao Paulo"),
        "GIG" => Some("Rio de Janeiro"),
        "FOR" => Some("Fortaleza"),
        "EZE" => Some("Buenos Aires"),
        "SCL" => Some("Santiago"),
        "BOG" => Some("Bogota"),
        "LIM" => Some("Lima"),
        "UIO" => Some("Quito"),
        "PTY" => Some("Panama City"),
        // Africa
        "JNB" => Some("Johannesburg"),
        "CPT" => Some("Cape Town"),
        "LOS" => Some("Lagos"),
        "NBO" => Some("Nairobi"),
        "CAI" => Some("Cairo"),
        "CMN" => Some("Casablanca"),
        "ACC" => Some("Accra"),
        _ => None,
    }
}

/// Parses CDN provider, PoP code, and human-readable location from HTTP response headers.
pub fn parse_cdn_headers(headers: &HeaderMap) -> (Option<String>, Option<String>, Option<String>) {
    let server_hdr = header_str(headers, "server");

    // 1. Cloudflare: `cf-ray: <hex>-<IATA>`
    if let Some(cf_ray) = header_str(headers, "cf-ray") {
        let pop = trailing_iata(cf_ray);
        let loc = pop.as_deref().and_then(lookup_iata_location).map(str::to_string);
        return (Some("Cloudflare".to_string()), pop, loc);
    }

    // 2. CloudFront: `x-amz-cf-pop: SIN52-P1`
    if let Some(cf_pop) = header_str(headers, "x-amz-cf-pop") {
        let pop = normalize_iata(cf_pop);
        let loc = pop.as_deref().and_then(lookup_iata_location).map(str::to_string);
        return (Some("CloudFront".to_string()), pop, loc);
    }

    // 3. Fastly: `x-served-by: cache-iad-kjyo7100025-IAD, cache-sin18020-SIN`
    if let Some(served_by) = header_str(headers, "x-served-by") {
        let mut pop: Option<String> = None;
        for token in served_by.split(',').rev() {
            let t = token.trim();
            if let Some(code) = trailing_iata(t) {
                pop = Some(code);
                break;
            }
            if let Some(rest) = t.strip_prefix("cache-") {
                if let Some(code) = normalize_iata(rest) {
                    pop = Some(code);
                    break;
                }
            }
        }
        let loc = pop.as_deref().and_then(lookup_iata_location).map(str::to_string);
        return (Some("Fastly".to_string()), pop, loc);
    }

    // 4. BunnyCDN: `server: BunnyCDN-SG1-1234`
    if let Some(srv) = server_hdr {
        if let Some(rest) = srv.strip_prefix("BunnyCDN-") {
            let region_prefix: String = rest
                .chars()
                .take_while(|c| c.is_ascii_alphabetic())
                .collect();
            let pop = if region_prefix.len() >= 2 {
                Some(region_prefix[..2].to_ascii_uppercase())
            } else {
                None
            };
            let loc = pop
                .as_deref()
                .and_then(bunny_region_location)
                .map(str::to_string);
            return (Some("BunnyCDN".to_string()), pop, loc);
        }
    }

    // 5. Vercel: `x-vercel-id: sin1::iad1::...`
    if let Some(vercel_id) = header_str(headers, "x-vercel-id") {
        let first_hop = vercel_id.split("::").next().unwrap_or(vercel_id);
        let pop = normalize_iata(first_hop);
        let loc = pop.as_deref().and_then(lookup_iata_location).map(str::to_string);
        return (Some("Vercel".to_string()), pop, loc);
    }

    // 6. Fly.io: `fly-request-id: 01H...-sin`
    if let Some(fly_id) = header_str(headers, "fly-request-id") {
        let pop = trailing_iata(fly_id);
        let loc = pop.as_deref().and_then(lookup_iata_location).map(str::to_string);
        return (Some("Fly.io".to_string()), pop, loc);
    }

    // 7. Google
    if header_str(headers, "x-goog-generation").is_some()
        || server_hdr.is_some_and(|s| {
            let low = s.to_ascii_lowercase();
            low == "gws"
                || low == "esf"
                || low == "uploadserver"
                || low.contains("google frontend")
        })
    {
        return (Some("Google".to_string()), None, None);
    }

    // 8. Azure
    if header_str(headers, "x-azure-ref").is_some()
        || header_str(headers, "x-ms-request-id").is_some()
        || header_str(headers, "x-fd-int-roxy-purgeid").is_some()
    {
        return (Some("Azure".to_string()), None, None);
    }

    // 9. Akamai
    if header_str(headers, "x-akamai-transformed").is_some()
        || header_str(headers, "akamai-grn").is_some()
        || server_hdr.is_some_and(|s| s.to_ascii_lowercase().contains("akamaighost"))
    {
        return (Some("Akamai".to_string()), None, None);
    }

    // Fallback provider checks
    if server_hdr.is_some_and(|s| s.to_ascii_lowercase().contains("cloudflare")) {
        return (Some("Cloudflare".to_string()), None, None);
    }
    if header_str(headers, "via").is_some_and(|v| v.to_ascii_lowercase().contains("cloudfront")) {
        return (Some("CloudFront".to_string()), None, None);
    }

    (None, None, None)
}

/// Measures a direct TCP handshake RTT to `addr` within `timeout`.
pub async fn measure_tcp_rtt(addr: SocketAddr, timeout: Duration) -> Option<u64> {
    let start = Instant::now();
    match tokio::time::timeout(timeout, tokio::net::TcpStream::connect(addr)).await {
        Ok(Ok(stream)) => {
            let elapsed_ms = start.elapsed().as_millis() as u64;
            drop(stream);
            Some(elapsed_ms)
        }
        _ => None,
    }
}

/// Builds initial server metadata immediately from HTTP response headers without waiting
/// for a TCP RTT probe, returning both the partial `ServerInfo` and the socket address to probe.
pub fn build_initial_server_info(
    headers: &HeaderMap,
    remote_addr: Option<SocketAddr>,
    fallback_addr: Option<SocketAddr>,
    http_ttfb_ms: u64,
    is_proxied: bool,
) -> (Option<ServerInfo>, Option<SocketAddr>) {
    let (cdn, pop_code, location) = parse_cdn_headers(headers);
    let rtt_target = if !is_proxied {
        remote_addr.or(fallback_addr)
    } else {
        None
    };

    let (ip, is_ipv6) = match rtt_target {
        Some(addr) => (Some(addr.ip().to_string()), Some(addr.is_ipv6())),
        None => (None, None),
    };

    let info = ServerInfo {
        ip,
        is_ipv6,
        rtt_ms: None,
        http_ttfb_ms: Some(http_ttfb_ms),
        cdn,
        pop_code,
        location,
    };

    let info_opt = if info.is_empty() { None } else { Some(info) };
    (info_opt, rtt_target)
}

/// Collects server IP, RTT, HTTP TTFB, and CDN PoP location metadata from probe/manifest responses.
pub async fn collect_server_info(
    headers: &HeaderMap,
    remote_addr: Option<SocketAddr>,
    fallback_addr: Option<SocketAddr>,
    http_ttfb_ms: u64,
    is_proxied: bool,
) -> Option<ServerInfo> {
    let (mut info_opt, rtt_target) =
        build_initial_server_info(headers, remote_addr, fallback_addr, http_ttfb_ms, is_proxied);
    if let Some(addr) = rtt_target {
        let rtt = measure_tcp_rtt(addr, Duration::from_secs(3)).await;
        if let Some(info) = info_opt.as_mut() {
            info.rtt_ms = rtt;
        }
    }
    info_opt
}

#[cfg(test)]
mod tests {
    use super::*;
    use reqwest::header::HeaderValue;

    #[test]
    fn parses_cloudflare_ray() {
        let mut h = HeaderMap::new();
        h.insert("cf-ray", HeaderValue::from_static("8f1a2b3c4d5e6f70-SIN"));
        let (cdn, pop, loc) = parse_cdn_headers(&h);
        assert_eq!(cdn.as_deref(), Some("Cloudflare"));
        assert_eq!(pop.as_deref(), Some("SIN"));
        assert_eq!(loc.as_deref(), Some("Singapore"));
    }

    #[test]
    fn parses_cloudfront_pop() {
        let mut h = HeaderMap::new();
        h.insert("x-amz-cf-pop", HeaderValue::from_static("NRT57-P2"));
        let (cdn, pop, loc) = parse_cdn_headers(&h);
        assert_eq!(cdn.as_deref(), Some("CloudFront"));
        assert_eq!(pop.as_deref(), Some("NRT"));
        assert_eq!(loc.as_deref(), Some("Tokyo"));
    }

    #[test]
    fn parses_fastly_multihop() {
        let mut h = HeaderMap::new();
        h.insert(
            "x-served-by",
            HeaderValue::from_static("cache-iad-kjyo7100025-IAD, cache-fra-etou8220031-FRA"),
        );
        let (cdn, pop, loc) = parse_cdn_headers(&h);
        assert_eq!(cdn.as_deref(), Some("Fastly"));
        assert_eq!(pop.as_deref(), Some("FRA"));
        assert_eq!(loc.as_deref(), Some("Frankfurt"));

        let mut h2 = HeaderMap::new();
        h2.insert("x-served-by", HeaderValue::from_static("cache-sin18020"));
        let (cdn2, pop2, loc2) = parse_cdn_headers(&h2);
        assert_eq!(cdn2.as_deref(), Some("Fastly"));
        assert_eq!(pop2.as_deref(), Some("SIN"));
        assert_eq!(loc2.as_deref(), Some("Singapore"));
    }

    #[test]
    fn parses_bunny_vercel_and_fly() {
        let mut h_bunny = HeaderMap::new();
        h_bunny.insert("server", HeaderValue::from_static("BunnyCDN-SG1-1234"));
        assert_eq!(
            parse_cdn_headers(&h_bunny),
            (
                Some("BunnyCDN".to_string()),
                Some("SG".to_string()),
                Some("Singapore".to_string())
            )
        );

        let mut h_vercel = HeaderMap::new();
        h_vercel.insert(
            "x-vercel-id",
            HeaderValue::from_static("sin1::iad1::abc123"),
        );
        assert_eq!(
            parse_cdn_headers(&h_vercel),
            (
                Some("Vercel".to_string()),
                Some("SIN".to_string()),
                Some("Singapore".to_string())
            )
        );

        let mut h_fly = HeaderMap::new();
        h_fly.insert(
            "fly-request-id",
            HeaderValue::from_static("01HYZABCDEFG-lhr"),
        );
        assert_eq!(
            parse_cdn_headers(&h_fly),
            (
                Some("Fly.io".to_string()),
                Some("LHR".to_string()),
                Some("London".to_string())
            )
        );
    }

    #[test]
    fn unknown_iata_falls_back_gracefully() {
        let mut h = HeaderMap::new();
        h.insert("cf-ray", HeaderValue::from_static("8f1a2b3c4d5e6f70-XYZ"));
        let (cdn, pop, loc) = parse_cdn_headers(&h);
        assert_eq!(cdn.as_deref(), Some("Cloudflare"));
        assert_eq!(pop.as_deref(), Some("XYZ"));
        assert_eq!(loc, None);

        let info = ServerInfo {
            ip: Some("104.18.26.120".to_string()),
            is_ipv6: Some(false),
            rtt_ms: Some(18),
            http_ttfb_ms: Some(42),
            cdn,
            pop_code: pop,
            location: loc,
        };
        assert_eq!(info.location_label().as_deref(), Some("XYZ"));
        assert_eq!(info.compact_badge().as_deref(), Some("XYZ · 18 ms"));
        assert_eq!(
            info.summary().as_deref(),
            Some("XYZ · Cloudflare • 18 ms • 104.18.26.120")
        );
    }

    #[test]
    fn server_info_helper_strings() {
        let info = ServerInfo {
            ip: Some("104.18.26.120".to_string()),
            is_ipv6: Some(false),
            rtt_ms: Some(0),
            http_ttfb_ms: Some(15),
            cdn: Some("Cloudflare".to_string()),
            pop_code: Some("SIN".to_string()),
            location: Some("Singapore".to_string()),
        };
        assert_eq!(info.location_label().as_deref(), Some("Singapore (SIN)"));
        assert_eq!(info.format_rtt().as_deref(), Some("<1 ms"));
        assert_eq!(
            info.format_rtt_detailed().as_deref(),
            Some("<1 ms (TCP) • 15 ms (TTFB)")
        );
        assert_eq!(info.compact_badge().as_deref(), Some("SIN · <1 ms"));
        assert_eq!(
            info.summary().as_deref(),
            Some("Singapore (SIN) · Cloudflare • <1 ms • 104.18.26.120")
        );

        let proxied = ServerInfo {
            ip: None,
            is_ipv6: None,
            rtt_ms: None,
            http_ttfb_ms: Some(42),
            cdn: Some("Cloudflare".to_string()),
            pop_code: Some("SIN".to_string()),
            location: Some("Singapore".to_string()),
        };
        assert_eq!(proxied.format_rtt().as_deref(), Some("~42 ms (TTFB)"));
        assert_eq!(proxied.compact_badge().as_deref(), Some("SIN · 42 ms"));
    }
}
