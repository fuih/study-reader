use crate::drm::{
    generate_muid, generate_sec_ms_gec_v2, CHROMIUM_MAJOR_VERSION, SEC_MS_GEC_VERSION,
    TRUSTED_CLIENT_TOKEN,
};
use futures_util::{SinkExt, StreamExt};
use serde::{Deserialize, Serialize};
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use tokio::time::timeout;
use tokio_tungstenite::{
    connect_async,
    tungstenite::{client::IntoClientRequest, Message},
};
use uuid::Uuid;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WordBoundary {
    pub text: String,
    pub start: f64,
    pub end: f64,
}

fn xml_escape(s: &str) -> String {
    s.replace('&', "&amp;")
        .replace('<', "&lt;")
        .replace('>', "&gt;")
        .replace('"', "&quot;")
        .replace('\'', "&apos;")
}

fn edge_timestamp() -> String {
    let secs = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs() as i64;
    let days = secs.div_euclid(86_400);
    let rem = secs.rem_euclid(86_400);
    let hour = rem / 3600;
    let min = (rem % 3600) / 60;
    let sec = rem % 60;
    // Civil date from days since 1970-01-01 (Howard Hinnant's algorithm)
    let z = days + 719_468;
    let era = if z >= 0 { z } else { z - 146_096 } / 146_097;
    let doe = (z - era * 146_097) as u64;
    let yoe = (doe - doe / 1460 + doe / 36524 - doe / 146_096) / 365;
    let y = yoe as i64 + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let day = doy - (153 * mp + 2) / 5 + 1;
    let month = if mp < 10 { mp + 3 } else { mp - 9 };
    let year = y + if month <= 2 { 1 } else { 0 };
    let dow = (days + 4).rem_euclid(7) as usize;
    const DAYS: [&str; 7] = ["Sun", "Mon", "Tue", "Wed", "Thu", "Fri", "Sat"];
    const MONTHS: [&str; 12] = [
        "Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec",
    ];
    format!(
        "{} {} {:02} {:04} {:02}:{:02}:{:02} GMT+0000 (Coordinated Universal Time)",
        DAYS[dow],
        MONTHS[(month - 1) as usize],
        day,
        year,
        hour,
        min,
        sec
    )
}

fn voice_lang(voice: &str) -> String {
    let parts: Vec<&str> = voice.split('-').take(2).collect();
    if parts.len() == 2 {
        format!("{}-{}", parts[0], parts[1])
    } else {
        "en-US".to_string()
    }
}

pub async fn synthesize_edge_tts(
    text: &str,
    voice: &str,
) -> Result<(Vec<u8>, Vec<WordBoundary>), String> {
    let conn_id = Uuid::new_v4().simple().to_string();
    let gec = generate_sec_ms_gec_v2();
    let url = format!(
        "wss://speech.platform.bing.com/consumer/speech/synthesize/readaloud/edge/v1?TrustedClientToken={}&ConnectionId={}&Sec-MS-GEC={}&Sec-MS-GEC-Version={}",
        TRUSTED_CLIENT_TOKEN, conn_id, gec, SEC_MS_GEC_VERSION
    );

    let mut req = url
        .into_client_request()
        .map_err(|e| format!("request build error: {e}"))?;
    let headers = req.headers_mut();
    headers.insert("Pragma", "no-cache".parse().unwrap());
    headers.insert("Cache-Control", "no-cache".parse().unwrap());
    headers.insert(
        "Origin",
        "chrome-extension://jdiccldimpdaibmpdkjnbmckianbfold"
            .parse()
            .unwrap(),
    );
    let ua = format!(
        "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/{v}.0.0.0 Safari/537.36 Edg/{v}.0.0.0",
        v = CHROMIUM_MAJOR_VERSION
    );
    headers.insert("User-Agent", ua.parse().unwrap());
    headers.insert("Accept-Language", "en-US,en;q=0.9".parse().unwrap());
    headers.insert(
        "Cookie",
        format!("muid={};", generate_muid()).parse().unwrap(),
    );

    let (mut ws, _) = timeout(Duration::from_secs(10), connect_async(req))
        .await
        .map_err(|_| "ws connect timeout (10s)".to_string())?
        .map_err(|e| format!("ws connect error: {e}"))?;

    let ts = edge_timestamp();
    let config_msg = format!(
        "X-Timestamp:{ts}\r\n\
         Content-Type:application/json; charset=utf-8\r\n\
         Path:speech.config\r\n\r\n\
         {{\"context\":{{\"synthesis\":{{\"audio\":{{\"metadataoptions\":{{\
         \"sentenceBoundaryEnabled\":\"false\",\"wordBoundaryEnabled\":\"true\"\
         }},\"outputFormat\":\"audio-24khz-48kbitrate-mono-mp3\"}}}}}}}}\r\n"
    );
    ws.send(Message::Text(config_msg.into()))
        .await
        .map_err(|e| format!("send config error: {e}"))?;

    let req_id = Uuid::new_v4().simple().to_string();
    let escaped = xml_escape(text);
    let lang = voice_lang(voice);
    let ssml = format!(
        "X-RequestId:{req_id}\r\nContent-Type:application/ssml+xml\r\nX-Timestamp:{ts}Z\r\nPath:ssml\r\n\r\n\
         <speak version='1.0' xmlns='http://www.w3.org/2001/10/synthesis' xml:lang='{lang}'>\
         <voice name='{voice}'><prosody pitch='+0Hz' rate='+0%' volume='+0%'>{escaped}</prosody></voice></speak>"
    );
    ws.send(Message::Text(ssml.into()))
        .await
        .map_err(|e| format!("send ssml error: {e}"))?;

    let mut audio: Vec<u8> = Vec::new();
    let mut boundaries: Vec<WordBoundary> = Vec::new();

    let read_res: Result<(), String> = timeout(Duration::from_secs(12), async {
        while let Some(msg) = ws.next().await {
            match msg {
                Ok(Message::Text(txt)) => {
                    if txt.contains("Path:turn.end") {
                        break;
                    }
                    if txt.contains("Path:audio.metadata") {
                        if let Some((_, body)) = txt.split_once("\r\n\r\n") {
                            if let Ok(val) = serde_json::from_str::<serde_json::Value>(body) {
                                if let Some(items) = val.get("Metadata").and_then(|m| m.as_array()) {
                                    for item in items {
                                        if item.get("Type").and_then(|t| t.as_str())
                                            == Some("WordBoundary")
                                        {
                                            if let Some(d) = item.get("Data") {
                                                let offset = d
                                                    .get("Offset")
                                                    .and_then(|v| v.as_f64())
                                                    .unwrap_or(0.0)
                                                    / 10_000_000.0;
                                                let dur = d
                                                    .get("Duration")
                                                    .and_then(|v| v.as_f64())
                                                    .unwrap_or(0.0)
                                                    / 10_000_000.0;
                                                let word = d
                                                    .get("text")
                                                    .and_then(|t| t.get("Text"))
                                                    .and_then(|s| s.as_str())
                                                    .unwrap_or("")
                                                    .to_string();
                                                if !word.is_empty() {
                                                    boundaries.push(WordBoundary {
                                                        text: word,
                                                        start: (offset * 10000.0).round() / 10000.0,
                                                        end: ((offset + dur) * 10000.0).round()
                                                            / 10000.0,
                                                    });
                                                }
                                            }
                                        }
                                    }
                                }
                            }
                        }
                    }
                }
                Ok(Message::Binary(bin)) => {
                    if bin.len() >= 2 {
                        let header_len = u16::from_be_bytes([bin[0], bin[1]]) as usize;
                        let data_start = 2 + header_len;
                        if data_start < bin.len() {
                            let header_str = String::from_utf8_lossy(&bin[2..data_start]);
                            if header_str.contains("Path:audio") {
                                audio.extend_from_slice(&bin[data_start..]);
                            }
                        }
                    }
                }
                Ok(Message::Close(_)) => break,
                Err(e) => return Err(format!("ws read error: {e}")),
                _ => {}
            }
        }
        Ok(())
    })
    .await
    .map_err(|_| "ws read timeout (12s)".to_string())?;
    read_res?;

    if audio.is_empty() {
        return Err("Empty audio received from Edge TTS".into());
    }
    Ok((audio, boundaries))
}
