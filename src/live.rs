// Things too fast or too brief to keep in the status snapshot, streamed to the web
// UI as they occur

use serde::Serialize;

/// A live event streamed to the web UI
#[derive(Debug, Clone, Serialize, PartialEq)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum Event {
    // Signal strength of the transmission, in dBm if the modem's RSSI is calibrated
    Signal { raw: u16, dbm: Option<f32> },

    // Loudness of the voice being heard, in dB below the loudest possible sample, sent
    // a few times a second
    Level { source: &'static str, callsign: String, dbfs: f32 },

    // A piece of the slow data sent along with someone's voice
    SlowData { callsign: String, kind: &'static str, text: String },

    // Where a station says it is
    Position { callsign: String, latitude: f64, longitude: f64, comment: String },

    // A transmission that has finished, for the chart of where voice has been going
    Transmission { source: &'static str, callsign: String, started_at: u64, seconds: u64 },

    // How an RF transmission measured up once it ended
    Quality { callsign: String, ber_percent: f32, dbm: Option<f32>, seconds: f32 },
}
