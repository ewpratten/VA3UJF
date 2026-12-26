// Station configuration, read from a single TOML file

use serde::Deserialize;
use std::collections::HashMap;
use std::path::{Path, PathBuf};

// NOTE: These settings contain passwords
// ewplint: off rust
/// Everything in the station's TOML configuration file
#[derive(Deserialize, Clone)]
pub struct Config {
    /// Identity and location of the hotspot itself
    pub station: Station,
    /// Serial MMDVM modem the radio side runs through
    pub modem: Modem,
    /// Address the web UI binds to, defaulting to `0.0.0.0:8080`
    pub http_listen: Option<String>,
    /// APRS-IS gateway settings, if beaconing and D-PRS gating are wanted
    pub aprs: Option<Aprs>,
    /// AllStar node settings, if the hotspot is also an AllStar node
    pub allstar: Option<Allstar>,
    /// EchoLink node settings, if the hotspot is also an EchoLink node
    pub echolink: Option<Echolink>,
    /// M17 reflector client settings
    pub m17: Option<M17>,
    /// Where the published D-STAR reflector list is pulled from
    pub hosts: Option<Hosts>,
    /// Spoken announcement settings
    pub speech: Option<Speech>,
    /// Voice command settings for operators calling the station over RF
    pub voice_control: Option<VoiceControl>,
    /// Acknowledgement sent back to RF users after they unkey
    pub ack: Option<Ack>,
    /// Reflectors defined by hand, read from `[[reflector]]` tables
    #[serde(default, rename = "reflector")]
    pub reflectors: Vec<Reflector>,
    /// Reflector and module linked at startup, written as `NAME M`
    pub startup_reflector: Option<String>,
}
// ewplint: on rust

/// The station's identity on air and on APRS
#[derive(Debug, Deserialize, Clone)]
pub struct Station {
    /// Callsign the hotspot transmits and logs in as
    pub callsign: String,
    /// D-STAR module letter the hotspot answers on
    pub module: String,
    /// Simplex frequency the modem transmits and receives on, in MHz
    pub frequency_mhz: f64,
    /// Latitude in decimal degrees, positive north
    pub latitude: f64,
    /// Longitude in decimal degrees, positive east
    pub longitude: f64,
}

/// Serial MMDVM modem settings
#[derive(Debug, Deserialize, Clone)]
pub struct Modem {
    /// Serial device the modem is attached to
    pub port: String,
    /// Serial baud rate, defaulting to 115200
    #[serde(default = "default_baud")]
    pub baud: u32,
    /// Invert the transmit audio
    #[serde(default)]
    pub tx_invert: bool,
    /// Invert the receive audio
    #[serde(default)]
    pub rx_invert: bool,
    /// Invert the PTT line
    #[serde(default)]
    pub ptt_invert: bool,
    /// Delay between keying up and sending, in milliseconds, sent to the modem in 10 ms steps
    #[serde(default = "default_tx_delay_ms")]
    pub tx_delay_ms: u32,
    /// Receive audio level, as a percentage
    #[serde(default = "default_level")]
    pub rx_level: f32,
    /// Transmit audio level, as a percentage
    #[serde(default = "default_level")]
    pub tx_level: f32,
    /// RF output level, as a percentage
    #[serde(default = "default_level")]
    pub rf_level: f32,

    /// MMDVMHost's RSSI.dat, which turns the modem's raw signal readings into dBm
    pub rssi_file: Option<PathBuf>,
}

/// APRS-IS connection used for beacons and gating D-PRS reports
#[derive(Debug, Deserialize, Clone)]
pub struct Aprs {
    /// APRS-IS server, as `host:port`
    pub server: String,
    /// Minutes between position beacons, which must be at least 1
    #[serde(default = "default_beacon_minutes")]
    pub beacon_minutes: u64,
}

// NOTE: These settings contain a password
// ewplint: off rust
/// An AllStar node whose radio is the hotspot, linking to other nodes over IAX2 and vocoding through an AMBEserver
#[derive(Deserialize, Clone)]
pub struct Allstar {
    /// This node's AllStar node number
    pub node: u32,
    /// AMBEserver address used to vocode between D-STAR and AllStar audio
    pub ambeserver: String,
    /// Scheduled link changes, read from `[[allstar.schedule]]` tables
    #[serde(default, rename = "schedule")]
    pub schedule: Vec<ScheduleEntry>,
    /// UDP port IAX2 listens on, defaulting to 4569
    #[serde(default = "default_iax_port")]
    pub iax_port: u16,
    /// DNS domain node addresses are looked up under
    #[serde(default = "default_dns_domain")]
    pub dns_domain: String,

    /// Nodes reached at a fixed "host:port" instead of through DNS
    #[serde(default)]
    pub nodes: HashMap<String, String>,
    /// AllStarLink registration, if the node should be findable
    pub registration: Option<Registration>,
    /// AllStarLink stats posting, if enabled
    pub statpost: Option<Statpost>,

    /// Step off the reflector while AllStar has links, and go back once they're gone
    #[serde(default = "default_park_reflector")]
    pub park_reflector: bool,
    /// Callsign suffix shown on radios for traffic from AllStar
    #[serde(default = "default_suffix")]
    pub suffix: String,
    /// Slow data text message sent alongside AllStar traffic
    pub message: Option<String>,
    /// Gain applied to audio coming in from AllStar, in dB
    #[serde(default)]
    pub rx_gain_db: f32,
    /// Gain applied to audio going out to AllStar, in dB
    #[serde(default)]
    pub tx_gain_db: f32,
}
// ewplint: on rust

/// An EchoLink node whose radio is the hotspot, linking to EchoLink stations and conferences and vocoding through an AMBEserver
#[derive(Deserialize, Clone)]
pub struct Echolink {
    /// The node's EchoLink callsign, which ends in -L for a link and -R for a repeater
    pub callsign: String,
    /// AMBEserver address used to vocode between D-STAR and EchoLink audio
    pub ambeserver: String,

    /// EchoLink directory password
    ///
    /// Logging in lets other stations find this node and be told who's allowed to call. Without it, only the stations listed below can link
    pub password: Option<String>,

    /// Shown to other stations, and defaults to the station's callsign
    pub name: Option<String>,
    /// Description shown to other EchoLink stations
    #[serde(default)]
    pub description: String,
    /// EchoLink directory servers to log in to
    #[serde(default = "default_echolink_servers")]
    pub servers: Vec<String>,
    /// Seconds between directory logins and refreshes
    #[serde(default = "default_echolink_refresh_seconds")]
    pub refresh_seconds: u64,
    /// First UDP port EchoLink listens on, defaulting to 5198
    #[serde(default = "default_echolink_port")]
    pub udp_port: u16,

    /// Stations reached at a fixed "host:port" instead of through the directory, with the port being their audio port
    #[serde(default)]
    pub stations: HashMap<String, String>,
    /// Callsign suffix shown on radios for traffic from EchoLink
    #[serde(default = "default_echolink_suffix")]
    pub suffix: String,
    /// Slow data text message sent alongside EchoLink traffic
    pub message: Option<String>,
    /// Gain applied to audio coming in from EchoLink, in dB
    #[serde(default)]
    pub rx_gain_db: f32,
    /// Gain applied to audio going out to EchoLink, in dB
    #[serde(default)]
    pub tx_gain_db: f32,
}

/// A client of one M17 reflector at a time, vocoding its Codec 2 voice to and from D-STAR through an AMBEserver
#[derive(Debug, Deserialize, Clone)]
pub struct M17 {
    /// AMBEserver address used to vocode between D-STAR and Codec 2
    pub ambeserver: String,

    /// The callsign the reflector sees, which defaults to the station's
    pub callsign: Option<String>,

    /// Reflectors by name, each at "host" or "host:port", with the port defaulting to 17000
    #[serde(default)]
    pub reflectors: HashMap<String, String>,

    /// Linked at startup, written as "NAME M"
    pub startup_reflector: Option<String>,
    /// Callsign suffix shown on radios for traffic from M17
    #[serde(default = "default_m17_suffix")]
    pub suffix: String,
    /// Slow data text message sent alongside M17 traffic
    pub message: Option<String>,
    /// Gain applied to audio coming in from M17, in dB
    #[serde(default)]
    pub rx_gain_db: f32,
    /// Gain applied to audio going out to M17, in dB
    #[serde(default)]
    pub tx_gain_db: f32,
}

/// Spoken announcements, made by a Piper voice running inside this program and vocoded through an AMBEserver
#[derive(Debug, Deserialize, Clone)]
pub struct Speech {
    /// AMBEserver address announcements are vocoded through
    ///
    /// Defaults to the AllStar section's AMBEserver
    pub ambeserver: Option<String>,

    /// Holds the voice's .onnx model, its tokens.txt, and its espeak-ng-data
    #[serde(default = "default_voice_directory")]
    pub voice_directory: PathBuf,
    /// Speaking rate, where 1.0 is the voice's natural pace
    #[serde(default = "default_speech_speed")]
    pub speed: f32,
    /// Threads the voice model may use
    #[serde(default = "default_speech_threads")]
    pub threads: i32,
}

/// Lets operators manage the node in plain language by calling the station's own callsign over RF. What they say is transcribed here and handed
/// to a language model reached through a Cloudflare AI Gateway, which can link and unlink stations. The reply is spoken back
#[derive(Deserialize, Clone)]
pub struct VoiceControl {
    /// Only these callsigns have their commands carried out. Calls from anyone else are answered with a refusal
    pub operators: Vec<String>,
    /// Cloudflare account that owns the AI Gateway
    pub account_id: String,
    /// AI Gateway the language model is reached through
    #[serde(default = "default_gateway_id")]
    pub gateway_id: String,

    /// API token used to call the language model
    pub token: String,
    /// Language model that interprets commands
    #[serde(default = "default_voice_control_model")]
    pub model: String,

    /// AMBEserver address used to decode commands for transcription
    ///
    /// Defaults to the AMBEserver that announcements use
    pub ambeserver: Option<String>,

    /// Holds a sherpa-onnx Moonshine v2 model: encoder_model.ort, decoder_model_merged.ort, and tokens.txt
    #[serde(default = "default_stt_directory")]
    pub stt_directory: PathBuf,
    /// Threads the speech-to-text model may use
    #[serde(default = "default_speech_threads")]
    pub threads: i32,
}

/// Answers an RF user who has finished transmitting with a short transmission of its own: an ACK, and how well they were heard
#[derive(Debug, Deserialize, Clone)]
pub struct Ack {
    /// Pause after the user unkeys before the acknowledgement is sent, in milliseconds
    #[serde(default = "default_ack_delay_ms")]
    pub delay_ms: u64,
}

/// Lets other nodes find this one
#[derive(Deserialize, Clone)]
pub struct Registration {
    /// Node password for AllStarLink registration
    pub password: String,
    /// Registration endpoint
    #[serde(default = "default_registration_url")]
    pub url: String,
    /// Seconds between registrations
    #[serde(default = "default_registration_interval_seconds")]
    pub interval_seconds: u64,
}

/// Posts the node's links to AllStarLink's stats
#[derive(Debug, Deserialize, Clone)]
pub struct Statpost {
    /// Stats endpoint
    #[serde(default = "default_statpost_url")]
    pub url: String,
    /// Seconds between stats posts
    #[serde(default = "default_statpost_interval_seconds")]
    pub interval_seconds: u64,
}

/// Links or unlinks AllStar nodes at cron times in the host's timezone, running its actions in order
#[derive(Debug, Deserialize, Clone)]
pub struct ScheduleEntry {
    /// Name the job is logged and shown under
    pub name: String,
    /// Cron expression for when the job runs
    pub cron: String,
    /// Link changes to make when the job runs
    pub actions: Vec<Action>,
}

/// Exactly one of link or unlink. Unlink takes "all" to drop everything
#[derive(Debug, Deserialize, Clone, Default)]
#[serde(deny_unknown_fields)]
pub struct Action {
    /// Node to link to
    pub link: Option<String>,
    /// Node to unlink, or `all`
    pub unlink: Option<String>,
    /// Whether a link survives an unlink of `all`
    #[serde(default)]
    pub permanent: bool,
    /// Whether a link only listens rather than transceiving
    #[serde(default)]
    pub monitor: bool,
}

/// D-STAR reflector protocol a reflector speaks
#[derive(Debug, Deserialize, Clone, Copy, PartialEq)]
#[serde(rename_all = "lowercase")]
pub enum Protocol {
    Dcs,
    Dextra,
}

/// A D-STAR reflector the hotspot can link to
#[derive(Debug, Deserialize, Clone)]
pub struct Reflector {
    /// Reflector name, such as `DCS405`
    pub name: String,
    /// Protocol the reflector speaks
    pub protocol: Protocol,
    /// Hostname or IP address of the reflector
    pub address: String,
    /// UDP port, defaulting to the protocol's standard port
    pub port: Option<u16>,
}

/// Pulls the published reflector list, which the configured reflectors then override
#[derive(Debug, Deserialize, Clone)]
pub struct Hosts {
    /// URL of the DStarGateway host list
    #[serde(default = "default_hosts_url")]
    pub url: String,
    /// Where the last pulled host list is cached
    #[serde(default = "default_hosts_cache")]
    pub cache: PathBuf,
    /// Hours between host list refreshes
    #[serde(default = "default_hosts_refresh_hours")]
    pub refresh_hours: u64,
}

fn default_voice_directory() -> PathBuf { PathBuf::from("/usr/share/va3ujf/voice") }
fn default_gateway_id() -> String { "va3ujf".to_string() }
fn default_voice_control_model() -> String { "@cf/zai-org/glm-5.3-flash".to_string() }
fn default_stt_directory() -> PathBuf { PathBuf::from("/usr/share/va3ujf/stt") }
fn default_speech_speed() -> f32 { 1.0 }
fn default_speech_threads() -> i32 { 4 }
fn default_iax_port() -> u16 { 4569 }
fn default_dns_domain() -> String { "nodes.allstarlink.org".to_string() }
fn default_park_reflector() -> bool { true }
fn default_registration_url() -> String { "https://register.allstarlink.org/".to_string() }
fn default_registration_interval_seconds() -> u64 { 180 }
fn default_statpost_url() -> String { "http://stats.allstarlink.org/uhandler".to_string() }
fn default_statpost_interval_seconds() -> u64 { 60 }
fn default_suffix() -> String { "ASL".to_string() }
fn default_echolink_servers() -> Vec<String> { vec!["servers.echolink.org".to_string()] }
fn default_echolink_refresh_seconds() -> u64 { 300 }
fn default_echolink_port() -> u16 { 5198 }
fn default_echolink_suffix() -> String { "ECHO".to_string() }
fn default_m17_suffix() -> String { "M17".to_string() }
fn default_hosts_url() -> String { "https://raw.githubusercontent.com/g4klx/DStarGateway/master/Data/DStar_Hosts.json".to_string() }
fn default_hosts_cache() -> PathBuf { PathBuf::from("/var/lib/va3ujf/DStar_Hosts.json") }
fn default_hosts_refresh_hours() -> u64 { 72 }
fn default_ack_delay_ms() -> u64 { 750 }
fn default_baud() -> u32 { 115200 }
fn default_tx_delay_ms() -> u32 { 100 }
fn default_level() -> f32 { 50.0 }
fn default_beacon_minutes() -> u64 { 20 }

impl Config {
    /// Read and validate the configuration file at `path`
    pub fn load(path: &Path) -> anyhow::Result<Self> {
        let text = std::fs::read_to_string(path)?;
        let config: Config = toml::from_str(&text)?;
        if let Some(allstar) = &config.allstar {
            crate::allstar::validate_schedule(&allstar.schedule)?;
        }
        if config.aprs.as_ref().is_some_and(|aprs| aprs.beacon_minutes == 0) {
            anyhow::bail!("aprs beacon_minutes must be at least 1");
        }
        if config.speech.as_ref().is_some_and(|speech| speech.ambeserver.is_none()) && config.allstar.is_none() {
            anyhow::bail!("speech needs an AMBEserver to vocode through: set ambeserver in [speech], or add an [allstar] section to borrow its");
        }
        if let Some(voice_control) = &config.voice_control {
            if voice_control.operators.is_empty() {
                anyhow::bail!("voice_control needs at least one callsign in operators, or nobody could use it");
            }
            if config.speech.is_none() {
                anyhow::bail!("voice_control speaks its replies, so it needs a [speech] section");
            }
        }
        Ok(config)
    }

}

#[cfg(test)]
mod tests {
    #[test]
    fn test_speech_without_an_ambeserver_is_refused() {
        let path = std::env::temp_dir().join(format!("va3ujf-speech-only-{}.toml", std::process::id()));
        std::fs::write(&path, "[station]\ncallsign = \"N0CALL\"\nmodule = \"B\"\nfrequency_mhz = 446.5\nlatitude = 45.0\nlongitude = -90.0\n[modem]\nport = \"/dev/null\"\n[speech]\n").unwrap();
        let error = super::Config::load(&path).err().expect("Speech alone to be refused");
        std::fs::remove_file(&path).ok();
        assert!(format!("{error:#}").contains("[allstar]"), "{error:#}");
    }

    #[test]
    fn test_a_zero_beacon_interval_is_refused() {
        let path = std::env::temp_dir().join(format!("va3ujf-zero-beacon-{}.toml", std::process::id()));
        std::fs::write(&path, "[station]\ncallsign = \"N0CALL\"\nmodule = \"B\"\nfrequency_mhz = 446.5\nlatitude = 45.0\nlongitude = -90.0\n[modem]\nport = \"/dev/null\"\n[aprs]\nserver = \"rotate.aprs2.net:14580\"\nbeacon_minutes = 0\n").unwrap();
        let error = super::Config::load(&path).err().expect("A zero beacon interval to be refused");
        std::fs::remove_file(&path).ok();
        assert!(format!("{error:#}").contains("beacon_minutes"), "{error:#}");
    }

    #[test]
    fn test_speech_can_bring_its_own_ambeserver() {
        let path = std::env::temp_dir().join(format!("va3ujf-speech-own-{}.toml", std::process::id()));
        std::fs::write(&path, "[station]\ncallsign = \"N0CALL\"\nmodule = \"B\"\nfrequency_mhz = 446.5\nlatitude = 45.0\nlongitude = -90.0\n[modem]\nport = \"/dev/null\"\n[speech]\nambeserver = \"127.0.0.1:2460\"\n").unwrap();
        let loaded = super::Config::load(&path);
        std::fs::remove_file(&path).ok();
        assert!(loaded.is_ok());
    }

    #[test]
    fn test_voice_control_needs_operators_and_speech() {
        let load = |extra: &str| {
            let path = std::env::temp_dir().join(format!("va3ujf-voice-control-{}-{}.toml", std::process::id(), extra.len()));
            std::fs::write(&path, format!("[station]\ncallsign = \"N0CALL\"\nmodule = \"B\"\nfrequency_mhz = 446.5\nlatitude = 45.0\nlongitude = -90.0\n[modem]\nport = \"/dev/null\"\n[speech]\nambeserver = \"127.0.0.1:2460\"\n{extra}")).unwrap();
            let loaded = super::Config::load(&path);
            std::fs::remove_file(&path).ok();
            loaded
        };
        let voice_control = "[voice_control]\naccount_id = \"abc\"\ntoken = \"abc\"\n";
        assert!(format!("{:#}", load(&format!("{voice_control}operators = []\n")).err().expect("no operators to be refused")).contains("operators"));
        assert!(load(&format!("{voice_control}operators = [\"N0CALL\"]\n")).is_ok());
    }

    #[test]
    fn test_example_config_parses_and_validates() {
        let path = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("example.toml");
        let config = super::Config::load(&path).unwrap();
        assert_eq!(config.reflectors.len(), 1);
        assert_eq!(config.hosts.unwrap().refresh_hours, 72);
        assert_eq!(config.allstar.unwrap().schedule.len(), 2);
    }
}
