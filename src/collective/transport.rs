//! ASTRA transport models shared by capability discovery and IR lowering.

use crate::simulation::topology::OpCosts;
use serde::Serialize;
use std::collections::BTreeMap;

pub(super) const DEFAULT_MODE: &str = "simple";
pub(super) const DEFAULT_CHANNEL: &str = "memory";

struct Mode {
    name: &'static str,
    wire: fn(u64, &OpCosts) -> Result<u64, String>,
    zero_copy: bool,
}

struct Channel {
    name: &'static str,
    issue: fn(&OpCosts) -> Result<Option<u64>, String>,
    zero_copy: bool,
}

const MODES: &[Mode] = &[
    Mode {
        name: DEFAULT_MODE,
        wire: |payload, _| Ok(payload),
        zero_copy: true,
    },
    Mode {
        name: "ll",
        wire: |payload, costs| packet_bytes(payload, costs.ll_byte_factor),
        zero_copy: false,
    },
];

const CHANNELS: &[Channel] = &[
    Channel {
        name: DEFAULT_CHANNEL,
        issue: |_| Ok(None),
        zero_copy: true,
    },
    Channel {
        name: "port",
        issue: |costs| {
            costs
                .port_channel
                .map(|port| Some(port.issue_ns.round() as u64))
                .ok_or_else(|| "channel port requires op_costs.port_channel.issue_ns".into())
        },
        zero_copy: false,
    },
];

#[derive(Serialize)]
pub(crate) struct Capabilities {
    pub(super) modes: Vec<&'static str>,
    pub(super) channels: Vec<&'static str>,
    pub(super) zero_copy_modes: Vec<&'static str>,
    pub(super) zero_copy_channels: Vec<&'static str>,
    pub(super) unavailable_channels: BTreeMap<&'static str, String>,
    pub(super) default_transport: BTreeMap<&'static str, &'static str>,
}

pub(crate) fn capabilities(costs: &OpCosts) -> Capabilities {
    let mut channels = Vec::new();
    let mut zero_copy_channels = Vec::new();
    let mut unavailable_channels = BTreeMap::new();
    for channel in CHANNELS {
        match (channel.issue)(costs) {
            Ok(_) => {
                channels.push(channel.name);
                if channel.zero_copy {
                    zero_copy_channels.push(channel.name);
                }
            }
            Err(reason) => {
                unavailable_channels.insert(channel.name, reason);
            }
        }
    }
    Capabilities {
        modes: MODES.iter().map(|mode| mode.name).collect(),
        zero_copy_modes: MODES
            .iter()
            .filter(|mode| mode.zero_copy)
            .map(|mode| mode.name)
            .collect(),
        channels,
        zero_copy_channels,
        unavailable_channels,
        default_transport: BTreeMap::from([
            ("protocol", DEFAULT_MODE),
            ("channel", DEFAULT_CHANNEL),
        ]),
    }
}

pub(super) fn packet_bytes(payload: u64, factor: f64) -> Result<u64, String> {
    let bytes = (payload as f64 * factor / 16.0).ceil() * 16.0;
    if !(16.0..2.0_f64.powi(64)).contains(&bytes) {
        return Err("LL 的线上字节数超出仿真范围。".into());
    }
    Ok(bytes as u64)
}

pub(super) fn wire_bytes(mode: &str, payload: u64, costs: &OpCosts) -> Result<u64, String> {
    let model = MODES
        .iter()
        .find(|entry| entry.name == mode)
        .ok_or_else(|| format!("protocol {mode} is not modeled by ASTRA"))?;
    (model.wire)(payload, costs)
}

pub(super) fn issue_time(channel: &str, costs: &OpCosts) -> Result<Option<u64>, String> {
    let model = CHANNELS
        .iter()
        .find(|entry| entry.name == channel)
        .ok_or_else(|| format!("channel {channel} is not modeled by ASTRA"))?;
    (model.issue)(costs)
}

pub(super) fn supports_zero_copy(mode: &str, channel: &str) -> bool {
    MODES
        .iter()
        .any(|entry| entry.name == mode && entry.zero_copy)
        && CHANNELS
            .iter()
            .any(|entry| entry.name == channel && entry.zero_copy)
}
