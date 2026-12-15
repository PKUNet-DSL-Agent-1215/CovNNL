//! Element types, reduction semantics and constraints shared by task binding and the IR.
use crate::simulation::Network;
use serde::{Deserialize, Serialize};

pub(super) const DTYPES: &[(&str, u64)] = &[
    ("bfloat16", 2),
    ("bool", 1),
    ("complex128", 16),
    ("complex64", 8),
    ("float16", 2),
    ("float32", 4),
    ("float64", 8),
    ("float8_e4m3fn", 1),
    ("float8_e5m2", 1),
    ("int16", 2),
    ("int32", 4),
    ("int64", 8),
    ("int8", 1),
    ("uint16", 2),
    ("uint32", 4),
    ("uint64", 8),
    ("uint8", 1),
];

pub(super) fn element_bytes(dtype: &str) -> Option<u64> {
    DTYPES
        .iter()
        .find_map(|&(name, width)| (name == dtype).then_some(width))
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, Ord, PartialEq, PartialOrd, Serialize)]
#[serde(rename_all = "snake_case")]
pub(super) enum Reducer {
    Sum,
    Min,
    Max,
    Prod,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct TaskSpec {
    pub operation: String,
    pub dtype: String,
    pub ranks: Vec<usize>,
    pub elements: u64,
    pub offset_elements: u64,
    pub message_bytes: u64,
    pub allowed_chunks_per_rank: Option<Vec<usize>>,
    pub max_scratch_bytes_per_rank: Option<u64>,
}

impl TaskSpec {
    pub(super) fn element_bytes(&self) -> Result<u64, String> {
        if self.elements == 0
            || self.message_bytes == 0
            || !self.message_bytes.is_multiple_of(self.elements)
        {
            return Err("task message size does not match an integral element width".into());
        }
        Ok(self.message_bytes / self.elements)
    }

    /// A2-scratch with 16 MiB, 1 MiB scratch and 256 blocks becomes four ranks,
    /// eight 64 KiB blocks, 512 KiB of data and one 64 KiB scratch block.
    pub fn shrink(&self, network: &Network) -> Result<(Self, Network), String> {
        let original_blocks = self.chunk_count(None)?;
        let bytes_per_block =
            (self.message_bytes / original_blocks as u64 / 16 * 16).clamp(1024, 65_536);
        let mut task = self.clone();
        let mut network = network.clone();
        if let Network::Dimensions(dimensions) = &mut network {
            if dimensions.npus_count.len() == 1 {
                let size = self.ranks.len().min(4);
                dimensions.npus_count[0] = size;
                task.ranks = (0..size).collect();
            }
        }
        let chunks = 2 * task.ranks.len();
        task.message_bytes = chunks as u64 * bytes_per_block;
        task.elements = task.message_bytes / self.element_bytes()?;
        task.offset_elements = 0;
        task.allowed_chunks_per_rank = Some(vec![chunks]);
        task.max_scratch_bytes_per_rank = self
            .max_scratch_bytes_per_rank
            .map(|limit| {
                let blocks = (u128::from(limit) * chunks as u128)
                    .div_ceil(u128::from(self.message_bytes))
                    .max(1);
                u64::try_from(blocks * u128::from(bytes_per_block))
                    .map_err(|_| "reduced scratch size overflow")
            })
            .transpose()?;
        Ok((task, network))
    }

    pub(crate) fn chunk_count(&self, requested: Option<usize>) -> Result<usize, String> {
        let ranks = self.ranks.len();
        let allowed = self.allowed_chunks_per_rank.as_deref();
        let chunks = requested
            .or_else(|| allowed.and_then(|choices| choices.first().copied()))
            .unwrap_or(ranks);
        if allowed.is_some_and(|choices| !choices.contains(&chunks)) {
            return Err(format!(
                "chunks_per_rank {chunks} is outside the task's allowed values"
            ));
        }
        if self.operation != "all_reduce" {
            return if chunks > 0 {
                Ok(chunks)
            } else {
                Err("chunks_per_rank must be positive".into())
            };
        }
        if ranks < 2 {
            return Err("all_reduce requires at least two ranks".into());
        }
        if chunks == 0 || !chunks.is_multiple_of(ranks) {
            return Err(format!(
                "chunks_per_rank must be a positive multiple of the group size ({ranks})"
            ));
        }
        let chunks_u64 = chunks as u64;
        if self.message_bytes == 0
            || !self.message_bytes.is_multiple_of(chunks_u64)
            || !(self.message_bytes / chunks_u64).is_multiple_of(16)
        {
            return Err(format!(
                "{} bytes must divide into {chunks} equal 16-byte-aligned chunks",
                self.message_bytes
            ));
        }
        Ok(chunks)
    }
}

#[derive(Clone, Debug, Deserialize, Serialize)]
pub(super) struct Limits {
    pub op_id: String,
    pub protocols: Vec<String>,
    pub channels: Vec<String>,
    pub max_wire_bytes_ratio: Option<f64>,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub require_zero_copy: bool,
}

impl Limits {
    pub fn protocol(&self, protocol: &str) -> Result<(), String> {
        self.allows("transport.modes", &self.protocols, protocol)
    }

    pub fn channel(&self, channel: &str) -> Result<(), String> {
        self.allows("transport.channels", &self.channels, channel)
    }

    pub fn wire_bytes(&self, wire: u128, payload: u128) -> Result<(), String> {
        if let Some(maximum) = self.max_wire_bytes_ratio {
            let exceeded = if maximum == 1.0 {
                wire > payload
            } else {
                wire as f64 > maximum * payload as f64
            };
            if exceeded {
                return Err(format!("op.{}.constraints.max_wire_bytes_ratio: {wire} wire bytes for {payload} payload bytes exceed {maximum}", self.op_id));
            }
        }
        Ok(())
    }

    fn allows(&self, key: &str, supported: &[String], value: &str) -> Result<(), String> {
        if supported.iter().any(|allowed| value == allowed) {
            Ok(())
        } else {
            Err(format!(
                "op.{}.constraints.{key}: {value:?} is outside the task contract",
                self.op_id
            ))
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn shrink_a2_preserves_topology_and_scratch_ratio() {
        let network = serde_yaml_ng::from_str(
            "topology: [FullyConnected]\nnpus_count: [8]\nbandwidth: [12.5]\nlatency: [18.392]",
        )
        .unwrap();
        let mut task = TaskSpec {
            operation: "all_reduce".to_owned(),
            dtype: "float32".to_owned(),
            ranks: (0..8).collect(),
            elements: 4_194_304,
            offset_elements: 16,
            message_bytes: 16 * 1024 * 1024,
            allowed_chunks_per_rank: Some(vec![256]),
            max_scratch_bytes_per_rank: Some(1024 * 1024),
        };
        let (smaller, Network::Dimensions(dimensions)) = task.shrink(&network).unwrap() else {
            panic!("expected the fully connected topology");
        };
        assert_eq!(
            dimensions.topology,
            vec![crate::simulation::topology::Topology::FullyConnected]
        );
        assert_eq!(
            (
                dimensions.npus_count,
                dimensions.bandwidth,
                dimensions.latency
            ),
            (vec![4], vec![12.5], vec![18.392])
        );
        assert_eq!(smaller.ranks, vec![0, 1, 2, 3]);
        assert_eq!(smaller.allowed_chunks_per_rank, Some(vec![8]));
        assert_eq!(smaller.message_bytes, 512 * 1024);
        assert_eq!((smaller.elements, smaller.offset_elements), (131_072, 0));
        assert_eq!(smaller.max_scratch_bytes_per_rank, Some(65_536));

        let fabric = Network::Fabric(crate::simulation::topology::Fabric {
            devices: Vec::new(),
            links: Vec::new(),
            rank_devices: None,
            device_nodes: None,
            nodes: None,
            op_costs: Default::default(),
        });
        task.ranks.reverse();
        let (smaller, preserved) = task.shrink(&fabric).unwrap();
        assert_eq!(
            serde_json::to_value(preserved).unwrap(),
            serde_json::to_value(fabric).unwrap()
        );
        assert_eq!(smaller.ranks, task.ranks);
        assert_eq!(smaller.allowed_chunks_per_rank, Some(vec![16]));
    }
}
