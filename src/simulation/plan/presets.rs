//! Read inline plans and generate built-in AllReduce plans.
use crate::simulation::{simulate, Model, Network, Plan, RunResult, Transfer};
use serde::Deserialize;

/// JSON request accepted by the command-line evaluator.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SimulationRequest {
    pub network: Network,
    #[serde(default)]
    pub model: Model,
    pub plan: Option<Plan>,
    pub algorithm: Option<String>,
    pub message_bytes: Option<u64>,
}

impl SimulationRequest {
    pub fn simulate(self) -> Result<RunResult, String> {
        let (network, plan, model) = self.into_inputs()?;
        simulate(&network, &plan, model)
    }

    /// Resolve an inline or generated plan for callers that handle output.
    pub fn into_inputs(self) -> Result<(Network, Plan, Model), String> {
        let plan = Self::resolve_plan(
            &self.network,
            self.plan,
            self.algorithm.as_deref(),
            self.message_bytes,
        )?;
        Ok((self.network, plan, self.model))
    }

    /// Resolve a plan against an existing network shared by a session.
    pub fn resolve_plan(
        network: &Network,
        plan: Option<Plan>,
        algorithm: Option<&str>,
        message_bytes: Option<u64>,
    ) -> Result<Plan, String> {
        match (plan, algorithm) {
            (Some(plan), None) => Ok(plan),
            (None, Some(name)) => build_allreduce(
                name,
                network.rank_count()?,
                message_bytes.ok_or("expected message_bytes")?,
            ),
            _ => Err("supply one plan or one preset algorithm".into()),
        }
    }
}

/// Generate a network-only AllReduce. Every rank has an input of `message_bytes`
/// bytes; local associative, commutative reductions take zero simulated time.
pub fn build_allreduce(algorithm: &str, ranks: usize, message_bytes: u64) -> Result<Plan, String> {
    let add_chunk = match algorithm {
        "ring" => add_ring_chunk,
        "tree" => add_tree_chunk,
        _ => return Err("algorithm must be 'ring' or 'tree'".into()),
    };
    if ranks < 2 {
        return Err("AllReduce needs at least two ranks".into());
    }
    if message_bytes == 0 {
        return Err("message_bytes must be positive".into());
    }

    // Give the first few chunks one extra byte when the division is uneven.
    // Empty chunks have no transfers when the message is shorter than the rank count.
    let chunks = message_bytes.min(ranks as u64) as usize;
    let size = message_bytes / ranks as u64;
    let extra = (message_bytes % ranks as u64) as usize;
    let transfers_len = (ranks - 1)
        .checked_mul(2)
        .and_then(|count| count.checked_mul(chunks))
        .ok_or("AllReduce transfer count exceeds addressable memory")?;
    let mut transfers = Vec::new();
    transfers
        .try_reserve_exact(transfers_len)
        .map_err(|_| "AllReduce plan exceeds available memory")?;
    for chunk in 0..chunks {
        add_chunk(
            &mut transfers,
            ranks,
            chunk,
            size + u64::from(chunk < extra),
        );
    }
    Ok(Plan {
        transfers,
        events: vec![],
    })
}

fn transfer(
    phase: &str,
    chunk: usize,
    src: usize,
    dst: usize,
    bytes: u64,
    after: Vec<String>,
) -> Transfer {
    Transfer {
        id: format!("{phase}.c{chunk}.{src}-{dst}"),
        src,
        dst,
        bytes,
        after,
    }
}

fn add_ring_chunk(transfers: &mut Vec<Transfer>, ranks: usize, chunk: usize, bytes: u64) {
    // The accumulator visits each rank once. Its final owner starts AllGather.
    let mut src = chunk;
    let mut after = Vec::new();
    for phase in ["RS", "AG"] {
        for _ in 1..ranks {
            let dst = (src + 1) % ranks;
            let send = transfer(phase, chunk, src, dst, bytes, after);
            after = vec![send.id.clone()];
            transfers.push(send);
            src = dst;
        }
    }
}

fn add_tree_chunk(transfers: &mut Vec<Transfer>, ranks: usize, chunk: usize, bytes: u64) {
    // A parent can reduce each arriving subtree as soon as its transfer finishes.
    let mut arrivals = vec![Vec::new(); ranks];
    for src in (1..ranks).rev() {
        let dst = (src - 1) / 2;
        let after = std::mem::take(&mut arrivals[src]);
        let send = transfer("UP", chunk, src, dst, bytes, after);
        arrivals[dst].push(send.id.clone());
        transfers.push(send);
    }
    // Rank 0 has the full result when its children finish. Each child forwards
    // the result once the parent's broadcast arrives.
    for dst in 1..ranks {
        let src = (dst - 1) / 2;
        let send = transfer("DOWN", chunk, src, dst, bytes, arrivals[src].clone());
        arrivals[dst] = vec![send.id.clone()];
        transfers.push(send);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashMap;

    #[test]
    fn all_chunks_reach_all_ranks_with_exactly_one_contribution_each() {
        for (ranks, size) in [(2, 1), (3, 7), (5, 3), (8, 1 << 20)] {
            for algorithm in ["ring", "tree"] {
                let plan = build_allreduce(algorithm, ranks, size).unwrap();
                let traffic: u64 = plan.transfers.iter().map(|t| t.bytes).sum();
                assert_eq!(traffic, 2 * (ranks - 1) as u64 * size);
                check_contents(&plan, ranks, size);
            }
        }
    }

    fn check_contents(plan: &Plan, ranks: usize, size: u64) {
        // Each bit identifies one input rank. Only explicit predecessors can
        // contribute data to a send, irrespective of other sends already issued.
        let all = (1u64 << ranks) - 1;
        let mut delivered = HashMap::<&str, (&str, usize, bool, u64)>::new();
        let mut owners = HashMap::<&str, u64>::new();
        let mut widths = HashMap::new();
        for op in &plan.transfers {
            let (phase, tail) = op.id.split_once('.').unwrap();
            let (chunk, _) = tail.split_once('.').unwrap();
            let mut contributions = 1u64 << op.src;
            for predecessor in &op.after {
                let (parent_chunk, dst, is_reduction, incoming) = delivered[predecessor.as_str()];
                assert_eq!((parent_chunk, dst), (chunk, op.src));
                if is_reduction {
                    assert_eq!(contributions & incoming, 0, "duplicate contribution");
                    contributions |= incoming;
                } else {
                    assert_eq!(op.after.len(), 1);
                    contributions = incoming;
                }
            }
            let is_reduction = matches!(phase, "RS" | "UP");
            if !is_reduction {
                assert_eq!(contributions, all);
                *owners.entry(chunk).or_default() |= (1 << op.src) | (1 << op.dst);
            }
            assert_eq!(*widths.entry(chunk).or_insert(op.bytes), op.bytes);
            let delivery = (chunk, op.dst, is_reduction, contributions);
            assert!(delivered.insert(&op.id, delivery).is_none());
        }
        assert_eq!(widths.values().copied().sum::<u64>(), size);
        for chunk in widths.keys() {
            assert_eq!(owners[chunk], all);
        }
    }
}
