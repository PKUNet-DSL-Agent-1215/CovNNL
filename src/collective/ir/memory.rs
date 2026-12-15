//! Check region bounds, data dependencies and the values visible to each operation.

use super::{
    address,
    values::{self, Memory},
    Action, Address, Allocation, Buffer, Contract, Event, Graph, Phase, Read, Reducer, Region,
    VersionSpan,
};
use std::collections::{HashMap, HashSet};

type Intervals = HashMap<Address, Vec<(u64, u64)>>;

fn windows(regions: impl Iterator<Item = Region>) -> Intervals {
    let mut result: Intervals = HashMap::new();
    for region in regions {
        result.entry(address(region)).or_default().push((
            region.offset_elements,
            region.offset_elements + region.elements,
        ));
    }
    for spans in result.values_mut() {
        spans.sort_unstable();
        let mut merged: Vec<(u64, u64)> = Vec::new();
        for &(start, end) in spans.iter() {
            if let Some(last) = merged.last_mut().filter(|last| last.1 >= start) {
                last.1 = last.1.max(end);
            } else {
                merged.push((start, end));
            }
        }
        *spans = merged;
    }
    result
}

pub(super) struct Layout<'a> {
    buffers: &'a [Buffer],
    valid: Intervals,
    output: Intervals,
    temp: &'a HashMap<Address, Temporary>,
}

impl<'a> Layout<'a> {
    pub(super) fn new(
        contract: &'a Contract,
        phase: &Phase,
        temp: &'a HashMap<Address, Temporary>,
    ) -> Self {
        let output = windows(phase.reference.iter().map(|step| step.destination));
        let valid = windows(phase.reference.iter().flat_map(|step| {
            step.sources
                .iter()
                .copied()
                .chain(std::iter::once(step.destination))
        }));
        Self {
            buffers: &contract.buffers,
            valid,
            output,
            temp,
        }
    }

    fn buffer(&self, id: usize) -> Result<&'a Buffer, String> {
        self.buffers
            .get(id)
            .ok_or_else(|| format!("unknown task buffer slot {id}"))
    }

    pub(super) fn locate(&self, region: Region, write: bool) -> Result<&'a Buffer, String> {
        let key = address(region);
        let end = region
            .offset_elements
            .checked_add(region.elements)
            .ok_or("region extent overflow")?;
        let contains = |table: &Intervals| {
            table.get(&key).is_some_and(|spans| {
                let i = spans.partition_point(|&(lo, _)| lo <= region.offset_elements);
                i > 0 && spans[i - 1].1 >= end
            })
        };
        if region.elements == 0 {
            return Err("empty native IR region".into());
        }
        match region.allocation {
            Allocation::Buffer { slot }
                if contains(if write { &self.output } else { &self.valid }) =>
            {
                self.buffer(slot)
            }
            Allocation::Temporary { .. } => self
                .temp
                .get(&key)
                .filter(|entry| entry.elements >= end)
                .ok_or_else(|| format!("region outside declared scratch allocation {region:?}"))
                .and_then(|entry| self.buffer(entry.like)),
            _ => Err(format!(
                "region outside the phase's {} ranges {region:?}",
                if write { "output" } else { "data" }
            )),
        }
    }

    pub(super) fn check(&self, sources: &[Read], target: Region) -> Result<u64, String> {
        let output = self.locate(target, true)?;
        for read in sources {
            let source = read.region;
            let input = self.locate(source, false)?;
            if source.elements != target.elements || input.dtype != output.dtype {
                return Err(
                    "native IR sources and destination must agree in dtype and extent".into(),
                );
            }
        }
        target
            .elements
            .checked_mul(output.element_bytes)
            .ok_or("transfer byte count overflow".into())
    }
}

pub(super) struct Temporary {
    pub(super) stage: usize,
    pub(super) like: usize,
    pub(super) elements: u64,
}

fn touches(intervals: &Intervals, region: Region) -> bool {
    intervals.get(&address(region)).is_some_and(|spans| {
        let pos = spans.partition_point(|&(_, end)| end <= region.offset_elements);
        spans
            .get(pos)
            .is_some_and(|&(start, _)| start < region.offset_elements + region.elements)
    })
}

pub(super) struct Operation {
    ancestors: HashSet<usize>,
    pub(super) control: Vec<String>,
    input: Memory,
    upstream_writes: Intervals,
    pub(super) expected: Memory,
    pub(super) observed: Memory,
}

pub(super) fn operation_values(
    contract: &Contract,
    initial: &Memory,
) -> Result<Vec<Operation>, String> {
    let mut states: Vec<Operation> = Vec::new();
    let outputs: Vec<_> = contract
        .phases
        .iter()
        .map(|op| windows(op.reference.iter().map(|step| step.destination)))
        .collect();
    let ids: HashMap<_, _> = contract
        .phases
        .iter()
        .enumerate()
        .map(|(i, op)| (op.id.as_str(), i))
        .collect();
    for op in &contract.phases {
        let mut ancestors = HashSet::new();
        let mut control = Vec::new();
        for parent in &op.after {
            let index = ids[parent.as_str()];
            ancestors.insert(index);
            ancestors.extend(&states[index].ancestors);
            // An explicit ordering edge without shared data is a control dependency.
            if !op
                .reference
                .iter()
                .flat_map(|step| &step.sources)
                .any(|&source| touches(&outputs[index], source))
            {
                control.push(parent.clone());
            }
        }
        let writes: Vec<_> = contract
            .phases
            .iter()
            .enumerate()
            .filter(|(i, _)| ancestors.contains(i))
            .flat_map(|(i, upstream)| {
                upstream
                    .reference
                    .iter()
                    .map(move |step| (i, step.destination))
            })
            .collect();
        let mut input = initial.clone();
        for &(index, region) in &writes {
            input.write(region, states[index].expected.read(region)?);
        }
        let expected = values::reference(&input, &op.reference)
            .map_err(|reason| format!("op.{} reference: {reason}", op.id))?;
        states.push(Operation {
            ancestors,
            control,
            upstream_writes: windows(writes.iter().map(|&(_, region)| region)),
            expected,
            observed: input.clone(),
            input,
        });
    }
    Ok(states)
}

#[derive(Default)]
struct Live {
    writer: Option<usize>,
    readers: HashSet<usize>,
}

struct Hazards {
    boundaries: HashMap<Address, Vec<u64>>,
    live: HashMap<(Address, u64), Live>,
}

impl Hazards {
    fn new(regions: impl Iterator<Item = Region>) -> Self {
        let mut boundaries: HashMap<Address, Vec<u64>> = HashMap::new();
        for region in regions {
            boundaries.entry(address(region)).or_default().extend([
                region.offset_elements,
                region.offset_elements + region.elements,
            ]);
        }
        for values in boundaries.values_mut() {
            values.sort_unstable();
            values.dedup();
        }
        Self {
            boundaries,
            live: HashMap::new(),
        }
    }

    fn cells(&self, region: Region) -> &[u64] {
        let bounds = &self.boundaries[&address(region)];
        let start = bounds.partition_point(|&v| v < region.offset_elements);
        let end = bounds.partition_point(|&v| v <= region.offset_elements + region.elements);
        &bounds[start..end]
    }

    fn read(
        &mut self,
        read: &Read,
        release: usize,
        required: &mut HashSet<usize>,
        names: &[&str],
    ) -> Result<(), String> {
        let mut versions: Vec<VersionSpan> = Vec::new();
        let region = read.region;
        let bounds = self.cells(region).to_vec();
        for pair in bounds.windows(2) {
            let live = self.live.entry((address(region), pair[0])).or_default();
            required.extend(live.writer);
            live.readers.insert(release);
            if !read.versions.is_empty() {
                let producer = live.writer.map(|i| names[i].to_owned());
                let elements = pair[1] - pair[0];
                if let Some(prior) = versions.last_mut().filter(|span| span.producer == producer) {
                    prior.elements += elements;
                } else {
                    versions.push(VersionSpan { elements, producer });
                }
            }
        }
        if !read.versions.is_empty() && versions != read.versions {
            return Err("native IR read versions differ from the reaching writes".into());
        }
        Ok(())
    }

    fn write(&mut self, region: Region, release: usize, required: &mut HashSet<usize>) {
        let bounds = self.cells(region).to_vec();
        for &start in &bounds[..bounds.len() - 1] {
            let live = self.live.entry((address(region), start)).or_default();
            required.extend(live.writer.replace(release));
            required.extend(live.readers.drain());
        }
        // A local reduction can read and write the same slice at one event.
        required.remove(&release);
    }
}

pub(super) struct Work<'a> {
    pub(super) node: &'a str,
    pub(super) release: &'a str,
    pub(super) sources: &'a [Read],
    pub(super) target: Region,
    pub(super) op: Option<Reducer>,
}

pub(super) fn access(event: &Event) -> Option<Work<'_>> {
    let (sources, target, op) = match &event.action {
        Action::Copy {
            source,
            destination,
        } => (std::slice::from_ref(source), *destination, None),
        Action::Sum {
            sources,
            destination,
        } => (sources.as_slice(), *destination, Some(Reducer::Sum)),
        Action::Reduce {
            op,
            sources,
            destination,
        } => (sources.as_slice(), *destination, Some(*op)),
        _ => return None,
    };
    Some(Work {
        node: &event.id,
        release: &event.id,
        sources,
        target,
        op,
    })
}

pub(super) fn execute(
    graph: &Graph<'_>,
    work: &[Work<'_>],
    stage_ops: &HashMap<&str, usize>,
    memory: &mut Memory,
    operations: &mut [Operation],
    buffers: &[Buffer],
) -> Result<(), String> {
    let mut names = vec![""; graph.order().len()];
    let mut owners = vec![None; graph.order().len()];
    let mut commands = HashMap::new();
    for item in work {
        let at = graph.id(item.node);
        let release = graph.id(item.release);
        let owner = stage_ops[item.node.split_once('/').unwrap().0];
        names[at] = item.node;
        names[release] = item.release;
        owners[release] = Some(owner);
        commands.insert(at, (release, owner, item));
    }
    let mut hazards = Hazards::new(work.iter().flat_map(|op| {
        op.sources
            .iter()
            .map(|input| input.region)
            .chain(std::iter::once(op.target))
    }));
    for &node in graph.order() {
        let Some(&(release, owner, item)) = commands.get(&node) else {
            continue;
        };
        let state = &mut operations[owner];
        let mut required = HashSet::new();
        for read in item.sources {
            let region = read.region;
            if let Allocation::Buffer { slot } = region.allocation {
                if touches(&state.upstream_writes, region) {
                    for bounds in hazards.cells(region).windows(2) {
                        let prior = hazards
                            .live
                            .get(&(address(region), bounds[0]))
                            .and_then(|live| live.writer)
                            .and_then(|writer| owners[writer]);
                        if prior != Some(owner) {
                            let part = Region {
                                offset_elements: bounds[0],
                                elements: bounds[1] - bounds[0],
                                ..region
                            };
                            values::compare(&state.input, memory, part, &buffers[slot].dtype)
                                .map_err(|reason| {
                                    format!(
                                        "{}: cross-operation input is not ready: {reason}",
                                        item.node
                                    )
                                })?;
                        }
                    }
                }
            }
            hazards
                .read(read, release, &mut required, &names)
                .map_err(|reason| format!("{}: {reason}", item.node))?;
        }
        hazards.write(item.target, release, &mut required);
        if !graph.proves(node, &required) {
            return Err(format!(
                "{}: unordered RAW, WAR or WAW memory access",
                item.node
            ));
        }
        if required
            .iter()
            .filter_map(|&i| owners[i])
            .any(|other| other != owner && !state.ancestors.contains(&other))
        {
            return Err(format!(
                "{}: memory dependency violates task operation order",
                item.node
            ));
        }
        let data = memory
            .apply(item.sources.iter().map(|read| read.region), item.op)
            .map_err(|reason| format!("{}: {reason}", item.node))?;
        if matches!(item.target.allocation, Allocation::Buffer { .. }) {
            state.observed.write(item.target, data.clone());
        }
        memory.write(item.target, data);
    }
    Ok(())
}
