//! Propagate interval values without allocating one record per element.

use super::{address, Address, Allocation, Dependency, Edge, Graph, Reducer, Reference, Region};
use std::{
    collections::{BTreeMap, HashMap, HashSet},
    sync::Arc,
};

#[derive(Clone, Debug, Eq, Ord, PartialEq, PartialOrd)]
enum Value {
    Input(Address, u64),
    Reduced(Reducer, Vec<Arc<Value>>),
}

impl Value {
    fn shifted(value: &Arc<Self>, delta: u64) -> Arc<Self> {
        if delta == 0 {
            return Arc::clone(value);
        }
        Arc::new(match value.as_ref() {
            Self::Input(address, offset) => Self::Input(*address, offset + delta),
            Self::Reduced(op, inputs) => Self::Reduced(
                *op,
                inputs
                    .iter()
                    .map(|input| Self::shifted(input, delta))
                    .collect(),
            ),
        })
    }

    fn canonical(value: &Arc<Self>) -> Arc<Self> {
        let Self::Reduced(op, inputs) = value.as_ref() else {
            return Arc::clone(value);
        };
        let mut parts = Vec::new();
        for input in inputs {
            let input = Self::canonical(input);
            match input.as_ref() {
                Self::Reduced(inner, values) if inner == op => parts.extend(values.iter().cloned()),
                _ => parts.push(input),
            }
        }
        parts.sort_unstable();
        if matches!(op, Reducer::Min | Reducer::Max) {
            parts.dedup();
        }
        if parts.len() == 1 {
            return parts.pop().unwrap();
        }
        Arc::new(Self::Reduced(*op, parts))
    }

    fn sample(&self, offset: u64, seed: u64, dtype: &str) -> i128 {
        match self {
            Self::Input((rank, allocation), start) => {
                let slot = match allocation {
                    Allocation::Buffer { slot } => *slot,
                    _ => unreachable!("only task buffers are initial inputs"),
                };
                let x = (rank.wrapping_add(1) as u64).wrapping_mul(0x9e3779b97f4a7c15)
                    ^ (slot as u64).wrapping_mul(0xca5a826395121157)
                    ^ (start + offset)
                    ^ seed;
                let x = (x ^ (x >> 30)).wrapping_mul(0xbf58476d1ce4e5b9);
                let sample = x ^ (x >> 27);
                if dtype == "bool" || dtype.starts_with("uint") {
                    i128::from(sample % 2)
                } else {
                    i128::from(sample % 3) - 1
                }
            }
            Self::Reduced(op, inputs) => {
                let mut values = inputs.iter().map(|value| value.sample(offset, seed, dtype));
                let first = values.next().unwrap();
                values.fold(first, |a, b| match op {
                    Reducer::Sum => a.wrapping_add(b),
                    Reducer::Min => a.min(b),
                    Reducer::Max => a.max(b),
                    Reducer::Prod => a.wrapping_mul(b),
                })
            }
        }
    }
}

#[derive(Clone)]
pub(super) struct Span {
    len: u64,
    value: Arc<Value>,
}

#[derive(Clone, Default)]
pub(super) struct Memory(HashMap<Address, BTreeMap<u64, Span>>);

impl Memory {
    pub fn initialize(&mut self, region: Region) {
        self.write(
            region,
            vec![Span {
                len: region.elements,
                value: Arc::new(Value::Input(address(region), region.offset_elements)),
            }],
        );
    }

    pub fn read(&self, region: Region) -> Result<Vec<Span>, String> {
        let key = address(region);
        let start = region.offset_elements;
        let end = start + region.elements;
        let mut cursor = start;
        let mut result = Vec::new();
        if let Some(spans) = self.0.get(&key) {
            let first = spans
                .range(..=start)
                .next_back()
                .map_or(start, |(&offset, _)| offset);
            for (&offset, span) in spans.range(first..end) {
                if cursor < offset {
                    break;
                }
                let stop = (offset + span.len).min(end);
                if stop > cursor {
                    result.push(Span {
                        len: stop - cursor,
                        value: Value::shifted(&span.value, cursor - offset),
                    });
                    cursor = stop;
                }
            }
        }
        if cursor != end {
            return Err(format!(
                "uninitialized task or scratch data at {key:?}, element {cursor}"
            ));
        }
        Ok(result)
    }

    pub fn write(&mut self, region: Region, spans: Vec<Span>) {
        let entries = self.0.entry(address(region)).or_default();
        let start = region.offset_elements;
        let end = start + region.elements;
        for cut in [start, end] {
            if let Some((&offset, span)) = entries.range(..cut).next_back() {
                if offset + span.len > cut {
                    let right = Span {
                        len: offset + span.len - cut,
                        value: Value::shifted(&span.value, cut - offset),
                    };
                    entries.get_mut(&offset).unwrap().len = cut - offset;
                    entries.insert(cut, right);
                }
            }
        }
        let replaced = entries
            .range(start..end)
            .map(|(&offset, _)| offset)
            .collect::<Vec<_>>();
        for offset in replaced {
            entries.remove(&offset);
        }
        let mut offset = start;
        for span in spans {
            let len = span.len;
            entries.insert(offset, span);
            offset += len;
        }
        debug_assert_eq!(offset, end);
    }

    pub fn apply(
        &self,
        sources: impl IntoIterator<Item = Region>,
        op: Option<Reducer>,
    ) -> Result<Vec<Span>, String> {
        let mut sources: Vec<_> = sources
            .into_iter()
            .map(|region| self.read(region))
            .collect::<Result<_, _>>()?;
        let Some(op) = op else {
            return Ok(sources.pop().expect("a copy has one source"));
        };
        let mut tracks: Vec<_> = sources.iter().map(|spans| Cursor::new(spans)).collect();
        let mut result = Vec::new();
        while !tracks[0].done() {
            let len = tracks.iter().map(Cursor::remaining).min().unwrap();
            let values = tracks.iter().map(Cursor::value).collect();
            result.push(Span {
                len,
                value: Arc::new(Value::Reduced(op, values)),
            });
            for cursor in &mut tracks {
                cursor.advance(len);
            }
        }
        Ok(result)
    }
}

struct Cursor<'a> {
    spans: &'a [Span],
    index: usize,
    offset: u64,
}

impl<'a> Cursor<'a> {
    fn new(spans: &'a [Span]) -> Self {
        Self {
            spans,
            index: 0,
            offset: 0,
        }
    }
    fn done(&self) -> bool {
        self.index == self.spans.len()
    }
    fn remaining(&self) -> u64 {
        self.spans[self.index].len - self.offset
    }
    fn value(&self) -> Arc<Value> {
        Value::shifted(&self.spans[self.index].value, self.offset)
    }
    fn advance(&mut self, distance: u64) {
        self.offset += distance;
        if self.offset == self.spans[self.index].len {
            self.index += 1;
            self.offset = 0;
        }
    }
}

pub(super) fn reference(initial: &Memory, steps: &[Reference]) -> Result<Memory, String> {
    let edges: Vec<Vec<_>> = steps
        .iter()
        .map(|step| {
            step.after
                .iter()
                .map(|event| Dependency {
                    event: event.clone(),
                    kind: Edge::Control,
                })
                .collect()
        })
        .collect();
    let graph = Graph::new(
        steps
            .iter()
            .zip(&edges)
            .map(|(step, edges)| (step.id.as_str(), edges.as_slice(), None)),
    )?;
    let mut values: Vec<(usize, Region, Vec<Span>)> = Vec::new();
    for &index in graph.order() {
        let step = &steps[index];
        let inputs;
        let state = if step.after.is_empty() {
            initial
        } else {
            inputs = {
                let mut state = initial.clone();
                for (previous, dst, data) in &values {
                    if step.sources.iter().any(|&src| super::overlaps(src, *dst))
                        && graph.proves(index, &HashSet::from([*previous]))
                    {
                        state.write(*dst, data.clone());
                    }
                }
                state
            };
            &inputs
        };
        values.push((
            index,
            step.destination,
            state.apply(step.sources.iter().copied(), step.reduce)?,
        ));
    }
    let mut expected = initial.clone();
    for (_, dst, data) in values {
        expected.write(dst, data);
    }
    Ok(expected)
}

pub(super) fn compare(
    expected: &Memory,
    actual: &Memory,
    region: Region,
    dtype: &str,
) -> Result<u64, String> {
    let want = expected.read(region)?;
    let got = actual.read(region)?;
    let (mut left, mut right) = (Cursor::new(&want), Cursor::new(&got));
    let mut samples = 0;
    let mut offset = region.offset_elements;
    while !left.done() {
        let len = left.remaining().min(right.remaining());
        let (want, got) = (left.value(), right.value());
        if want != got && Value::canonical(&want) != Value::canonical(&got) {
            return Err(format!(
                "incorrect output provenance at rank {}, {:?}, element {offset}",
                region.rank, region.allocation
            ));
        }
        for (delta, seed) in [(0, 0x6a09e667), (len - 1, 0xbb67ae85)] {
            if want.sample(delta, seed, dtype) != got.sample(delta, seed, dtype) {
                return Err(format!(
                    "incorrect output sample at element {}",
                    offset + delta
                ));
            }
            samples += 1;
        }
        left.advance(len);
        right.advance(len);
        offset += len;
    }
    Ok(samples)
}
