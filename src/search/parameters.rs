//! Enumerate task chunk choices and the built-in schedule's wave sizes.

use crate::collective::{
    schedule::{Strategy, Template},
    Algorithm,
};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;

const WAVE: &str = "WAVE";
const WAVES: [usize; 3] = [0, 4, 16];

pub(crate) fn digest(value: &impl Serialize) -> String {
    let mut hash = Sha256::new();
    serde_json::to_writer(&mut hash, value).expect("serializable parameter identity");
    format!("{:x}", hash.finalize())
}

#[derive(Clone, Debug, Deserialize, Serialize)]
pub(crate) struct Point {
    pub params: BTreeMap<String, usize>,
    pub chunks: usize,
}

pub(super) type Boundaries = BTreeMap<String, Value>;

pub(super) struct Space {
    wave_template: Option<Template>,
    pub structure_id: String,
    pub sketch_id: String,
}

pub(super) struct Coverage {
    pub size: usize,
    pub evaluated: usize,
}

impl Space {
    pub fn native(strategy: Strategy) -> Result<(Self, String), String> {
        let template = Template::new(strategy, 0);
        let source = serde_json::to_string(&template).map_err(|error| error.to_string())?;
        let mut space = Self::from_source(&source)?;
        if matches!(strategy, Strategy::Direct | Strategy::Reuse) {
            space.sketch_id = digest(&(&space.structure_id, WAVES));
            space.wave_template = Some(template);
        }
        Ok((space, source))
    }

    pub fn from_source(source: &str) -> Result<Self, String> {
        let algorithm = Algorithm::parse(source).map_err(|(_, detail)| detail)?;
        // JSON object ordering and whitespace do not affect search identity.
        let canonical = serde_json::to_value(algorithm).map_err(|error| error.to_string())?;
        let id = digest(&canonical);
        Ok(Self {
            wave_template: None,
            structure_id: id.clone(),
            sketch_id: id,
        })
    }

    pub fn bind(&self, source: &str, point: &Point) -> Result<String, String> {
        let Some(mut template) = self.wave_template.clone() else {
            return Ok(source.to_owned());
        };
        template.wave = point.params[WAVE];
        serde_json::to_string(&template).map_err(|error| error.to_string())
    }

    pub fn scan(
        &self,
        chunks: &[usize],
        budget: Option<usize>,
        mut visit: impl FnMut(Point, Boundaries) -> Result<(), String>,
    ) -> Result<Coverage, String> {
        let waves = if self.wave_template.is_some() {
            &WAVES[..]
        } else {
            &WAVES[..1]
        };
        let size = chunks.len() * waves.len();
        let limit = budget.unwrap_or(size).min(size);
        let mut evaluated = 0;
        // Visit increasing sums of chunk and wave indices so a small budget
        // samples both axes near their defaults.
        for diagonal in 0..(chunks.len() + waves.len() - 1) {
            let first = diagonal.saturating_sub(waves.len() - 1);
            for (index, &count) in chunks.iter().enumerate().take(diagonal + 1).skip(first) {
                if evaluated == limit {
                    return Ok(Coverage { size, evaluated });
                }
                let wave = waves[diagonal - index];
                let mut params = BTreeMap::new();
                let mut boundaries = Boundaries::new();
                if self.wave_template.is_some() {
                    params.insert(WAVE.into(), wave);
                    let min = WAVES[0];
                    let max = WAVES[WAVES.len() - 1];
                    if wave == min || wave == max {
                        let edge = if wave == min { "min" } else { "max" };
                        boundaries.insert(
                            WAVE.into(),
                            json!({
                                "value": wave, "min": min, "max": max, "edge": edge,
                            }),
                        );
                    }
                }
                visit(
                    Point {
                        params,
                        chunks: count,
                    },
                    boundaries,
                )?;
                evaluated += 1;
            }
        }
        Ok(Coverage { size, evaluated })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn bounded_grid_samples_chunks_and_waves() {
        let (space, source) = Space::native(Strategy::Direct).unwrap();
        let mut visited = Vec::new();
        let coverage = space
            .scan(&[1, 2, 4], Some(3), |point, _| {
                let document: Value = serde_json::from_str(&space.bind(&source, &point)?).unwrap();
                assert_eq!(document["wave"], point.params[WAVE]);
                visited.push((point.chunks, point.params[WAVE]));
                Ok(())
            })
            .unwrap();
        assert_eq!(visited, [(1, 0), (1, 4), (2, 0)]);
        assert_eq!((coverage.size, coverage.evaluated), (9, 3));
    }

    #[test]
    fn explicit_wave_is_fixed_and_default_wave_has_one_identity() {
        let source = r#"{"strategy":"reuse","format":"collective-schedule/v1","wave":16}"#;
        let space = Space::from_source(source).unwrap();
        let defaults =
            Space::from_source(r#"{"strategy":"reuse","format":"collective-schedule/v1"}"#)
                .unwrap();
        let (builtin, _) = Space::native(Strategy::Reuse).unwrap();
        assert_eq!(defaults.structure_id, builtin.structure_id);
        assert_ne!(defaults.sketch_id, builtin.sketch_id);
        let coverage = space
            .scan(&[1, 2], None, |point, boundaries| {
                assert!(point.params.is_empty() && boundaries.is_empty());
                assert_eq!(space.bind(source, &point)?, source);
                Ok(())
            })
            .unwrap();
        assert_eq!((coverage.size, coverage.evaluated), (2, 2));
    }
}
