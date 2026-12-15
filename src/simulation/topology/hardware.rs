//! Generate explicit A2 network topologies from the provenance-bearing profile.

use crate::tools::{output_files::write_atomic, project_files::read_document};
use serde::Serialize;
use serde_json::Value;
use sha2::{Digest, Sha256};
use std::{fmt::Write as _, fs, path::Path};

#[derive(Serialize)]
struct Link {
    src: usize,
    dst: usize,
    bandwidth: f64,
    latency: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    endpoint: Option<Endpoint>,
}

#[derive(Clone, Copy, Serialize)]
struct Endpoint {
    kind: &'static str,
    alpha_us: f64,
    beta_ps_per_byte: f64,
}

struct Fabric {
    devices: Vec<&'static str>,
    links: Vec<Link>,
}

impl Fabric {
    fn relay(&mut self, kind: &'static str) -> usize {
        let device = self.devices.len();
        self.devices.push(kind);
        device
    }

    fn connect(&mut self, a: usize, b: usize, rate: f64, latency: u64, endpoint: Option<Endpoint>) {
        for (src, dst) in [(a, b), (b, a)] {
            self.links.push(Link {
                src,
                dst,
                bandwidth: rate / (1_u64 << 30) as f64,
                latency,
                endpoint,
            });
        }
    }

    fn render(mut self) -> Result<Vec<u8>, String> {
        self.links.sort_unstable_by_key(|link| (link.src, link.dst));
        let mut document = format!(
            "{{\n  \"devices\": {},\n  \"links\": [\n",
            format_value(&self.devices)?
        );
        for (i, link) in self.links.iter().enumerate() {
            if i > 0 {
                document.push_str(",\n");
            }
            write!(document, "    {}", format_value(link)?).unwrap();
        }
        document.push_str("\n  ]\n}\n");
        Ok(document.into_bytes())
    }
}

struct Spaced;

impl serde_json::ser::Formatter for Spaced {
    fn begin_array_value<W: ?Sized + std::io::Write>(
        &mut self,
        writer: &mut W,
        first: bool,
    ) -> std::io::Result<()> {
        if !first {
            writer.write_all(b", ")?;
        }
        Ok(())
    }
    fn begin_object_key<W: ?Sized + std::io::Write>(
        &mut self,
        writer: &mut W,
        first: bool,
    ) -> std::io::Result<()> {
        if !first {
            writer.write_all(b", ")?;
        }
        Ok(())
    }
    fn begin_object_value<W: ?Sized + std::io::Write>(
        &mut self,
        writer: &mut W,
    ) -> std::io::Result<()> {
        writer.write_all(b": ")
    }
}

fn format_value(value: &impl Serialize) -> Result<String, String> {
    let mut buffer = Vec::new();
    value
        .serialize(&mut serde_json::Serializer::with_formatter(
            &mut buffer,
            Spaced,
        ))
        .map_err(|e| e.to_string())?;
    String::from_utf8(buffer).map_err(|e| e.to_string())
}

pub(crate) fn generate(profile: &Path, destination: &Path) -> Result<(), String> {
    let root = read_document(profile)?;
    let network = root["network"]
        .as_object()
        .ok_or("hardware profile requires network settings")?;
    let setting = |name: &str| -> Result<&Value, String> {
        let entry = network
            .get(name)
            .and_then(Value::as_object)
            .ok_or_else(|| format!("network.{name}: missing provenance"))?;
        for field in ["value", "source", "grade", "range"] {
            if !entry.contains_key(field) {
                return Err(format!("network.{name}.{field}: missing provenance"));
            }
        }
        Ok(&entry["value"])
    };
    let positive = |name| {
        setting(name)?
            .as_f64()
            .filter(|n| *n > 0.0 && n.is_finite())
            .ok_or_else(|| format!("network.{name}: expected a positive number"))
    };
    let integer = |name| {
        setting(name)?
            .as_u64()
            .ok_or_else(|| format!("network.{name}: expected a nonnegative integer"))
    };
    let endpoint = |kind: &'static str| -> Result<Endpoint, String> {
        let key = format!("{kind}_alpha_us");
        let alpha_us = setting(&key)?
            .as_f64()
            .filter(|n| *n >= 0.0 && n.is_finite())
            .ok_or_else(|| format!("network.{key}: expected a nonnegative finite number"))?;
        let beta_ps_per_byte = if kind == "roce" {
            8e12 / positive("roce_nic_bps")?
        } else {
            // Parameter names are taken from the profile, including the path kind.
            let key = format!("{kind}_beta_ps_per_byte");
            setting(&key)?
                .as_f64()
                .filter(|n| *n > 0.0 && n.is_finite())
                .ok_or_else(|| format!("network.{key}: expected a positive number"))?
        };
        Ok(Endpoint {
            kind,
            alpha_us,
            beta_ps_per_byte,
        })
    };

    let hosts = usize::try_from(integer("hosts")?).map_err(|_| "host count overflow")?;
    let width = usize::try_from(integer("ranks_per_host")?).map_err(|_| "rank count overflow")?;
    let spines = usize::try_from(integer("spines")?).map_err(|_| "spine count overflow")?;
    if width != 8 || hosts == 0 || spines == 0 {
        return Err("expected eight ranks per host and at least one host and spine".into());
    }
    let ranks = hosts
        .checked_mul(width)
        .filter(|&n| n <= usize::MAX / 4)
        .ok_or("rank count overflow")?;
    let nic = positive("roce_nic_bps")? / 8.0;
    let local_prop = integer("roce_local_propagation_ns")?;
    let switch_prop = integer("roce_switch_propagation_ns")?;
    let uplink = nic * hosts as f64 / (spines as f64 * positive("roce_oversubscription")?);
    let hccs = positive("hccs_capacity_bytes_per_s")?;
    let pcie = positive("pcie_capacity_bytes_per_s")?;
    let (roce, on_host, sys, phb, pix) = (
        Some(endpoint("roce")?),
        Some(endpoint("hccs")?),
        Some(endpoint("sys")?),
        Some(endpoint("phb")?),
        Some(endpoint("pix")?),
    );

    fs::create_dir_all(destination).map_err(|e| e.to_string())?;
    let mut manifest = String::new();
    for (domain, layout) in [(8, "hccs8"), (4, "hccs2x4")] {
        let mut fabric = Fabric {
            devices: vec!["GPU"; ranks],
            links: Vec::new(),
        };
        fabric.devices.resize(2 * ranks, "NIC");
        let leaves: Vec<_> = (0..width).map(|_| fabric.relay("Switch")).collect();
        let spines: Vec<_> = (0..spines).map(|_| fabric.relay("Switch")).collect();
        for &leaf in &leaves {
            for &spine in &spines {
                fabric.connect(leaf, spine, uplink, switch_prop, None);
            }
        }
        for rank in 0..ranks {
            fabric.connect(rank, ranks + rank, nic, local_prop, roce);
            fabric.connect(ranks + rank, leaves[rank % width], nic, switch_prop, None);
        }
        for host in 0..hosts {
            let base = host * width;
            for start in (base..base + width).step_by(domain) {
                for a in start..start + domain {
                    for b in a + 1..start + domain {
                        fabric.connect(a, b, hccs, 0, on_host);
                    }
                }
            }
            if domain == 4 {
                let sockets = [fabric.relay("PcieSwitch"), fabric.relay("PcieSwitch")];
                fabric.connect(sockets[0], sockets[1], pcie, 0, sys);
                for (socket, parent) in sockets.into_iter().enumerate() {
                    for pair in 0..2 {
                        let bridge = fabric.relay("PcieSwitch");
                        fabric.connect(bridge, parent, pcie, 0, phb);
                        for offset in 0..2 {
                            let rank = base + socket * 4 + pair * 2 + offset;
                            fabric.connect(rank, bridge, pcie, 0, pix);
                        }
                    }
                }
            }
        }
        let filename = format!("a2-910b2c-{layout}.json");
        let bytes = fabric.render()?;
        writeln!(manifest, "{:x}  {filename}", Sha256::digest(&bytes)).unwrap();
        write_atomic(&destination.join(filename), true, |writer| {
            Ok(writer.write_all(&bytes)?)
        })
        .map_err(|e| e.to_string())?;
    }
    write_atomic(&destination.join("a2-910b2c.sha256"), true, |writer| {
        Ok(writer.write_all(manifest.as_bytes())?)
    })
    .map_err(|e| e.to_string())
}
