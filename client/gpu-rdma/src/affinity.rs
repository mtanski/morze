//! PCIe BDF affinity selection for pairing a GPU with its closest RDMA HCA.

use std::fs;
use std::path::{Component, Path, PathBuf};

/// Select the closest RDMA device under `/sys/class/infiniband` for `gpu_pci_bdf`.
pub fn select_closest_rdma_device(gpu_pci_bdf: &str) -> Option<String> {
    select_closest_rdma_device_in(Path::new("/sys/class/infiniband"), gpu_pci_bdf)
}

/// Select the closest RDMA device under `sysfs_root` for `gpu_pci_bdf`.
pub fn select_closest_rdma_device_in(sysfs_root: &Path, gpu_pci_bdf: &str) -> Option<String> {
    let target_bdf = normalize_pci_bdf(gpu_pci_bdf)?;
    let entries = fs::read_dir(sysfs_root).ok()?;

    let mut candidates: Vec<(String, PathBuf, Option<String>)> = Vec::new();
    for entry in entries.flatten() {
        let name = entry.file_name();
        let Some(dev_name) = name.to_str() else {
            continue;
        };
        let dev_link = entry.path().join("device");
        let resolved = match fs::canonicalize(&dev_link) {
            Ok(p) => p,
            Err(_) => match fs::read_link(&dev_link) {
                Ok(target) => {
                    if target.is_absolute() {
                        target
                    } else {
                        entry.path().join(target)
                    }
                }
                Err(_) => continue,
            },
        };
        let bdf = extract_bdf_from_path(&resolved);
        candidates.push((dev_name.to_string(), resolved, bdf));
    }

    if candidates.is_empty() {
        return None;
    }

    // Prefer an exact normalized PCI BDF match (rare: co-located multifunction device).
    let mut exact: Vec<&str> = candidates
        .iter()
        .filter_map(|(name, _, bdf)| {
            if bdf.as_deref() == Some(target_bdf.as_str()) {
                Some(name.as_str())
            } else {
                None
            }
        })
        .collect();
    if !exact.is_empty() {
        exact.sort_unstable();
        return Some(exact[0].to_string());
    }

    // Otherwise locate the GPU's sysfs path (if present under the same pci root)
    // and select the HCA with the longest common ancestor path.
    let gpu_path = find_gpu_sysfs_path(sysfs_root, &target_bdf);
    if let Some(gpu_path) = gpu_path {
        let mut best: Option<(usize, String)> = None;
        for (name, hca_path, _) in candidates {
            let depth = common_ancestor_depth(&gpu_path, &hca_path);
            let replace = match &best {
                None => true,
                Some((best_depth, best_name)) => {
                    depth > *best_depth || (depth == *best_depth && name < *best_name)
                }
            };
            if replace {
                best = Some((depth, name));
            }
        }
        return best.map(|(_, name)| name);
    }

    // Fallback when GPU sysfs path is not available: match on PCI bus prefix
    // (domain:bus), then lexical order.
    let target_bus = pci_domain_bus(&target_bdf);
    let mut best: Option<(usize, String)> = None;
    for (name, _, bdf) in candidates {
        let score = bdf
            .as_deref()
            .map(|b| {
                if pci_domain_bus(b) == target_bus {
                    2
                } else if pci_domain(b) == pci_domain(&target_bdf) {
                    1
                } else {
                    0
                }
            })
            .unwrap_or(0);
        let replace = match &best {
            None => true,
            Some((best_score, best_name)) => {
                score > *best_score || (score == *best_score && name < *best_name)
            }
        };
        if replace {
            best = Some((score, name));
        }
    }
    best.map(|(_, name)| name)
}

/// Normalize a PCI BDF string to lowercase `dddd:bb:dd.f` form.
///
/// Accepts both 4-digit (`0000:01:00.0`) and 8-digit (`00000000:01:00.0`)
/// domain prefixes as emitted by `cuDeviceGetPCIBusId` and `nvidia-smi`.
pub fn normalize_pci_bdf(raw: &str) -> Option<String> {
    let trimmed = raw.trim().to_ascii_lowercase();
    let mut parts = trimmed.split(':');
    let domain = parts.next()?;
    let bus = parts.next()?;
    let dev_fn = parts.next()?;
    if parts.next().is_some() || domain.is_empty() || bus.is_empty() || dev_fn.is_empty() {
        return None;
    }
    let domain = if domain.len() == 8 && domain.starts_with("0000") {
        &domain[4..]
    } else {
        domain
    };
    Some(format!("{domain}:{bus}:{dev_fn}"))
}

fn extract_bdf_from_path(path: &Path) -> Option<String> {
    for component in path.components().rev() {
        if let Component::Normal(os) = component {
            if let Some(s) = os.to_str() {
                if let Some(norm) = normalize_pci_bdf(s) {
                    return Some(norm);
                }
            }
        }
    }
    None
}

fn find_gpu_sysfs_path(sysfs_root: &Path, target_bdf: &str) -> Option<PathBuf> {
    // Check `<sysfs_root>/../../bus/pci/devices/<bdf>` (works for real `/sys/class/infiniband`
    // and synthetic test roots mirroring `/sys`).
    let pci_devices = sysfs_root
        .parent()?
        .parent()?
        .join("bus")
        .join("pci")
        .join("devices")
        .join(target_bdf);
    if let Ok(resolved) = fs::canonicalize(&pci_devices) {
        return Some(resolved);
    }
    if let Ok(target) = fs::read_link(&pci_devices) {
        if target.is_absolute() {
            return Some(target);
        }
        return pci_devices.parent().map(|p| p.join(target));
    }
    None
}

fn common_ancestor_depth(a: &Path, b: &Path) -> usize {
    a.components()
        .zip(b.components())
        .take_while(|(ca, cb)| ca == cb)
        .count()
}

fn pci_domain(bdf: &str) -> &str {
    bdf.split(':').next().unwrap_or("")
}

fn pci_domain_bus(bdf: &str) -> &str {
    let mut colons = bdf.match_indices(':').map(|(i, _)| i);
    let _ = colons.next();
    match colons.next() {
        Some(idx) => &bdf[..idx],
        None => bdf,
    }
}
