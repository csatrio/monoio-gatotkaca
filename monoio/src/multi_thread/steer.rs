//! Whether `SO_INCOMING_CPU` steering helps on this host: only if every network interface the
//! listeners receive on spreads its receive processing over the ring CPUs, by RPS (each receive
//! queue's `rps_cpus` covers them) or by RSS (the interrupts of the NIC's queues land on all of
//! them). Otherwise every connection's packets are processed on a few CPUs, and steering would
//! pile the connections onto the rings there.

use std::{
    collections::BTreeSet,
    fs,
    net::{IpAddr, SocketAddr},
    path::Path,
};

/// The result for one host: `Ok(())` if steering helps, else why not.
pub(super) fn host_spreads_rx(addrs: &[SocketAddr], cpus: &[usize]) -> Result<(), String> {
    let sys = Path::new("/sys/class/net");
    let proc_irq = Path::new("/proc/irq");
    let ifaces = interfaces(addrs, sys)?;
    let want: BTreeSet<usize> = cpus.iter().copied().collect();
    for name in &ifaces {
        spreads(sys, proc_irq, name, &want)?;
    }
    Ok(())
}

/// The interfaces connections to `addrs` can arrive on: for an unspecified address (or no
/// address), every physical interface that is up; for a specific one, the interface that has
/// it.
fn interfaces(addrs: &[SocketAddr], sys: &Path) -> Result<Vec<String>, String> {
    let mut out = BTreeSet::new();
    let wildcard = addrs.is_empty() || addrs.iter().any(|a| a.ip().is_unspecified());
    if wildcard {
        let dir = fs::read_dir(sys).map_err(|e| format!("cannot read {}: {e}", sys.display()))?;
        for entry in dir.flatten() {
            let name = entry.file_name().to_string_lossy().into_owned();
            let path = entry.path();
            // Physical NICs have a `device` link; bridges, veths, tunnels and lo don't (their
            // packets are processed on the sender's CPU, like loopback).
            let up = fs::read_to_string(path.join("operstate"))
                .map(|s| s.trim() == "up")
                .unwrap_or(false);
            if up && path.join("device").exists() {
                out.insert(name);
            }
        }
        if out.is_empty() {
            return Err("no physical network interface is up".into());
        }
    }
    for a in addrs.iter().filter(|a| !a.ip().is_unspecified()) {
        let ip = a.ip();
        if ip.is_loopback() {
            return Err(format!(
                "{ip} is loopback: packets are processed on the sender's CPU"
            ));
        }
        match interface_of(ip) {
            Some(name) => {
                if !sys.join(&name).join("device").exists() {
                    return Err(format!(
                        "{ip} is on {name}, a virtual interface: packets are processed on the \
                         sender's CPU"
                    ));
                }
                out.insert(name);
            }
            None => return Err(format!("no interface has {ip}")),
        }
    }
    Ok(out.into_iter().collect())
}

/// The interface that has `ip` (`getifaddrs`).
fn interface_of(ip: IpAddr) -> Option<String> {
    use crate::uring::libc;
    let mut head: *mut libc::ifaddrs = std::ptr::null_mut();
    // SAFETY: getifaddrs fills `head` with a list we free below.
    if unsafe { libc::getifaddrs(&mut head) } != 0 {
        return None;
    }
    let mut found = None;
    let mut cur = head;
    while !cur.is_null() {
        // SAFETY: a node of the list getifaddrs returned.
        let ifa = unsafe { &*cur };
        cur = ifa.ifa_next;
        if ifa.ifa_addr.is_null() {
            continue;
        }
        // SAFETY: `ifa_addr` points to a sockaddr of the family it names.
        let addr = unsafe {
            match i32::from((*ifa.ifa_addr).sa_family) {
                libc::AF_INET => {
                    let sin = &*(ifa.ifa_addr as *const libc::sockaddr_in);
                    Some(IpAddr::from(
                        u32::from_be(sin.sin_addr.s_addr).to_be_bytes(),
                    ))
                }
                libc::AF_INET6 => {
                    let sin6 = &*(ifa.ifa_addr as *const libc::sockaddr_in6);
                    Some(IpAddr::from(sin6.sin6_addr.s6_addr))
                }
                _ => None,
            }
        };
        if addr == Some(ip) {
            // SAFETY: a NUL-terminated name owned by the list.
            let name = unsafe { std::ffi::CStr::from_ptr(ifa.ifa_name) };
            found = Some(name.to_string_lossy().into_owned());
            break;
        }
    }
    // SAFETY: the list from getifaddrs, freed once.
    unsafe { libc::freeifaddrs(head) };
    found
}

/// Whether interface `name` spreads receive processing over `want`.
fn spreads(sys: &Path, proc_irq: &Path, name: &str, want: &BTreeSet<usize>) -> Result<(), String> {
    let queues = sys.join(name).join("queues");
    let mut rx = Vec::new();
    if let Ok(dir) = fs::read_dir(&queues) {
        for e in dir.flatten() {
            if e.file_name().to_string_lossy().starts_with("rx-") {
                rx.push(e.path());
            }
        }
    }
    if rx.is_empty() {
        return Err(format!("{name} has no receive queue in sysfs"));
    }
    // RPS: every receive queue's mask covers the ring CPUs.
    let rps = rx.iter().all(|q| {
        fs::read_to_string(q.join("rps_cpus"))
            .ok()
            .and_then(|m| parse_mask(&m))
            .is_some_and(|m| want.is_subset(&m))
    });
    if rps {
        return Ok(());
    }
    // RSS: the interrupts of the NIC's queues land on every ring CPU.
    let irq_cpus = msi_irq_cpus(&sys.join(name).join("device"), proc_irq);
    if rx.len() > 1 && want.is_subset(&irq_cpus) {
        return Ok(());
    }
    Err(format!(
        "{name} does not spread receive processing over the ring CPUs {want:?}: {} receive \
         queue(s), RPS off or not covering them, interrupts on CPUs {irq_cpus:?} (enable RPS: \
         write a mask covering the ring CPUs to /sys/class/net/{name}/queues/rx-*/rps_cpus)",
        rx.len()
    ))
}

/// The CPUs the device's MSI interrupts are delivered to.
fn msi_irq_cpus(device: &Path, proc_irq: &Path) -> BTreeSet<usize> {
    let mut cpus = BTreeSet::new();
    let Ok(dir) = fs::read_dir(device.join("msi_irqs")) else {
        return cpus;
    };
    for e in dir.flatten() {
        let irq = e.file_name().to_string_lossy().into_owned();
        let base = proc_irq.join(&irq);
        let list = fs::read_to_string(base.join("effective_affinity_list"))
            .or_else(|_| fs::read_to_string(base.join("smp_affinity_list")));
        if let Ok(list) = list {
            cpus.extend(parse_list(&list));
        }
    }
    cpus
}

/// A sysfs CPU mask (`"ff"`, `"00000000,0000ff0f"`).
fn parse_mask(s: &str) -> Option<BTreeSet<usize>> {
    let hex: String = s.trim().chars().filter(|c| *c != ',').collect();
    if hex.is_empty() {
        return None;
    }
    let mut set = BTreeSet::new();
    for (i, c) in hex.chars().rev().enumerate() {
        let d = c.to_digit(16)? as usize;
        for b in 0..4 {
            if d & (1 << b) != 0 {
                set.insert(i * 4 + b);
            }
        }
    }
    Some(set)
}

/// A CPU list (`"0-3,8,10-11"`).
fn parse_list(s: &str) -> BTreeSet<usize> {
    let mut set = BTreeSet::new();
    for part in s.trim().split(',').filter(|p| !p.is_empty()) {
        let mut it = part.splitn(2, '-');
        let lo = it.next().and_then(|x| x.trim().parse::<usize>().ok());
        let hi = it.next().and_then(|x| x.trim().parse::<usize>().ok());
        match (lo, hi) {
            (Some(lo), Some(hi)) => set.extend(lo..=hi),
            (Some(lo), None) => {
                set.insert(lo);
            }
            _ => {}
        }
    }
    set
}

#[cfg(test)]
mod tests {
    use std::{fs, path::Path};

    use super::*;

    fn set(v: &[usize]) -> BTreeSet<usize> {
        v.iter().copied().collect()
    }

    #[test]
    fn masks_and_lists() {
        assert_eq!(parse_mask("ff\n"), Some(set(&[0, 1, 2, 3, 4, 5, 6, 7])));
        assert_eq!(parse_mask("55"), Some(set(&[0, 2, 4, 6])));
        assert_eq!(parse_mask("000"), Some(set(&[])));
        assert_eq!(parse_mask("00000001,00000000"), Some(set(&[32])));
        assert_eq!(parse_mask(""), None);
        assert_eq!(parse_list("0-3,8,10-11\n"), set(&[0, 1, 2, 3, 8, 10, 11]));
        assert_eq!(parse_list("3"), set(&[3]));
    }

    /// A fake `/sys/class/net/<name>` with `rx` receive queues of mask `rps`, and MSI
    /// interrupts on `irq_cpus` (one IRQ per entry) in a fake `/proc/irq`.
    fn nic(sys: &Path, proc_irq: &Path, name: &str, rx: usize, rps: &str, irq_cpus: &[&str]) {
        let d = sys.join(name);
        for q in 0..rx {
            let q = d.join("queues").join(format!("rx-{q}"));
            fs::create_dir_all(&q).unwrap();
            fs::write(q.join("rps_cpus"), rps).unwrap();
        }
        let msi = d.join("device").join("msi_irqs");
        fs::create_dir_all(&msi).unwrap();
        for (i, cpus) in irq_cpus.iter().enumerate() {
            let irq = 100 + i;
            fs::write(msi.join(irq.to_string()), "msix").unwrap();
            let p = proc_irq.join(irq.to_string());
            fs::create_dir_all(&p).unwrap();
            fs::write(p.join("effective_affinity_list"), cpus).unwrap();
        }
        fs::write(d.join("operstate"), "up\n").unwrap();
    }

    #[test]
    fn rps_rss_and_single_queue() {
        let tmp = tempfile::tempdir().unwrap();
        let (sys, irq) = (tmp.path().join("net"), tmp.path().join("irq"));
        let rings = set(&[0, 2, 4, 6]);

        // Single queue, RPS off, interrupt on CPU 3: no spread (the laptop as found).
        nic(&sys, &irq, "single", 1, "00\n", &["3"]);
        let err = spreads(&sys, &irq, "single", &rings).unwrap_err();
        assert!(err.contains("1 receive queue"), "{err}");

        // RPS over all CPUs: spread.
        nic(&sys, &irq, "rps_all", 1, "ff\n", &["3"]);
        spreads(&sys, &irq, "rps_all", &rings).unwrap();
        // RPS over only some ring CPUs: no.
        nic(&sys, &irq, "rps_some", 1, "05\n", &["3"]);
        assert!(spreads(&sys, &irq, "rps_some", &rings).is_err());

        // RSS: 4 queues, interrupts on the ring CPUs: spread; on other CPUs: no.
        nic(&sys, &irq, "rss", 4, "00", &["0", "2", "4", "6"]);
        spreads(&sys, &irq, "rss", &rings).unwrap();
        nic(&sys, &irq, "rss_off", 4, "00", &["1", "1", "3", "3"]);
        assert!(spreads(&sys, &irq, "rss_off", &rings).is_err());

        // A wildcard address checks every physical interface that is up.
        let names = interfaces(&[], &sys).unwrap();
        assert_eq!(names.len(), 5, "{names:?}");
        fs::create_dir_all(sys.join("bridge0")).unwrap();
        fs::write(sys.join("bridge0").join("operstate"), "up").unwrap();
        assert!(!interfaces(&[], &sys)
            .unwrap()
            .contains(&"bridge0".to_string()));
    }

    #[test]
    fn loopback_and_this_host() {
        let lo: SocketAddr = "127.0.0.1:80".parse().unwrap();
        let err = host_spreads_rx(&[lo], &[0, 1]).unwrap_err();
        assert!(err.contains("loopback"), "{err}");
        // The real host: either answer is fine, the call must not fail to run.
        let any: SocketAddr = "0.0.0.0:80".parse().unwrap();
        println!("this host: {:?}", host_spreads_rx(&[any], &[0, 1]));
        assert_eq!(
            interface_of("127.0.0.1".parse().unwrap()).as_deref(),
            Some("lo")
        );
    }
}
