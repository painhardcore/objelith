//! Diagnostics bundles: a zip of what an operator is asked for when reporting a problem. Each
//! node reports its system and disks, its settings from the environment with secrets hidden, its recent
//! messages and the last minutes of graph data, through `GET /_node/v1/diag`; the node asked for
//! the bundle adds the cluster's state, its metrics and, if asked, a CPU profile.

use std::io::Write;
use std::path::{Path, PathBuf};

use serde_json::{Value, json};

use crate::settings;

/// This node's report, with its data directories `dirs`: `system`, `disks`, `environment`,
/// `logs` and `history`.
pub fn node(dirs: &[PathBuf]) -> Value {
    let read = |path: &str| std::fs::read_to_string(path).ok();
    let field = |text: &Option<String>, name: &str| text.as_deref()?.lines().find_map(|l| Some(l.strip_prefix(name)?.trim_start().strip_prefix(':')?.trim().to_owned()));
    let (meminfo, status) = (read("/proc/meminfo"), read("/proc/self/status"));
    let environment: serde_json::Map<String, Value> = std::env::vars()
        .filter(|(k, _)| k.starts_with("OBJELITH_"))
        .map(|(k, v)| {
            let v = if settings::secret(&k) { "(hidden)".to_owned() } else { without_userinfo(&v) };
            (k, Value::String(v))
        })
        .collect();
    json!({
        "system": {
            "version": env!("CARGO_PKG_VERSION"),
            "host": read("/proc/sys/kernel/hostname").map(|h| h.trim().to_owned()),
            "os": read("/etc/os-release").and_then(|t| t.lines().find_map(|l| Some(l.strip_prefix("PRETTY_NAME=")?.trim_matches('"').to_owned()))),
            "kernel": read("/proc/sys/kernel/osrelease").map(|k| k.trim().to_owned()),
            "arch": std::env::consts::ARCH,
            "cpus": std::thread::available_parallelism().map(|n| n.get()).ok(),
            "cpu_model": field(&read("/proc/cpuinfo"), "model name"),
            "load": read("/proc/loadavg").map(|l| l.split_whitespace().take(3).collect::<Vec<_>>().join(" ")),
            "memory_total": field(&meminfo, "MemTotal"),
            "memory_available": field(&meminfo, "MemAvailable"),
            "pid": std::process::id(),
            "resident": field(&status, "VmRSS"),
            "threads": field(&status, "Threads"),
            "open_files": std::fs::read_dir("/proc/self/fd").map(Iterator::count).ok(),
        },
        "disks": dirs.iter().map(|d| disk(d)).collect::<Vec<_>>(),
        "environment": environment,
        "logs": crate::log::recent(),
        "history": crate::metrics::history(),
    })
}

/// Where `dir` lives: the mount holding it, as `/proc/self/mountinfo` has it, the model of the
/// device under that, and the file system's space.
fn disk(dir: &Path) -> Value {
    let path = std::fs::canonicalize(dir).unwrap_or_else(|_| dir.to_owned());
    let mounts = std::fs::read_to_string("/proc/self/mountinfo").unwrap_or_default();
    // Fields: id, parent, major:minor, root, mount point, options, ...; then after " - ":
    // file system type, source, super options. The last of equal mount points is on top.
    let mount = mounts
        .lines()
        .filter_map(|l| {
            let (left, right) = l.split_once(" - ")?;
            let (f, r): (Vec<&str>, Vec<&str>) = (left.split(' ').collect(), right.split(' ').collect());
            Some((*f.get(4)?, *f.get(2)?, *f.get(5)?, *r.first()?, *r.get(1)?))
        })
        .filter(|m| path.starts_with(m.0))
        .max_by_key(|m| m.0.len());
    let model = mount.and_then(|m| {
        let sys = format!("/sys/dev/block/{}", m.1);
        // A partition's device is its parent's.
        [format!("{sys}/device/model"), format!("{sys}/../device/model")].iter().find_map(|p| std::fs::read_to_string(p).ok()).map(|s| s.trim().to_owned())
    });
    let space = crate::erasure::free_bytes(&path).ok();
    json!({
        "path": dir,
        "mount_point": mount.map(|m| m.0),
        "fs_type": mount.map(|m| m.3),
        "device": mount.map(|m| m.4),
        "mount_options": mount.map(|m| m.2),
        "model": model,
        "free_bytes": space.map(|s| s.0),
        "total_bytes": space.map(|s| s.1),
    })
}

/// `text` with the user and password of every URL in it hidden, as in `amqp://user:pw@host`.
pub fn without_userinfo(text: &str) -> String {
    let mut out = String::with_capacity(text.len());
    let mut rest = text;
    while let Some(i) = rest.find("://") {
        let (head, tail) = rest.split_at(i + 3);
        out.push_str(head);
        let authority = tail.find(|c: char| matches!(c, '/' | '"' | ',' | '\\') || c.is_whitespace()).unwrap_or(tail.len());
        rest = match tail[..authority].rfind('@') {
            Some(at) => {
                out.push_str("(hidden)@");
                &tail[at + 1..]
            }
            None => tail,
        };
    }
    out + rest
}

/// A zip archive built in memory, each file deflated.
pub struct Zip {
    out: Vec<u8>,
    central: Vec<u8>,
    count: u16,
    /// MS-DOS time and date every file gets.
    stamp: [u8; 4],
}

impl Zip {
    /// Files dated `unix_ms`, in UTC.
    pub fn new(unix_ms: i64) -> Zip {
        let t = crate::s3::iso8601(unix_ms);
        let n = |range: std::ops::Range<usize>| t[range].parse::<u16>().unwrap_or(0);
        let time = (n(11..13) << 11) | (n(14..16) << 5) | (n(17..19) / 2);
        let date = (n(0..4).saturating_sub(1980) << 9) | (n(5..7) << 5) | n(8..10);
        let mut stamp = [0; 4];
        stamp[..2].copy_from_slice(&time.to_le_bytes());
        stamp[2..].copy_from_slice(&date.to_le_bytes());
        Zip { out: Vec::new(), central: Vec::new(), count: 0, stamp }
    }

    pub fn add(&mut self, name: &str, data: &[u8]) {
        let mut deflate = flate2::write::DeflateEncoder::new(Vec::new(), flate2::Compression::default());
        deflate.write_all(data).expect("writing to memory");
        let packed = deflate.finish().expect("writing to memory");
        let crc = crc_fast::checksum(crc_fast::CrcAlgorithm::Crc32IsoHdlc, data) as u32;
        let offset = self.out.len() as u32;
        // Version 2.0 needed, names in UTF-8, deflated; then the sizes and the name's length.
        let mut common = Vec::with_capacity(26);
        for part in [&20u16.to_le_bytes()[..], &0x0800u16.to_le_bytes(), &8u16.to_le_bytes(), &self.stamp, &crc.to_le_bytes(), &(packed.len() as u32).to_le_bytes(), &(data.len() as u32).to_le_bytes(), &(name.len() as u16).to_le_bytes(), &0u16.to_le_bytes()] {
            common.extend_from_slice(part);
        }
        self.out.extend_from_slice(&0x0403_4b50u32.to_le_bytes());
        self.out.extend_from_slice(&common);
        self.out.extend_from_slice(name.as_bytes());
        self.out.extend_from_slice(&packed);
        self.central.extend_from_slice(&0x0201_4b50u32.to_le_bytes());
        self.central.extend_from_slice(&20u16.to_le_bytes());
        self.central.extend_from_slice(&common);
        // No comment, disk 0, no attributes, then where the file starts.
        self.central.extend_from_slice(&[0; 10]);
        self.central.extend_from_slice(&offset.to_le_bytes());
        self.central.extend_from_slice(name.as_bytes());
        self.count += 1;
    }

    pub fn finish(mut self) -> Vec<u8> {
        let (at, size) = (self.out.len() as u32, self.central.len() as u32);
        self.out.append(&mut self.central);
        self.out.extend_from_slice(&0x0605_4b50u32.to_le_bytes());
        self.out.extend_from_slice(&[0; 4]);
        self.out.extend_from_slice(&self.count.to_le_bytes());
        self.out.extend_from_slice(&self.count.to_le_bytes());
        self.out.extend_from_slice(&size.to_le_bytes());
        self.out.extend_from_slice(&at.to_le_bytes());
        self.out.extend_from_slice(&[0; 2]);
        self.out
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Read;

    #[test]
    fn a_disk_names_its_mount_and_space() {
        let d = disk(&std::env::temp_dir());
        assert!(d["mount_point"].as_str().is_some_and(|m| std::env::temp_dir().canonicalize().unwrap().starts_with(m)), "{d}");
        assert!(d["fs_type"].as_str().is_some_and(|t| !t.is_empty()), "{d}");
        assert!(d["total_bytes"].as_u64().is_some_and(|t| t > 0), "{d}");
    }

    #[test]
    fn zip_files_read_back() {
        let mut zip = Zip::new(1_765_400_000_000);
        zip.add("a.txt", b"hello hello hello");
        zip.add("dir/b.json", b"{}");
        let bytes = zip.finish();
        let u16_at = |i: usize| u16::from_le_bytes([bytes[i], bytes[i + 1]]) as usize;
        let u32_at = |i: usize| u32::from_le_bytes(bytes[i..i + 4].try_into().unwrap()) as usize;
        let end = bytes.len() - 22;
        assert_eq!(u32_at(end), 0x0605_4b50);
        assert_eq!(u16_at(end + 10), 2);
        let mut central = u32_at(end + 16);
        let mut got = Vec::new();
        for _ in 0..2 {
            assert_eq!(u32_at(central), 0x0201_4b50);
            let (size, name_len, offset) = (u32_at(central + 20), u16_at(central + 28), u32_at(central + 42));
            let name = std::str::from_utf8(&bytes[central + 46..central + 46 + name_len]).unwrap().to_owned();
            let data_at = offset + 30 + u16_at(offset + 26);
            let mut data = Vec::new();
            flate2::read::DeflateDecoder::new(&bytes[data_at..data_at + size]).read_to_end(&mut data).unwrap();
            assert_eq!(crc_fast::checksum(crc_fast::CrcAlgorithm::Crc32IsoHdlc, &data) as usize, u32_at(central + 16));
            got.push((name, data));
            central += 46 + name_len;
        }
        assert_eq!(got, [("a.txt".to_owned(), b"hello hello hello".to_vec()), ("dir/b.json".to_owned(), b"{}".to_vec())]);
    }

    #[test]
    fn hides_credentials_in_urls() {
        assert_eq!(without_userinfo("amqp://user:pw@mq:5672/vhost"), "amqp://(hidden)@mq:5672/vhost");
        assert_eq!(without_userinfo("nats://a:b@n1:4222,nats://n2:4222"), "nats://(hidden)@n1:4222,nats://n2:4222");
        assert_eq!(without_userinfo("http://host/path@x"), "http://host/path@x");
        assert_eq!(without_userinfo("plain"), "plain");
        assert_eq!(without_userinfo(r#"{"where":"http://u:p@h:1/x","b":"amqp://h"}"#), r#"{"where":"http://(hidden)@h:1/x","b":"amqp://h"}"#);
    }
}
