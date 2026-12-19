//! CPU profiles of this node: samples every thread's stack 99 times a second for a while, then
//! reports the functions that held the CPU and a flame graph of the stacks: none without samples.
//!
//! A timer on the process's CPU time raises SIGPROF in a thread that is running. The handler
//! unwinds that thread's stack into memory set aside beforehand; names are looked up once the
//! recording is over.

use std::{
    collections::{BTreeMap, HashMap, HashSet},
    ffi::{CStr, c_int, c_void},
    fmt::Write as _,
    sync::{
        Mutex, TryLockError,
        atomic::{AtomicPtr, AtomicU64, AtomicUsize, Ordering::SeqCst},
    },
    time::Duration,
};

use hyper::StatusCode;
use serde_json::{Value, json};

use crate::s3::{S3Error, esc};

const HZ: u64 = 99;
const MAX_DEPTH: usize = 128;
/// Words before a sample's frames: their number, then the thread's name.
const HEAD: usize = 3;

/// Profiles for `seconds`; one profile runs at a time.
pub fn record(seconds: u64) -> Result<Value, S3Error> {
    static ONE: Mutex<()> = Mutex::new(());
    let _one = match ONE.try_lock() {
        Ok(g) => g,
        Err(TryLockError::Poisoned(g)) => g.into_inner(),
        Err(TryLockError::WouldBlock) => return Err(S3Error::new(StatusCode::CONFLICT, "ProfileRunning", "Another CPU profile is running on this node: wait for it to end")),
    };
    let objects = objects();
    let samples = sample(seconds, &objects).map_err(|e| S3Error::internal(format!("starting the CPU profile: {e}")))?;
    Ok(report(seconds, &stacks(&samples, &objects)))
}

/// A stack's frames, innermost last and the thread's name first, with how often it was seen.
type Stacks = HashMap<Vec<String>, u64>;

fn report(seconds: u64, stacks: &Stacks) -> Value {
    // Self: samples whose innermost frame is the function. Total: samples it is anywhere in.
    let (mut own, mut total, mut samples) = (HashMap::<&str, u64>::new(), HashMap::<&str, u64>::new(), 0);
    for (stack, n) in stacks {
        samples += n;
        let frames = &stack[1..];
        if let Some(leaf) = frames.last() {
            *own.entry(leaf).or_default() += n;
        }
        for name in frames.iter().collect::<HashSet<_>>() {
            *total.entry(name).or_default() += n;
        }
    }
    let mut top: Vec<_> = own.into_iter().collect();
    top.sort_by(|a, b| b.1.cmp(&a.1).then_with(|| a.0.cmp(b.0)));
    let top: Vec<Value> = top.into_iter().take(40).map(|(f, n)| json!({"function": f, "self": n, "total": total[f]})).collect();
    json!({"seconds": seconds, "hz": HZ, "samples": samples, "top": top, "flamegraph": (samples > 0).then(|| flamegraph(stacks))})
}

/// Samples as the handler writes them, one after another: `HEAD` words, then the address of each
/// frame, innermost first.
struct Samples {
    words: Box<[AtomicU64]>,
    used: AtomicUsize,
    /// Code a thread may hold the loader's or the allocator's lock in, which unwinding could
    /// wait for: samples there are dropped.
    skip: Vec<(usize, usize)>,
}

/// Where the handler writes; null when no profile is running.
static ACTIVE: AtomicPtr<Samples> = AtomicPtr::new(std::ptr::null_mut());
/// Handlers running, which may be using `ACTIVE`.
static RUNNING: AtomicUsize = AtomicUsize::new(0);

fn sample(seconds: u64, objects: &[Object]) -> std::io::Result<Samples> {
    let cpus = std::thread::available_parallelism().map_or(1, |n| n.get());
    let words = (seconds * HZ) as usize * cpus * (HEAD + MAX_DEPTH);
    let samples = Samples {
        // SAFETY: zero is a valid AtomicU64. Zeroed, so that memory no sample reaches is never touched.
        words: unsafe { Box::new_zeroed_slice(words).assume_init() },
        used: AtomicUsize::new(0),
        skip: objects.iter().filter(|o| ["libc", "libgcc", "pthread", "vdso"].iter().any(|l| o.name.contains(l))).flat_map(|o| o.code.clone()).collect(),
    };
    // The first unwind loads what it needs, which the handler must not.
    let mut stack = Stack { pc: 0, frames: [0; MAX_DEPTH], len: 0 };
    stack.unwind();
    // The handler stays for good: a signal still pending after the timer stops would otherwise
    // end the process.
    // SAFETY: the action is fully set, and its handler is async-signal-safe (see there).
    unsafe {
        let mut action: libc::sigaction = std::mem::zeroed();
        action.sa_sigaction = on_signal as *const () as usize;
        action.sa_flags = libc::SA_SIGINFO | libc::SA_RESTART;
        libc::sigemptyset(&mut action.sa_mask);
        if libc::sigaction(libc::SIGPROF, &action, std::ptr::null_mut()) != 0 {
            return Err(std::io::Error::last_os_error());
        }
    }
    ACTIVE.store((&raw const samples).cast_mut(), SeqCst);
    let started = timer(1_000_000 / HZ);
    if started.is_ok() {
        std::thread::sleep(Duration::from_secs(seconds));
    }
    let stopped = timer(0);
    // Handlers that start from here on find no profile; those that found one finish with it.
    ACTIVE.store(std::ptr::null_mut(), SeqCst);
    while RUNNING.load(SeqCst) > 0 {
        std::thread::yield_now();
    }
    started.and(stopped).map(|()| samples)
}

/// Raises SIGPROF every `micros` of CPU time the process uses; never, for 0.
fn timer(micros: u64) -> std::io::Result<()> {
    let every = libc::timeval { tv_sec: 0, tv_usec: micros as libc::suseconds_t };
    let spec = libc::itimerval { it_interval: every, it_value: every };
    // SAFETY: `spec` is valid for the call.
    match unsafe { libc::setitimer(libc::ITIMER_PROF, &spec, std::ptr::null_mut()) } {
        0 => Ok(()),
        _ => Err(std::io::Error::last_os_error()),
    }
}

/// Runs between any two instructions of any thread, so it takes no lock, allocates nothing and
/// cannot panic. Unwinding is the exception, as in any in-process profiler: the loader's lock,
/// which older C libraries take for it, is not held in code outside `skip`.
extern "C" fn on_signal(_: c_int, _: *mut libc::siginfo_t, context: *mut c_void) {
    // SAFETY: errno is the thread's own; the interrupted code must find it as it was.
    let errno = unsafe { *libc::__errno_location() };
    RUNNING.fetch_add(1, SeqCst);
    // SAFETY: `sample` keeps what ACTIVE points to alive until RUNNING is back to 0.
    if let Some(samples) = unsafe { ACTIVE.load(SeqCst).as_ref() } {
        // SAFETY: the kernel passes a ucontext_t to a handler set with SA_SIGINFO.
        samples.take(unsafe { interrupted_at(&*context.cast::<libc::ucontext_t>()) });
    }
    RUNNING.fetch_sub(1, SeqCst);
    // SAFETY: as above.
    unsafe { *libc::__errno_location() = errno };
}

#[cfg(target_arch = "x86_64")]
fn interrupted_at(context: &libc::ucontext_t) -> usize {
    context.uc_mcontext.gregs[libc::REG_RIP as usize] as usize
}

#[cfg(target_arch = "aarch64")]
fn interrupted_at(context: &libc::ucontext_t) -> usize {
    context.uc_mcontext.pc as usize
}

impl Samples {
    fn take(&self, pc: usize) {
        if self.skip.iter().any(|&(from, to)| (from..to).contains(&pc)) {
            return;
        }
        let mut stack = Stack { pc, frames: [0; MAX_DEPTH], len: 0 };
        stack.unwind();
        if stack.len == 0 {
            (stack.frames[0], stack.len) = (pc as u64, 1);
        }
        let mut name = [0u64; 2];
        // SAFETY: the kernel writes at most 16 bytes of name.
        unsafe { libc::prctl(libc::PR_GET_NAME, name.as_mut_ptr()) };
        let at = self.used.fetch_add(HEAD + stack.len, SeqCst);
        // Full: the rest of the profile is lost, which takes more CPUs than the process had at
        // the start.
        let Some(to) = self.words.get(at..at + HEAD + stack.len) else { return };
        for (to, word) in to.iter().zip([stack.len as u64].iter().chain(&name).chain(&stack.frames)) {
            to.store(*word, SeqCst);
        }
    }
}

struct Stack {
    /// The instruction the signal interrupted: frames inside it are the handler's own.
    pc: usize,
    frames: [u64; MAX_DEPTH],
    len: usize,
}

unsafe extern "C" {
    fn _Unwind_Backtrace(each: extern "C" fn(*mut c_void, *mut c_void) -> c_int, arg: *mut c_void) -> c_int;
    fn _Unwind_GetIPInfo(context: *mut c_void, before: *mut c_int) -> usize;
}

impl Stack {
    fn unwind(&mut self) {
        extern "C" fn each(context: *mut c_void, stack: *mut c_void) -> c_int {
            const GO_ON: c_int = 0;
            const STOP: c_int = 5;
            // SAFETY: `unwind` passes itself, and nothing else uses it meanwhile.
            let stack = unsafe { &mut *stack.cast::<Stack>() };
            let mut before = 0;
            // SAFETY: the unwinder passes a context valid for this call.
            let ip = unsafe { _Unwind_GetIPInfo(context, &mut before) };
            if stack.len == 0 && ip != stack.pc {
                return GO_ON;
            }
            // Whatever started the thread has no caller.
            if ip == 0 {
                return STOP;
            }
            let Some(slot) = stack.frames.get_mut(stack.len) else { return STOP };
            // A caller's address is the instruction after its call, maybe another function's.
            *slot = ip.wrapping_sub((before == 0) as usize) as u64;
            stack.len += 1;
            GO_ON
        }
        // SAFETY: `each` matches the unwinder's callback, and `self` outlives the call.
        unsafe { _Unwind_Backtrace(each, (&raw mut *self).cast()) };
    }
}

/// The program, or a library it has loaded.
struct Object {
    name: String,
    /// What to add to an address in its file for the one in memory.
    base: usize,
    code: Vec<(usize, usize)>,
}

fn objects() -> Vec<Object> {
    unsafe extern "C" fn each(info: *mut libc::dl_phdr_info, _: libc::size_t, out: *mut c_void) -> c_int {
        // SAFETY: the loader passes a valid entry, and `out` is the vector below.
        let (info, out) = unsafe { (&*info, &mut *out.cast::<Vec<Object>>()) };
        // SAFETY: the loader's names end in a zero, and the headers are as many as it says.
        let (name, headers) = unsafe { (if info.dlpi_name.is_null() { c"" } else { CStr::from_ptr(info.dlpi_name) }, if info.dlpi_phnum == 0 { &[] } else { std::slice::from_raw_parts(info.dlpi_phdr, info.dlpi_phnum as usize) }) };
        let base = info.dlpi_addr as usize;
        // The program itself comes first, without a name.
        let name = if out.is_empty() { "/proc/self/exe".into() } else { name.to_string_lossy().into_owned() };
        let code = headers.iter().filter(|h| h.p_type == libc::PT_LOAD && h.p_flags & libc::PF_X != 0).map(|h| (base.wrapping_add(h.p_vaddr as usize), base.wrapping_add((h.p_vaddr + h.p_memsz) as usize))).collect();
        out.push(Object { name, base, code });
        0
    }
    let mut out = Vec::new();
    // SAFETY: `each` matches the loader's callback, and `out` outlives the call.
    unsafe { libc::dl_iterate_phdr(Some(each), (&raw mut out).cast()) };
    out
}

fn stacks(samples: &Samples, objects: &[Object]) -> Stacks {
    let words: Vec<u64> = samples.words[..samples.used.load(SeqCst).min(samples.words.len())].iter().map(|w| w.load(SeqCst)).collect();
    let mut raw = HashMap::<&[u64], u64>::new();
    let mut rest = &words[..];
    // A sample that did not fit left its place zero.
    while let Some(sample) = rest.first().filter(|n| **n > 0).and_then(|n| rest.get(..HEAD + *n as usize)) {
        *raw.entry(&sample[1..]).or_default() += 1;
        rest = &rest[sample.len()..];
    }
    let symbols: Vec<_> = objects.iter().map(|o| if raw.is_empty() { Vec::new() } else { std::fs::read(&o.name).ok().and_then(|f| symbols(&f)).unwrap_or_default() }).collect();
    let mut names = HashMap::<u64, String>::new();
    let mut out = Stacks::new();
    for (sample, n) in raw {
        let thread: Vec<u8> = sample[..HEAD - 1].iter().flat_map(|w| w.to_ne_bytes()).take_while(|b| *b != 0).collect();
        let frames = sample[HEAD - 1..].iter().rev().map(|ip| names.entry(*ip).or_insert_with(|| name_of(*ip as usize, objects, &symbols)).clone());
        *out.entry(std::iter::once(String::from_utf8_lossy(&thread).into_owned()).chain(frames).collect()).or_default() += n;
    }
    out
}

/// The function at `ip`, or else the file it is in.
fn name_of(ip: usize, objects: &[Object], symbols: &[Vec<Symbol>]) -> String {
    let Some((o, symbols)) = objects.iter().zip(symbols).find(|(o, _)| o.code.iter().any(|&(from, to)| (from..to).contains(&ip))) else { return "[unknown]".into() };
    let at = ip.wrapping_sub(o.base) as u64;
    match symbols[..symbols.partition_point(|s| s.start <= at)].last() {
        // Hand-written assembly may not say how long it is.
        Some(s) if s.len == 0 || at - s.start < s.len => format!("{:#}", rustc_demangle::demangle(&s.name)),
        _ => format!("[{}]", o.name.rsplit('/').next().unwrap_or_default()),
    }
}

pub(crate) struct Symbol {
    start: u64,
    len: u64,
    name: String,
}

/// The functions an ELF file names, in order of address: of the full symbol table, or, in a
/// stripped library, of the one for the loader.
pub(crate) fn symbols(file: &[u8]) -> Option<Vec<Symbol>> {
    fn int(b: &[u8], at: usize, len: usize) -> Option<u64> {
        Some(b.get(at..at.checked_add(len)?)?.iter().rev().fold(0, |n, b| n << 8 | u64::from(*b)))
    }
    // 64-bit and little-endian, as the platforms objelith runs on are.
    if file.get(..6)? != b"\x7fELF\x02\x01" {
        return None;
    }
    let (table, size, count) = (int(file, 0x28, 8)? as usize, int(file, 0x3a, 2)? as usize, int(file, 0x3c, 2)? as usize);
    let section = |i: usize| file.get(table.checked_add(i.checked_mul(size)?)?..)?.get(..size);
    let data = |s: &[u8]| file.get(int(s, 24, 8)? as usize..)?.get(..int(s, 32, 8)? as usize);
    let of_type = |t: u64| (0..count).filter_map(section).find(|s| int(s, 4, 4) == Some(t));
    let (symtab, dynsym) = (2, 11);
    let found = of_type(symtab).or_else(|| of_type(dynsym))?;
    let strings = data(section(int(found, 40, 4)? as usize)?)?;
    let mut out: Vec<Symbol> = data(found)?
        .as_chunks::<24>()
        .0
        .iter()
        .filter_map(|s| {
            let (function, defined, start) = (s[4] & 15 == 2, s[6..8] != [0, 0], int(s, 8, 8)?);
            let name = CStr::from_bytes_until_nul(strings.get(int(s, 0, 4)? as usize..)?).ok()?;
            (function && defined && !name.is_empty()).then(|| Symbol { start, len: int(s, 16, 8).unwrap_or(0), name: name.to_string_lossy().into_owned() })
        })
        .collect();
    out.sort_by_key(|s| s.start);
    Some(out)
}

#[derive(Default)]
struct Node<'a> {
    samples: u64,
    callees: BTreeMap<&'a str, Node<'a>>,
}

const WIDTH: f64 = 1200.0;
const ROW: usize = 17;

/// An SVG of the stacks: a box for each function, as wide as its share of the samples, above its
/// caller. Clicking a box zooms to it, clicking the lowest one zooms out, and Ctrl-F searches.
fn flamegraph(stacks: &Stacks) -> String {
    let mut root = Node::default();
    for (stack, n) in stacks {
        root.samples += n;
        let mut node = &mut root;
        for name in stack {
            node = node.callees.entry(name).or_default();
            node.samples += n;
        }
    }
    fn draw(out: &mut String, name: &str, node: &Node, x: f64, depth: usize, all: u64, height: usize) {
        let width = node.samples as f64 * WIDTH / all as f64;
        // Boxes too thin to see would only make the file larger.
        if width < 0.2 {
            return;
        }
        let (y, percent) = (height - ROW * (depth + 1), node.samples as f64 * 100.0 / all as f64);
        let hue = name.bytes().fold(0u32, |h, b| h.wrapping_mul(31).wrapping_add(b.into())) % 45 + 10;
        let chars = ((width - 6.0) / 7.3).max(0.0) as usize;
        let label: String = if chars < 3 { String::new() } else if name.chars().count() <= chars { name.into() } else { name.chars().take(chars - 2).chain("..".chars()).collect() };
        writeln!(
            out,
            r#"<g data-x="{x:.2}" data-w="{width:.2}"><title>{} ({} samples, {percent:.2}%)</title><rect x="{x:.2}" y="{y}" width="{width:.2}" height="{}" fill="hsl({hue},85%,65%)"/><text x="{:.2}" y="{}">{}</text></g>"#,
            esc(name),
            node.samples,
            ROW - 1,
            x + 3.0,
            y + 12,
            esc(&label)
        )
        .expect("writing to a String");
        let mut x = x;
        for (name, callee) in &node.callees {
            draw(out, name, callee, x, depth + 1, all, height);
            x += callee.samples as f64 * WIDTH / all as f64;
        }
    }
    let height = ROW * (stacks.keys().map(Vec::len).max().unwrap_or(0) + 1);
    let mut out = format!(
        r#"<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 {WIDTH} {height}" font-family="monospace" font-size="12"><style>g:hover rect{{stroke:#000}}text{{pointer-events:none}}g{{cursor:pointer}}</style><rect width="100%" height="100%" fill="white"/>
"#
    );
    draw(&mut out, "all", &root, 0.0, 0, root.samples.max(1), height);
    out += ZOOM;
    out + "</svg>\n"
}

const ZOOM: &str = r#"<script><![CDATA[
const boxes = [...document.querySelectorAll('g')].map((g) => ({ g, x: +g.dataset.x, w: +g.dataset.w, name: g.querySelector('title').textContent.replace(/ \(\d+ samples.*/, '') }))
const zoom = (to) => boxes.forEach(({ g, x, w, name }) => {
  const left = Math.max(0, ((x - to.x) * 1200) / to.w), right = Math.min(1200, ((x + w - to.x) * 1200) / to.w)
  g.style.display = right - left < 0.2 ? 'none' : ''
  const [rect, text] = [g.querySelector('rect'), g.querySelector('text')], chars = Math.floor((right - left - 6) / 7.3)
  rect.setAttribute('x', left), rect.setAttribute('width', Math.max(0, right - left)), text.setAttribute('x', left + 3)
  text.textContent = chars < 3 ? '' : name.length <= chars ? name : name.slice(0, chars - 2) + '..'
})
boxes.forEach((b) => b.g.addEventListener('click', () => zoom(b)))
addEventListener('keydown', (e) => {
  if (!(e.ctrlKey || e.metaKey) || e.key !== 'f') return
  e.preventDefault()
  const find = prompt('Highlight functions whose name contains')?.toLowerCase()
  boxes.forEach(({ g, name }) => (g.querySelector('rect').style.fill = find && name.toLowerCase().includes(find) ? '#c6f' : ''))
})
]]></script>
"#;

#[cfg(test)]
mod tests {
    use super::*;

    /// The only test that records: one profile runs at a time, which it checks too.
    #[test]
    fn a_profile_samples_a_busy_thread() {
        use std::sync::atomic::{AtomicBool, Ordering};
        static STOP: AtomicBool = AtomicBool::new(false);
        // Arithmetic only: samples in the clock's vdso code are dropped.
        let busy = std::thread::spawn(|| {
            let mut x = 0u64;
            while !STOP.load(Ordering::Relaxed) {
                for _ in 0..10_000 {
                    x = std::hint::black_box(x.wrapping_mul(6364136223846793005).wrapping_add(1));
                }
            }
            x
        });
        let second = std::thread::spawn(|| {
            std::thread::sleep(Duration::from_millis(500));
            record(0)
        });
        let p = record(1).unwrap();
        assert!(matches!(second.join().unwrap(), Err(e) if e.code == "ProfileRunning"));
        STOP.store(true, Ordering::Relaxed);
        busy.join().unwrap();
        assert!(p["samples"].as_i64().unwrap() > 20, "{}", p["samples"]);
        assert!(p["flamegraph"].as_str().unwrap().contains("<svg"));
        // The busy closure is named, and so are its callers, without their hashes.
        let name = "objelith::profile::tests::a_profile_samples_a_busy_thread::{closure#0}";
        let legacy = "objelith::profile::tests::a_profile_samples_a_busy_thread::{{closure}}";
        let f = p["top"].as_array().unwrap().iter().find(|f| f["function"] == name || f["function"] == legacy).unwrap_or_else(|| panic!("{}", p["top"]));
        assert!(f["total"].as_u64().unwrap() > 20, "{f}");
    }

    #[test]
    fn a_flame_graph_stacks_callees_on_callers() {
        let stack = |s: &[&str]| s.iter().map(|s| s.to_string()).collect::<Vec<_>>();
        let stacks = Stacks::from([(stack(&["worker", "main", "a<T>"]), 3), (stack(&["worker", "main"]), 1)]);
        let r = report(1, &stacks);
        assert_eq!((&r["samples"], &r["top"][0]), (&json!(4), &json!({"function": "a<T>", "self": 3, "total": 3})));
        assert_eq!(r["top"][1], json!({"function": "main", "self": 1, "total": 4}));
        let svg = r["flamegraph"].as_str().unwrap();
        assert!(svg.contains(r#"<title>main (4 samples, 100.00%)</title><rect x="0.00" y="17" width="1200.00""#), "{svg}");
        assert!(svg.contains(r#"<title>a&lt;T&gt; (3 samples, 75.00%)</title><rect x="0.00" y="0" width="900.00""#), "{svg}");
        assert!(report(1, &Stacks::new())["flamegraph"].is_null());
    }

    #[test]
    fn addresses_are_named_by_the_function_around_them() {
        let symbol = |start, len, name: &str| Symbol { start, len, name: name.into() };
        let objects = [Object { name: "/proc/self/exe".into(), base: 0x1000, code: vec![(0x1000, 0x2000)] }, Object { name: "/usr/lib/libx.so.1".into(), base: 0x8000, code: vec![(0x8000, 0x9000)] }];
        let symbols = [vec![symbol(0x10, 0x10, "_ZN3abc3defE"), symbol(0x40, 0, "asm"), symbol(0x80, u64::MAX, "broken")], vec![]];
        let name = |ip| name_of(ip, &objects, &symbols);
        assert_eq!((name(0x1010), name(0x101f), name(0x1020), name(0x1005)), ("abc::def".into(), "abc::def".into(), "[exe]".into(), "[exe]".into()));
        assert_eq!((name(0x1050), name(0x1fff)), ("asm".into(), "broken".into()));
        assert_eq!((name(0x8005), name(0x7000)), ("[libx.so.1]".into(), "[unknown]".into()));
    }

    /// A graph of any stacks is well-formed, and its boxes lie within it.
    #[test]
    fn fuzz_flame_graphs() {
        crate::fuzz::run("fuzz_flame_graphs", 100, |rng| {
            let names = ["main", "a<T>::b", "x & y", "\"q\"", "]]>", "名前", "</svg>", ""];
            let stacks: Stacks = (0..1 + rng.below(20)).map(|_| ((0..1 + rng.below(12)).map(|_| names[rng.below(names.len())].to_owned()).collect(), 1 + rng.below(9) as u64)).collect();
            let r = report(1, &stacks);
            assert_eq!(r["samples"], stacks.values().sum::<u64>());
            let svg = r["flamegraph"].as_str().unwrap();
            let boxes = &svg[svg.find("<g ").unwrap()..svg.find("<script>").unwrap()];
            for g in boxes.lines() {
                let number = |k: &str| g.split_once(&format!("{k}=\"")).unwrap().1.split('"').next().unwrap().parse::<f64>().unwrap();
                assert!(number("data-x") >= 0.0 && number("data-x") + number("data-w") <= WIDTH + 0.02 && number(" y") >= 0.0, "{g}");
                let title = g.split_once("<title>").unwrap().1.split_once("</title>").unwrap().0;
                let name = crate::s3::xml_unescape(title).unwrap();
                let name = name.rsplit_once(" (").unwrap().0;
                assert!(name == "all" || names.contains(&name), "{g}");
                assert_eq!((g.matches('<').count(), g.matches('>').count()), (7, 7), "{g}");
            }
        });
    }

    #[test]
    fn broken_elf_files_name_nothing() {
        let exe = std::fs::read("/proc/self/exe").unwrap();
        assert!(symbols(&exe).unwrap().iter().any(|s| s.name.contains("broken_elf_files")));
        for n in [0, 5, 6, 40, 64, 4096, exe.len() / 2, exe.len() - 1] {
            let _ = symbols(&exe[..n]);
        }
        let mut bad = exe[..4096].to_vec();
        bad[0x28..0x3e].fill(0xff);
        assert!(symbols(&bad).is_none());
    }
}
