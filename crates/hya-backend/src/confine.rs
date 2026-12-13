//! Native pre-Tokio self-sandboxing launcher (`hya __confine`).
use std::ffi::OsString;

pub(crate) fn maybe_run() {
    let mut a = std::env::args_os().skip(1);
    if a.next().as_deref() == Some(std::ffi::OsStr::new("__confine")) {
        run_confine(&a.collect::<Vec<_>>());
    }
}

fn die(code: i32, msg: impl std::fmt::Display) -> ! {
    eprintln!("{msg}");
    std::process::exit(code);
}

#[cfg(any(target_os = "linux", target_os = "macos"))]
fn run_confine(args: &[OsString]) -> ! {
    use std::{ffi::CString, fs, io::Error as IoErr, os::unix::ffi::OsStrExt as _, path::Path};

    let sep = args
        .iter()
        .position(|a| a == "--")
        .filter(|&i| i + 1 < args.len())
        .unwrap_or_else(|| {
            die(
                97,
                "usage: hya __confine <readable>... -- <program> <args>...",
            )
        });
    let prog = &args[sep + 1..];
    let canon = |r: &OsString, k: &str| {
        fs::canonicalize(Path::new(r)).unwrap_or_else(|e| {
            die(
                97,
                format_args!("cannot resolve {k} {}: {e}", Path::new(r).display()),
            )
        })
    };
    let readable: Vec<_> = args[..sep]
        .iter()
        .map(|r| canon(r, "readable path"))
        .collect();
    let exe = canon(&prog[0], "program");

    restrict(&exe, &readable);

    let cs = |b: &[u8], m: &str| CString::new(b).unwrap_or_else(|_| die(97, m));
    let c_exe = cs(exe.as_os_str().as_bytes(), "program path contains NUL byte");
    let c_args: Vec<_> = prog
        .iter()
        .map(|a| cs(a.as_bytes(), "program argument contains NUL byte"))
        .collect();
    let argv: Vec<_> = c_args
        .iter()
        .map(|s| s.as_ptr())
        .chain([std::ptr::null()])
        .collect();
    unsafe { libc::execve(c_exe.as_ptr(), argv.as_ptr(), [std::ptr::null()].as_ptr()) };
    die(
        98,
        format_args!(
            "execve {} failed ({})",
            exe.display(),
            IoErr::last_os_error()
        ),
    );
}

#[cfg(target_os = "linux")]
fn restrict(exe: &std::path::Path, readable: &[std::path::PathBuf]) {
    use std::{
        ffi::CString,
        fs,
        io::{Error as IoErr, Read as _, Seek as _, SeekFrom},
        os::unix::ffi::OsStrExt as _,
        path::Path,
    };
    const FILE_MASK: u64 = 1 | 2 | 4 | (1 << 14) | (1 << 15);
    #[repr(C, packed)]
    struct PathBeneath(u64, i32);
    #[repr(C)]
    struct Bpf(u16, u8, u8, u32);
    #[repr(C)]
    struct Fprog(u16, *const Bpf);
    let fail = |m: &str| -> ! { die(97, format_args!("{m} ({})", IoErr::last_os_error())) };

    let abi = unsafe { libc::syscall(444, std::ptr::null::<libc::c_void>(), 0usize, 1u32) };
    if abi < 1 {
        fail(
            "Landlock is not available in this kernel; enable CONFIG_SECURITY_LANDLOCK and the landlock LSM",
        );
    }
    let fs_m = ((1u64 << 13) - 1)
        | if abi >= 2 { 1 << 13 } else { 0 }
        | if abi >= 3 { 1 << 14 } else { 0 }
        | if abi >= 5 { 1 << 15 } else { 0 };
    let attr = [fs_m, u64::from(abi >= 4) * 3, u64::from(abi >= 6) * 3];
    let sz: usize = if abi >= 6 {
        24
    } else if abi >= 4 {
        16
    } else {
        8
    };
    let rs = unsafe { libc::syscall(444, attr.as_ptr().cast::<libc::c_void>(), sz, 0u32) } as i32;
    if rs < 0 {
        fail("landlock_create_ruleset failed");
    }
    let allow = |p: &Path, acc: u64| {
        let Ok(c) = CString::new(p.as_os_str().as_bytes()) else {
            return;
        };
        let fd = unsafe { libc::open(c.as_ptr(), libc::O_PATH | libc::O_CLOEXEC) };
        if fd < 0 {
            return;
        }
        let dir = fs::metadata(p).is_ok_and(|m| m.is_dir());
        let rule = PathBeneath(if dir { acc } else { acc & FILE_MASK }, fd);
        let rc = unsafe {
            libc::syscall(
                445,
                rs,
                1u32,
                (&raw const rule).cast::<libc::c_void>(),
                0u32,
            )
        };
        unsafe { libc::close(fd) };
        if rc != 0 {
            fail(&format!("landlock_add_rule {} failed", p.display()));
        }
    };
    for (p, m) in [
        ("/usr", 12),
        ("/lib", 12),
        ("/lib64", 12),
        ("/lib32", 12),
        ("/bin", 12),
        ("/etc/ld.so.cache", 12),
        ("/dev/null", 6),
        ("/dev/urandom", 4),
    ] {
        allow(Path::new(p), m);
    }
    readable.iter().for_each(|p| allow(p, 12));
    if let Some(p) = exe.parent() {
        allow(p, 13);
    }
    if let Some(interp) = read_elf_interp(exe) {
        allow(Path::new(&interp), 5);
        if let Ok(real) = fs::canonicalize(&interp) {
            allow(&real, 5);
        }
    }
    allow(Path::new(&format!("/proc/{}", std::process::id())), 12);

    #[cfg(target_arch = "x86_64")]
    let (audit, s_sock, s_pair): (u32, u32, u32) = (0xc000_003e, 41, 53);
    #[cfg(target_arch = "aarch64")]
    let (audit, s_sock, s_pair): (u32, u32, u32) = (0xc000_00b7, 198, 199);
    #[cfg(not(any(target_arch = "x86_64", target_arch = "aarch64")))]
    die(97, "seccomp filter not defined for this CPU architecture");

    // EPERM for x32 numbers (bit 30), socket, socketpair, and io_uring 425..=427
    // (IORING_OP_SOCKET); everything else is allowed. Mirrored in confine.ts.
    let flt = [
        Bpf(0x20, 0, 0, 4),
        Bpf(0x15, 1, 0, audit),
        Bpf(0x06, 0, 0, 0x8000_0000),
        Bpf(0x20, 0, 0, 0),
        Bpf(0x35, 5, 0, 0x4000_0000),
        Bpf(0x15, 4, 0, s_sock),
        Bpf(0x15, 3, 0, s_pair),
        Bpf(0x35, 0, 1, 425),
        Bpf(0x25, 0, 1, 427),
        Bpf(0x06, 0, 0, 0x7fff_0000),
        Bpf(0x06, 0, 0, 0x0005_0001),
    ];
    let fp = Fprog(flt.len() as u16, flt.as_ptr());
    if unsafe { libc::prctl(libc::PR_SET_NO_NEW_PRIVS, 1, 0, 0, 0) } != 0 {
        fail("no_new_privs failed");
    }
    let restricted = unsafe { libc::syscall(446, rs, 0u32) };
    unsafe { libc::close(rs) };
    if restricted != 0 {
        fail("landlock_restrict_self failed");
    }
    if unsafe {
        libc::prctl(
            libc::PR_SET_SECCOMP,
            libc::SECCOMP_MODE_FILTER,
            &raw const fp,
            0,
            0,
        )
    } != 0
    {
        fail("seccomp filter failed");
    }

    fn read_elf_interp(path: &Path) -> Option<String> {
        let (mut f, mut h) = (fs::File::open(path).ok()?, [0u8; 64]);
        f.read_exact(&mut h).ok()?;
        (&h[..6] == b"\x7fELF\x02\x01").then_some(())?;
        let u64le = |b: &[u8]| Some(u64::from_le_bytes(b.try_into().ok()?));
        let u16le = |b: &[u8]| Some(u16::from_le_bytes(b.try_into().ok()?) as usize);
        let (off, esz, n) = (
            u64le(&h[0x20..0x28])?,
            u16le(&h[0x36..0x38])?,
            u16le(&h[0x38..0x3a])?,
        );
        (esz >= 40 && n <= 1024).then_some(())?;
        let mut ph = vec![0u8; esz * n];
        f.seek(SeekFrom::Start(off)).ok()?;
        f.read_exact(&mut ph).ok()?;
        let p = ph
            .chunks_exact(esz)
            .find(|c| c[..4] == 3u32.to_le_bytes())?;
        let (po, sz) = (u64le(&p[8..16])?, u64le(&p[32..40])? as usize);
        (sz > 0 && sz <= 4096).then_some(())?;
        let mut buf = vec![0u8; sz];
        f.seek(SeekFrom::Start(po)).ok()?;
        f.read_exact(&mut buf).ok()?;
        let end = buf.iter().position(|b| *b == 0).unwrap_or(buf.len());
        String::from_utf8(buf[..end].to_vec()).ok()
    }
}

#[cfg(target_os = "macos")]
fn restrict(exe: &std::path::Path, readable: &[std::path::PathBuf]) {
    use std::{
        ffi::{CStr, CString, c_char},
        path::Path,
    };

    unsafe extern "C" {
        fn sandbox_init(profile: *const c_char, flags: u64, error: *mut *mut c_char) -> i32;
        fn sandbox_free_error(error: *mut c_char);
    }

    // Keep the profile and path quoting in sync with confineDarwin in confine.ts.
    let quote = |path: &Path| {
        serde_json::to_string(path).unwrap_or_else(|_| die(97, "sandbox paths must be UTF-8"))
    };
    let paths = readable
        .iter()
        .map(|p| format!("(subpath {})", quote(p)))
        .collect::<String>();
    let profile = format!(
        r#"(version 1)
        (deny default)
        (allow process-exec (literal {exe}))
        (allow process-fork)
        (allow signal (target self))
        (allow sysctl-read)
        (allow mach-lookup)
        (allow ipc-posix-shm)
        (allow file-read-metadata)
        (allow file-read* (literal "/") (literal {exe})
            (subpath "/usr/lib") (subpath "/usr/share") (subpath "/System")
            (subpath "/Library/Apple") (subpath "/private/var/db") (subpath "/dev")
            {paths})
        (allow file-write* (literal "/dev/null"))"#,
        exe = quote(exe),
    );
    let profile = CString::new(profile).unwrap_or_else(|_| die(97, "invalid sandbox profile"));
    let mut error = std::ptr::null_mut();
    // SAFETY: the NUL-terminated profile and output pointer live through the call.
    if unsafe { sandbox_init(profile.as_ptr(), 0, &mut error) } != 0 {
        if error.is_null() {
            die(
                97,
                format_args!("sandbox_init failed: {}", std::io::Error::last_os_error()),
            );
        }
        // SAFETY: sandbox_init returned an allocated C string. Copy before freeing it.
        let message = unsafe { CStr::from_ptr(error) }
            .to_string_lossy()
            .into_owned();
        unsafe { sandbox_free_error(error) };
        die(97, format_args!("sandbox_init failed: {message}"));
    }
}

#[cfg(not(any(target_os = "linux", target_os = "macos")))]
fn run_confine(_: &[OsString]) -> ! {
    die(
        97,
        "native hya __confine is only supported on Linux and macOS",
    );
}
