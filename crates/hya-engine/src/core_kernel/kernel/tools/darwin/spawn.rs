//! Darwin can pass one extra descriptor atomically without forking the
//! multithreaded host. Keep this launcher specific to the built-in shell:
//! arbitrary Commands (including pre_exec, custom stdio and env_clear)
//! still go through Tokio.
use std::ffi::{CString, c_char};
use std::io;
use std::os::unix::ffi::{OsStrExt as _, OsStringExt as _};
use std::process::Command;

unsafe extern "C" {
    fn posix_spawn_file_actions_addchdir_np(
        actions: *mut libc::posix_spawn_file_actions_t,
        path: *const c_char,
    ) -> i32;
    fn posix_spawn_file_actions_addinherit_np(
        actions: *mut libc::posix_spawn_file_actions_t,
        fd: i32,
    ) -> i32;
}

fn check(code: i32) -> io::Result<()> {
    if code == 0 {
        Ok(())
    } else {
        Err(io::Error::from_raw_os_error(code))
    }
}

fn pointers(values: &[CString]) -> Vec<*mut c_char> {
    values
        .iter()
        .map(|s| s.as_ptr().cast_mut())
        .chain([std::ptr::null_mut()])
        .collect()
}

pub(in super::super) fn shell(cmd: &Command, writer: i32, marker: i32) -> io::Result<u32> {
    let args = std::iter::once(cmd.get_program())
        .chain(cmd.get_args())
        .map(|arg| CString::new(arg.as_bytes()))
        .collect::<Result<Vec<_>, _>>()?;
    let cwd = cmd
        .get_current_dir()
        .map(|path| CString::new(path.as_os_str().as_bytes()))
        .transpose()?;
    let overrides = cmd.get_envs().collect::<Vec<_>>();
    let mut env = Vec::new();
    for (key, value) in std::env::vars_os()
        .filter(|(key, _)| !overrides.iter().any(|&(k, _)| k == key))
        .chain(
            cmd.get_envs()
                .filter_map(|(k, v)| Some((k.to_owned(), v?.to_owned()))),
        )
    {
        let mut pair = key;
        pair.reserve(value.len() + 1);
        pair.push("=");
        pair.push(value);
        env.push(CString::new(pair.into_vec())?);
    }
    let (argv, envp) = (pointers(&args), pointers(&env));
    let mut attr = std::ptr::null_mut();
    let mut actions = std::ptr::null_mut();
    let mut pid = 0;
    // SAFETY: the action and attribute handles are initialized before use,
    // and destroyed on all paths. The C strings, descriptor owners and
    // NUL-terminated pointer vectors remain alive until posix_spawnp returns.
    unsafe {
        check(libc::posix_spawnattr_init(&raw mut attr))?;
        if let Err(e) = check(libc::posix_spawn_file_actions_init(&raw mut actions)) {
            libc::posix_spawnattr_destroy(&raw mut attr);
            return Err(e);
        }
        let result = (|| {
            let flags = libc::POSIX_SPAWN_CLOEXEC_DEFAULT
                | libc::POSIX_SPAWN_SETPGROUP
                | libc::POSIX_SPAWN_SETSIGDEF;
            check(libc::posix_spawnattr_setflags(&raw mut attr, flags as i16))?;
            check(libc::posix_spawnattr_setpgroup(&raw mut attr, 0))?;
            let mut defaults = 0;
            libc::sigemptyset(&raw mut defaults);
            libc::sigaddset(&raw mut defaults, libc::SIGPIPE);
            check(libc::posix_spawnattr_setsigdefault(
                &raw mut attr,
                &raw const defaults,
            ))?;
            if let Some(path) = &cwd {
                check(posix_spawn_file_actions_addchdir_np(
                    &raw mut actions,
                    path.as_ptr(),
                ))?;
            }
            check(libc::posix_spawn_file_actions_addopen(
                &raw mut actions,
                0,
                c"/dev/null".as_ptr(),
                libc::O_RDONLY,
                0,
            ))?;
            for output in [1, 2] {
                check(libc::posix_spawn_file_actions_adddup2(
                    &raw mut actions,
                    writer,
                    output,
                ))?;
            }
            check(posix_spawn_file_actions_addinherit_np(
                &raw mut actions,
                marker,
            ))?;
            check(libc::posix_spawnp(
                &raw mut pid,
                args[0].as_ptr(),
                &raw const actions,
                &raw const attr,
                argv.as_ptr(),
                envp.as_ptr(),
            ))
        })();
        libc::posix_spawn_file_actions_destroy(&raw mut actions);
        libc::posix_spawnattr_destroy(&raw mut attr);
        result?;
    }
    Ok(pid as u32)
}

/// Normally the leader has exited and is deliberately unreaped. On runtime
/// teardown SIGKILL can still be pending, so avoid blocking the executor.
pub(in super::super) fn reap(pid: u32) {
    let wait = move |flags| loop {
        // SAFETY: pid is our own positive, unreaped child; status is optional.
        let result = unsafe { libc::waitpid(pid as i32, std::ptr::null_mut(), flags) };
        if result >= 0 || io::Error::last_os_error().kind() != io::ErrorKind::Interrupted {
            break result;
        }
    };
    if wait(libc::WNOHANG) == 0 {
        let _ = std::thread::Builder::new()
            .name("hya-bash-reap".into())
            .spawn(move || wait(0));
    }
}
