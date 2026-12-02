//! Redis's TCP keepalive tuning for supported deployment platforms.
use std::{io, net::TcpStream, os::fd::AsRawFd};

pub(super) fn keepalive(socket: &TcpStream, seconds: u32) -> io::Result<()> {
    set(socket, libc::SOL_SOCKET, libc::SO_KEEPALIVE, 1)?;
    #[cfg(any(target_os = "linux", target_os = "macos"))]
    {
        #[cfg(target_os = "linux")]
        let idle = libc::TCP_KEEPIDLE;
        #[cfg(target_os = "macos")]
        let idle = libc::TCP_KEEPALIVE;
        set(socket, libc::IPPROTO_TCP, idle, seconds as libc::c_int)?;
        set(
            socket,
            libc::IPPROTO_TCP,
            libc::TCP_KEEPINTVL,
            (seconds / 3).max(1) as libc::c_int,
        )?;
        set(socket, libc::IPPROTO_TCP, libc::TCP_KEEPCNT, 3)?;
    }
    #[cfg(not(any(target_os = "linux", target_os = "macos")))]
    let _ = seconds;
    Ok(())
}

fn set(
    socket: &TcpStream,
    level: libc::c_int,
    option: libc::c_int,
    value: libc::c_int,
) -> io::Result<()> {
    // SAFETY: the socket owns a live fd; value is an initialized integer and
    // the length matches its storage. setsockopt does not retain the pointer.
    let status = unsafe {
        libc::setsockopt(
            socket.as_raw_fd(),
            level,
            option,
            (&value as *const libc::c_int).cast(),
            std::mem::size_of_val(&value) as libc::socklen_t,
        )
    };
    if status == 0 {
        Ok(())
    } else {
        Err(io::Error::last_os_error())
    }
}
