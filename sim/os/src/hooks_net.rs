//! Stream sockets, loopback TCP and Unix, inside the run: no byte leaves the process, and the seed says when a TCP connection is made, how long bytes are
//! on the way and how much one call moves.
//!
//! A Unix socket's name is a real socket node in the file system, so `stat`, `unlink` and `rename` are the kernel's and a path is resolved by it. The
//! listener is found by the node's device and inode, on the caller's machine alone: a socket is its kernel's, whoever else sees the file.
//!
//! A socket's descriptor is an eventfd, so the kernel's epoll does the registering, and forgets a closed one. Writing its counter raises the edge,
//! and what the counter holds is the level: readable while there is something to take, writable while the peer has room. (The one state an eventfd
//! cannot show, neither, reads as readable.) A blocking call that has to wait sleeps in the scheduler, as a poller does.
//!
//! What is on the way arrives when somebody looks: every call here and every `epoll_wait` first delivers what is due, and a poller sleeps no
//! longer than until the next arrival.
use crate::hooks::{digest, unsimulated};
use crate::hooks_fs;
use crate::paths::{self, How};
use crate::pids;
use crate::raw::{self, errno_result};
use crate::sched::{Ctx, Event, PID_BASE, Proc, Wait, door_of, enter, simulated};
use libc::{c_int, c_void, size_t, sockaddr, sockaddr_in, sockaddr_un, socklen_t, ssize_t};
use std::collections::VecDeque;
use std::ffi::{CStr, CString};
use std::net::{Ipv4Addr, SocketAddrV4};
use std::sync::{Mutex, MutexGuard};

/// What one direction of a connection holds, sent and not yet read.
const BUFFER: usize = 64 * 1024;
/// As Linux's `somaxconn`.
const MAX_BACKLOG: usize = 4096;
const FIRST_PORT: u16 = 32_768;
const UNBOUND: SocketAddrV4 = SocketAddrV4::new(Ipv4Addr::UNSPECIFIED, 0);

#[derive(Clone, PartialEq)]
enum Addr {
    Inet(SocketAddrV4),
    /// The path as bound; empty for a socket with no name.
    Unix(Vec<u8>),
}

struct Sock {
    proc: Proc,
    /// None until accepted, and once closed.
    fd: Option<c_int>,
    /// Whether the eventfd's counter holds something.
    raised: bool,
    local: Addr,
    /// The device and inode of the node a Unix socket is bound at, until another bind is given the same.
    file: Option<(u64, u64)>,
    /// When the last thing it sent arrives: nothing sent after may arrive before.
    sent: u64,
    /// `SO_LINGER` of no time: its close resets the connection.
    abort: bool,
    /// `SOCK_SEQPACKET`: one send is one message, which one receive takes.
    packet: bool,
    /// `SO_RCVTIMEO` and `SO_SNDTIMEO` in virtual ns; 0 is none.
    rcv_timeout: u64,
    snd_timeout: u64,
    role: Role,
}

enum Role {
    /// Not yet listening or connecting.
    Idle,
    Listener { backlog: usize, queue: VecDeque<usize> },
    Stream(Stream),
    Closed,
}

struct Stream {
    /// None until the connection request arrives.
    peer: Option<usize>,
    remote: Addr,
    connecting: bool,
    /// Sent to this end and not yet read; the first `arrived` are here, the rest on the way.
    rx: VecDeque<u8>,
    arrived: usize,
    /// The length of each message in `rx`, of a `SOCK_SEQPACKET` socket.
    messages: VecDeque<usize>,
    /// The peer's end of file is here.
    eof: bool,
    /// Not yet reported.
    error: Option<c_int>,
    reset: bool,
    write_shut: bool,
}

impl Stream {
    fn new(peer: Option<usize>, remote: Addr) -> Self {
        Self { peer, remote, connecting: peer.is_none(), rx: VecDeque::new(), arrived: 0, messages: VecDeque::new(), eof: false, error: None, reset: false, write_shut: false }
    }

    fn readable(&self) -> bool {
        self.arrived > 0 || self.eof || self.reset
    }
}

#[derive(Clone, Copy)]
enum Packet {
    Syn { from: usize, to: SocketAddrV4 },
    SynAck { to: usize },
    Data { from: usize, to: usize, len: usize },
    Fin { to: usize },
    Rst { to: usize, errno: c_int },
}

struct Net {
    /// Every socket there ever was; its index is its identity.
    socks: Vec<Sock>,
    /// Open descriptors and their sockets, by descriptor.
    fds: Vec<(c_int, usize)>,
    /// What is on the way, the next to arrive first.
    wire: VecDeque<(u64, Packet)>,
    next_port: u16,
}

/// Locked only around code that makes no hooked call and gives up no baton.
static NET: Mutex<Net> = Mutex::new(Net { socks: Vec::new(), fds: Vec::new(), wire: VecDeque::new(), next_port: FIRST_PORT });

fn net() -> MutexGuard<'static, Net> {
    NET.lock().expect("the network is whole")
}

fn sys(n: i64, a: [i64; 6]) -> i64 {
    // SAFETY: the callers pass what the call asks for.
    unsafe { raw::syscall(n, a) }
}

fn nonblocking(fd: c_int) -> bool {
    sys(libc::SYS_fcntl, [i64::from(fd), i64::from(libc::F_GETFL), 0, 0, 0, 0]) as c_int & libc::O_NONBLOCK != 0
}

/// The machine a process is on.
fn machine(proc: Proc) -> u32 {
    proc.0 / 1000
}

/// The call has to wait: [`waiting`] sleeps and tries again for a blocking socket.
const AGAIN: i64 = -(libc::EAGAIN as i64);

/// Nanoseconds from one end to the other: mostly microseconds, now and then long enough for timers to fire meanwhile.
fn delay(c: &mut Ctx) -> u64 {
    let r = c.random();
    let most = if r % 32 == 0 { 20_000_000 } else { 200_000 };
    5_000 + (r >> 8) % most
}

/// How much of `n` bytes one call moves: all of them, or some.
fn part(c: &mut Ctx, n: usize) -> usize {
    let r = c.random();
    if n <= 1 || r & 1 == 0 { n } else { 1 + (r >> 1) as usize % n }
}

impl Net {
    fn id(&self, fd: c_int) -> Option<usize> {
        self.fds.binary_search_by_key(&fd, |e| e.0).ok().map(|i| self.fds[i].1)
    }

    fn add(&mut self, proc: Proc, local: Addr, role: Role) -> usize {
        self.socks.push(Sock { proc, fd: None, raised: false, local, file: None, sent: 0, abort: false, packet: false, rcv_timeout: 0, snd_timeout: 0, role });
        self.socks.len() - 1
    }

    /// Give socket `id` a descriptor, as `socket` and `accept4` do with these flags.
    fn open(&mut self, id: usize, flags: c_int) -> i64 {
        let mut efd = 0;
        if flags & libc::SOCK_NONBLOCK != 0 {
            efd |= libc::EFD_NONBLOCK;
        }
        if flags & libc::SOCK_CLOEXEC != 0 {
            efd |= libc::EFD_CLOEXEC;
        }
        let fd = sys(libc::SYS_eventfd2, [0, i64::from(efd), 0, 0, 0, 0]);
        if fd >= 0 {
            self.socks[id].fd = Some(fd as c_int);
            let at = self.fds.partition_point(|e| e.0 < fd as c_int);
            self.fds.insert(at, (fd as c_int, id));
        }
        fd
    }

    fn stream(&mut self, id: usize) -> Option<&mut Stream> {
        match &mut self.socks[id].role {
            Role::Stream(s) => Some(s),
            _ => None,
        }
    }

    fn is_unix(&self, id: usize) -> bool {
        matches!(self.socks[id].local, Addr::Unix(_))
    }

    fn writable(&self, id: usize) -> bool {
        let Role::Stream(s) = &self.socks[id].role else { return false };
        let full = s.peer.is_some_and(|p| matches!(&self.socks[p].role, Role::Stream(peer) if peer.rx.len() >= BUFFER));
        !s.connecting && (s.reset || s.write_shut || !full)
    }

    fn readable(&self, id: usize) -> bool {
        match &self.socks[id].role {
            Role::Stream(s) => s.readable(),
            Role::Listener { queue, .. } => !queue.is_empty(),
            _ => false,
        }
    }

    /// Set what `id`'s eventfd holds to what the socket is now.
    fn level(&mut self, id: usize) {
        let value: u64 = match (self.readable(id), self.writable(id) || matches!(self.socks[id].role, Role::Listener { .. })) {
            (true, true) => 1,
            (false, true) => 0,
            (_, false) => u64::MAX - 1,
        };
        let sock = &mut self.socks[id];
        let Some(fd) = sock.fd else { return };
        let mut drained = 0u64;
        if sock.raised {
            sys(libc::SYS_read, [i64::from(fd), &raw mut drained as i64, 8, 0, 0, 0]);
        }
        let wrote = sys(libc::SYS_write, [i64::from(fd), &raw const value as i64, 8, 0, 0, 0]);
        assert_eq!(wrote, 8, "an empty eventfd takes a count");
        sock.raised = value != 0;
    }

    /// Raise an edge on `id`'s descriptor.
    fn signal(&mut self, c: &mut Ctx, id: usize) {
        self.level(id);
        c.wake(Wait::Epoll, usize::MAX);
    }

    /// Put `packet` on the way, behind everything `from` sent before. Pollers look again, to sleep no longer than until it arrives.
    fn post(&mut self, c: &mut Ctx, from: usize, packet: Packet) {
        let at = self.socks[from].sent.max(c.now() + delay(c));
        self.socks[from].sent = at;
        let i = self.wire.partition_point(|e| e.0 <= at);
        self.wire.insert(i, (at, packet));
        c.wake(Wait::Epoll, usize::MAX);
    }

    /// Apply what has arrived. When the next thing does.
    fn deliver(&mut self, c: &mut Ctx) -> Option<u64> {
        while self.wire.front().is_some_and(|e| e.0 <= c.now()) {
            let (_, packet) = self.wire.pop_front().expect("just seen");
            self.arrive(c, packet);
        }
        self.wire.front().map(|e| e.0)
    }

    fn arrive(&mut self, c: &mut Ctx, packet: Packet) {
        match packet {
            Packet::Syn { from, to } => self.syn(c, from, to),
            Packet::SynAck { to } => {
                if let Some(s) = self.stream(to) {
                    s.connecting = false;
                    self.signal(c, to);
                }
            }
            Packet::Data { from, to, len } => match self.stream(to) {
                Some(s) => {
                    s.arrived += len;
                    self.signal(c, to);
                }
                // Bytes for a closed socket are answered with a reset.
                None => self.post(c, to, Packet::Rst { to: from, errno: libc::ECONNRESET }),
            },
            Packet::Fin { to } => {
                if let Some(s) = self.stream(to) {
                    s.eof = true;
                    self.signal(c, to);
                }
            }
            Packet::Rst { to, errno } => {
                if let Some(s) = self.stream(to) {
                    // As Linux: a reset after the peer's end of file is a broken pipe.
                    s.error = Some(if s.eof { libc::EPIPE } else { errno });
                    (s.reset, s.connecting) = (true, false);
                    self.signal(c, to);
                }
            }
        }
    }

    fn syn(&mut self, c: &mut Ctx, from: usize, to: SocketAddrV4) {
        if matches!(self.socks[from].role, Role::Closed) {
            return;
        }
        let Some(listener) = self.socks.iter().position(|s| s.local == Addr::Inet(to) && matches!(s.role, Role::Listener { .. })) else {
            self.post(c, from, Packet::Rst { to: from, errno: libc::ECONNREFUSED });
            return;
        };
        if self.backlog_full(listener) {
            unsimulated(format_args!("a connection to a full accept backlog"));
        }
        let server = self.queue(listener, from);
        self.stream(from).expect("a connecting socket is a stream").peer = Some(server);
        self.post(c, server, Packet::SynAck { to: from });
        self.signal(c, listener);
    }

    fn backlog_full(&self, listener: usize) -> bool {
        matches!(&self.socks[listener].role, Role::Listener { backlog, queue } if queue.len() > *backlog)
    }

    /// The server's end of a connection from `from`, waiting to be accepted.
    fn queue(&mut self, listener: usize, from: usize) -> usize {
        let (proc, local, remote) = (self.socks[listener].proc, self.socks[listener].local.clone(), self.socks[from].local.clone());
        let server = self.add(proc, local, Role::Stream(Stream::new(Some(from), remote)));
        self.socks[server].packet = self.socks[listener].packet;
        let Role::Listener { queue, .. } = &mut self.socks[listener].role else { unreachable!("the caller found a listener") };
        queue.push_back(server);
        server
    }

    /// What the kernel does when the last descriptor of `id` goes: the peer reads an end of file, or a reset if something here was never read.
    fn close(&mut self, c: &mut Ctx, id: usize, reset: bool) {
        if self.socks[id].fd.take().is_some() {
            self.fds.retain(|e| e.1 != id);
        }
        let (unix, reset) = (self.is_unix(id), reset || self.socks[id].abort);
        match std::mem::replace(&mut self.socks[id].role, Role::Closed) {
            Role::Listener { queue, .. } => queue.into_iter().for_each(|q| self.close(c, q, true)),
            Role::Stream(Stream { peer: Some(peer), rx, arrived, write_shut, .. }) => {
                // A Unix socket's bytes are in the receiver's queue as soon as they are sent; TCP's on the way are reset when they arrive.
                let unread = if unix { !rx.is_empty() } else { arrived > 0 };
                if reset || unread {
                    self.post(c, id, Packet::Rst { to: peer, errno: libc::ECONNRESET });
                } else if !write_shut {
                    self.post(c, id, Packet::Fin { to: peer });
                }
            }
            _ => {}
        }
    }

    fn port_taken(&self, port: u16) -> bool {
        self.socks.iter().any(|s| matches!(s.local, Addr::Inet(a) if a.port() == port) && !matches!(s.role, Role::Closed))
    }

    fn ephemeral(&mut self) -> u16 {
        for _ in FIRST_PORT..=u16::MAX {
            let port = self.next_port;
            self.next_port = port.checked_add(1).unwrap_or(FIRST_PORT);
            if !self.port_taken(port) {
                return port;
            }
        }
        unsimulated(format_args!("a connection with every port taken"))
    }

    fn bind(&mut self, id: usize, mut at: SocketAddrV4) -> i64 {
        if !matches!(self.socks[id].role, Role::Idle) || self.socks[id].local != Addr::Inet(UNBOUND) {
            return i64::from(-libc::EINVAL);
        }
        if at.port() == 0 {
            at.set_port(self.ephemeral());
        } else if self.socks.iter().any(|s| s.local == Addr::Inet(at) && matches!(s.role, Role::Idle | Role::Listener { .. })) {
            // Connections on a port do not hold it: every listener here is made with `SO_REUSEADDR`, and there is no `TIME_WAIT`.
            unsimulated(format_args!("bind of an address already bound"));
        }
        self.socks[id].local = Addr::Inet(at);
        0
    }

    fn bind_unix(&mut self, id: usize, path: &CStr) -> i64 {
        if !matches!(self.socks[id].role, Role::Idle) || self.socks[id].local != Addr::Unix(Vec::new()) {
            return i64::from(-libc::EINVAL);
        }
        // SAFETY: a C string.
        let seen = match unsafe { paths::on(machine(self.socks[id].proc), libc::AT_FDCWD, path.as_ptr(), How::change(false)) } {
            Ok(seen) => seen,
            Err(e) => return i64::from(-e),
        };
        // What the socket calls itself stays the path it was given.
        let name = path.to_bytes();
        // SAFETY: a C string, the one given or the one it resolves to.
        let path = unsafe { CStr::from_ptr(seen.ptr()) };
        if hooks_fs::parent(libc::AT_FDCWD, path).is_some() {
            unsimulated(format_args!("bind of a Unix socket on a simulated disk"));
        }
        let made = sys(libc::SYS_mknodat, [i64::from(libc::AT_FDCWD), path.as_ptr() as i64, i64::from(libc::S_IFSOCK | 0o777), 0, 0, 0]);
        if made != 0 {
            return if made == i64::from(-libc::EEXIST) { i64::from(-libc::EADDRINUSE) } else { made };
        }
        hooks_fs::made(libc::AT_FDCWD, path, 0);
        let node = hooks_fs::real_stat(libc::AT_FDCWD, path, 0).expect("the node just made");
        let file = Some((node.st_dev, node.st_ino));
        // The file system gave a freed inode out again: whoever was bound at it has lost its name.
        self.socks.iter_mut().filter(|s| s.file == file).for_each(|s| s.file = None);
        (self.socks[id].local, self.socks[id].file) = (Addr::Unix(name.to_vec()), file);
        0
    }

    fn listen(&mut self, id: usize, backlog: c_int) -> i64 {
        let max = (backlog as u32 as usize).min(MAX_BACKLOG);
        let bound = !matches!(&self.socks[id].local, Addr::Inet(UNBOUND)) && self.socks[id].local != Addr::Unix(Vec::new());
        match &mut self.socks[id].role {
            role @ Role::Idle if bound => *role = Role::Listener { backlog: max, queue: VecDeque::new() },
            _ => unsimulated(format_args!("listen on a socket that is not bound and idle")),
        }
        0
    }

    fn connect(&mut self, c: &mut Ctx, id: usize, to: SocketAddrV4) -> i64 {
        if !matches!(self.socks[id].role, Role::Idle) {
            unsimulated(format_args!("connect on a socket already in use"));
        }
        if self.socks[id].local == Addr::Inet(UNBOUND) {
            let port = self.ephemeral();
            self.socks[id].local = Addr::Inet(SocketAddrV4::new(Ipv4Addr::LOCALHOST, port));
        }
        self.socks[id].role = Role::Stream(Stream::new(None, Addr::Inet(to)));
        self.post(c, id, Packet::Syn { from: id, to });
        // Not writable until the answer is here.
        self.signal(c, id);
        i64::from(-libc::EINPROGRESS)
    }

    /// As Linux, a Unix connection is made by the call, not on a wire, and waits only for room in the backlog.
    fn connect_unix(&mut self, c: &mut Ctx, id: usize, path: &CStr) -> i64 {
        if !matches!(self.socks[id].role, Role::Idle) {
            unsimulated(format_args!("connect on a socket already in use"));
        }
        // SAFETY: zero is a valid `stat`.
        let mut st: libc::stat = unsafe { std::mem::zeroed() };
        // SAFETY: a C string.
        let seen = match unsafe { paths::on(machine(self.socks[id].proc), libc::AT_FDCWD, path.as_ptr(), How::read(true)) } {
            Ok(seen) => seen,
            Err(e) => return i64::from(-e),
        };
        // SAFETY: a C string, the one given or the one it resolves to.
        let path = unsafe { CStr::from_ptr(seen.ptr()) };
        let r = sys(libc::SYS_newfstatat, [i64::from(libc::AT_FDCWD), path.as_ptr() as i64, &raw mut st as i64, 0, 0, 0]);
        if r != 0 {
            return r;
        }
        let (file, here) = (Some((st.st_dev, st.st_ino)), machine(self.socks[id].proc));
        let found = |s: &Sock| s.file == file && machine(s.proc) == here && matches!(s.role, Role::Listener { .. });
        let Some(listener) = self.socks.iter().position(found).filter(|_| st.st_mode & libc::S_IFMT == libc::S_IFSOCK) else {
            return i64::from(-libc::ECONNREFUSED);
        };
        if self.socks[listener].packet != self.socks[id].packet {
            return i64::from(-libc::EPROTOTYPE);
        }
        if self.backlog_full(listener) {
            return AGAIN;
        }
        let server = self.queue(listener, id);
        self.socks[id].role = Role::Stream(Stream::new(Some(server), self.socks[listener].local.clone()));
        self.signal(c, listener);
        self.signal(c, id);
        0
    }

    fn accept(&mut self, c: &mut Ctx, id: usize, flags: c_int) -> Result<(i64, Addr), i64> {
        let Role::Listener { queue, .. } = &mut self.socks[id].role else { return Err(i64::from(-libc::EINVAL)) };
        let Some(&next) = queue.front() else { return Err(AGAIN) };
        let fd = self.open(next, flags);
        if fd < 0 {
            return Err(fd);
        }
        let Role::Listener { queue, .. } = &mut self.socks[id].role else { unreachable!("just matched") };
        queue.pop_front();
        self.level(id);
        self.signal(c, next);
        let remote = self.stream(next).expect("a queued connection").remote.clone();
        Ok((fd, remote))
    }

    fn send(&mut self, c: &mut Ctx, id: usize, parts: &[&[u8]]) -> i64 {
        // A closed Unix peer is known at once; a TCP one only by the reset it answers with.
        if self.is_unix(id) && self.stream(id).and_then(|s| s.peer).is_some_and(|p| matches!(self.socks[p].role, Role::Closed)) {
            return i64::from(-libc::EPIPE);
        }
        let Some(s) = self.stream(id) else { return i64::from(-libc::EPIPE) };
        if let Some(e) = s.error.take() {
            return i64::from(-e);
        }
        if s.connecting {
            return AGAIN;
        }
        if s.reset || s.write_shut {
            return i64::from(-libc::EPIPE);
        }
        let peer = s.peer.expect("a connected stream has a peer");
        let len: usize = parts.iter().map(|p| p.len()).sum();
        let held = self.stream(peer).map_or(0, |p| p.rx.len());
        let packet = self.socks[id].packet;
        if packet && (len == 0 || len > BUFFER) {
            unsimulated(format_args!("a message of {len} bytes"));
        }
        // A message goes whole or not at all.
        let room = if packet && len > BUFFER - held { 0 } else { len.min(BUFFER - held) };
        if room == 0 {
            if len != 0 {
                self.level(id);
            }
            return if len == 0 { 0 } else { AGAIN };
        }
        let n = if packet { len } else { part(c, room) };
        // A closed peer keeps nothing, and answers with a reset.
        if let Some(p) = self.stream(peer) {
            if packet {
                p.messages.push_back(n);
            }
            let mut left = n;
            for bytes in parts {
                let take = left.min(bytes.len());
                p.rx.extend(&bytes[..take]);
                left -= take;
            }
        }
        self.post(c, id, Packet::Data { from: id, to: peer, len: n });
        // A short write tells a poller the buffer is full; while it is not, say so again.
        if n < len && self.writable(id) {
            self.signal(c, id);
        }
        n as i64
    }

    /// What has arrived, left where it is; `None` when nothing has, which a receive answers.
    fn peek(&mut self, id: usize, out: &mut [&mut [u8]]) -> Option<i64> {
        let s = self.stream(id).filter(|s| s.arrived > 0)?;
        let mut n = 0;
        for (to, from) in out.iter_mut().flat_map(|p| p.iter_mut()).zip(s.rx.iter().take(s.arrived)) {
            *to = *from;
            n += 1;
        }
        Some(n)
    }

    fn recv(&mut self, c: &mut Ctx, id: usize, out: &mut [&mut [u8]]) -> i64 {
        let Some(s) = self.stream(id) else { return i64::from(-libc::ENOTCONN) };
        let room: usize = out.iter().map(|p| p.len()).sum();
        if room == 0 {
            return 0;
        }
        if s.arrived == 0 {
            // As Linux: an end of file that arrived before a reset stays one, and the error is for a send to report.
            if s.eof {
                return 0;
            }
            return match s.error.take() {
                Some(e) => i64::from(-e),
                None if s.readable() => 0,
                None => AGAIN,
            };
        }
        let n = match s.messages.pop_front() {
            Some(n) if n > room => unsimulated(format_args!("a message cut short")),
            Some(n) => n,
            None => part(c, room.min(s.arrived)),
        };
        let was_full = s.rx.len() >= BUFFER;
        out.iter_mut().flat_map(|p| p.iter_mut()).zip(s.rx.drain(..n)).for_each(|(to, from)| *to = from);
        s.arrived -= n;
        let (more, peer) = (s.readable(), s.peer);
        // A short read tells a poller there is no more; while there is, say so again.
        if more {
            self.signal(c, id);
        } else {
            self.level(id);
        }
        if let Some(peer) = peer.filter(|_| was_full) {
            self.signal(c, peer);
        }
        n as i64
    }

    /// `shutdown`: writing no more, the peer reads an end of file behind what is on the way; reading no more, this end reads one.
    fn shutdown(&mut self, c: &mut Ctx, id: usize, how: c_int) -> i64 {
        let Some(s) = self.stream(id).filter(|s| !s.connecting && !s.reset) else { return i64::from(-libc::ENOTCONN) };
        if how != libc::SHUT_WR {
            s.eof = true;
        }
        let first = how != libc::SHUT_RD && !std::mem::replace(&mut s.write_shut, true);
        if let Some(peer) = s.peer.filter(|_| first) {
            self.post(c, id, Packet::Fin { to: peer });
        }
        self.signal(c, id);
        0
    }
}

/// Run `f` if this thread is simulated and `fd` is a socket of the run's: a preemption point, as any call into the kernel.
fn on_socket(fd: c_int, f: impl FnOnce(&mut Net, &mut Ctx, usize) -> i64) -> Option<i64> {
    enter(|c| {
        let mut net = net();
        let id = net.id(fd)?;
        net.deliver(c);
        let r = f(&mut net, c, id);
        drop(net);
        c.preempt(Event::Net, r as u64);
        Some(r)
    })
    .flatten()
}

/// Which of a socket's two waits a call makes.
#[derive(Clone, Copy)]
enum Waits {
    Read,
    Write,
}

/// As [`on_socket`], for a call that sleeps until it can be made if `fd` blocks and `dontwait` is not asked, for no longer than the socket's timeout.
fn waiting(fd: c_int, waits: Waits, dontwait: bool, mut f: impl FnMut(&mut Net, &mut Ctx, usize) -> i64) -> Option<i64> {
    enter(|c| {
        let mut deadline = None;
        let started = c.now();
        loop {
            let mut net = net();
            let id = net.id(fd)?;
            let arrives = net.deliver(c);
            let r = f(&mut net, c, id);
            let timeout = match waits {
                Waits::Read => net.socks[id].rcv_timeout,
                Waits::Write => net.socks[id].snd_timeout,
            };
            drop(net);
            deadline = deadline.or((timeout != 0).then(|| started + timeout));
            if r != AGAIN || dontwait || nonblocking(fd) || deadline.is_some_and(|d| d <= c.now()) {
                c.preempt(Event::Net, r as u64);
                return Some(r);
            }
            c.block(Wait::Epoll, [deadline, arrives].into_iter().flatten().min());
        }
    })
    .flatten()
}

/// `new` is a second descriptor of `old`, which holds nothing for this run unless `old` is a socket of its.
pub(crate) fn duplicate(old: c_int, new: c_int) -> bool {
    enter(|_| {
        let mut net = net();
        let Some(id) = net.id(old) else {
            // `dup2` closed whatever `new` was.
            if net.id(new).is_some() {
                unsimulated(format_args!("dup2 over a socket"));
            }
            return false;
        };
        let at = net.fds.partition_point(|e| e.0 < new);
        match net.fds.get(at) {
            Some(e) if e.0 == new => unsimulated(format_args!("dup2 onto a socket")),
            _ => net.fds.insert(at, (new, id)),
        }
        true
    })
    .unwrap_or(false)
}

/// Bytes that have arrived and are not yet read, for `FIONREAD`.
pub(crate) fn arrived(fd: c_int) -> Option<usize> {
    enter(|c| {
        let mut net = net();
        let id = net.id(fd)?;
        net.deliver(c);
        Some(net.stream(id).map_or(0, |s| s.arrived))
    })
    .flatten()
}

/// What `poll` says of a socket asked for `events`: the kernel's answer is the eventfd's.
pub(crate) fn polled(fd: c_int, events: i16) -> Option<i16> {
    let net = net();
    let id = net.id(fd)?;
    let mut now = 0;
    if net.readable(id) {
        now |= libc::POLLIN;
    }
    if net.writable(id) {
        now |= libc::POLLOUT;
    }
    let (mut hung, mut half) = (false, false);
    let mut failed = false;
    if let Role::Stream(s) = &net.socks[id].role {
        half = s.eof || s.reset;
        hung = s.reset || s.eof && s.write_shut;
        failed = s.error.is_some();
    }
    if half {
        now |= libc::POLLRDHUP;
    }
    now &= events;
    // These two are said whether asked for or not.
    if hung {
        now |= libc::POLLHUP;
    }
    if failed {
        now |= libc::POLLERR;
    }
    Some(now)
}

pub(crate) fn is_socket(fd: c_int) -> bool {
    enter(|_| net().id(fd).is_some()).unwrap_or(false)
}

/// Deliver what has arrived, and fire what is due; when the next thing does.
pub(crate) fn deliver(c: &mut Ctx) -> Option<u64> {
    let arrives = net().deliver(c);
    [arrives, crate::hooks_timer::deliver(c)].into_iter().flatten().min()
}

/// `close(2)` is about to close `fd`.
pub(crate) fn close(fd: c_int) {
    enter(|c| {
        let mut net = net();
        if let Some(id) = net.id(fd) {
            // The socket lives while another descriptor names it.
            let i = net.fds.binary_search_by_key(&fd, |e| e.0).expect("just found");
            if let Some(other) = net.fds.iter().find(|e| e.1 == id && e.0 != fd).map(|e| e.0) {
                net.fds.remove(i);
                if net.socks[id].fd == Some(fd) {
                    net.socks[id].fd = Some(other);
                }
                return;
            }
            net.deliver(c);
            net.close(c, id, false);
        }
    });
}

/// `proc` died: the kernel closes its sockets and listeners.
pub(crate) fn release(proc: Proc) {
    enter(|c| {
        let mut net = net();
        net.deliver(c);
        for id in 0..net.socks.len() {
            if net.socks[id].proc == proc {
                let fds: Vec<c_int> = net.fds.iter().filter(|e| e.1 == id).map(|e| e.0).collect();
                net.close(c, id, false);
                for fd in fds {
                    sys(libc::SYS_close, [i64::from(fd), 0, 0, 0, 0, 0]);
                }
            }
        }
    })
    .expect("inside a simulation");
}

/// The flags taken are `MSG_NOSIGNAL`, a send here raising no signal, `MSG_DONTWAIT`, and for a receive `MSG_PEEK`.
fn check_flags(call: &str, flags: c_int) {
    if flags & !(libc::MSG_NOSIGNAL | libc::MSG_DONTWAIT) != 0 {
        unsimulated(format_args!("{call} with flags {flags:#x}"));
    }
}

/// `send` on a socket of the run's of `parts`, for `send` and `writev`.
pub(crate) fn send_parts(fd: c_int, parts: &[&[u8]], flags: c_int) -> Option<i64> {
    waiting(fd, Waits::Write, flags & libc::MSG_DONTWAIT != 0, |net, c, id| {
        check_flags("send", flags);
        let n = net.send(c, id, parts);
        let sum = parts.iter().fold(0, |h: u64, p| h.rotate_left(1) ^ digest(p));
        door_of(c, format_args!("socket send {fd} = {n} {sum:x}"));
        n
    })
}

/// `recv` on a socket of the run's into `out`, for `recv`, `read` and `readv`.
pub(crate) fn recv_parts(fd: c_int, out: &mut [&mut [u8]], flags: c_int) -> Option<i64> {
    waiting(fd, Waits::Read, flags & libc::MSG_DONTWAIT != 0, |net, c, id| {
        check_flags("recv", flags & !libc::MSG_PEEK);
        let n = if flags & libc::MSG_PEEK != 0 { net.peek(id, out).unwrap_or_else(|| net.recv(c, id, out)) } else { net.recv(c, id, out) };
        door_of(c, format_args!("socket recv {fd} = {n}"));
        n
    })
}

/// A door to a socket that nothing here goes through. The kernel would read or write the eventfd.
pub(crate) fn refuse_socket(fd: c_int, call: &str) {
    if is_socket(fd) {
        unsimulated(format_args!("{call} on a socket"));
    }
}

/// # Safety
/// `addr` holds `len` live bytes.
unsafe fn loopback(call: &str, addr: *const sockaddr, len: socklen_t) -> Result<SocketAddrV4, i64> {
    if (len as usize) < size_of::<sockaddr_in>() {
        return Err(i64::from(-libc::EINVAL));
    }
    // SAFETY: the caller's, and long enough; a `sockaddr_in` needs no more alignment than it is read with.
    let a = unsafe { std::ptr::read_unaligned(addr.cast::<sockaddr_in>()) };
    let ip = Ipv4Addr::from(u32::from_be(a.sin_addr.s_addr));
    if c_int::from(a.sin_family) != libc::AF_INET || !ip.is_loopback() {
        unsimulated(format_args!("{call} of family {} address {ip}", a.sin_family));
    }
    Ok(SocketAddrV4::new(ip, u16::from_be(a.sin_port)))
}

/// The path a `sockaddr_un` names.
///
/// # Safety
/// `addr` holds `len` live bytes.
unsafe fn unix_path(call: &str, addr: *const sockaddr, len: socklen_t) -> Result<CString, i64> {
    let start = std::mem::offset_of!(sockaddr_un, sun_path);
    if (len as usize) <= start || (len as usize) > size_of::<sockaddr_un>() {
        return Err(i64::from(-libc::EINVAL));
    }
    // SAFETY: the caller's, and within a `sockaddr_un`.
    let bytes = unsafe { std::slice::from_raw_parts(addr.cast::<u8>(), len as usize) };
    if c_int::from(u16::from_ne_bytes([bytes[0], bytes[1]])) != libc::AF_UNIX {
        return Err(i64::from(-libc::EINVAL));
    }
    let path = bytes[start..].split(|b| *b == 0).next().expect("a split has a first part");
    if path.is_empty() {
        unsimulated(format_args!("{call} of an abstract Unix address"));
    }
    Ok(CString::new(path).expect("cut at the first nul"))
}

/// Answer with an address, cut to the room given, as the kernel does.
///
/// # Safety
/// `len` is null, or names the room at `out`.
unsafe fn answer(at: &Addr, out: *mut sockaddr, len: *mut socklen_t) {
    if out.is_null() || len.is_null() {
        return;
    }
    // SAFETY: zero is a valid `sockaddr_un`, which has room for either family.
    let mut a: sockaddr_un = unsafe { std::mem::zeroed() };
    let full = match at {
        Addr::Inet(at) => {
            // SAFETY: as above, for a `sockaddr_in`.
            let mut i: sockaddr_in = unsafe { std::mem::zeroed() };
            i.sin_family = libc::AF_INET as libc::sa_family_t;
            i.sin_port = at.port().to_be();
            i.sin_addr.s_addr = u32::from(*at.ip()).to_be();
            // SAFETY: a `sockaddr_in` is smaller than a `sockaddr_un`.
            unsafe { std::ptr::write_unaligned((&raw mut a).cast::<sockaddr_in>(), i) };
            size_of::<sockaddr_in>()
        }
        Addr::Unix(path) => {
            a.sun_family = libc::AF_UNIX as libc::sa_family_t;
            a.sun_path.iter_mut().zip(path).for_each(|(to, from)| *to = *from as libc::c_char);
            let nul = usize::from(!path.is_empty() && path.len() < a.sun_path.len());
            std::mem::offset_of!(sockaddr_un, sun_path) + path.len() + nul
        }
    };
    // SAFETY: the caller's.
    unsafe {
        std::ptr::copy_nonoverlapping((&raw const a).cast::<u8>(), out.cast::<u8>(), full.min(*len as usize));
        *len = full as socklen_t;
    }
}

/// A call that sets up a connection: a simulated thread makes it on the run's sockets or not at all.
fn or_kernel(name: &str, r: Option<i64>, n: i64, a: [i64; 6]) -> i64 {
    errno_result(r.unwrap_or_else(|| {
        if simulated() {
            unsimulated(format_args!("{name}"));
        }
        sys(n, a)
    }))
}

#[unsafe(no_mangle)]
unsafe extern "C" fn socket(domain: c_int, kind: c_int, protocol: c_int) -> c_int {
    let made = enter(|c| {
        // A daemon makes a netlink socket to ask for a block device: netlink is the kernel's, and answers as to one without the privilege.
        if domain == libc::AF_NETLINK {
            return i64::from(-libc::EPERM);
        }
        let flags = libc::SOCK_NONBLOCK | libc::SOCK_CLOEXEC;
        let local = match (domain, protocol) {
            (libc::AF_INET, 0 | libc::IPPROTO_TCP) => Some(Addr::Inet(UNBOUND)),
            (libc::AF_UNIX, 0) => Some(Addr::Unix(Vec::new())),
            _ => None,
        };
        let Some(local) = local.filter(|_| kind & !flags == libc::SOCK_STREAM || domain == libc::AF_UNIX && kind & !flags == libc::SOCK_SEQPACKET) else {
            unsimulated(format_args!("socket of domain {domain} type {kind:#x} protocol {protocol}"))
        };
        let mut net = net();
        let id = net.add(c.proc(), local, Role::Idle);
        net.socks[id].packet = kind & !flags == libc::SOCK_SEQPACKET;
        let fd = net.open(id, kind);
        drop(net);
        c.preempt(Event::Net, fd as u64);
        fd
    });
    errno_result(made.unwrap_or_else(|| sys(libc::SYS_socket, [i64::from(domain), i64::from(kind), i64::from(protocol), 0, 0, 0]))) as c_int
}

#[unsafe(no_mangle)]
unsafe extern "C" fn bind(fd: c_int, addr: *const sockaddr, len: socklen_t) -> c_int {
    // SAFETY: the caller's address, as libc's contract.
    let r = on_socket(fd, |net, _, id| unsafe {
        if net.is_unix(id) {
            unix_path("bind", addr, len).map_or_else(|e| e, |path| net.bind_unix(id, &path))
        } else {
            loopback("bind", addr, len).map_or_else(|e| e, |at| net.bind(id, at))
        }
    });
    or_kernel("bind", r, libc::SYS_bind, [i64::from(fd), addr as i64, i64::from(len), 0, 0, 0]) as c_int
}

#[unsafe(no_mangle)]
unsafe extern "C" fn listen(fd: c_int, backlog: c_int) -> c_int {
    let r = on_socket(fd, |net, _, id| net.listen(id, backlog));
    or_kernel("listen", r, libc::SYS_listen, [i64::from(fd), i64::from(backlog), 0, 0, 0, 0]) as c_int
}

#[unsafe(no_mangle)]
unsafe extern "C" fn connect(fd: c_int, addr: *const sockaddr, len: socklen_t) -> c_int {
    let mut sent = false;
    // SAFETY: the caller's address, as libc's contract.
    let r = waiting(fd, Waits::Write, false, |net, c, id| unsafe {
        if net.is_unix(id) {
            return unix_path("connect", addr, len).map_or_else(|e| e, |path| net.connect_unix(c, id, &path));
        }
        if !sent {
            let r = loopback("connect", addr, len).map_or_else(|e| e, |to| net.connect(c, id, to));
            sent = r == i64::from(-libc::EINPROGRESS);
            // A blocking caller waits for the answer.
            return if sent && !nonblocking(fd) { AGAIN } else { r };
        }
        match net.stream(id) {
            Some(s) if s.connecting => AGAIN,
            Some(s) => s.error.take().map_or(0, |e| i64::from(-e)),
            None => i64::from(-libc::ECONNABORTED),
        }
    });
    or_kernel("connect", r, libc::SYS_connect, [i64::from(fd), addr as i64, i64::from(len), 0, 0, 0]) as c_int
}

#[unsafe(no_mangle)]
unsafe extern "C" fn accept4(fd: c_int, addr: *mut sockaddr, len: *mut socklen_t, flags: c_int) -> c_int {
    let r = waiting(fd, Waits::Read, false, |net, c, id| {
        net.accept(c, id, flags).map_or_else(
            |e| e,
            |(new, remote)| {
                // SAFETY: the caller's room for an address, as libc's contract.
                unsafe { answer(&remote, addr, len) };
                new
            },
        )
    });
    or_kernel("accept4", r, libc::SYS_accept4, [i64::from(fd), addr as i64, len as i64, i64::from(flags), 0, 0]) as c_int
}

#[unsafe(no_mangle)]
unsafe extern "C" fn getsockname(fd: c_int, addr: *mut sockaddr, len: *mut socklen_t) -> c_int {
    let r = on_socket(fd, |net, _, id| {
        // SAFETY: the caller's room for an address, as libc's contract.
        unsafe { answer(&net.socks[id].local, addr, len) };
        0i64
    });
    errno_result(r.unwrap_or_else(|| sys(libc::SYS_getsockname, [i64::from(fd), addr as i64, len as i64, 0, 0, 0]))) as c_int
}

#[unsafe(no_mangle)]
unsafe extern "C" fn getpeername(fd: c_int, addr: *mut sockaddr, len: *mut socklen_t) -> c_int {
    let r = on_socket(fd, |net, _, id| match net.stream(id).filter(|s| !s.connecting && !s.reset) {
        Some(s) => {
            // SAFETY: the caller's room for an address, as libc's contract.
            unsafe { answer(&s.remote, addr, len) };
            0
        }
        None => i64::from(-libc::ENOTCONN),
    });
    errno_result(r.unwrap_or_else(|| sys(libc::SYS_getpeername, [i64::from(fd), addr as i64, len as i64, 0, 0, 0]))) as c_int
}

#[unsafe(no_mangle)]
unsafe extern "C" fn getsockopt(fd: c_int, level: c_int, name: c_int, value: *mut c_void, len: *mut socklen_t) -> c_int {
    let r = on_socket(fd, |net, _, id| {
        // SAFETY: the caller's room for the option, as libc's contract.
        let room = unsafe { *len } as usize;
        match (level, name) {
            (libc::SOL_SOCKET, libc::SO_RCVTIMEO | libc::SO_SNDTIMEO) if room >= size_of::<libc::timeval>() => {
                let ns = if name == libc::SO_RCVTIMEO { net.socks[id].rcv_timeout } else { net.socks[id].snd_timeout };
                let t = libc::timeval { tv_sec: (ns / 1_000_000_000) as libc::time_t, tv_usec: (ns % 1_000_000_000 / 1_000) as libc::suseconds_t };
                // SAFETY: room for a `timeval`, as checked.
                unsafe {
                    std::ptr::write_unaligned(value.cast::<libc::timeval>(), t);
                    *len = size_of::<libc::timeval>() as socklen_t;
                }
            }
            (libc::SOL_SOCKET, libc::SO_ERROR) if room >= size_of::<c_int>() => {
                let error = net.stream(id).and_then(|s| s.error.take()).unwrap_or(0);
                // SAFETY: room for an int, as checked.
                unsafe {
                    std::ptr::write_unaligned(value.cast::<c_int>(), error);
                    *len = size_of::<c_int>() as socklen_t;
                }
            }
            (libc::SOL_SOCKET, libc::SO_PEERCRED) if net.is_unix(id) && room >= size_of::<libc::ucred>() => {
                let Some(peer) = net.stream(id).and_then(|s| s.peer) else { unsimulated(format_args!("SO_PEERCRED of a socket with no peer")) };
                // A process [`pids::exec`] gave no user runs as this one does.
                let proc = net.socks[peer].proc;
                let cred = libc::ucred {
                    pid: PID_BASE + proc.0 as libc::pid_t,
                    uid: pids::uid_of(proc).unwrap_or_else(|| sys(libc::SYS_geteuid, [0; 6]) as libc::uid_t),
                    gid: sys(libc::SYS_getegid, [0; 6]) as libc::gid_t,
                };
                // SAFETY: room for a `ucred`, as checked.
                unsafe {
                    std::ptr::write_unaligned(value.cast::<libc::ucred>(), cred);
                    *len = size_of::<libc::ucred>() as socklen_t;
                }
            }
            _ => unsimulated(format_args!("getsockopt {level} {name} of a socket")),
        }
        0i64
    });
    errno_result(r.unwrap_or_else(|| sys(libc::SYS_getsockopt, [i64::from(fd), i64::from(level), i64::from(name), value as i64, len as i64, 0]))) as c_int
}

/// The options accepted change nothing here: there is no Nagle delay, no `TIME_WAIT`, and no silent peer to probe.
#[unsafe(no_mangle)]
unsafe extern "C" fn setsockopt(fd: c_int, level: c_int, name: c_int, value: *const c_void, len: socklen_t) -> c_int {
    let r = on_socket(fd, |net, _, id| {
        match (level, name) {
            (libc::SOL_SOCKET, libc::SO_REUSEADDR | libc::SO_KEEPALIVE) => {}
            (libc::SOL_SOCKET, libc::SO_RCVTIMEO | libc::SO_SNDTIMEO) if len as usize >= size_of::<libc::timeval>() => {
                // SAFETY: the caller's `timeval`, as libc's contract.
                let t = unsafe { std::ptr::read_unaligned(value.cast::<libc::timeval>()) };
                let ns = t.tv_sec as u64 * 1_000_000_000 + t.tv_usec as u64 * 1_000;
                if name == libc::SO_RCVTIMEO {
                    net.socks[id].rcv_timeout = ns;
                } else {
                    net.socks[id].snd_timeout = ns;
                }
            }
            (libc::SOL_SOCKET, libc::SO_LINGER) if len as usize >= size_of::<libc::linger>() => {
                // SAFETY: the caller's `linger`, as libc's contract.
                let linger = unsafe { std::ptr::read_unaligned(value.cast::<libc::linger>()) };
                if linger.l_onoff != 0 && linger.l_linger != 0 {
                    unsimulated(format_args!("a close that lingers"));
                }
                net.socks[id].abort = linger.l_onoff != 0;
            }
            (libc::IPPROTO_TCP, libc::TCP_NODELAY | libc::TCP_KEEPIDLE | libc::TCP_KEEPINTVL | libc::TCP_KEEPCNT | libc::TCP_USER_TIMEOUT) => {}
            _ => unsimulated(format_args!("setsockopt {level} {name} of a socket")),
        }
        0i64
    });
    errno_result(r.unwrap_or_else(|| sys(libc::SYS_setsockopt, [i64::from(fd), i64::from(level), i64::from(name), value as i64, i64::from(len), 0]))) as c_int
}

// --- bytes ---
//
// The other sockets a simulated thread can have are socket pairs, whose bytes stay in the run: the kernel carries them.

/// A send on a socket pair: pollers look again.
fn pair_sent(len: usize) {
    enter(|c| {
        c.wake(Wait::Epoll, usize::MAX);
        c.preempt(Event::Write, len as u64);
    });
}

#[unsafe(no_mangle)]
unsafe extern "C" fn sendto(fd: c_int, buf: *const c_void, len: size_t, flags: c_int, addr: *const sockaddr, alen: socklen_t) -> ssize_t {
    if is_socket(fd) {
        // SAFETY: the caller's buffer, as libc's contract. A connected TCP socket ignores the address.
        let bytes = if len == 0 { &[][..] } else { unsafe { std::slice::from_raw_parts(buf.cast::<u8>(), len) } };
        if let Some(r) = send_parts(fd, &[bytes], flags) {
            return errno_result(r) as ssize_t;
        }
    }
    let r = sys(libc::SYS_sendto, [i64::from(fd), buf as i64, len as i64, i64::from(flags), addr as i64, i64::from(alen)]);
    pair_sent(len);
    errno_result(r) as ssize_t
}

#[unsafe(no_mangle)]
unsafe extern "C" fn send(fd: c_int, buf: *const c_void, len: size_t, flags: c_int) -> ssize_t {
    // SAFETY: the caller's arguments, with no address.
    unsafe { sendto(fd, buf, len, flags, std::ptr::null(), 0) }
}

#[unsafe(no_mangle)]
unsafe extern "C" fn recvfrom(fd: c_int, buf: *mut c_void, len: size_t, flags: c_int, addr: *mut sockaddr, alen: *mut socklen_t) -> ssize_t {
    let got = if is_socket(fd) {
        if !addr.is_null() {
            unsimulated(format_args!("recvfrom asking who sent, on a stream socket"));
        }
        // SAFETY: the caller's buffer, as libc's contract.
        let out = if len == 0 { &mut [][..] } else { unsafe { std::slice::from_raw_parts_mut(buf.cast::<u8>(), len) } };
        recv_parts(fd, &mut [out], flags)
    } else {
        None
    };
    errno_result(got.unwrap_or_else(|| sys(libc::SYS_recvfrom, [i64::from(fd), buf as i64, len as i64, i64::from(flags), addr as i64, alen as i64]))) as ssize_t
}

#[unsafe(no_mangle)]
unsafe extern "C" fn recv(fd: c_int, buf: *mut c_void, len: size_t, flags: c_int) -> ssize_t {
    // SAFETY: the caller's arguments, with no address.
    unsafe { recvfrom(fd, buf, len, flags, std::ptr::null_mut(), std::ptr::null_mut()) }
}

/// A send with ancillary data, as the handoff's socket makes it: a `write` with an envelope. On a socket of the run's, the parts alone.
#[unsafe(no_mangle)]
unsafe extern "C" fn sendmsg(fd: c_int, msg: *const libc::msghdr, flags: c_int) -> ssize_t {
    if is_socket(fd) {
        // SAFETY: the caller's header and its vectors, each a live buffer, as libc's contract.
        let parts: Vec<&[u8]> = unsafe {
            if (*msg).msg_controllen != 0 {
                unsimulated(format_args!("ancillary data on a socket"));
            }
            iovecs((*msg).msg_iov, (*msg).msg_iovlen as usize)
                .iter()
                .map(|v| if v.iov_len == 0 { &[][..] } else { std::slice::from_raw_parts(v.iov_base.cast::<u8>(), v.iov_len) })
                .collect()
        };
        if let Some(r) = send_parts(fd, &parts, flags) {
            return errno_result(r) as ssize_t;
        }
    }
    let r = sys(libc::SYS_sendmsg, [i64::from(fd), msg as i64, i64::from(flags), 0, 0, 0]);
    pair_sent(0);
    errno_result(r) as ssize_t
}

/// # Safety
/// `at` is null or holds `n` vectors.
unsafe fn iovecs<'a>(at: *const libc::iovec, n: usize) -> &'a [libc::iovec] {
    // SAFETY: the caller's.
    if n == 0 { &[] } else { unsafe { std::slice::from_raw_parts(at, n) } }
}

#[unsafe(no_mangle)]
unsafe extern "C" fn recvmsg(fd: c_int, msg: *mut libc::msghdr, flags: c_int) -> ssize_t {
    if is_socket(fd) {
        // SAFETY: the caller's header and its vectors, each a buffer of its own, as libc's contract.
        let mut parts: Vec<&mut [u8]> = unsafe {
            (*msg).msg_controllen = 0;
            (*msg).msg_flags = 0;
            iovecs((*msg).msg_iov, (*msg).msg_iovlen as usize)
                .iter()
                .map(|v| if v.iov_len == 0 { &mut [][..] } else { std::slice::from_raw_parts_mut(v.iov_base.cast::<u8>(), v.iov_len) })
                .collect()
        };
        if let Some(r) = recv_parts(fd, &mut parts, flags & !libc::MSG_CMSG_CLOEXEC) {
            return errno_result(r) as ssize_t;
        }
    }
    errno_result(sys(libc::SYS_recvmsg, [i64::from(fd), msg as i64, i64::from(flags), 0, 0, 0])) as ssize_t
}

/// On a socket pair too, the peer reads end of file from here on, as when the process at this end dies: pollers look again.
#[unsafe(no_mangle)]
unsafe extern "C" fn shutdown(fd: c_int, how: c_int) -> c_int {
    let ours = on_socket(fd, |net, c, id| {
        net.shutdown(c, id, how)
    });
    if let Some(r) = ours {
        return errno_result(r) as c_int;
    }
    let r = sys(libc::SYS_shutdown, [i64::from(fd), i64::from(how), 0, 0, 0, 0]);
    enter(|c| c.wake(Wait::Epoll, usize::MAX));
    errno_result(r) as c_int
}

/// Referring to them puts them in every binary that simulates.
pub fn assert_linked() {
    std::hint::black_box([
        socket as *const (), bind as *const (), listen as *const (), connect as *const (), accept4 as *const (),
        getsockname as *const (), getpeername as *const (), getsockopt as *const (), setsockopt as *const (), send as *const (), sendto as *const (),
        recv as *const (), recvfrom as *const (), sendmsg as *const (), recvmsg as *const (), shutdown as *const (),
    ]);
}
