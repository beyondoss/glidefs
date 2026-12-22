//! Loopback TCP, inside the run: no byte leaves the process, and the seed says when a connection is made, how long bytes are on the way and how
//! much one call moves.
//!
//! A socket's descriptor is an eventfd, so the kernel's epoll does the registering, and forgets a closed one. Writing its counter raises the edge: it
//! always reads as readable (a spurious wake, which a poller allows for), and as writable while the counter is small.
//!
//! What is on the way arrives when somebody looks: every call here and every `epoll_wait` first delivers what is due, and a poller sleeps no
//! longer than until the next arrival.
use crate::hooks::{digest, unsimulated};
use crate::raw::{self, errno_result};
use crate::sched::{Ctx, Event, Proc, Wait, door_of, enter, simulated};
use libc::{c_int, c_void, size_t, sockaddr, sockaddr_in, socklen_t, ssize_t};
use std::collections::VecDeque;
use std::net::{Ipv4Addr, SocketAddrV4};
use std::sync::{Mutex, MutexGuard};

/// What one direction of a connection holds, sent and not yet read.
const BUFFER: usize = 64 * 1024;
/// As Linux's `somaxconn`.
const MAX_BACKLOG: usize = 4096;
const FIRST_PORT: u16 = 32_768;
const UNBOUND: SocketAddrV4 = SocketAddrV4::new(Ipv4Addr::UNSPECIFIED, 0);

struct Sock {
    proc: Proc,
    /// None until accepted, and once closed.
    fd: Option<c_int>,
    /// Whether the eventfd's counter holds something.
    raised: bool,
    local: SocketAddrV4,
    /// When the last thing it sent arrives: nothing sent after may arrive before.
    sent: u64,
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
    remote: SocketAddrV4,
    connecting: bool,
    /// Sent to this end and not yet read; the first `arrived` are here, the rest on the way.
    rx: VecDeque<u8>,
    arrived: usize,
    /// The peer's end of file is here.
    eof: bool,
    /// Not yet reported.
    error: Option<c_int>,
    reset: bool,
    write_shut: bool,
}

impl Stream {
    fn new(peer: Option<usize>, remote: SocketAddrV4) -> Self {
        Self { peer, remote, connecting: peer.is_none(), rx: VecDeque::new(), arrived: 0, eof: false, error: None, reset: false, write_shut: false }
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

/// The call has to wait. A blocking socket's wait is one the scheduler does not see.
fn would_block(blocking: bool) -> i64 {
    if blocking {
        unsimulated(format_args!("a TCP call that must wait on a blocking socket"));
    }
    i64::from(-libc::EAGAIN)
}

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

    fn add(&mut self, proc: Proc, local: SocketAddrV4, role: Role) -> usize {
        self.socks.push(Sock { proc, fd: None, raised: false, local, sent: 0, role });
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

    fn writable(&self, id: usize) -> bool {
        let Role::Stream(s) = &self.socks[id].role else { return false };
        let full = s.peer.is_some_and(|p| matches!(&self.socks[p].role, Role::Stream(peer) if peer.rx.len() >= BUFFER));
        !s.connecting && (s.reset || s.write_shut || !full)
    }

    /// Raise an edge on `id`'s descriptor.
    fn signal(&mut self, c: &mut Ctx, id: usize) {
        let value: u64 = if self.writable(id) { 1 } else { u64::MAX - 1 };
        let sock = &mut self.socks[id];
        let Some(fd) = sock.fd else { return };
        let mut drained = 0u64;
        if sock.raised {
            sys(libc::SYS_read, [i64::from(fd), &raw mut drained as i64, 8, 0, 0, 0]);
        }
        let wrote = sys(libc::SYS_write, [i64::from(fd), &raw const value as i64, 8, 0, 0, 0]);
        assert_eq!(wrote, 8, "an empty eventfd takes a count");
        sock.raised = true;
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
        let Some(listener) = self.socks.iter().position(|s| s.local == to && matches!(s.role, Role::Listener { .. })) else {
            self.post(c, from, Packet::Rst { to: from, errno: libc::ECONNREFUSED });
            return;
        };
        let (proc, remote) = (self.socks[listener].proc, self.socks[from].local);
        let server = self.add(proc, to, Role::Stream(Stream::new(Some(from), remote)));
        let Role::Listener { backlog, queue } = &mut self.socks[listener].role else { unreachable!("just matched") };
        if queue.len() > *backlog {
            unsimulated(format_args!("a connection to a full accept backlog"));
        }
        queue.push_back(server);
        self.stream(from).expect("a connecting socket is a stream").peer = Some(server);
        self.post(c, server, Packet::SynAck { to: from });
        self.signal(c, listener);
    }

    /// What the kernel does when the last descriptor of `id` goes: the peer reads an end of file, or a reset if something here was never read.
    fn close(&mut self, c: &mut Ctx, id: usize, reset: bool) {
        if let Some(fd) = self.socks[id].fd.take() {
            let i = self.fds.binary_search_by_key(&fd, |e| e.0).expect("an open socket is listed");
            self.fds.remove(i);
        }
        match std::mem::replace(&mut self.socks[id].role, Role::Closed) {
            Role::Listener { queue, .. } => queue.into_iter().for_each(|q| self.close(c, q, true)),
            Role::Stream(Stream { peer: Some(peer), arrived, write_shut, .. }) => {
                if reset || arrived > 0 {
                    self.post(c, id, Packet::Rst { to: peer, errno: libc::ECONNRESET });
                } else if !write_shut {
                    self.post(c, id, Packet::Fin { to: peer });
                }
            }
            _ => {}
        }
    }

    fn port_taken(&self, port: u16) -> bool {
        self.socks.iter().any(|s| s.local.port() == port && !matches!(s.role, Role::Closed))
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
        if !matches!(self.socks[id].role, Role::Idle) || self.socks[id].local != UNBOUND {
            return i64::from(-libc::EINVAL);
        }
        if at.port() == 0 {
            at.set_port(self.ephemeral());
        } else if self.socks.iter().any(|s| s.local == at && matches!(s.role, Role::Idle | Role::Listener { .. })) {
            // Connections on a port do not hold it: every listener here is made with `SO_REUSEADDR`, and there is no `TIME_WAIT`.
            unsimulated(format_args!("bind of an address already bound"));
        }
        self.socks[id].local = at;
        0
    }

    fn listen(&mut self, id: usize, backlog: c_int) -> i64 {
        let max = (backlog as u32 as usize).min(MAX_BACKLOG);
        let bound = self.socks[id].local != UNBOUND;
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
        if !self.socks[id].fd.is_some_and(nonblocking) {
            unsimulated(format_args!("a blocking connect"));
        }
        if self.socks[id].local == UNBOUND {
            let port = self.ephemeral();
            self.socks[id].local = SocketAddrV4::new(Ipv4Addr::LOCALHOST, port);
        }
        self.socks[id].role = Role::Stream(Stream::new(None, to));
        self.post(c, id, Packet::Syn { from: id, to });
        // Not writable until the answer is here.
        self.signal(c, id);
        i64::from(-libc::EINPROGRESS)
    }

    fn accept(&mut self, c: &mut Ctx, id: usize, flags: c_int) -> Result<(i64, SocketAddrV4), i64> {
        let blocking = !self.socks[id].fd.is_some_and(nonblocking);
        let Role::Listener { queue, .. } = &mut self.socks[id].role else { return Err(i64::from(-libc::EINVAL)) };
        let Some(&next) = queue.front() else { return Err(would_block(blocking)) };
        let fd = self.open(next, flags);
        if fd < 0 {
            return Err(fd);
        }
        let Role::Listener { queue, .. } = &mut self.socks[id].role else { unreachable!("just matched") };
        queue.pop_front();
        self.signal(c, next);
        let remote = self.stream(next).expect("a queued connection").remote;
        Ok((fd, remote))
    }

    fn send(&mut self, c: &mut Ctx, id: usize, parts: &[&[u8]]) -> i64 {
        let blocking = !self.socks[id].fd.is_some_and(nonblocking);
        let Some(s) = self.stream(id) else { return i64::from(-libc::EPIPE) };
        if let Some(e) = s.error.take() {
            return i64::from(-e);
        }
        if s.connecting {
            return would_block(blocking);
        }
        if s.reset || s.write_shut {
            return i64::from(-libc::EPIPE);
        }
        let peer = s.peer.expect("a connected stream has a peer");
        let len: usize = parts.iter().map(|p| p.len()).sum();
        let held = self.stream(peer).map_or(0, |p| p.rx.len());
        let room = len.min(BUFFER - held);
        if room == 0 {
            return if len == 0 { 0 } else { would_block(blocking) };
        }
        let n = part(c, room);
        // A closed peer keeps nothing, and answers with a reset.
        if let Some(p) = self.stream(peer) {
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

    fn recv(&mut self, c: &mut Ctx, id: usize, out: &mut [u8]) -> i64 {
        let blocking = !self.socks[id].fd.is_some_and(nonblocking);
        let Some(s) = self.stream(id) else { return i64::from(-libc::ENOTCONN) };
        if out.is_empty() {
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
                None => would_block(blocking),
            };
        }
        let n = part(c, out.len().min(s.arrived));
        let was_full = s.rx.len() >= BUFFER;
        out.iter_mut().zip(s.rx.drain(..n)).for_each(|(to, from)| *to = from);
        s.arrived -= n;
        let (more, peer) = (s.readable(), s.peer);
        // A short read tells a poller there is no more; while there is, say so again.
        if more {
            self.signal(c, id);
        }
        if let Some(peer) = peer.filter(|_| was_full) {
            self.signal(c, peer);
        }
        n as i64
    }

    /// `shutdown(SHUT_WR)`: the peer reads an end of file behind what is on the way.
    fn shutdown(&mut self, c: &mut Ctx, id: usize) -> i64 {
        let Some(s) = self.stream(id).filter(|s| !s.connecting && !s.reset) else { return i64::from(-libc::ENOTCONN) };
        let first = !std::mem::replace(&mut s.write_shut, true);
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

fn is_socket(fd: c_int) -> bool {
    enter(|_| net().id(fd).is_some()).unwrap_or(false)
}

/// Deliver what has arrived; when the next thing does.
pub(crate) fn deliver(c: &mut Ctx) -> Option<u64> {
    net().deliver(c)
}

/// `close(2)` is about to close `fd`.
pub(crate) fn close(fd: c_int) {
    enter(|c| {
        let mut net = net();
        if let Some(id) = net.id(fd) {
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
                let fd = net.socks[id].fd;
                net.close(c, id, false);
                if let Some(fd) = fd {
                    sys(libc::SYS_close, [i64::from(fd), 0, 0, 0, 0, 0]);
                }
            }
        }
    })
    .expect("inside a simulation");
}

/// The only flag taken is `MSG_NOSIGNAL`: a send here raises no signal.
fn check_flags(call: &str, flags: c_int) {
    if flags & !libc::MSG_NOSIGNAL != 0 {
        unsimulated(format_args!("{call} with flags {flags:#x}"));
    }
}

/// `send` on a socket of the run's of `parts`, for `send` and `writev`.
pub(crate) fn send_parts(fd: c_int, parts: &[&[u8]], flags: c_int) -> Option<i64> {
    on_socket(fd, |net, c, id| {
        check_flags("send", flags);
        let n = net.send(c, id, parts);
        let sum = parts.iter().fold(0, |h: u64, p| h.rotate_left(1) ^ digest(p));
        door_of(c, format_args!("tcp send {fd} = {n} {sum:x}"));
        n
    })
}

/// A door to a socket that nothing here goes through. The kernel would read or write the eventfd.
pub(crate) fn refuse_socket(fd: c_int, call: &str) {
    if is_socket(fd) {
        unsimulated(format_args!("{call} on a TCP socket"));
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

/// Answer with an address, cut to the room given, as the kernel does.
///
/// # Safety
/// `len` is null, or names the room at `out`.
unsafe fn answer(at: SocketAddrV4, out: *mut sockaddr, len: *mut socklen_t) {
    if out.is_null() || len.is_null() {
        return;
    }
    // SAFETY: zero is a valid `sockaddr_in`.
    let mut a: sockaddr_in = unsafe { std::mem::zeroed() };
    a.sin_family = libc::AF_INET as libc::sa_family_t;
    a.sin_port = at.port().to_be();
    a.sin_addr.s_addr = u32::from(*at.ip()).to_be();
    let full = size_of::<sockaddr_in>();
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
        if domain != libc::AF_INET || kind & !flags != libc::SOCK_STREAM || ![0, libc::IPPROTO_TCP].contains(&protocol) {
            unsimulated(format_args!("socket of domain {domain} type {kind:#x} protocol {protocol}"));
        }
        let mut net = net();
        let id = net.add(c.proc(), UNBOUND, Role::Idle);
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
    let r = on_socket(fd, |net, _, id| unsafe { loopback("bind", addr, len) }.map_or_else(|e| e, |at| net.bind(id, at)));
    or_kernel("bind", r, libc::SYS_bind, [i64::from(fd), addr as i64, i64::from(len), 0, 0, 0]) as c_int
}

#[unsafe(no_mangle)]
unsafe extern "C" fn listen(fd: c_int, backlog: c_int) -> c_int {
    let r = on_socket(fd, |net, _, id| net.listen(id, backlog));
    or_kernel("listen", r, libc::SYS_listen, [i64::from(fd), i64::from(backlog), 0, 0, 0, 0]) as c_int
}

#[unsafe(no_mangle)]
unsafe extern "C" fn connect(fd: c_int, addr: *const sockaddr, len: socklen_t) -> c_int {
    // SAFETY: the caller's address, as libc's contract.
    let r = on_socket(fd, |net, c, id| unsafe { loopback("connect", addr, len) }.map_or_else(|e| e, |to| net.connect(c, id, to)));
    or_kernel("connect", r, libc::SYS_connect, [i64::from(fd), addr as i64, i64::from(len), 0, 0, 0]) as c_int
}

#[unsafe(no_mangle)]
unsafe extern "C" fn accept4(fd: c_int, addr: *mut sockaddr, len: *mut socklen_t, flags: c_int) -> c_int {
    let r = on_socket(fd, |net, c, id| {
        net.accept(c, id, flags).map_or_else(
            |e| e,
            |(new, remote)| {
                // SAFETY: the caller's room for an address, as libc's contract.
                unsafe { answer(remote, addr, len) };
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
        unsafe { answer(net.socks[id].local, addr, len) };
        0i64
    });
    errno_result(r.unwrap_or_else(|| sys(libc::SYS_getsockname, [i64::from(fd), addr as i64, len as i64, 0, 0, 0]))) as c_int
}

#[unsafe(no_mangle)]
unsafe extern "C" fn getpeername(fd: c_int, addr: *mut sockaddr, len: *mut socklen_t) -> c_int {
    let r = on_socket(fd, |net, _, id| match net.stream(id).filter(|s| !s.connecting && !s.reset) {
        Some(s) => {
            // SAFETY: the caller's room for an address, as libc's contract.
            unsafe { answer(s.remote, addr, len) };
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
        if (level, name) != (libc::SOL_SOCKET, libc::SO_ERROR) || (unsafe { *len } as usize) < size_of::<c_int>() {
            unsimulated(format_args!("getsockopt {level} {name} of a TCP socket"));
        }
        let error = net.stream(id).and_then(|s| s.error.take()).unwrap_or(0);
        // SAFETY: room for an int, as checked.
        unsafe {
            std::ptr::write_unaligned(value.cast::<c_int>(), error);
            *len = size_of::<c_int>() as socklen_t;
        }
        0i64
    });
    errno_result(r.unwrap_or_else(|| sys(libc::SYS_getsockopt, [i64::from(fd), i64::from(level), i64::from(name), value as i64, len as i64, 0]))) as c_int
}

/// The options accepted change nothing here: there is no Nagle delay, no `TIME_WAIT`, and no silent peer to probe.
#[unsafe(no_mangle)]
unsafe extern "C" fn setsockopt(fd: c_int, level: c_int, name: c_int, value: *const c_void, len: socklen_t) -> c_int {
    let r = on_socket(fd, |_, _, _| {
        match (level, name) {
            (libc::SOL_SOCKET, libc::SO_REUSEADDR | libc::SO_KEEPALIVE) => {}
            (libc::IPPROTO_TCP, libc::TCP_NODELAY | libc::TCP_KEEPIDLE | libc::TCP_KEEPINTVL | libc::TCP_KEEPCNT) => {}
            _ => unsimulated(format_args!("setsockopt {level} {name} of a TCP socket")),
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
    let got = on_socket(fd, |net, c, id| {
        check_flags("recv", flags);
        if !addr.is_null() {
            unsimulated(format_args!("recvfrom asking who sent, on a TCP socket"));
        }
        // SAFETY: the caller's buffer, as libc's contract.
        let out = if len == 0 { &mut [][..] } else { unsafe { std::slice::from_raw_parts_mut(buf.cast::<u8>(), len) } };
        let n = net.recv(c, id, out);
        door_of(c, format_args!("tcp recv {fd} = {n}"));
        n
    });
    errno_result(got.unwrap_or_else(|| sys(libc::SYS_recvfrom, [i64::from(fd), buf as i64, len as i64, i64::from(flags), addr as i64, alen as i64]))) as ssize_t
}

#[unsafe(no_mangle)]
unsafe extern "C" fn recv(fd: c_int, buf: *mut c_void, len: size_t, flags: c_int) -> ssize_t {
    // SAFETY: the caller's arguments, with no address.
    unsafe { recvfrom(fd, buf, len, flags, std::ptr::null_mut(), std::ptr::null_mut()) }
}

/// A send with ancillary data, as the handoff's socket makes it: a `write` with an envelope.
#[unsafe(no_mangle)]
unsafe extern "C" fn sendmsg(fd: c_int, msg: *const libc::msghdr, flags: c_int) -> ssize_t {
    refuse_socket(fd, "sendmsg");
    let r = sys(libc::SYS_sendmsg, [i64::from(fd), msg as i64, i64::from(flags), 0, 0, 0]);
    pair_sent(0);
    errno_result(r) as ssize_t
}

#[unsafe(no_mangle)]
unsafe extern "C" fn recvmsg(fd: c_int, msg: *mut libc::msghdr, flags: c_int) -> ssize_t {
    refuse_socket(fd, "recvmsg");
    errno_result(sys(libc::SYS_recvmsg, [i64::from(fd), msg as i64, i64::from(flags), 0, 0, 0])) as ssize_t
}

/// On a socket pair too, the peer reads end of file from here on, as when the process at this end dies: pollers look again.
#[unsafe(no_mangle)]
unsafe extern "C" fn shutdown(fd: c_int, how: c_int) -> c_int {
    let tcp = on_socket(fd, |net, c, id| {
        if how != libc::SHUT_WR {
            unsimulated(format_args!("shutdown {how} of a TCP socket"));
        }
        net.shutdown(c, id)
    });
    if let Some(r) = tcp {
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
