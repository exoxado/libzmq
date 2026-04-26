/* SPDX-License-Identifier: MPL-2.0 */

#include "precompiled.hpp"
#include <new>
#include <string>

#include "macros.hpp"
#include "tcp_connecter.hpp"
#include "io_thread.hpp"
#include "err.hpp"
#include "ip.hpp"
#include "tcp.hpp"
#include "address.hpp"
#include "tcp_address.hpp"
#include "session_base.hpp"

#if !defined ZMQ_HAVE_WINDOWS
#include <unistd.h>
#include <sys/types.h>
#include <sys/socket.h>
#include <arpa/inet.h>
#include <netinet/tcp.h>
#include <netinet/in.h>
#include <netdb.h>
#include <fcntl.h>
#ifdef ZMQ_HAVE_VXWORKS
#include <sockLib.h>
#endif
#ifdef ZMQ_HAVE_OPENVMS
#include <ioctl.h>
#endif
#endif

#ifdef __APPLE__
#include <TargetConditionals.h>
#endif

zmq::tcp_connecter_t::tcp_connecter_t (class io_thread_t *io_thread_,
                                       class session_base_t *session_,
                                       const options_t &options_,
                                       address_t *addr_,
                                       bool delayed_start_) :
    stream_connecter_base_t (
      io_thread_, session_, options_, addr_, delayed_start_),
    _connect_timer_started (false)
#ifdef ZMQ_HAVE_CARES
    ,
    _ares_timer_started (false)
#endif
{
    zmq_assert (_addr->protocol == protocol_name::tcp);
}

zmq::tcp_connecter_t::~tcp_connecter_t ()
{
    zmq_assert (!_connect_timer_started);
#ifdef ZMQ_HAVE_CARES
    zmq_assert (!_ares_timer_started);
#endif
}

void zmq::tcp_connecter_t::process_term (int linger_)
{
    if (_connect_timer_started) {
        cancel_timer (connect_timer_id);
        _connect_timer_started = false;
    }

#ifdef ZMQ_HAVE_CARES
    _resolver.cancel ();
#endif

    stream_connecter_base_t::process_term (linger_);
}

void zmq::tcp_connecter_t::in_event ()
{
#ifdef ZMQ_HAVE_CARES
    if (_resolver.active ()) {
        _resolver.process_in ();
        if (_resolver.has_result ())
            handle_dns_result ();
        return;
    }
#endif
    stream_connecter_base_t::in_event ();
}

void zmq::tcp_connecter_t::out_event ()
{
#ifdef ZMQ_HAVE_CARES
    if (_resolver.active ()) {
        _resolver.process_out ();
        if (_resolver.has_result ())
            handle_dns_result ();
        return;
    }
#endif

    if (_connect_timer_started) {
        cancel_timer (connect_timer_id);
        _connect_timer_started = false;
    }

    //  TODO this is still very similar to (t)ipc_connecter_t, maybe the
    //  differences can be factored out

    rm_handle ();

    const fd_t fd = connect ();

    if (fd == retired_fd
        && ((options.reconnect_stop & ZMQ_RECONNECT_STOP_CONN_REFUSED)
            && errno == ECONNREFUSED)) {
        send_conn_failed (_session);
        close ();
        terminate ();
        return;
    }

    //  Handle the error condition by attempt to reconnect.
    if (fd == retired_fd || !tune_socket (fd)) {
        close ();
        add_reconnect_timer ();
        return;
    }

    create_engine (fd, get_socket_name<tcp_address_t> (fd, socket_end_local));
}

void zmq::tcp_connecter_t::timer_event (int id_)
{
#ifdef ZMQ_HAVE_CARES
    if (id_ == ares_timer_id) {
        _ares_timer_started = false;
        if (_resolver.active ()) {
            _resolver.process_timeout ();
            if (_resolver.has_result ())
                handle_dns_result ();
        }
        return;
    }
#endif
    if (id_ == connect_timer_id) {
        _connect_timer_started = false;
#ifdef ZMQ_HAVE_CARES
        if (_resolver.active ()) {
            _resolver.cancel ();
        } else
#endif
        {
            rm_handle ();
            close ();
        }
        add_reconnect_timer ();
    } else
        stream_connecter_base_t::timer_event (id_);
}

void zmq::tcp_connecter_t::start_connecting ()
{
#ifdef ZMQ_HAVE_CARES
    _resolved_address.clear ();

    //  Extract hostname from the address string.
    const std::string &addr = _addr->address;
    const char *name = addr.c_str ();
    const char *src_delim = strrchr (name, ';');
    if (src_delim)
        name = src_delim + 1;
    const char *port_delim = strrchr (name, ':');
    zmq_assert (port_delim);
    std::string host (name, static_cast<size_t> (port_delim - name));
    if (host.size () >= 2 && host[0] == '[' && host[host.size () - 1] == ']')
        host = host.substr (1, host.size () - 2);

    _resolver.start (this, host.c_str (), options.ipv6, SOCK_STREAM);

    if (_resolver.has_result ()) {
        handle_dns_result ();
    } else {
        add_connect_timer ();
    }
#else
    //  Open the connecting socket.
    const int rc = open ();
    handle_connect_result (rc);
#endif
}

void zmq::tcp_connecter_t::handle_connect_result (int rc_)
{
    //  Connect may succeed in synchronous manner.
    if (rc_ == 0) {
        _handle = add_fd (_s);
        out_event ();
    }

    //  Connection establishment may be delayed. Poll for its completion.
    else if (rc_ == -1 && errno == EINPROGRESS) {
        _handle = add_fd (_s);
        set_pollout (_handle);
        _socket->event_connect_delayed (
          make_unconnected_connect_endpoint_pair (_endpoint), zmq_errno ());

        //  add userspace connect timeout
        add_connect_timer ();
    }

    //  Handle any other error condition by eventual reconnect.
    else {
        if (_s != retired_fd)
            close ();
        if (_connect_timer_started) {
            cancel_timer (connect_timer_id);
            _connect_timer_started = false;
        }
        add_reconnect_timer ();
    }
}

void zmq::tcp_connecter_t::add_connect_timer ()
{
    if (options.connect_timeout > 0 && !_connect_timer_started) {
        add_timer (options.connect_timeout, connect_timer_id);
        _connect_timer_started = true;
    }
}

int zmq::tcp_connecter_t::open ()
{
    zmq_assert (_s == retired_fd);

    //  Resolve the address
    if (_addr->resolved.tcp_addr != NULL) {
        LIBZMQ_DELETE (_addr->resolved.tcp_addr);
    }

    _addr->resolved.tcp_addr = new (std::nothrow) tcp_address_t ();
    alloc_assert (_addr->resolved.tcp_addr);

    const char *addr_str = _addr->address.c_str ();
#ifdef ZMQ_HAVE_CARES
    if (!_resolved_address.empty ())
        addr_str = _resolved_address.c_str ();
#endif

    _s = tcp_open_socket (addr_str, options, false, true,
                          _addr->resolved.tcp_addr);
    if (_s == retired_fd) {
        //  TODO we should emit some event in this case!

        LIBZMQ_DELETE (_addr->resolved.tcp_addr);
        return -1;
    }
    zmq_assert (_addr->resolved.tcp_addr != NULL);

    // Set the socket to non-blocking mode so that we get async connect().
    unblock_socket (_s);

    const tcp_address_t *const tcp_addr = _addr->resolved.tcp_addr;

    int rc;

    // Set a source address for conversations
    if (tcp_addr->has_src_addr ()) {
        //  Allow reusing of the address, to connect to different servers
        //  using the same source port on the client.
        int flag = 1;
#ifdef ZMQ_HAVE_WINDOWS
        rc = setsockopt (_s, SOL_SOCKET, SO_REUSEADDR,
                         reinterpret_cast<const char *> (&flag), sizeof (int));
        wsa_assert (rc != SOCKET_ERROR);
#elif defined ZMQ_HAVE_VXWORKS
        rc = setsockopt (_s, SOL_SOCKET, SO_REUSEADDR, (char *) &flag,
                         sizeof (int));
        errno_assert (rc == 0);
#else
        rc = setsockopt (_s, SOL_SOCKET, SO_REUSEADDR, &flag, sizeof (int));
        errno_assert (rc == 0);
#endif

#if defined ZMQ_HAVE_VXWORKS
        rc = ::bind (_s, (sockaddr *) tcp_addr->src_addr (),
                     tcp_addr->src_addrlen ());
#else
        rc = ::bind (_s, tcp_addr->src_addr (), tcp_addr->src_addrlen ());
#endif
        if (rc == -1)
            return -1;
    }

    //  Connect to the remote peer.
#if defined ZMQ_HAVE_VXWORKS
    rc = ::connect (_s, (sockaddr *) tcp_addr->addr (), tcp_addr->addrlen ());
#else
    rc = ::connect (_s, tcp_addr->addr (), tcp_addr->addrlen ());
#endif
    //  Connect was successful immediately.
    if (rc == 0) {
        return 0;
    }

    //  Translate error codes indicating asynchronous connect has been
    //  launched to a uniform EINPROGRESS.
#ifdef ZMQ_HAVE_WINDOWS
    const int last_error = WSAGetLastError ();
    if (last_error == WSAEINPROGRESS || last_error == WSAEWOULDBLOCK)
        errno = EINPROGRESS;
    else
        errno = wsa_error_to_errno (last_error);
#else
    if (errno == EINTR)
        errno = EINPROGRESS;
#endif
    return -1;
}

zmq::fd_t zmq::tcp_connecter_t::connect ()
{
    //  Async connect has finished. Check whether an error occurred
    int err = 0;
#if defined ZMQ_HAVE_HPUX || defined ZMQ_HAVE_VXWORKS
    int len = sizeof err;
#else
    socklen_t len = sizeof err;
#endif

    const int rc = getsockopt (_s, SOL_SOCKET, SO_ERROR,
                               reinterpret_cast<char *> (&err), &len);

    //  Assert if the error was caused by 0MQ bug.
    //  Networking problems are OK. No need to assert.
#ifdef ZMQ_HAVE_WINDOWS
    zmq_assert (rc == 0);
    if (err != 0) {
        if (err == WSAEBADF || err == WSAENOPROTOOPT || err == WSAENOTSOCK
            || err == WSAENOBUFS) {
            wsa_assert_no (err);
        }
        errno = wsa_error_to_errno (err);
        return retired_fd;
    }
#else
    //  Following code should handle both Berkeley-derived socket
    //  implementations and Solaris.
    if (rc == -1)
        err = errno;
    if (err != 0) {
        errno = err;
#if !defined(TARGET_OS_IPHONE) || !TARGET_OS_IPHONE
        errno_assert (errno != EBADF && errno != ENOPROTOOPT
                      && errno != ENOTSOCK && errno != ENOBUFS);
#else
        errno_assert (errno != ENOPROTOOPT && errno != ENOTSOCK
                      && errno != ENOBUFS);
#endif
        return retired_fd;
    }
#endif

    //  Return the newly connected socket.
    const fd_t result = _s;
    _s = retired_fd;
    return result;
}

bool zmq::tcp_connecter_t::tune_socket (const fd_t fd_)
{
    const int rc = tune_tcp_socket (fd_)
                   | tune_tcp_keepalives (
                     fd_, options.tcp_keepalive, options.tcp_keepalive_cnt,
                     options.tcp_keepalive_idle, options.tcp_keepalive_intvl)
                   | tune_tcp_maxrt (fd_, options.tcp_maxrt);
    return rc == 0;
}

// ---------- c-ares async DNS support ----------

#ifdef ZMQ_HAVE_CARES

std::string zmq::tcp_connecter_t::build_resolved_address (const char *ip_,
                                                           int family_) const
{
    const std::string &orig = _addr->address;

    //  Find the source/destination separator.
    const size_t src_end = orig.rfind (';');
    std::string prefix;
    std::string dest;
    if (src_end != std::string::npos) {
        prefix = orig.substr (0, src_end + 1); //  includes ';'
        dest = orig.substr (src_end + 1);
    } else {
        dest = orig;
    }

    //  Find the port (last ':').
    const size_t port_pos = dest.rfind (':');
    const std::string port = dest.substr (port_pos); //  includes ':'

    //  Build the resolved address.
    std::string result = prefix;
    if (family_ == AF_INET6)
        result += "[" + std::string (ip_) + "]";
    else
        result += ip_;
    result += port;

    return result;
}

void zmq::tcp_connecter_t::handle_dns_result ()
{
    char ip[INET6_ADDRSTRLEN];
    int family;
    const int status = _resolver.get_result (ip, sizeof (ip), &family);

    if (status != ARES_SUCCESS) {
        _socket->event_connect_delayed (
          make_unconnected_connect_endpoint_pair (_endpoint), zmq_errno ());

        if (_connect_timer_started) {
            cancel_timer (connect_timer_id);
            _connect_timer_started = false;
        }
        add_reconnect_timer ();
        return;
    }

    //  Build the address string with hostname replaced by the resolved IP.
    //  The existing open() → tcp_open_socket() → getaddrinfo() path handles
    //  the re-parse — getaddrinfo on an IP literal returns instantly.
    _resolved_address = build_resolved_address (ip, family);

    const int rc = open ();
    handle_connect_result (rc);
}

//  cares_resolver_t::i_handler implementation — forward to io_object_t.

zmq::tcp_connecter_t::handle_t
zmq::tcp_connecter_t::cares_add_fd (fd_t fd_)
{
    return add_fd (fd_);
}

void zmq::tcp_connecter_t::cares_rm_fd (handle_t handle_)
{
    rm_fd (handle_);
}

void zmq::tcp_connecter_t::cares_set_pollin (handle_t handle_)
{
    set_pollin (handle_);
}

void zmq::tcp_connecter_t::cares_reset_pollin (handle_t handle_)
{
    reset_pollin (handle_);
}

void zmq::tcp_connecter_t::cares_set_pollout (handle_t handle_)
{
    set_pollout (handle_);
}

void zmq::tcp_connecter_t::cares_reset_pollout (handle_t handle_)
{
    reset_pollout (handle_);
}

void zmq::tcp_connecter_t::cares_add_timer (int timeout_ms_)
{
    if (_ares_timer_started) {
        cancel_timer (ares_timer_id);
        _ares_timer_started = false;
    }
    add_timer (timeout_ms_, ares_timer_id);
    _ares_timer_started = true;
}

void zmq::tcp_connecter_t::cares_cancel_timer ()
{
    if (_ares_timer_started) {
        cancel_timer (ares_timer_id);
        _ares_timer_started = false;
    }
}

#endif // ZMQ_HAVE_CARES
