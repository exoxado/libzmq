/* SPDX-License-Identifier: MPL-2.0 */

#include "precompiled.hpp"

#ifdef ZMQ_HAVE_CARES

#include <cstring>
#include <cstdlib>

#include "cares_resolver.hpp"
#include "err.hpp"

#if !defined ZMQ_HAVE_WINDOWS
#include <arpa/inet.h>
#include <netinet/in.h>
#endif

zmq::cares_resolver_t::cares_resolver_t () :
    _handler (NULL),
    _channel (NULL),
    _timer_started (false)
{
    _result.status = 0;
    _result.addrinfo = NULL;
    _result.ready = false;
}

zmq::cares_resolver_t::~cares_resolver_t ()
{
    zmq_assert (!_channel);
    zmq_assert (_handles.empty ());
    zmq_assert (!_timer_started);
}

void zmq::cares_resolver_t::start (i_handler *handler_,
                                    const char *hostname_,
                                    bool ipv6_,
                                    int socktype_)
{
    zmq_assert (!_channel);
    zmq_assert (_handles.empty ());
    zmq_assert (handler_);

    _handler = handler_;

    struct ares_options opts;
    memset (&opts, 0, sizeof (opts));
    opts.sock_state_cb = sock_state_cb;
    opts.sock_state_cb_data = this;

    int rc = ares_init_options (&_channel, &opts, ARES_OPT_SOCK_STATE_CB);
    if (rc != ARES_SUCCESS) {
        _channel = NULL;
        _result.status = rc;
        _result.addrinfo = NULL;
        _result.ready = true;
        return;
    }

    //  Allow overriding the DNS server for testing and debugging.
    const char *nameserver = getenv ("ZMQ_NAMESERVER");
    if (nameserver)
        ares_set_servers_ports_csv (_channel, nameserver);

    struct ares_addrinfo_hints hints;
    memset (&hints, 0, sizeof (hints));
    hints.ai_family = ipv6_ ? AF_INET6 : AF_INET;
    hints.ai_socktype = socktype_;
    if (hints.ai_family == AF_INET6)
        hints.ai_flags |= ARES_AI_V4MAPPED;

    _result.status = 0;
    _result.addrinfo = NULL;
    _result.ready = false;

    ares_getaddrinfo (_channel, hostname_, NULL, &hints, addrinfo_cb, this);

    //  c-ares may have resolved synchronously (e.g. from /etc/hosts).
    //  If so, the callback already fired and the result is ready.
    if (_result.ready)
        return;

    update_timer ();
}

void zmq::cares_resolver_t::process_in ()
{
    zmq_assert (_channel);

    //  Snapshot tracked fds — ares_process_fd may modify _handles
    //  via the socket state callback.
    ares_socket_t fds[ARES_GETSOCK_MAXNUM];
    int nfds = 0;
    for (handles_t::iterator it = _handles.begin ();
         it != _handles.end () && nfds < ARES_GETSOCK_MAXNUM; ++it)
        fds[nfds++] = it->first;

    for (int i = 0; i < nfds && _channel && !_result.ready; ++i)
        ares_process_fd (_channel, fds[i], ARES_SOCKET_BAD);

    if (!_result.ready && _channel)
        update_timer ();
}

void zmq::cares_resolver_t::process_out ()
{
    zmq_assert (_channel);

    ares_socket_t fds[ARES_GETSOCK_MAXNUM];
    int nfds = 0;
    for (handles_t::iterator it = _handles.begin ();
         it != _handles.end () && nfds < ARES_GETSOCK_MAXNUM; ++it)
        fds[nfds++] = it->first;

    for (int i = 0; i < nfds && _channel && !_result.ready; ++i)
        ares_process_fd (_channel, ARES_SOCKET_BAD, fds[i]);

    if (!_result.ready && _channel)
        update_timer ();
}

void zmq::cares_resolver_t::process_timeout ()
{
    zmq_assert (_channel);

    _timer_started = false;
    ares_process_fd (_channel, ARES_SOCKET_BAD, ARES_SOCKET_BAD);

    if (!_result.ready && _channel)
        update_timer ();
}

void zmq::cares_resolver_t::cancel ()
{
    cleanup ();
}

bool zmq::cares_resolver_t::active () const
{
    return _channel != NULL;
}

bool zmq::cares_resolver_t::has_result () const
{
    return _result.ready;
}

int zmq::cares_resolver_t::get_result (char *ip_out_,
                                        size_t ip_len_,
                                        int *family_out_)
{
    zmq_assert (_result.ready);

    const int status = _result.status;
    struct ares_addrinfo *result = _result.addrinfo;
    _result.addrinfo = NULL;
    _result.ready = false;

    cleanup ();

    if (status != ARES_SUCCESS || !result || !result->nodes) {
        if (result)
            ares_freeaddrinfo (result);
        return status != ARES_SUCCESS ? status : ARES_ENOTFOUND;
    }

    struct ares_addrinfo_node *node = result->nodes;
    *family_out_ = node->ai_family;

    if (node->ai_family == AF_INET) {
        const struct sockaddr_in *sa =
          reinterpret_cast<const struct sockaddr_in *> (node->ai_addr);
        inet_ntop (AF_INET, &sa->sin_addr, ip_out_,
                   static_cast<socklen_t> (ip_len_));
    } else {
        const struct sockaddr_in6 *sa =
          reinterpret_cast<const struct sockaddr_in6 *> (node->ai_addr);
        inet_ntop (AF_INET6, &sa->sin6_addr, ip_out_,
                   static_cast<socklen_t> (ip_len_));
    }

    ares_freeaddrinfo (result);
    return ARES_SUCCESS;
}

void zmq::cares_resolver_t::sock_state_cb (void *data_,
                                             ares_socket_t fd_,
                                             int readable_,
                                             int writable_)
{
    cares_resolver_t *self = static_cast<cares_resolver_t *> (data_);

    if (readable_ || writable_) {
        handles_t::iterator it = self->_handles.find (fd_);
        if (it == self->_handles.end ()) {
            handle_t h = self->_handler->cares_add_fd (fd_);
            self->_handles.insert (handles_t::value_type (fd_, h));
            it = self->_handles.find (fd_);
        }
        if (readable_)
            self->_handler->cares_set_pollin (it->second);
        else
            self->_handler->cares_reset_pollin (it->second);
        if (writable_)
            self->_handler->cares_set_pollout (it->second);
        else
            self->_handler->cares_reset_pollout (it->second);
    } else {
        handles_t::iterator it = self->_handles.find (fd_);
        if (it != self->_handles.end ()) {
            self->_handler->cares_rm_fd (it->second);
            self->_handles.erase (it);
        }
    }
}

void zmq::cares_resolver_t::addrinfo_cb (void *arg_,
                                           int status_,
                                           int /* timeouts_ */,
                                           struct ares_addrinfo *result_)
{
    cares_resolver_t *self = static_cast<cares_resolver_t *> (arg_);

    //  Don't overwrite an existing staged result (e.g. from a cancel).
    if (self->_result.ready) {
        if (result_)
            ares_freeaddrinfo (result_);
        return;
    }

    self->_result.status = status_;
    self->_result.addrinfo = result_;
    self->_result.ready = true;
}

void zmq::cares_resolver_t::update_timer ()
{
    if (_timer_started) {
        _handler->cares_cancel_timer ();
        _timer_started = false;
    }

    struct timeval tv;
    struct timeval *tvp = ares_timeout (_channel, NULL, &tv);
    if (tvp) {
        int timeout_ms =
          static_cast<int> (tvp->tv_sec * 1000 + tvp->tv_usec / 1000);
        if (timeout_ms <= 0)
            timeout_ms = 1;
        _handler->cares_add_timer (timeout_ms);
        _timer_started = true;
    }
}

void zmq::cares_resolver_t::cleanup ()
{
    if (_timer_started) {
        _handler->cares_cancel_timer ();
        _timer_started = false;
    }

    if (_channel) {
        //  Cancel pending queries — triggers callback with ARES_ECANCELLED.
        //  The sock_state_cb may remove some fds from _handles.
        ares_cancel (_channel);

        //  Remove any fds that remain tracked.
        for (handles_t::iterator it = _handles.begin ();
             it != _handles.end (); ++it) {
            _handler->cares_rm_fd (it->second);
        }
        _handles.clear ();

        ares_destroy (_channel);
        _channel = NULL;
    }

    //  Free any staged DNS result that was never consumed.
    if (_result.addrinfo) {
        ares_freeaddrinfo (_result.addrinfo);
    }
    _result.addrinfo = NULL;
    _result.ready = false;
}

#endif // ZMQ_HAVE_CARES
