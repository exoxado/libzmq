/* SPDX-License-Identifier: MPL-2.0 */

#ifndef __TCP_CONNECTER_HPP_INCLUDED__
#define __TCP_CONNECTER_HPP_INCLUDED__

#include "fd.hpp"
#include "stdint.hpp"
#include "stream_connecter_base.hpp"

#ifdef ZMQ_HAVE_CARES
#include "cares_resolver.hpp"
#include <string>
#endif

namespace zmq
{
class tcp_connecter_t ZMQ_FINAL
    : public stream_connecter_base_t
#ifdef ZMQ_HAVE_CARES
      ,
      private cares_resolver_t::i_handler
#endif
{
  public:
    //  If 'delayed_start' is true connecter first waits for a while,
    //  then starts connection process.
    tcp_connecter_t (zmq::io_thread_t *io_thread_,
                     zmq::session_base_t *session_,
                     const options_t &options_,
                     address_t *addr_,
                     bool delayed_start_);
    ~tcp_connecter_t ();

  private:
    //  ID of the timer used to check the connect timeout, must be different from stream_connecter_base_t::reconnect_timer_id.
    enum
    {
        connect_timer_id = 2
#ifdef ZMQ_HAVE_CARES
        ,
        ares_timer_id = 3
#endif
    };

    //  Handlers for incoming commands.
    void process_term (int linger_);

    //  Handlers for I/O events.
    void in_event () ZMQ_OVERRIDE;
    void out_event () ZMQ_OVERRIDE;
    void timer_event (int id_) ZMQ_OVERRIDE;

    //  Internal function to start the actual connection establishment.
    void start_connecting ();

    //  Internal function to add a connect timer
    void add_connect_timer ();

    //  Open TCP connecting socket. Returns -1 in case of error,
    //  0 if connect was successful immediately. Returns -1 with
    //  EAGAIN errno if async connect was launched.
    int open ();

    //  Get the file descriptor of newly created connection. Returns
    //  retired_fd if the connection was unsuccessful.
    fd_t connect ();

    //  Tunes a connected socket.
    bool tune_socket (fd_t fd_);

    //  Handles the result of open() — registers with poller or reconnects.
    void handle_connect_result (int rc_);

    //  True iff a timer has been started.
    bool _connect_timer_started;

#ifdef ZMQ_HAVE_CARES
    //  Processes a completed DNS result and starts TCP connect.
    void handle_dns_result ();

    //  Builds the address string with the hostname replaced by the
    //  resolved IP address.
    std::string build_resolved_address (const char *ip_, int family_) const;

    //  cares_resolver_t::i_handler implementation.
    handle_t cares_add_fd (fd_t fd_);
    void cares_rm_fd (handle_t handle_);
    void cares_set_pollin (handle_t handle_);
    void cares_reset_pollin (handle_t handle_);
    void cares_set_pollout (handle_t handle_);
    void cares_reset_pollout (handle_t handle_);
    void cares_add_timer (int timeout_ms_);
    void cares_cancel_timer ();

    cares_resolver_t _resolver;
    bool _ares_timer_started;

    //  Resolved address string for the current connect attempt.
    std::string _resolved_address;
#endif

    ZMQ_NON_COPYABLE_NOR_MOVABLE (tcp_connecter_t)
};
}

#endif
