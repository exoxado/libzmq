/* SPDX-License-Identifier: MPL-2.0 */

#ifndef __CARES_RESOLVER_HPP_INCLUDED__
#define __CARES_RESOLVER_HPP_INCLUDED__

#include "platform.hpp"

#ifdef ZMQ_HAVE_CARES

#include <ares.h>
#include <map>

#include "fd.hpp"
#include "poller.hpp"
#include "macros.hpp"

namespace zmq
{
//  Reusable asynchronous DNS resolver backed by c-ares.
//
//  Integrates with the libzmq poller via an i_handler interface that
//  the owning io_object_t implements to forward add_fd/rm_fd/etc.
//
//  Usage:
//    1. Call start() with the hostname to resolve.
//    2. If has_result() is true immediately, call get_result() (sync path).
//    3. Otherwise, wait for in_event/out_event/timer_event on the tracked
//       fds/timer and forward them to process_in/process_out/process_timeout.
//    4. After each process_*(), check has_result().
//    5. When has_result() is true, call get_result() to consume the result
//       and clean up c-ares state.

class cares_resolver_t
{
  public:
    typedef poller_t::handle_t handle_t;

    //  Interface implemented by the owner to provide poller access.
    class i_handler
    {
      public:
        virtual ~i_handler () ZMQ_DEFAULT;
        virtual handle_t cares_add_fd (fd_t fd_) = 0;
        virtual void cares_rm_fd (handle_t handle_) = 0;
        virtual void cares_set_pollin (handle_t handle_) = 0;
        virtual void cares_reset_pollin (handle_t handle_) = 0;
        virtual void cares_set_pollout (handle_t handle_) = 0;
        virtual void cares_reset_pollout (handle_t handle_) = 0;
        virtual void cares_add_timer (int timeout_ms_) = 0;
        virtual void cares_cancel_timer () = 0;
    };

    cares_resolver_t ();
    ~cares_resolver_t ();

    //  Start async DNS resolution for hostname_.
    //  socktype_ is SOCK_STREAM or SOCK_DGRAM.
    void start (i_handler *handler_,
                const char *hostname_,
                bool ipv6_,
                int socktype_);

    //  Forward I/O events from the poller.
    void process_in ();
    void process_out ();
    void process_timeout ();

    //  Cancel any pending resolution and clean up.
    void cancel ();

    //  True if a DNS query is in progress.
    bool active () const;

    //  True if the query completed (success or failure).
    bool has_result () const;

    //  Consume the result and clean up c-ares state.
    //  Returns ARES_SUCCESS on success (ip_out_ and family_out_ are set).
    //  Returns a c-ares error code on failure.
    int get_result (char *ip_out_, size_t ip_len_, int *family_out_);

  private:
    static void sock_state_cb (void *data_,
                                ares_socket_t fd_,
                                int readable_,
                                int writable_);
    static void addrinfo_cb (void *arg_,
                              int status_,
                              int timeouts_,
                              struct ares_addrinfo *result_);

    void update_timer ();
    void cleanup ();

    i_handler *_handler;
    ares_channel_t *_channel;

    typedef std::map<ares_socket_t, handle_t> handles_t;
    handles_t _handles;

    struct
    {
        int status;
        struct ares_addrinfo *addrinfo;
        bool ready;
    } _result;

    bool _timer_started;

    ZMQ_NON_COPYABLE_NOR_MOVABLE (cares_resolver_t)
};
}

#endif // ZMQ_HAVE_CARES

#endif
