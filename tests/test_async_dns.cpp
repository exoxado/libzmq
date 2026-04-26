/* SPDX-License-Identifier: MPL-2.0 */

/*
 * Tests for asynchronous DNS resolution via c-ares in tcp_connecter_t.
 *
 * Test coverage:
 *   1. test_hostname_connect           — hostname resolves, messages flow
 *   2. test_dns_failure_reconnects     — bad hostname triggers reconnect events
 *   3. test_close_during_dns           — close while DNS is in-progress (c-ares)
 *   4. test_slow_dns_nonblocking       — slow DNS doesn't block I/O thread (c-ares)
 *   5. test_dns_connect_timeout        — connect timeout fires during DNS (c-ares)
 *   6. test_dns_failure_good_connection — bad DNS + good numeric both work (c-ares)
 *
 * Tests 3-6 require c-ares (ZMQ_HAVE_CARES) and use a "silent DNS server"
 * (a local UDP socket that never responds) to simulate slow/hanging DNS.
 * The ZMQ_NAMESERVER environment variable points c-ares at this stub.
 */

#include "testutil.hpp"
#include "testutil_unity.hpp"
#include "testutil_monitoring.hpp"

#include <string.h>
#include <assert.h>

#if defined(ZMQ_HAVE_CARES) && !defined(_WIN32)
#include <sys/socket.h>
#include <netinet/in.h>
#include <arpa/inet.h>

static int _dns_sock = -1;

//  Create a UDP socket that accepts but never responds to DNS queries.
//  Writes "127.0.0.1:PORT" to addr_out.  Returns the socket fd.
static int create_silent_dns_server (char *addr_out_, size_t addr_len_)
{
    int sock = socket (AF_INET, SOCK_DGRAM, 0);
    assert (sock >= 0);

    struct sockaddr_in sin;
    memset (&sin, 0, sizeof (sin));
    sin.sin_family = AF_INET;
    sin.sin_addr.s_addr = htonl (INADDR_LOOPBACK);
    sin.sin_port = 0;

    int rc = bind (sock, (struct sockaddr *) &sin, sizeof (sin));
    assert (rc == 0);

    struct sockaddr_in bound;
    socklen_t bound_len = sizeof (bound);
    rc = getsockname (sock, (struct sockaddr *) &bound, &bound_len);
    assert (rc == 0);

    snprintf (addr_out_, addr_len_, "127.0.0.1:%d", ntohs (bound.sin_port));
    return sock;
}
#endif

void setUp ()
{
    setup_test_context ();
#if defined(ZMQ_HAVE_CARES) && !defined(_WIN32)
    _dns_sock = -1;
#endif
}

void tearDown ()
{
#if defined(ZMQ_HAVE_CARES) && !defined(_WIN32)
    if (_dns_sock >= 0) {
        close (_dns_sock);
        _dns_sock = -1;
    }
    unsetenv ("ZMQ_NAMESERVER");
#endif
    teardown_test_context ();
}

/* ------------------------------------------------------------------ */
/*  Test 1: hostname connect and message exchange                     */
/*                                                                    */
/*  Exercises the c-ares synchronous-resolution fast-path (localhost  */
/*  is in /etc/hosts) and verifies that messages flow end-to-end.     */
/*  Works with or without c-ares.                                     */
/* ------------------------------------------------------------------ */

void test_hostname_connect ()
{
    void *pull = test_context_socket (ZMQ_PULL);

    char bound_endpoint[MAX_SOCKET_STRING];
    bind_loopback_ipv4 (pull, bound_endpoint, sizeof (bound_endpoint));

    //  Extract port number from bound endpoint.
    const char *port = strrchr (bound_endpoint, ':');
    TEST_ASSERT_NOT_NULL (port);

    char connect_endpoint[MAX_SOCKET_STRING];
    snprintf (connect_endpoint, sizeof (connect_endpoint),
              "tcp://localhost%s", port);

    void *push = test_context_socket (ZMQ_PUSH);
    TEST_ASSERT_SUCCESS_ERRNO (zmq_connect (push, connect_endpoint));

    msleep (SETTLE_TIME);

    const char *msg = "hello";
    TEST_ASSERT_EQUAL_INT (5, zmq_send (push, msg, 5, 0));

    char buf[32];
    int rc = zmq_recv (pull, buf, sizeof (buf), 0);
    TEST_ASSERT_EQUAL_INT (5, rc);
    TEST_ASSERT_EQUAL_STRING_LEN (msg, buf, 5);

    test_context_socket_close (push);
    test_context_socket_close (pull);
}

/* ------------------------------------------------------------------ */
/*  Test 2: DNS failure triggers reconnect events                     */
/*                                                                    */
/*  Connects to a guaranteed-unresolvable hostname (.invalid per      */
/*  RFC 6761) and verifies that the connecter emits reconnect events  */
/*  rather than crashing or hanging.                                  */
/*  Works with or without c-ares.                                     */
/* ------------------------------------------------------------------ */

void test_dns_failure_reconnects ()
{
    void *sock = test_context_socket (ZMQ_PUSH);

    //  Monitor all events.
    TEST_ASSERT_SUCCESS_ERRNO (
      zmq_socket_monitor (sock, "inproc://monitor", ZMQ_EVENT_ALL));
    void *mon = test_context_socket (ZMQ_PAIR);
    TEST_ASSERT_SUCCESS_ERRNO (zmq_connect (mon, "inproc://monitor"));

    //  Large reconnect interval so we don't get a flood of retries.
    int interval = 60000;
    TEST_ASSERT_SUCCESS_ERRNO (
      zmq_setsockopt (sock, ZMQ_RECONNECT_IVL, &interval, sizeof (interval)));

    //  Connect to a hostname that is guaranteed to never resolve.
    //  Trailing dot prevents search-domain appending.
    TEST_ASSERT_SUCCESS_ERRNO (
      zmq_connect (sock, "tcp://nonexistent.invalid.:9999"));

    //  Wait for the first event.
    //  With c-ares:    CONNECT_DELAYED (from handle_dns_result) then CONNECT_RETRIED
    //  Without c-ares: CONNECT_RETRIED (from handle_connect_result error path)
    int event = get_monitor_event_with_timeout (mon, NULL, NULL, 10000);
    TEST_ASSERT_TRUE (event == ZMQ_EVENT_CONNECT_DELAYED
                      || event == ZMQ_EVENT_CONNECT_RETRIED);

    if (event == ZMQ_EVENT_CONNECT_DELAYED) {
        event = get_monitor_event_with_timeout (mon, NULL, NULL, 10000);
        TEST_ASSERT_EQUAL_INT (ZMQ_EVENT_CONNECT_RETRIED, event);
    }

    test_context_socket_close_zero_linger (mon);
    test_context_socket_close_zero_linger (sock);
}

/* ================================================================== */
/*  c-ares specific tests — require a silent DNS stub                 */
/*                                                                    */
/*  These tests use ZMQ_NAMESERVER to point c-ares at a local UDP     */
/*  socket that never responds, simulating a non-responsive DNS       */
/*  server.  This makes DNS resolution take as long as c-ares's own   */
/*  timeout (seconds), giving us deterministic control.               */
/* ================================================================== */

#if defined(ZMQ_HAVE_CARES) && !defined(_WIN32)

/* ------------------------------------------------------------------ */
/*  Test 3: close during DNS resolution                               */
/*                                                                    */
/*  Exercises cleanup_ares() from process_term() while c-ares is      */
/*  waiting for a DNS response.  Must not crash, hang, or leak.       */
/* ------------------------------------------------------------------ */

void test_close_during_dns ()
{
    char dns_addr[64];
    _dns_sock = create_silent_dns_server (dns_addr, sizeof (dns_addr));
    setenv ("ZMQ_NAMESERVER", dns_addr, 1);

    void *sock = test_context_socket (ZMQ_PUSH);

    TEST_ASSERT_SUCCESS_ERRNO (
      zmq_connect (sock, "tcp://close-test.example.com:9999"));

    //  Let I/O thread start DNS resolution.
    msleep (200);

    //  Close while DNS is in progress.
    test_context_socket_close_zero_linger (sock);

    //  If we get here, cleanup_ares() completed without crash or hang.
}

/* ------------------------------------------------------------------ */
/*  Test 4: slow DNS does not block the I/O thread                    */
/*                                                                    */
/*  THE key behavioral test.  A hostname whose DNS query goes to a    */
/*  silent server (c-ares waits ~5 s) must not prevent message        */
/*  delivery on a second endpoint connected by numeric address on     */
/*  the same I/O thread.                                              */
/* ------------------------------------------------------------------ */

void test_slow_dns_nonblocking ()
{
    char dns_addr[64];
    _dns_sock = create_silent_dns_server (dns_addr, sizeof (dns_addr));
    setenv ("ZMQ_NAMESERVER", dns_addr, 1);

    //  Bind PULL to a numeric address (no DNS involved).
    void *pull = test_context_socket (ZMQ_PULL);
    char bound_endpoint[MAX_SOCKET_STRING];
    bind_loopback_ipv4 (pull, bound_endpoint, sizeof (bound_endpoint));

    void *push = test_context_socket (ZMQ_PUSH);

    //  Only route messages to connected peers, not pending ones.
    //  Without this, PUSH round-robins across all pipes including the
    //  one whose DNS is stalling, causing messages to be buffered there.
    int immediate = 1;
    TEST_ASSERT_SUCCESS_ERRNO (
      zmq_setsockopt (push, ZMQ_IMMEDIATE, &immediate, sizeof (immediate)));

    //  Connect to stalling DNS endpoint FIRST — c-ares will wait.
    TEST_ASSERT_SUCCESS_ERRNO (
      zmq_connect (push, "tcp://stalling-host.example.com:9999"));

    //  Then connect to the good numeric endpoint.
    TEST_ASSERT_SUCCESS_ERRNO (zmq_connect (push, bound_endpoint));

    //  Wait for the good connection to establish.
    msleep (SETTLE_TIME);

    //  Timeouts ensure the test fails fast if the I/O thread is blocked.
    int timeout = 2000;
    TEST_ASSERT_SUCCESS_ERRNO (
      zmq_setsockopt (push, ZMQ_SNDTIMEO, &timeout, sizeof (timeout)));
    TEST_ASSERT_SUCCESS_ERRNO (
      zmq_setsockopt (pull, ZMQ_RCVTIMEO, &timeout, sizeof (timeout)));

    //  Send and receive — must succeed if I/O thread is not blocked.
    const char *msg = "async-dns-works";
    int len = (int) strlen (msg);
    TEST_ASSERT_EQUAL_INT (len, zmq_send (push, msg, len, 0));

    char buf[64];
    int rc = zmq_recv (pull, buf, sizeof (buf), 0);
    TEST_ASSERT_EQUAL_INT (len, rc);
    TEST_ASSERT_EQUAL_STRING_LEN (msg, buf, len);

    test_context_socket_close_zero_linger (push);
    test_context_socket_close_zero_linger (pull);
}

/* ------------------------------------------------------------------ */
/*  Test 5: connect timeout fires during DNS resolution               */
/*                                                                    */
/*  With ZMQ_CONNECT_TIMEOUT < c-ares timeout, the connect timer      */
/*  should fire first, cancel DNS, and trigger a reconnect.           */
/*  Exercises the timer_event(connect_timer_id) + cleanup_ares path.  */
/* ------------------------------------------------------------------ */

void test_dns_connect_timeout ()
{
    char dns_addr[64];
    _dns_sock = create_silent_dns_server (dns_addr, sizeof (dns_addr));
    setenv ("ZMQ_NAMESERVER", dns_addr, 1);

    void *sock = test_context_socket (ZMQ_PUSH);

    //  1-second connect timeout — shorter than c-ares default (~5 s).
    int timeout = 1000;
    TEST_ASSERT_SUCCESS_ERRNO (
      zmq_setsockopt (sock, ZMQ_CONNECT_TIMEOUT, &timeout, sizeof (timeout)));

    //  Large reconnect interval so only one cycle happens.
    int interval = 60000;
    TEST_ASSERT_SUCCESS_ERRNO (
      zmq_setsockopt (sock, ZMQ_RECONNECT_IVL, &interval, sizeof (interval)));

    //  Monitor for events.
    TEST_ASSERT_SUCCESS_ERRNO (
      zmq_socket_monitor (sock, "inproc://monitor", ZMQ_EVENT_ALL));
    void *mon = test_context_socket (ZMQ_PAIR);
    TEST_ASSERT_SUCCESS_ERRNO (zmq_connect (mon, "inproc://monitor"));

    //  Connect — DNS goes to silent server, c-ares waits.
    TEST_ASSERT_SUCCESS_ERRNO (
      zmq_connect (sock, "tcp://timeout-test.example.com:9999"));

    //  The connect timer fires after ~1 s, calling cleanup_ares() +
    //  add_reconnect_timer() which emits CONNECT_RETRIED.
    int event = get_monitor_event_with_timeout (mon, NULL, NULL, 5000);
    TEST_ASSERT_EQUAL_INT (ZMQ_EVENT_CONNECT_RETRIED, event);

    test_context_socket_close_zero_linger (mon);
    test_context_socket_close_zero_linger (sock);
}

/* ------------------------------------------------------------------ */
/*  Test 6: DNS failure does not block good connections               */
/*                                                                    */
/*  A quick DNS failure (.invalid) on one endpoint must not prevent   */
/*  a second, numeric-address endpoint from connecting and carrying   */
/*  messages.                                                         */
/* ------------------------------------------------------------------ */

void test_dns_failure_good_connection ()
{
    void *pull = test_context_socket (ZMQ_PULL);
    char bound_endpoint[MAX_SOCKET_STRING];
    bind_loopback_ipv4 (pull, bound_endpoint, sizeof (bound_endpoint));

    void *push = test_context_socket (ZMQ_PUSH);

    //  Only route messages to connected peers.
    int immediate = 1;
    TEST_ASSERT_SUCCESS_ERRNO (
      zmq_setsockopt (push, ZMQ_IMMEDIATE, &immediate, sizeof (immediate)));

    //  Connect to a failing hostname first.
    TEST_ASSERT_SUCCESS_ERRNO (
      zmq_connect (push, "tcp://nonexistent.invalid.:9999"));

    //  Then connect to the good numeric endpoint.
    TEST_ASSERT_SUCCESS_ERRNO (zmq_connect (push, bound_endpoint));

    msleep (SETTLE_TIME);

    int timeout = 2000;
    TEST_ASSERT_SUCCESS_ERRNO (
      zmq_setsockopt (push, ZMQ_SNDTIMEO, &timeout, sizeof (timeout)));
    TEST_ASSERT_SUCCESS_ERRNO (
      zmq_setsockopt (pull, ZMQ_RCVTIMEO, &timeout, sizeof (timeout)));

    const char *msg = "works";
    int len = (int) strlen (msg);
    TEST_ASSERT_EQUAL_INT (len, zmq_send (push, msg, len, 0));

    char buf[64];
    int rc = zmq_recv (pull, buf, sizeof (buf), 0);
    TEST_ASSERT_EQUAL_INT (len, rc);
    TEST_ASSERT_EQUAL_STRING_LEN (msg, buf, len);

    test_context_socket_close_zero_linger (push);
    test_context_socket_close_zero_linger (pull);
}

#endif // ZMQ_HAVE_CARES && !_WIN32

/* ------------------------------------------------------------------ */
/*  Main                                                              */
/* ------------------------------------------------------------------ */

int main (void)
{
    setup_test_environment ();

    UNITY_BEGIN ();

    RUN_TEST (test_hostname_connect);
    RUN_TEST (test_dns_failure_reconnects);

#if defined(ZMQ_HAVE_CARES) && !defined(_WIN32)
    RUN_TEST (test_close_during_dns);
    RUN_TEST (test_slow_dns_nonblocking);
    RUN_TEST (test_dns_connect_timeout);
    RUN_TEST (test_dns_failure_good_connection);
#endif

    return UNITY_END ();
}
