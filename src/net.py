"""Process-wide TCP keepalive for every HTTP connection this job opens.

A long run makes hundreds of thousands of requests to Neo4j and Solr, and some block for minutes or hours on one
slow query. If the far end of such a connection disappears without the client seeing a FIN or RST (a "half-open"
connection), a blocked read waits for ever: the client has nothing left to send, so nothing ever fails. That stopped
a full vfb_json refresh for 14 h (2026-12-03): the Neo4j server had no socket and no query for the request, the client
still had the connection ESTABLISHED, and requests has no timeout by default.

With keepalive on, the kernel probes an idle connection and fails the blocked read with a connection error once the
peer stops answering (about two minutes with the defaults below), however long the query was allowed to take. The
callers already retry on a connection error.

The options are added to urllib3's defaults, so they cover requests, the module-level Solr session and the calls
vfb_connect makes, with no change at the call sites. Importing this module turns it on.

Environment: TCP_KEEPALIVE=false turns it off; TCP_KEEPALIVE_IDLE / _INTERVAL / _COUNT set the seconds before the
first probe (60), between probes (20) and the number of unanswered probes before the connection is failed (3).
"""
import logging
import os
import socket

log = logging.getLogger(__name__)

KEEPALIVE_ENABLED = os.getenv("TCP_KEEPALIVE", "true").lower() not in ("0", "false", "no")
KEEPALIVE_IDLE_SECONDS = int(os.getenv("TCP_KEEPALIVE_IDLE", "60"))
KEEPALIVE_INTERVAL_SECONDS = int(os.getenv("TCP_KEEPALIVE_INTERVAL", "20"))
KEEPALIVE_COUNT = int(os.getenv("TCP_KEEPALIVE_COUNT", "3"))


def keepalive_socket_options():
    """(level, option, value) triples for this platform; an option the platform lacks is left out."""
    options = [(socket.SOL_SOCKET, socket.SO_KEEPALIVE, 1)]
    idle = getattr(socket, "TCP_KEEPIDLE", None) or getattr(socket, "TCP_KEEPALIVE", None)   # Linux / macOS name
    if idle is not None:
        options.append((socket.IPPROTO_TCP, idle, KEEPALIVE_IDLE_SECONDS))
    if hasattr(socket, "TCP_KEEPINTVL"):
        options.append((socket.IPPROTO_TCP, socket.TCP_KEEPINTVL, KEEPALIVE_INTERVAL_SECONDS))
    if hasattr(socket, "TCP_KEEPCNT"):
        options.append((socket.IPPROTO_TCP, socket.TCP_KEEPCNT, KEEPALIVE_COUNT))
    return options


def enable_tcp_keepalive() -> bool:
    """Add the keepalive options to urllib3's default socket options (idempotent). Returns whether they are on."""
    if not KEEPALIVE_ENABLED:
        return False
    try:
        from urllib3.connection import HTTPConnection
    except ImportError:                                            # requests always brings urllib3; be safe anyway
        log.warning("urllib3 not importable: TCP keepalive not enabled")
        return False
    # Extend the list in place: urllib3 2.x binds this same list object as the default argument of
    # HTTPConnection.__init__, so assigning a new list to the class attribute would change nothing there.
    defaults = HTTPConnection.default_socket_options
    for option in keepalive_socket_options():
        if option not in defaults:
            defaults.append(option)
    return True


enable_tcp_keepalive()
