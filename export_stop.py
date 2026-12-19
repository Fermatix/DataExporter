"""Cooperative cancellation for the CLI's single active export."""
from contextlib import contextmanager
import signal
import socket
import sys
import threading
import time


class _Stop:
    def __init__(self):
        self.event = threading.Event()
        self.lock = threading.Lock()
        self.active = {}
        self.cancelled = False

    def interrupt(self, signum, frame):
        self.cancelled = True
        self.event.set()
        raise KeyboardInterrupt

    def wake_network(self):
        # Do not acquire connection locks or run socket operations in a signal handler.
        self.event.wait()
        if self.cancelled:
            with self.lock:
                for conn, response in self.active.values():
                    sock = getattr(conn, "sock", None)
                    if sock is None:
                        # HTTPConnection detaches sockets for Connection: close.
                        raw = getattr(getattr(response, "fp", None), "raw", None)
                        sock = getattr(raw, "_sock", None)
                    if sock is not None:
                        try:
                            sock.shutdown(socket.SHUT_RDWR)
                        except OSError:
                            pass
            print("Stopping export. Saving progress...", file=sys.stderr)


_run = None


@contextmanager
def interruptible():
    global _run
    if threading.current_thread() is not threading.main_thread() or _run is not None:
        yield
        return
    state = _Stop()
    watcher = threading.Thread(target=state.wake_network, daemon=True)
    watcher.start()
    previous = signal.signal(signal.SIGINT, state.interrupt)
    _run = state
    try:
        yield
    finally:
        signal.signal(signal.SIGINT, previous)
        _run = None
        state.event.set()
        watcher.join()


def check_stop():
    if _run is not None and _run.cancelled:
        raise KeyboardInterrupt


def pause(seconds):
    if _run is None:
        time.sleep(seconds)
    elif _run.event.wait(seconds):
        check_stop()


@contextmanager
def active_connection(conn, response=None):
    state = _run
    if state is None:
        yield
        return
    with state.lock:
        check_stop()
        state.active[id(conn)] = (conn, response)
    try:
        yield
    finally:
        with state.lock:
            state.active.pop(id(conn), None)
