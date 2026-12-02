"""
LFD1: the Local Fault Detector for Milestone 1 (and, additively, Milestone 2).

What this process does: opens one persistent TCP connection to its local
server replica (S1) and heartbeats it in a loop, forever, at heartbeat_freq
(a CLI argument, never hard-coded per the spec). It counts heartbeats sent
(heartbeat_count) and detects a crash by timing out while waiting for the
ALIVE reply.

Milestone 2 additions (both opt-in via --gfd-host/--gfd-port, so running
this file exactly as in Milestone 1 - i.e. omitting those two flags -
behaves identically to before, with zero GFD involvement):
  - At startup, the LFD opens one persistent TCP connection to the GFD and
    registers with it.
  - A second loop, running in its own thread so it doesn't interfere with
    the (unchanged) replica-heartbeat loop below, periodically sends a
    GFD_HELLO heartbeat to the GFD - the same register-then-heartbeat
    pattern as the replica heartbeat, just one level up the hierarchy.
  - Whenever the replica-heartbeat loop sees its replica transition from
    down/unknown to up, it sends one MEMBER_ADD to the GFD; whenever it
    sees a transition from up to down, it sends one MEMBER_DELETE. Both
    share the LFD's single GFD connection with the GFD_HELLO heartbeat
    above (per the assignment: "1 TCP/IP connection to the GFD"), guarded
    by a lock since two threads can now write to that one socket.

Milestone 5 adds an opt-in local recovery agent. The RM still owns the
decision: RM -> GFD -> LFD sends RECOVER_REPLICA after a membership deletion.
Only then does the co-located LFD launch its configured argv. The command is
never interpreted by a shell, duplicate requests are idempotent, and launch
errors are logged so the RM's next retry can try again. For the normal
co-located server, --auto-recovery derives the server_replica.py path, replica
ID, and port from this LFD; --recovery-command remains available for custom
process managers and demo tooling.
"""

import argparse
from pathlib import Path
import socket
import subprocess
import sys
import threading
import time

import log_utils
import net_utils
import protocol

# How long to wait for an ALIVE/GFD_ACK reply before declaring a heartbeat
# timed out. Derived from heartbeat_freq so a slower heartbeat schedule also
# gets a proportionally more patient timeout.
_TIMEOUT_MULTIPLIER = 2.0

# Late GFD replies are normal on Wi-Fi, so only this many in a row count as a
# lost connection.
_GFD_TIMEOUTS_BEFORE_RECONNECT = 3


def build_standard_recovery_command(
    replica_id: str,
    server_port: int,
    replication_mode: str,
    rm_host: str,
    rm_port: int = 6100,
    checkpoint_freq: float = 2.0,
    state_transfer_delay: float = 3.0,
    recovery_terminal: str = "same",
) -> list:
    """Build the normal co-located server command without duplicated CLI data.

    The LFD and its server necessarily share a replica identity and listener
    port. Keeping those values in one place makes the standalone M5 command
    shorter and prevents a recovery typo from relaunching the wrong replica.
    The path is resolved relative to this source file, so recovery does not
    depend on the operator's current working directory.
    """
    command = [
        sys.executable,
        "-u",
        str(Path(__file__).resolve().with_name("server_replica.py")),
        "--replica-id",
        replica_id,
        "--host",
        "0.0.0.0",
        "--port",
        str(server_port),
        "--replication-mode",
        replication_mode,
        "--rm-host",
        rm_host,
        "--rm-port",
        str(rm_port),
        "--state-transfer-delay",
        str(state_transfer_delay),
    ]
    if replication_mode == "passive":
        command.extend(["--checkpoint-freq", str(checkpoint_freq)])

    if recovery_terminal == "separate":
        terminal_helper = (
            Path(__file__).resolve().parents[1]
            / "launch_component_terminal.py"
        )
        command = [
            sys.executable,
            "-u",
            str(terminal_helper),
            "--backend",
            "auto",
            "--title",
            f"{replica_id}-recovered",
            *command,
        ]
    return command


class ReplicaRecoveryAgent:
    """Idempotently launch one co-located replica for an RM recovery epoch."""

    def __init__(
        self,
        lfd_id: str,
        replica_id: str,
        command: list,
        pid_file: str = None,
        server_host: str = None,
        server_port: int = None,
        probe_timeout_sec: float = 1.0,
    ):
        self.lfd_id = lfd_id
        self.replica_id = replica_id
        self.command = list(command)
        self.pid_file = Path(pid_file) if pid_file is not None else None
        self.server_host = server_host
        self.server_port = server_port
        self.probe_timeout_sec = probe_timeout_sec
        self._lock = threading.Lock()
        self._process = None
        self._last_epoch = None

    def recover(self, recovery_epoch: int) -> None:
        """Start the replica unless a prior request still has one running."""
        with self._lock:
            if self._process is not None and self._process.poll() is None:
                log_utils.log(
                    self.lfd_id,
                    f"Ignored duplicate recovery epoch {recovery_epoch} for "
                    f"{self.replica_id}; PID {self._process.pid} is running.",
                    category="lifecycle",
                )
                return

            # An LFD can be restarted while its server process is still
            # healthy. Previously, recovery-agent registration raced the
            # first MEMBER_ADD: sometimes the RM request arrived first and
            # launched a duplicate, and sometimes membership won. Probe the
            # actual replica protocol before every untracked launch so both
            # orders deterministically preserve an already-running server.
            if self._replica_is_alive():
                log_utils.log(
                    self.lfd_id,
                    f"Ignored recovery epoch {recovery_epoch} for "
                    f"{self.replica_id}; the local replica is already alive.",
                    category="lifecycle",
                )
                return

            try:
                # A list plus shell=False is deliberately used here. Recovery
                # configuration may contain addresses and paths, and none of
                # them should ever become shell syntax on Windows or POSIX.
                self._process = subprocess.Popen(self.command, shell=False)
                self._last_epoch = recovery_epoch
                if self.pid_file is not None:
                    try:
                        self.pid_file.write_text(
                            str(self._process.pid),
                            encoding="utf-8",
                        )
                    except OSError as error:
                        log_utils.log(
                            self.lfd_id,
                            f"Could not update recovery PID file "
                            f"{self.pid_file}: {error}.",
                            category="failure",
                        )
                log_utils.log(
                    self.lfd_id,
                    f"Automatically relaunched {self.replica_id} for RM "
                    f"recovery epoch {recovery_epoch} as PID "
                    f"{self._process.pid}.",
                    category="lifecycle",
                )
            except (OSError, ValueError) as error:
                self._process = None
                log_utils.log(
                    self.lfd_id,
                    f"Automatic relaunch of {self.replica_id} failed: "
                    f"{error}; waiting for the RM retry.",
                    category="failure",
                )

    def _replica_is_alive(self) -> bool:
        """Confirm the configured endpoint speaks this replica's protocol."""
        if self.server_host is None or self.server_port is None:
            return False

        probe_count = 0
        try:
            with net_utils.connect_to_server(
                self.server_host,
                self.server_port,
            ) as sock:
                sock.settimeout(self.probe_timeout_sec)
                protocol.send_line(
                    sock,
                    protocol.build_heartbeat(
                        self.lfd_id,
                        self.replica_id,
                        probe_count,
                    ),
                )
                line = protocol.receive_line(sock)
                if not line:
                    return False
                reply = protocol.parse_message(line)
                return (
                    reply["type"] == protocol.ALIVE
                    and reply["replica_id"] == self.replica_id
                    and reply["lfd_id"] == self.lfd_id
                    and reply["heartbeat_count"] == probe_count
                )
        except (OSError, ValueError):
            return False


class GFDLink:
    """Thread-safe wrapper around the LFD's one persistent socket to the GFD.

    Two threads write to this same connection - the GFD-heartbeat loop
    (below) and, on a state transition, the replica-heartbeat loop - so
    every send is serialized behind a lock. Only the heartbeat loop ever
    reads from this socket, so there's no equivalent need to guard reads.
    """

    def __init__(
        self,
        lfd_id: str,
        gfd_host: str,
        gfd_port: int,
        recovery_replica_id: str = None,
    ):
        self.lfd_id = lfd_id
        self.gfd_host = gfd_host
        self.gfd_port = gfd_port
        self.recovery_replica_id = recovery_replica_id
        self.sock = _open_gfd_socket(lfd_id, gfd_host, gfd_port)
        self._lock = threading.Lock()
        self._reconnected = threading.Event()
        self._register_recovery_agent()

    def _register_recovery_agent(self) -> None:
        """Advertise M5 support on each new GFD connection."""
        if self.recovery_replica_id is None:
            return

        protocol.send_line(
            self.sock,
            protocol.build_recovery_hello(
                self.lfd_id,
                self.recovery_replica_id,
            ),
        )

    def reconnect(self, timeout_sec: float) -> None:
        """Replace a lost GFD connection, retrying until the GFD is reachable."""
        try:
            self.sock.close()
        except OSError:
            pass

        new_sock = _open_gfd_socket(self.lfd_id, self.gfd_host, self.gfd_port)
        new_sock.settimeout(timeout_sec)

        with self._lock:
            self.sock = new_sock
            self._register_recovery_agent()

        self._reconnected.set()

    def take_reconnected(self) -> bool:
        """Return whether the link reconnected since the last call."""
        reconnected = self._reconnected.is_set()
        self._reconnected.clear()
        return reconnected

    def send_line(self, line: str) -> None:
        """Send one line to the GFD, tolerating the GFD being unreachable.

        Per the assignment's own assumptions, the GFD is an acceptable
        single point of failure. If it happens to be down or its connection
        has dropped exactly when we try to notify it (e.g. mid-shutdown, or
        a network blip), that should degrade to "the GFD's view of this
        replica goes briefly stale" - not crash the LFD, whose primary job
        (detecting and reporting on its own local replica) has nothing to
        do with whether the GFD is currently reachable. Called from three
        places in run_local_fault_detector(); handling it once here, rather
        than wrapping each call site, covers all of them.
        """
        with self._lock:
            try:
                protocol.send_line(self.sock, line)
            except OSError as error:
                log_utils.log(self.lfd_id, f"Could not notify GFD ({error}); continuing without it.", category="failure")


def _open_gfd_socket(lfd_id: str, gfd_host: str, gfd_port: int) -> socket.socket:
    """Keep retrying until the GFD connection is up (mirrors the replica's
    own connect-with-retry loop below)."""
    while True:
        try:
            sock = net_utils.connect_to_server(gfd_host, gfd_port)
            log_utils.log(lfd_id, f"Connected to GFD at {gfd_host}:{gfd_port}", category="lifecycle")
            return sock
        except OSError as error:
            log_utils.log(lfd_id, f"Could not connect to GFD: {error}", category="failure")
            time.sleep(1.0)


def run_gfd_heartbeat_loop(
    lfd_id: str,
    gfd_link: GFDLink,
    heartbeat_freq_sec: float,
    recovery_agent: ReplicaRecoveryAgent = None,
) -> None:
    """Heartbeat the GFD forever, exactly like the replica-heartbeat loop
    below heartbeats the replica - just one level up the hierarchy. Runs in
    its own thread so a slow/failed replica never blocks this heartbeat,
    and vice versa.
    """
    timeout_sec = heartbeat_freq_sec * _TIMEOUT_MULTIPLIER
    gfd_link.sock.settimeout(timeout_sec)
    heartbeat_count = 1
    consecutive_timeouts = 0

    while True:
        hello_line = protocol.build_gfd_hello(lfd_id, heartbeat_count)
        try:
            gfd_link.send_line(hello_line)
            log_utils.log(
                lfd_id,
                f"[{heartbeat_count}] LFD sending heartbeat to GFD",
                category="heartbeat",
            )

            # RECOVER_REPLICA is asynchronous and can arrive immediately
            # before the ACK. Consume control messages until this heartbeat's
            # own ACK arrives, keeping one reader for the one GFD socket.
            while True:
                reply_line = protocol.receive_line(gfd_link.sock)
                if not reply_line:
                    raise ConnectionError("Connection closed by GFD")

                reply = protocol.parse_message(reply_line)

                if reply["type"] == protocol.RECOVER_REPLICA:
                    if (
                        recovery_agent is not None
                        and reply["replica_id"] == recovery_agent.replica_id
                    ):
                        recovery_agent.recover(reply["recovery_epoch"])
                    else:
                        log_utils.log(
                            lfd_id,
                            f"Ignored recovery command for "
                            f"{reply['replica_id']}; this LFD has no matching "
                            "recovery configuration.",
                            category="failure",
                        )
                    continue

                if (
                    reply["type"] != protocol.GFD_ACK
                    or reply["lfd_id"] != lfd_id
                    or reply["heartbeat_count"] != heartbeat_count
                ):
                    raise ValueError(
                        f"Unexpected GFD reply while awaiting heartbeat "
                        f"{heartbeat_count}: {reply!r}"
                    )
                break

            log_utils.log(
                lfd_id,
                f"[{heartbeat_count}] LFD received heartbeat ACK from GFD",
                category="heartbeat",
            )
            consecutive_timeouts = 0
        except (socket.timeout, OSError, ConnectionError, ValueError) as error:
            # Per the assignment's assumptions, the GFD (and RM above it)
            # are acceptable single points of failure for this milestone;
            # we just log it and keep retrying rather than tearing down the
            # whole LFD process. ValueError covers a truncated/garbled reply
            # (protocol.parse_message always raises ValueError for that,
            # never a raw IndexError) on top of the usual connection errors.
            log_utils.log(
                lfd_id,
                f"[{heartbeat_count}] Heartbeat to GFD FAILED/TIMED OUT ({error}).",
                category="failure",
            )
            if isinstance(error, socket.timeout):
                consecutive_timeouts += 1
            if (
                not isinstance(error, socket.timeout)
                or consecutive_timeouts >= _GFD_TIMEOUTS_BEFORE_RECONNECT
            ):
                gfd_link.reconnect(timeout_sec)
                consecutive_timeouts = 0

        heartbeat_count += 1
        time.sleep(heartbeat_freq_sec)


def run_local_fault_detector(lfd_id: str, replica_id: str, server_host: str, server_port: int, heartbeat_freq_sec: float, gfd_link: GFDLink = None, replica_public_host: str = None) -> None:
    heartbeat_count = 1
    timeout_sec = heartbeat_freq_sec * _TIMEOUT_MULTIPLIER
    # Tracks whether the GFD currently believes this replica is a member,
    # so we send MEMBER_ADD/MEMBER_DELETE exactly once per transition
    # (not on every single heartbeat) - "after the first successful
    # heartbeat" per the assignment. None when there's no GFD at all
    # (Milestone 1 mode), in which case these notifications are skipped
    # entirely.
    registered_with_gfd = False if gfd_link is not None else None

    while True:
        try:
            sock = net_utils.connect_to_server(server_host, server_port)
            sock.settimeout(timeout_sec)
        except OSError as error:
            log_utils.log(lfd_id, f"Could not connect to {replica_id}: {error}", category="failure")
            if gfd_link is not None and registered_with_gfd:
                gfd_link.send_line(protocol.build_member_delete(lfd_id, replica_id))
                log_utils.log(lfd_id, f"{lfd_id}: delete replica {replica_id}", category="membership")
                registered_with_gfd = False
            time.sleep(heartbeat_freq_sec)
            continue

        log_utils.log(lfd_id, f"Connected to {replica_id} at {server_host}:{server_port}", category="lifecycle")

        # Keep heartbeating over this one connection until it fails (timeout
        # or disconnect), at which point we report the failure and try to
        # reconnect - this is what lets LFD1 detect S1 being killed and later
        # detect it coming back up if it is relaunched.
        with sock:
            while True:
                heartbeat_line = protocol.build_heartbeat(lfd_id, replica_id, heartbeat_count)
                try:
                    protocol.send_line(sock, heartbeat_line)
                    log_utils.log(
                        lfd_id,
                        f"[{heartbeat_count}] Sending heartbeat to {replica_id}",
                        category="heartbeat",
                    )

                    reply_line = protocol.receive_line(sock)
                    if not reply_line:
                        raise ConnectionError("Connection closed by replica")

                    reply = protocol.parse_message(reply_line)
                    log_utils.log(
                        lfd_id,
                        f"[{heartbeat_count}] Received alive reply from {replica_id}",
                        category="heartbeat",
                    )

                    # First successful heartbeat since startup, or since the
                    # replica last failed: tell the GFD this replica just
                    # became (or became again) a healthy member. A GFD that
                    # lost this LFD has removed its replica, so register again.
                    if gfd_link is not None and (gfd_link.take_reconnected() or not registered_with_gfd):
                        gfd_link.send_line(protocol.build_member_add(lfd_id, replica_id, replica_public_host, server_port))
                        log_utils.log(lfd_id, f"{lfd_id}: add replica {replica_id}", category="membership")
                        registered_with_gfd = True

                except (socket.timeout, OSError, ConnectionError, ValueError) as error:
                    # ValueError covers a truncated/garbled reply from the
                    # replica (protocol.parse_message always raises
                    # ValueError for that, never a raw IndexError), treated
                    # exactly like any other reason to presume it crashed.
                    log_utils.log(
                        lfd_id,
                        f"[{heartbeat_count}] Heartbeat to {replica_id} FAILED/TIMED OUT ({error}). "
                        f"Replica presumed crashed.",
                        category="failure",
                    )
                    if gfd_link is not None and registered_with_gfd:
                        gfd_link.send_line(protocol.build_member_delete(lfd_id, replica_id))
                        log_utils.log(lfd_id, f"{lfd_id}: delete replica {replica_id}", category="membership")
                        registered_with_gfd = False
                    break

                heartbeat_count += 1
                time.sleep(heartbeat_freq_sec)

        # Connection dropped; pause briefly before attempting to reconnect,
        # in case the replica is restarted later with a new heartbeat_freq.
        time.sleep(heartbeat_freq_sec)


def main() -> None:
    parser = argparse.ArgumentParser(description="Run a Local Fault Detector that heartbeats a server replica.")
    parser.add_argument("--lfd-id", default="LFD1", help="Unique ID for this LFD (e.g. LFD1).")
    parser.add_argument("--replica-id", default="S1", help="Replica ID this LFD heartbeats (e.g. S1).")
    parser.add_argument("--server-host", default="localhost", help="Host/IP of the server replica.")
    parser.add_argument("--server-port", type=int, default=5000, help="Port of the server replica.")
    parser.add_argument(
        "--heartbeat-freq",
        type=float,
        required=True,
        help="Seconds between heartbeats (to the replica, and to the GFD if configured). "
             "Must be supplied on the command line (no default/hard-coded value).",
    )
    parser.add_argument(
        "--gfd-host",
        default=None,
        help="Host/IP of the GFD (Milestone 2). Omit together with --gfd-port to run in "
             "Milestone-1 mode with no GFD involvement at all.",
    )
    parser.add_argument(
        "--gfd-port",
        type=int,
        default=None,
        help="Port of the GFD (Milestone 2). Omit together with --gfd-host for Milestone-1 mode.",
    )
    parser.add_argument(
        "--replica-public-host",
        default=None,
        help="The host/IP that OTHER machines (clients, peer replicas) should use to reach this "
             "LFD's replica. Defaults to this machine's own IP on the network that reaches the GFD. "
             "Distinct from --server-host, which is how the LFD itself reaches its co-located replica "
             "(normally 'localhost') and is never sent anywhere.",
    )
    parser.add_argument(
        "--recovery-pid-file",
        default=None,
        help="M5 demo/test aid: write the PID of each automatically launched "
             "replica here so a later fault can target the recovered process.",
    )
    recovery_source = parser.add_mutually_exclusive_group()
    recovery_source.add_argument(
        "--auto-recovery",
        action="store_true",
        help="M5 shorthand: relaunch the co-located server_replica.py using "
             "this LFD's --replica-id and --server-port. Requires "
             "--replication-mode; the RM defaults to the GFD host on port 6100.",
    )
    recovery_source.add_argument(
        "--recovery-command",
        nargs=argparse.REMAINDER,
        default=None,
        help="M5 advanced override: argv used to relaunch this replica after "
             "an RM request. This option must be last; the command is executed "
             "without a shell.",
    )
    parser.add_argument(
        "--replication-mode",
        choices=["active", "passive"],
        default=None,
        help="Replication mode for the standard --auto-recovery server.",
    )
    parser.add_argument(
        "--rm-host",
        default=None,
        help="RM host for --auto-recovery; defaults to --gfd-host.",
    )
    parser.add_argument(
        "--rm-port",
        type=int,
        default=6100,
        help="RM port for --auto-recovery (default: 6100).",
    )
    parser.add_argument(
        "--checkpoint-freq",
        type=float,
        default=2.0,
        help="Passive checkpoint interval for --auto-recovery (default: 2).",
    )
    parser.add_argument(
        "--state-transfer-delay",
        type=float,
        default=3.0,
        help="Recovered server state-transfer delay (default: 3).",
    )
    parser.add_argument(
        "--recovery-terminal",
        choices=["same", "separate"],
        default="same",
        help="For --auto-recovery, show the recovered server in this LFD "
             "terminal or a separate native terminal window (default: same).",
    )
    args = parser.parse_args()

    if args.heartbeat_freq <= 0:
        raise SystemExit("--heartbeat-freq must be a positive number of seconds.")

    if args.recovery_command is not None and not args.recovery_command:
        raise SystemExit("--recovery-command requires an executable and arguments.")

    if args.auto_recovery and args.replication_mode is None:
        raise SystemExit("--auto-recovery requires --replication-mode.")

    if not args.auto_recovery and args.replication_mode is not None:
        raise SystemExit("--replication-mode on an LFD requires --auto-recovery.")

    if not args.auto_recovery and args.recovery_terminal != "same":
        raise SystemExit("--recovery-terminal requires --auto-recovery.")

    if args.checkpoint_freq <= 0:
        raise SystemExit("--checkpoint-freq must be positive.")

    if args.state_transfer_delay < 0:
        raise SystemExit("--state-transfer-delay cannot be negative.")

    recovery_command = args.recovery_command
    if args.auto_recovery:
        recovery_command = build_standard_recovery_command(
            args.replica_id,
            args.server_port,
            args.replication_mode,
            args.rm_host or args.gfd_host,
            rm_port=args.rm_port,
            checkpoint_freq=args.checkpoint_freq,
            state_transfer_delay=args.state_transfer_delay,
            recovery_terminal=args.recovery_terminal,
        )

    if args.recovery_pid_file is not None and recovery_command is None:
        raise SystemExit(
            "--recovery-pid-file requires --auto-recovery or --recovery-command."
        )

    if recovery_command is not None and (
        args.gfd_host is None or args.gfd_port is None
    ):
        raise SystemExit(
            "Recovery requires --gfd-host and --gfd-port so the RM can request it."
        )

    # Every other process (client.py, server_replica.py, gfd.py) already
    # catches Ctrl-C cleanly; this file was just missed. Ctrl-C can land in
    # several different blocking spots - the GFD connect-retry sleep below,
    # the replica connect-retry sleep, or a send/receive inside
    # run_local_fault_detector() - all perfectly normal places for an
    # operator to stop this LFD (e.g. to restart it with a different
    # --heartbeat-freq per the Milestone 1 rubric), not a crash to report a
    # traceback for. One try wrapping the whole rest of main() covers every
    # one of those spots, rather than just the last call made.
    try:
        gfd_link = None
        recovery_agent = None
        replica_public_host = None
        if recovery_command is not None:
            recovery_agent = ReplicaRecoveryAgent(
                args.lfd_id,
                args.replica_id,
                recovery_command,
                pid_file=args.recovery_pid_file,
                server_host=args.server_host,
                server_port=args.server_port,
                probe_timeout_sec=(
                    args.heartbeat_freq * _TIMEOUT_MULTIPLIER
                ),
            )
        if args.gfd_host is not None and args.gfd_port is not None:
            replica_public_host = args.replica_public_host or net_utils.local_ip_toward(args.gfd_host)
            if net_utils.is_loopback(replica_public_host) and not net_utils.is_loopback(args.gfd_host):
                raise SystemExit(f"--replica-public-host {replica_public_host} only works on this machine, "
                                 "but the GFD is on another one. Use this machine's network IP.")
            log_utils.log(args.lfd_id, f"Other machines will reach {args.replica_id} at "
                                       f"{replica_public_host}:{args.server_port}", category="lifecycle")
            gfd_link = GFDLink(
                args.lfd_id,
                args.gfd_host,
                args.gfd_port,
                recovery_replica_id=(
                    args.replica_id if recovery_agent is not None else None
                ),
            )
            gfd_thread = threading.Thread(
                target=run_gfd_heartbeat_loop,
                args=(
                    args.lfd_id,
                    gfd_link,
                    args.heartbeat_freq,
                    recovery_agent,
                ),
                daemon=True,
            )
            gfd_thread.start()
        elif args.gfd_host is not None or args.gfd_port is not None:
            raise SystemExit("--gfd-host and --gfd-port must be supplied together (or not at all).")

        run_local_fault_detector(args.lfd_id, args.replica_id, args.server_host, args.server_port, args.heartbeat_freq, gfd_link, replica_public_host)
    except OSError as error:
        raise SystemExit(f"Could not resolve a network address: {error}")
    except KeyboardInterrupt:
        log_utils.log(args.lfd_id, "Shutting down (Ctrl-C).", category="lifecycle")


if __name__ == "__main__":
    main()
