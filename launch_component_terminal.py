#!/usr/bin/env python3
"""Launch one component in a separate terminal and wait for it to exit.

Milestone 5 LFDs execute their recovery command directly and track that
process to make retries idempotent. This helper preserves that property while
putting a recovered server's output somewhere separate from the LFD output:

* ``windows`` creates a new Windows console and waits for the child.
* ``macos`` creates a new Terminal.app window and waits for its tab.
* ``linux`` uses an installed graphical terminal emulator and waits for it.
* ``tmux`` creates a new window in an existing session and waits for its pane
  to disappear.
* ``auto`` selects the native backend and falls back to the current terminal
  if a graphical terminal is unavailable (for example, a headless Linux host).

The helper is demo tooling only. It does not participate in membership,
failure detection, elections, state transfer, or recovery decisions.
"""

import argparse
import os
import shlex
import shutil
import subprocess
import sys
import time


def run_current(command: list) -> int:
    """Run in the current console as the availability-safe fallback."""
    child = subprocess.Popen(command)
    try:
        return child.wait()
    except KeyboardInterrupt:
        child.terminate()
        return child.wait()


def run_windows(command: list) -> int:
    if os.name != "nt":
        raise SystemExit("The windows terminal backend requires Windows.")

    child = subprocess.Popen(
        command,
        creationflags=subprocess.CREATE_NEW_CONSOLE,
    )
    try:
        return child.wait()
    except KeyboardInterrupt:
        child.terminate()
        return child.wait()


def run_macos(title: str, command: list) -> int:
    """Open a new Terminal.app window and remain alive with its command."""
    if sys.platform != "darwin":
        raise SystemExit("The macos terminal backend requires macOS.")

    # Pass both values as osascript argv instead of interpolating them into
    # AppleScript. shlex.join protects every server argument from the shell
    # used by Terminal.app. The busy loop keeps this helper alive exactly as
    # long as the recovered server, preserving LFD launch idempotence.
    apple_script = """
on run argv
    set componentTitle to item 1 of argv
    set componentCommand to item 2 of argv
    tell application "Terminal"
        activate
        set componentTab to do script componentCommand
        try
            set custom title of front window to componentTitle
        end try
        try
            repeat while busy of componentTab
                delay 0.25
            end repeat
        end try
    end tell
end run
"""
    result = subprocess.run(
        ["osascript", "-e", apple_script, title, shlex.join(command)],
        check=True,
    )
    return result.returncode


def _linux_terminal_command(title: str, command: list) -> list:
    """Return argv for the first supported installed Linux terminal."""
    candidates = (
        ("gnome-terminal", lambda exe: [exe, "--wait", "--title", title, "--", *command]),
        ("konsole", lambda exe: [exe, "--nofork", "-p", f"tabtitle={title}", "-e", *command]),
        (
            "xfce4-terminal",
            lambda exe: [
                exe,
                "--disable-server",
                "--title",
                title,
                "--command",
                shlex.join(command),
            ],
        ),
        ("xterm", lambda exe: [exe, "-T", title, "-e", *command]),
        ("x-terminal-emulator", lambda exe: [exe, "-T", title, "-e", *command]),
    )
    for name, build in candidates:
        executable = shutil.which(name)
        if executable is not None:
            return build(executable)
    raise OSError(
        "No supported graphical terminal found (tried gnome-terminal, "
        "konsole, xfce4-terminal, xterm, and x-terminal-emulator)."
    )


def run_linux(title: str, command: list) -> int:
    """Open a new Linux terminal and wait until its command exits."""
    if not sys.platform.startswith("linux"):
        raise SystemExit("The linux terminal backend requires Linux.")
    if not (
        os.environ.get("DISPLAY")
        or os.environ.get("WAYLAND_DISPLAY")
    ):
        raise OSError("No graphical Linux display is available.")
    result = subprocess.run(
        _linux_terminal_command(title, command),
        check=True,
        # Virtualized Linux desktops can emit libEGL/Mesa diagnostics while
        # creating the terminal window. They belong to the emulator, not the
        # recovered replica. The replica is attached to the emulator's new
        # PTY, so suppressing these parent streams does not hide server logs.
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
    )
    return result.returncode


def run_auto(title: str, command: list) -> int:
    """Use the native terminal, but never sacrifice recovery for its UI."""
    if os.name != "nt" and sys.platform.startswith("linux"):
        try:
            return run_linux(title, command)
        except OSError as error:
            # A missing display/emulator is known before a server starts, so
            # falling back cannot duplicate it. Do not catch a Linux
            # terminal's nonzero exit: that may simply mean the user
            # intentionally killed the recovered server for the next fault,
            # and relaunching here would bypass the RM.
            print(
                f"Could not open a separate terminal for {title}: {error}. "
                "Running in the LFD terminal so recovery can continue.",
                file=sys.stderr,
                flush=True,
            )
            return run_current(command)

    try:
        if os.name == "nt":
            return run_windows(command)
        if sys.platform == "darwin":
            return run_macos(title, command)
        raise OSError(f"Unsupported terminal platform: {sys.platform}")
    except (OSError, subprocess.CalledProcessError) as error:
        print(
            f"Could not open a separate terminal for {title}: {error}. "
            "Running in the LFD terminal so recovery can continue.",
            file=sys.stderr,
            flush=True,
        )
        return run_current(command)


def run_tmux(session: str, title: str, command: list) -> int:
    if not session:
        raise SystemExit("--tmux-session is required for the tmux backend.")

    # tmux accepts its pane command as one shell string. shlex.join quotes each
    # argv element, including paths with spaces, before tmux's shell sees it.
    shell_command = shlex.join(command)
    result = subprocess.run(
        [
            "tmux",
            "new-window",
            "-d",
            "-P",
            "-F",
            "#{pane_id}",
            "-t",
            session,
            "-n",
            title,
            shell_command,
        ],
        check=True,
        capture_output=True,
        text=True,
    )
    pane_id = result.stdout.strip()

    # The LFD tracks this helper. Keep it alive exactly as long as the pane's
    # server process, so an RM retry cannot create a duplicate server.
    while True:
        pane = subprocess.run(
            [
                "tmux",
                "display-message",
                "-p",
                "-t",
                pane_id,
                "#{pane_id}",
            ],
            capture_output=True,
            text=True,
        )
        if pane.returncode != 0:
            return 0
        time.sleep(0.25)


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Launch a recovered component in a separate terminal."
    )
    parser.add_argument(
        "--backend",
        choices=["auto", "current", "linux", "macos", "tmux", "windows"],
        required=True,
    )
    parser.add_argument("--title", required=True)
    parser.add_argument("--tmux-session", default=None)
    parser.add_argument("command", nargs=argparse.REMAINDER)
    args = parser.parse_args()

    command = list(args.command)
    if command and command[0] == "--":
        command.pop(0)
    if not command:
        raise SystemExit("A component command is required after the launcher options.")

    try:
        if args.backend == "auto":
            exit_code = run_auto(args.title, command)
        elif args.backend == "current":
            exit_code = run_current(command)
        elif args.backend == "windows":
            exit_code = run_windows(command)
        elif args.backend == "macos":
            exit_code = run_macos(args.title, command)
        elif args.backend == "linux":
            exit_code = run_linux(args.title, command)
        else:
            exit_code = run_tmux(args.tmux_session, args.title, command)
    except (OSError, subprocess.CalledProcessError) as error:
        raise SystemExit(
            f"Could not open terminal for {args.title}: {error}"
        ) from error
    raise SystemExit(exit_code)


if __name__ == "__main__":
    main()
