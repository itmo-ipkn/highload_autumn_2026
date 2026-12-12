#!/usr/bin/env python3
"""Type a scenario into a real interactive bash, like a person at the keyboard.

Runs inside a terminal window: starts the user's interactive `bash -i` (normal ~/.bashrc and
prompt) in a pseudo-terminal of the same size, relays its output to the window and types the
commands from the scenario character by character, waiting for each one to finish.

    typist.py <scenario> <control-dir>

Scenario lines:
    <command>               typed and executed
    #sleep <seconds>        pause (time to look at the output)
    #shot <name>            ask for a screenshot: writes <control-dir>/<name>.req and waits
                            for <control-dir>/<name>.ack (the screenshot itself is taken outside)
    #watch <name> <file>    during the next command: as soon as <file> is (re)created, request
                            a screenshot <name> without pausing the command
At the end <control-dir>/done is created.
"""
import fcntl
import os
import pty
import random
import select
import signal
import struct
import sys
import termios
import time

scenario, ctl = sys.argv[1], sys.argv[2]
os.makedirs(ctl, exist_ok=True)

pid, fd = pty.fork()
if pid == 0:
    os.execvp("bash", ["bash", "-i"])


def sync_size(*_):
    """Give bash the same window size as the real terminal (also on resize / maximize)."""
    ws = fcntl.ioctl(sys.stdout.fileno(), termios.TIOCGWINSZ, b"\0" * 8)
    fcntl.ioctl(fd, termios.TIOCSWINSZ, ws)


sync_size()
signal.signal(signal.SIGWINCH, sync_size)
out = sys.stdout.buffer
last_output = time.time()


def pump(timeout=0.05):
    global last_output
    r, _, _ = select.select([fd], [], [], timeout)
    if r:
        try:
            data = os.read(fd, 65536)
        except OSError:
            return
        out.write(data)
        out.flush()
        last_output = time.time()


def bash_busy():
    try:
        with open(f"/proc/{pid}/task/{pid}/children") as f:
            return bool(f.read().strip())
    except OSError:
        return False


def wait_idle(watches=()):
    pending = list(watches)
    while True:
        pump()
        for w in list(pending):
            name, path, since = w
            if os.path.exists(path) and os.stat(path).st_mtime >= since:
                open(os.path.join(ctl, name + ".req"), "w").close()
                pending.remove(w)
        if not bash_busy() and time.time() - last_output > 0.4:
            return


def type_text(text):
    for ch in text:
        os.write(fd, ch.encode())
        t = time.time() + random.uniform(0.03, 0.09) + (0.15 if ch == " " and random.random() < 0.1 else 0)
        while time.time() < t:
            pump(0.01)


def sleep(sec):
    end = time.time() + sec
    while time.time() < end:
        pump(0.05)


while not os.path.exists(os.path.join(ctl, "started")):  # wait until recording (if any) runs
    pump(0.05)
sync_size()
sleep(1.0)  # let bash print its first prompt
watches = []
for raw in open(scenario, encoding="utf-8"):
    line = raw.rstrip("\n")
    if not line.strip():
        continue
    if line.startswith("#sleep "):
        sleep(float(line.split()[1]))
    elif line.startswith("#shot "):
        name = line.split()[1]
        ack = os.path.join(ctl, name + ".ack")
        open(os.path.join(ctl, name + ".req"), "w").close()
        while not os.path.exists(ack):
            pump(0.05)
    elif line.startswith("#watch "):
        _, name, path = line.split(maxsplit=2)
        watches.append((name, path, None))
    else:
        sleep(random.uniform(0.3, 0.6))
        type_text(line)
        sleep(0.25)
        start = time.time()
        os.write(fd, b"\r")
        wait_idle([(n, p, start) for n, p, _ in watches])
        watches = []
open(os.path.join(ctl, "done"), "w").close()
sleep(600)
