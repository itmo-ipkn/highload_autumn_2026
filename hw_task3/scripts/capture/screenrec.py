#!/usr/bin/env python3
"""Record the real GNOME screen through org.gnome.Shell.Screencast.

GNOME stops a D-Bus screencast as soon as the caller disconnects ("Sender has vanished"),
so this process keeps the connection open for the whole recording:

    screenrec.py <out-file> [--png] &      # starts recording, writes <out-file>.started
    kill -INT <pid>                          # stops recording cleanly (StopScreencast)

--png records a raw stream of lossless PNG frames (for screenshots), otherwise
GNOME's default VP8/WebM pipeline is used (for the screencast video).
"""
import os
import signal
import sys

import warnings
warnings.filterwarnings("ignore", category=DeprecationWarning)
import gi
gi.require_version("Gio", "2.0")
from gi.repository import Gio, GLib

out = os.path.abspath(sys.argv[1])
opts = {"draw-cursor": GLib.Variant("b", False), "framerate": GLib.Variant("i", 30)}
if "--png" in sys.argv:
    opts["pipeline"] = GLib.Variant("s", "videoconvert ! pngenc compression-level=4")

bus = Gio.bus_get_sync(Gio.BusType.SESSION)
proxy = Gio.DBusProxy.new_sync(bus, Gio.DBusProxyFlags.NONE, None, "org.gnome.Shell.Screencast",
                               "/org/gnome/Shell/Screencast", "org.gnome.Shell.Screencast")
ok, path = proxy.call_sync("Screencast", GLib.Variant("(sa{sv})", (out, opts)),
                           Gio.DBusCallFlags.NONE, -1, None).unpack()
if not ok:
    sys.exit("screencast did not start")
with open(out + ".started", "w") as f:
    f.write(path + "\n")

loop = GLib.MainLoop()


def stop(*_):
    proxy.call_sync("StopScreencast", None, Gio.DBusCallFlags.NONE, -1, None)
    loop.quit()
    return False


GLib.unix_signal_add(GLib.PRIORITY_DEFAULT, signal.SIGINT, stop)
GLib.unix_signal_add(GLib.PRIORITY_DEFAULT, signal.SIGTERM, stop)
loop.run()
print(path)
