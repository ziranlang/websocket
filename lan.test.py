"""LAN client check in a private network namespace; no real network is used."""
import os
from pathlib import Path
import subprocess
import tempfile

ROOT = Path(__file__).resolve().parents[2]
ZIRAN = os.environ.get("ZIRAN_TEST_COMPILER", str(ROOT / "ziran"))
SETUP = """
ip link set lo up
ip link add wlan0 type veth peer name near0
ip addr add 192.168.50.5/24 dev wlan0
ip link set wlan0 up
ip link set near0 up
exec "$@"
"""

with tempfile.TemporaryDirectory(prefix="ziran-lan-") as scratch:
    image = str(Path(scratch) / "lan-test.zx")
    subprocess.run([ZIRAN, "build", str(Path(__file__).with_suffix(".ts")), "-o", image],
                   cwd=ROOT, check=True)
    dead = "http://127.0.0.1:1"
    environment = {**os.environ, "ZIRAN_LAN_PROXY": "1", "no_proxy": "", "NO_PROXY": "",
                   **{name: dead for name in ("http_proxy", "HTTP_PROXY", "all_proxy", "ALL_PROXY")}}
    subprocess.run(["unshare", "-rn", "sh", "-ec", SETUP, "sh", ZIRAN, "run", image],
                   cwd=ROOT, env=environment, check=True, timeout=60)
