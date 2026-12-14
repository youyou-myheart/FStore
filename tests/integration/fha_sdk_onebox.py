"""Exercise the public Go/C FHA binding against isolated real FServers."""
import os
from pathlib import Path
import subprocess
import tempfile
import time

from fmaster import BUILD, Process, endpoint


def verify(root):
    endpoints = [endpoint() for _ in range(5)]
    servers = []
    for index, address in enumerate(endpoints):
        disk = root / f"disk-{index}"
        disk.mkdir()
        servers.append(Process([BUILD / "chunk_server", disk, address, f"--server-id=s{index}"],
                               address, root / f"server-{index}.log"))
    try:
        for server in servers:
            server.start()
        env = dict(os.environ, FSTORE_FHA_TEST_VOTERS=",".join(endpoints),
                   FSTORE_FHA_TEST_DIR=str(root))
        binary = os.getenv("FSTORE_FHA_GO_TEST_BINARY", str(BUILD / "fstore_fha_go_test"))
        with subprocess.Popen([binary, "-test.run=^TestOnebox", "-test.v", "-test.timeout=90s"], env=env) as sdk:
            actions = {"stop-two": lambda: [p.stop(kill=True) for p in servers[3:]],
                       "stop-three": lambda: servers[2].stop(kill=True),
                       "restart": lambda: [p.start() for p in servers[2:]]}
            while sdk.poll() is None:
                for name in list(actions):
                    if (root / name).exists():
                        actions.pop(name)()
                        (root / (name + ".done")).touch()
                time.sleep(.02)
            if sdk.returncode or actions:
                raise RuntimeError(f"SDK exit {sdk.returncode}, unfinished {list(actions)}")
    finally:
        for server in reversed(servers):
            server.stop()


if __name__ == "__main__":
    if path := os.getenv("FSTORE_FHA_ARTIFACTS"):
        out = Path(path)
        out.mkdir(parents=True, exist_ok=False)
        verify(out)
    else:
        with tempfile.TemporaryDirectory(prefix="fstore-fha-sdk-") as directory:
            verify(Path(directory))
