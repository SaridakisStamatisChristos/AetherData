import aetherdata, importlib.metadata as md, socket
from pathlib import Path
p=Path(aetherdata.__file__).resolve()
assert "site-packages" in str(p) and "src/aetherdata" not in p.as_posix()
print(p,md.version("aetherdata"))
try:
    socket.create_connection(("203.0.113.1",80),timeout=1)
except PermissionError:
    print("Offline guard rejected non-loopback")
else:
    raise AssertionError("Guard missing")
