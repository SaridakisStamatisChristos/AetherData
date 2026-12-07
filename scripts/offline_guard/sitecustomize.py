"""Qualification-only Python audit hook. Not an OS sandbox."""
import ipaddress
import sys
import os

def loopback(host):
    if host in (None, "", "localhost", b"localhost"): return True
    try: return ipaddress.ip_address(host.decode() if isinstance(host, bytes) else host).is_loopback
    except (ValueError,TypeError): return False

def guard(event,args):
    if event=="socket.connect":
        address=args[1]
        if isinstance(address,tuple) and not loopback(address[0]):
            raise PermissionError("Qualification offline guard: non-loopback connection")
    elif event=="socket.getaddrinfo" and not loopback(args[0]):
        raise PermissionError("Qualification offline guard: non-loopback DNS")
    elif event in ("socket.gethostbyname","socket.gethostbyname_ex") and not loopback(args[0]):
        raise PermissionError("Qualification offline guard: non-loopback DNS")

if os.environ.get("AETHER_QUALIFY_OFFLINE")=="1":
    sys.addaudithook(guard)
