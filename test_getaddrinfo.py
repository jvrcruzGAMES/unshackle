import socket

hosts = [
    "play-edge.itunes.apple.com",
    "vod-ap-aoc.tv.apple.com",
    "hls.itunes.apple.com",
    "itunes.apple.com",
    "tv.apple.com",
]
for h in hosts:
    try:
        infos = socket.getaddrinfo(h, 443)
        ips = sorted({r[4][0] for r in infos})
        fams = sorted({r[0].name for r in infos})
        print(f"OK   {h} -> {ips}  ({','.join(fams)})")
    except socket.gaierror as e:
        print(f"FAIL {h} -> gaierror {e.errno}: {e.strerror}")
