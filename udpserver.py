# GitHub：https://github.com/KidC07/UDP_experiment

import sys
import socket
import time
from pathlib import Path
from protocol import Receiver, META, ACK, pack, unpack, receive_l1

s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
s.bind(('127.0.0.1', 9001))
print('SERVER ready')
# L1直接按到达顺序写，保留乱序对文件的影响。
if 'L1' in sys.argv:
    receive_l1(s)
    print('CLOSED')
    sys.exit()
r = None
while True:
    # 收到FIN后还要留出6秒，防止最后的ACK丢失。
    if r and r.end:
        if time.monotonic() >= r.end:
            break
        # 只等剩余时间，普通重复块不会延长等待。
        s.settimeout(max(0.001, r.end - time.monotonic()))
    try:
        packet, addr = s.recvfrom(65535)
    except socket.timeout:
        break
    kind, seq, data, _, _, _ = unpack(packet, False)
    # 先从META里取出文件名和总块数，再开始写文件。
    if r is None:
        if kind != META:
            continue
        r = Receiver(data, Path('received'))

    # 回给报文的来源地址，让ACK也经过模拟器。
    if r.accept(kind, seq, data):
        s.sendto(pack(ACK, seq), addr)
print('CLOSED')
