# GitHub：https://github.com/KidC07/UDP_experiment

import socket
from protocol import REG, ACK, unpack, pack

s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
s.bind(('127.0.0.1', 9001))
# 每个用户名对应一个可回包的地址。
users = {}
print('RELAY ready')
while True:
    raw, addr = s.recvfrom(65535)
    kind, seq, data, src, dst, fid = unpack(raw, True)
    if kind == REG:

        # 两个客户端各走一个模拟器，这里记下的是模拟器的地址。
        users[src] = addr
        s.sendto(pack(ACK, seq, b'', dst, src, fid), addr)
        print('REGISTER', src, addr)
    # 核对来源后按收件人转发，数据和确认都走这条路。
    elif users.get(src) == addr and dst in users:

        # 文件写入后由接收方确认，中转端只转发原报文。
        s.sendto(raw, users[dst])
        print('FORWARD', src, dst, fid, seq)
