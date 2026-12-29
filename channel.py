# GitHub：https://github.com/KidC07/UDP_experiment

import socket
import random
import threading
import sys

# 默认先检查能否正常收发，做丢包对照时再改loss。
loss = 0.0
delay = 0
reorder = 0.0
dup = 0.0
seed = 251006113
port = 9000

# 参数顺序为端口、丢包率、乱序率、重复率、时延（毫秒）。
if len(sys.argv) > 1:
    port = int(sys.argv[1])
    loss, reorder, dup, delay = map(float, sys.argv[2:6])

rng = random.Random(seed)
s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
s.bind(('127.0.0.1', port))
server = ('127.0.0.1', 9001)
# 客户端端口由系统分配，第一包到达时才能记下它。换客户端要重启模拟器。
client = None
print('CHANNEL', port, 'seed', seed, 'loss', loss, 'reorder', reorder, 'dup', dup, 'delay', delay)
# tail只用于50块的短首部实验，分别丢一次末块和FIN的确认。
omit = {49, 50} if 'tail' in sys.argv else set()
while True:
    data, addr = s.recvfrom(65535)
    if client is None:
        client = addr
        print('client', addr)
    if addr == client:
        dest = server
    else:
        dest = client

    # 短首部的第1字节是类型，接下来4字节才是序号。
    num = int.from_bytes(data[1:5], 'big')
    if data[0] == 2 and num in omit:
        # 删掉这个序号，让重传后的ACK能通过。
        omit.remove(num)
        print('DROP ACK', num)
        continue
    # 两个方向共用这一步，数据和ACK都有可能丢。
    if rng.random() < loss:
        print('DROP', 'C->S' if addr == client else 'S->C', data[:5].hex())
        continue
    # 先发一份副本，原报文仍然走下面的延迟逻辑。
    if rng.random() < dup:
        s.sendto(data, dest)
    wait = delay / 1000
    if rng.random() < reorder:
        wait += rng.uniform(0.03, 0.12)

    # 只推迟这一包。若在这里直接sleep，后面的包也得等。
    if wait:
        threading.Timer(wait, s.sendto, args=(data, dest)).start()
    else:
        s.sendto(data, dest)
