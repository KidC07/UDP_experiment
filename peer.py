# GitHub：https://github.com/KidC07/UDP_experiment

import socket
import time
import sys
import threading
from queue import Queue
from pathlib import Path
from protocol import REG, ACK, META, START, Receiver, pack, unpack, send_file

me = sys.argv[1]
target = ('127.0.0.1', int(sys.argv[2]))
s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
# 收包线程把ACK放进队列，发文件时再取出核对。
replies = Queue()

def receive():
    tasks = {}
    while True:

        # 只清理等满6秒的任务，客户端还要接着收别的文件。
        for key in list(tasks):
            end = tasks[key].end
            if end and time.monotonic() >= end:
                del tasks[key]
                print('CLOSED', key)
        try:
            raw, addr = s.recvfrom(65535)
        except socket.timeout:
            continue
        msg = unpack(raw, True)
        kind, seq, data, src, dst, fid = msg
        if dst != me or addr != target:
            continue
        if kind == ACK:
            replies.put(msg)
            continue

        # 两个人都可能发来任务1，所以还要看发送方。
        key = (src, fid)
        if kind == META and key not in tasks:
            # 按接收人、发送人和任务号分目录，同名文件也能分开保存。
            tasks[key] = Receiver(data, Path('received') / me / src / str(fid))
        if key in tasks and tasks[key].accept(kind, seq, data):
            # 回信时交换收发人，任务号和序号不变。
            s.sendto(pack(ACK, seq, b'', me, src, fid), target)

# 注册占用任务号0。等服务器确认地址后再收发文件。
s.settimeout(2)
for i in range(11):
    s.sendto(pack(REG, START, b'', me, 'server', 0), target)
    try:
        raw, addr = s.recvfrom(65535)
        if addr == target and raw == pack(ACK, START, b'', 'server', me, 0):
            break
    except socket.timeout:
        pass
else:
    raise TimeoutError('注册超时')
print('REGISTERED', me)
# 空闲时也要定期检查哪些任务已经结束。
s.settimeout(.1)
threading.Thread(target=receive, daemon=True).start()
fid = 0
while True:
    line = input('目标用户名 文件路径，或 quit > ')
    if line == 'quit':
        break
    # 只分开用户名和路径，路径中间可以有空格。
    dst, filename = line.split(maxsplit=1)
    fid += 1
    try:
        send_file(s, target, Path(filename), False, me, dst, fid, replies)
    except (TimeoutError, FileNotFoundError) as error:
        print(error)
