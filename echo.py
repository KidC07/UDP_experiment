# GitHub：https://github.com/KidC07/UDP_experiment
import socket
import sys

s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
# 不带参数时只回显一次，测试后把9001端口留给文件接收端。
if len(sys.argv) == 1:
    s.bind(('127.0.0.1', 9001))
    print('ECHO ready')
    data, addr = s.recvfrom(1024)
    print('server', data, addr)
    # 这里的addr是模拟器地址，回包也要经过它。
    s.sendto(data, addr)
else:
    # 两秒没收到回声就结束，方便对照全丢包时的现象。
    s.settimeout(2)
    s.sendto(b'hello', ('127.0.0.1', 9000))
    print('client', s.recvfrom(1024))
