# GitHub：https://github.com/KidC07/UDP_experiment

import sys
import socket
from pathlib import Path
from protocol import send_file

# 客户端第一次发送时由系统分配端口，后面用同一个套接字收ACK。
s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)

# 第一个参数是文件路径，末尾加L1时不等确认。发往9000才能经过模拟器。
send_file(s, ('127.0.0.1', 9000), Path(sys.argv[1]), 'L1' in sys.argv)
