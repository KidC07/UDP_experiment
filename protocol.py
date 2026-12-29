# GitHub：https://github.com/KidC07/UDP_experiment

from queue import Empty
import struct
import time
import socket
import json
import hashlib
from pathlib import Path

# 报文里的TYPE在函数中叫kind。前3种用于传数据、确认和结束。
DATA, ACK, FIN, META, REG = 1, 2, 3, 4, 5
BLOCK = 1024

# 把最大序号留给META，避免把它的确认当成第0块的ACK。
START = 0xffffffff
# !表示网络字节序。短首部共5字节，互传时加上双方用户名、任务号和长度，共43字节。
SHORT = struct.Struct('!BI')
LONG = struct.Struct('!B16s16sIIH')

def name_bytes(name):
    raw = name.encode('utf-8')

    # 中文名要按UTF-8编码后的字节数来算，直接截断可能留下半个汉字。
    if len(raw) > 16 or not raw or b'\0' in raw:
        raise ValueError('用户名须为 1 到 16 字节')
    return raw

def pack(kind, seq, data=b'', src='', dst='', fid=0):
    if not src:
        return SHORT.pack(kind, seq) + data

    # 16s会在短名字末尾补零，长度只记录后面的数据。
    return LONG.pack(kind, name_bytes(src), name_bytes(dst), fid, seq, len(data)) + data

def unpack(packet, long):
    if not long:
        kind, seq = SHORT.unpack(packet[:5])

        # UDP保留报文边界，去掉5字节首部后，剩下的就是本块数据。
        return kind, seq, packet[5:], '', '', 0
    kind, a, b, fid, seq, length = LONG.unpack(packet[:43])
    # 长首部保留了长度字段，可以和实际收到的字节数核对。
    if len(packet) - 43 != length:
        raise ValueError('长度不符')
    return kind, seq, packet[43:], a.rstrip(b'\0').decode(), b.rstrip(b'\0').decode(), fid

def md5(path):
    return hashlib.md5(path.read_bytes()).hexdigest()

def send_l1(s, target, path):
    start = time.monotonic()
    seq = 0
    with path.open('rb') as f:
        while data := f.read(BLOCK):
            s.sendto(pack(DATA, seq, data), target)
            seq += 1

    # L1给延迟转发留出0.2秒，仍不能保证FIN最后到达。
    time.sleep(0.2)
    s.sendto(pack(FIN, seq), target)
    print('SENT', seq, 'ACK 0 RETRIES 0 []',
          'TIME', round(time.monotonic() - start, 4), 'MD5', md5(path))

def receive_l1(s):
    path = Path('received/l1.txt')
    path.parent.mkdir(exist_ok=True)
    # 记录实际到达顺序，方便和文件的MD5一起看。
    order = []
    with path.open('wb') as f:
        while True:
            packet, _ = s.recvfrom(65535)
            kind, seq, data, _, _, _ = unpack(packet, False)
            # L1没有预先约定总块数，FIN提前到达就会少写数据。
            if kind == FIN:
                print('FIN', seq)
                break
            if kind == DATA:
                f.write(data)
                order.append(seq)
                print('WRITE', seq)
    print('ORDER', order)
    print('DONE', len(order), 'MD5', md5(path))

def send_file(s, target, path, plain=False, src='', dst='', fid=0, replies=None):
    if plain:
        return send_l1(s, target, path)
    start = time.monotonic()
    size = path.stat().st_size
    # 最后不足1024字节也算一块，空文件则没有数据块。
    count = (size + BLOCK - 1) // BLOCK
    # 先告诉对方文件名、字节数和块数，收尾时可以核对。
    meta = json.dumps([path.name, size, count]).encode()
    retries = []
    sent = confirmed = 0

    def send_one(kind, seq, data):
        nonlocal sent, confirmed
        packet = pack(kind, seq, data, src, dst, fid)

        # 首发一次，最多重传10次。每次都用原来的报文和序号。
        for attempt in range(11):
            if attempt:
                retries.append(seq)
                print('RETRY', seq)
            s.sendto(packet, target)
            if kind == DATA:
                # 发送次数包含重发的数据块，不计META和FIN。
                sent += 1

            # 按本次发送时间算截止点，旧ACK不能让等待重新计时。
            deadline = time.monotonic() + 2
            while time.monotonic() < deadline:
                left = max(0.001, deadline - time.monotonic())
                try:
                    if src:

                        # L5由接收线程统一收包，避免两个线程抢同一个ACK。
                        result = replies.get(timeout=left)
                    else:
                        s.settimeout(left)
                        raw, addr = s.recvfrom(65535)
                        if addr != target:
                            continue
                        result = unpack(raw, False)
                except (socket.timeout, Empty):
                    break
                t, n, _, a, b, task = result
                # 只有对应的ACK才能放行下一块。互传时还得核对双方和任务号。
                if (t, n, a, b, task) == (ACK, seq, dst, src, fid):
                    if kind == DATA:
                        confirmed += 1
                    return
        raise TimeoutError(f'第 {seq} 号报文超过重传上限')

    print('SEND', path, size, 'blocks', count, src, dst, fid)
    send_one(META, START, meta)
    with path.open('rb') as f:
        for i in range(count):
            send_one(DATA, i, f.read(BLOCK))

    # 从0编号，所以FIN的序号正好等于总块数。
    send_one(FIN, count, b'')
    print('SENT', sent, 'ACK', confirmed, 'RETRIES', len(retries), retries,
          'TIME', round(time.monotonic() - start, 4), 'MD5', md5(path))

# 每个文件单独记录接收进度，互传时各任务互不影响。
class Receiver:

    def __init__(self, meta, folder):
        name, self.size, self.count = json.loads(meta)
        folder.mkdir(parents=True, exist_ok=True)
        self.path = folder / Path(name).name
        self.file = self.path.open('wb')
        self.expected = 0
        self.order = []
        self.end = 0
        print('OPEN', self.path, self.size, self.count)

    def accept(self, kind, seq, data):

        # 重复的META只补回ACK，重新打开文件会清空已写入的内容。
        if kind == META:
            return True
        if kind == DATA:
            # 先记下收到的块号，再判断能否写入，这样日志里也看得到重复块。
            self.order.append(seq)
            if seq == self.expected < self.count:
                if self.end:
                    return False
                self.file.write(data)
                self.expected += 1
                print('WRITE', seq)
            # 旧块已经写过，跳过写入，仍返回True让外层补发ACK。
            elif seq < self.expected:
                print('DUP skip', seq)
            else:
                return False
            return True
        # 结束前核对块数和字节数，不能只凭一条FIN就认定收齐了。
        if kind == FIN and seq == self.count:
            if self.expected != self.count:
                return False
            if not self.end:
                if self.file.tell() != self.size:
                    return False
                self.file.close()
                print('ORDER', self.order)
                print('DONE', self.expected, 'MD5', md5(self.path))

            # 每次收到有效FIN都重新等6秒，文件只在第一次关闭。
            self.end = time.monotonic() + 6
            print('FIN', seq, 'wait 6s')
            return True
        return False
