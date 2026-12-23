"""同机跨进程的 signer Nonce 序列；只保存公开身份摘要和最后一个时间戳。"""

import hashlib
import os
from pathlib import Path
import stat
import tempfile
import threading
import time


_LOCK = threading.Lock()


def nonce_directory() -> Path:
    user = str(os.getuid()) if hasattr(os, "getuid") else hashlib.sha256(str(Path.home()).encode()).hexdigest()[:16]
    return Path(tempfile.gettempdir()) / f"nautilus-aster-nonces-{user}"


def next_nonce(signer: str) -> int:
    """文件锁协调凭据检查子进程与交易进程；不能用各自的进程内计数器。"""
    with _LOCK:
        root = nonce_directory()
        root.mkdir(mode=0o700, parents=True, exist_ok=True)
        info = root.lstat()
        if (not stat.S_ISDIR(info.st_mode) or (os.name != "nt" and
                (info.st_uid != os.getuid() or info.st_mode & 0o077))):
            raise ValueError("Aster nonce directory is unsafe")
        path = root / (hashlib.sha256(signer.lower().encode()).hexdigest() + ".nonce")
        fd = os.open(path, os.O_RDWR | os.O_CREAT | getattr(os, "O_NOFOLLOW", 0), 0o600)
        try:
            info = os.fstat(fd)
            if (not stat.S_ISREG(info.st_mode) or info.st_nlink != 1 or
                    (os.name != "nt" and (info.st_uid != os.getuid() or info.st_mode & 0o077))):
                raise ValueError("Aster nonce file is unsafe")
            if os.name == "nt":
                import msvcrt
                msvcrt.locking(fd, msvcrt.LK_LOCK, 1)
            else:
                import fcntl
                fcntl.flock(fd, fcntl.LOCK_EX)
            raw = os.read(fd, 64)
            previous = int(raw) if raw else 0
            now = time.time_ns() // 1000
            if previous - now > 30_000_000:
                raise ValueError("Aster nonce clock moved backwards")
            value = max(now, previous + 1)
            os.lseek(fd, 0, os.SEEK_SET)
            os.ftruncate(fd, 0)
            os.write(fd, str(value).encode("ascii"))
            return value
        finally:
            os.close(fd)  # 文件描述符关闭即释放 OS 锁，包括异常与进程退出。
