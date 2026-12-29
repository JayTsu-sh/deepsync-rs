"""D1/D3 构建器只发布私有暂存树，不递归清空调用者提供的目录。"""
import fcntl
import json
import os
from pathlib import Path
import tempfile


def build_tree(out, force, generate, verify):
    out.mkdir(parents=True, exist_ok=True)
    fd = os.open(out, os.O_DIRECTORY | os.O_NOFOLLOW)
    try:
        fcntl.flock(fd, fcntl.LOCK_EX)
        source, manifest = out/"source", out/"manifest.json"
        if source.is_symlink() or manifest.is_symlink():
            raise ValueError("linked dataset")
        if not manifest.exists() and source.exists() and any(source.iterdir()):
            raise ValueError("unowned dataset")
        with tempfile.TemporaryDirectory(dir=out) as work:
            staged = Path(work)
            generate(staged)
            expected = staged/"manifest.json"
            if manifest.exists():
                if json.loads(manifest.read_bytes()) != json.loads(expected.read_bytes()):
                    raise ValueError("different dataset manifest")
                # 即使强制修复也不能接管额外文件、链接或其他类型的目录项。
                for item in source.rglob("*"):
                    planned = staged/item.relative_to(out)
                    if item.is_symlink() or not ((item.is_dir() and planned.is_dir()) or
                                                 (item.is_file() and planned.is_file())):
                        raise ValueError("foreign dataset entry")
                if not force:
                    return verify(out)
                if source.exists():
                    for item in (staged/"source").rglob("*"):
                        target = out/item.relative_to(staged)
                        if item.is_dir():
                            target.mkdir(exist_ok=True)
                        else:
                            item.replace(target)
                    return verify(out)
            # rename 无法覆盖并发写入的非空目录。
            (staged/"source").rename(source)
            expected.replace(manifest)
            return 0
    finally:
        os.close(fd)
