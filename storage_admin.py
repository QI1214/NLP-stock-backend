"""SQLite backup/restore helper. Stop the service before restoring."""
import argparse
import json
import os
from pathlib import Path
import sqlite3
from contextlib import closing

if __package__:
    from . import intel
else:
    import intel


def copy_database(source, destination):
    source, destination = Path(source).resolve(), Path(destination).resolve()
    if source == destination:
        raise ValueError("源数据库和目标数据库不能相同")
    if not source.is_file():
        raise ValueError("源数据库不存在")
    if destination.exists():
        raise ValueError("目标文件已存在，为避免覆盖数据请指定新路径")
    destination.parent.mkdir(parents=True, exist_ok=True)
    temporary = destination.with_name(destination.name + f".copy-{os.getpid()}")
    if temporary.exists():
        raise ValueError("临时文件已存在，请确认上一次操作状态")
    try:
        with closing(sqlite3.connect(source.as_uri() + "?mode=ro", uri=True)) as src:
            with closing(sqlite3.connect(temporary)) as dst:
                src.backup(dst)
                if dst.execute("PRAGMA quick_check").fetchone()[0] != "ok":
                    raise ValueError("数据库完整性检查失败")
        # Copy finishes and the SQLite handles close before publishing the file.
        if destination.exists():
            raise ValueError("目标文件已存在，已取消操作")
        temporary.rename(destination)
    finally:
        if temporary.exists():
            temporary.unlink()
    return str(destination)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("command", choices=["status", "backup", "restore"])
    parser.add_argument("path", nargs="?")
    args = parser.parse_args()
    if args.command == "status":
        print(json.dumps(intel.storage_status(), ensure_ascii=False, indent=2))
    else:
        if not args.path:
            parser.error("backup/restore 必须指定备份文件路径")
        source, target = (intel.DB_PATH, args.path) if args.command == "backup" else (args.path, intel.DB_PATH)
        print(copy_database(source, target))


if __name__ == "__main__":
    main()
