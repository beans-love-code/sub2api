"""Safely update the Pelican board's benchmark and scheduler on its host."""
import json
import os
from pathlib import Path
import stat
import subprocess
import tempfile
import time
from datetime import datetime, timedelta, timezone
from urllib.request import urlopen


SERVICE = "sub2api-pelican"
SOURCE = Path("/opt/sub2api-pelican/board.py")
PUBLIC = "http://127.0.0.1:18743/pelican-test/api/public"
HEALTH = "http://127.0.0.1:18743/healthz"

REPLACEMENT = '''CANDY_PROMPT = (
    "考虑一个由单位正方形组成的 15×15 网格，如果在这个网格上放置一些矩形瓷砖（这些瓷砖的大小可以不同）并使得每块瓷砖的每条边都落在网格线上，且每个单位正方形至多被一块瓷砖覆盖，求至少需要放置多少块瓷砖，才能使网格的每一行和每一列都恰好有一个单位正方形没有被任何瓷砖覆盖。"
    "请只回答整数，不要解释。不要运行代码或搜索，也不必证明最优。"
)
CHECKS = {"pelican": PROMPT, "candy": CANDY_PROMPT}
VISUAL_CHECKS = ("pelican",)

STATUSES = ("reference", "pass", "fail", "error", "pending")
INTERVAL_MINUTES = 30
INTERVAL_SECONDS = INTERVAL_MINUTES * 60'''


def public_state():
    with urlopen(PUBLIC, timeout=3) as response:
        return json.load(response)


def require_idle():
    for _ in range(2):
        data = public_state()
        running = [target.get("group_id") for target in data.get("targets", []) if target.get("running")]
        if running:
            raise RuntimeError(f"巡检仍在运行，未修改服务: {running}")
        now = datetime.now(timezone.utc) + timedelta(seconds=20)
        due_soon = []
        for target in data.get("targets", []):
            stamp = target.get("next_run_at")
            if stamp and datetime.fromisoformat(stamp.replace("Z", "+00:00")) <= now:
                due_soon.append(target.get("group_id"))
        if due_soon:
            raise RuntimeError(f"巡检即将开始，未修改服务: {due_soon}")
        time.sleep(2)


def atomic_write(path, payload, mode):
    fd, temporary = tempfile.mkstemp(prefix=".board-update-", dir=path.parent)
    try:
        with os.fdopen(fd, "wb") as stream:
            stream.write(payload)
            stream.flush()
            os.fsync(stream.fileno())
        os.chmod(temporary, mode)
        os.replace(temporary, path)
    finally:
        if os.path.exists(temporary):
            os.unlink(temporary)


def restart_and_check():
    subprocess.run(["systemctl", "restart", SERVICE], check=True, timeout=20)
    deadline = time.monotonic() + 20
    last_error = None
    while time.monotonic() < deadline:
        try:
            with urlopen(HEALTH, timeout=2) as response:
                if response.status == 200:
                    data = public_state()
                    if data.get("interval_minutes") != 30:
                        raise RuntimeError("API 未返回 30 分钟巡检周期")
                    return data
        except Exception as exc:
            last_error = exc
            time.sleep(1)
    raise RuntimeError(f"服务健康检查失败: {last_error}")


def main():
    if os.geteuid() != 0:
        raise SystemExit("请以 root 运行")
    require_idle()
    original = SOURCE.read_bytes()
    text = original.decode("utf-8")
    start = text.index("CREATIVE_PROMPT = (")
    end = text.index("\nCANDY_SECONDS =", start)
    updated = text[:start] + REPLACEMENT + text[end:]
    old_score = 'score = "pass" if output == "21" else "fail"'
    if updated.count(old_score) != 1:
        raise RuntimeError("没有找到唯一的旧答案判分代码，退出且不修改文件")
    updated = updated.replace(old_score, 'score = "pass" if output == "20" else "fail"')
    compile(updated, str(SOURCE), "exec")

    backup = SOURCE.with_name("board.py.before-tiles-30min")
    if backup.exists() and backup.read_bytes() != original:
        raise RuntimeError(f"备份已存在但内容不同: {backup}")
    if not backup.exists():
        backup.write_bytes(original)
        os.chmod(backup, stat.S_IMODE(SOURCE.stat().st_mode))
    atomic_write(SOURCE, updated.encode("utf-8"), stat.S_IMODE(SOURCE.stat().st_mode))
    try:
        data = restart_and_check()
    except Exception:
        atomic_write(SOURCE, original, stat.S_IMODE(SOURCE.stat().st_mode))
        subprocess.run(["systemctl", "restart", SERVICE], check=False, timeout=20)
        raise
    print(f"updated: interval={data['interval_minutes']} minutes; groups={len(data['targets'])}; backup={backup}")


if __name__ == "__main__":
    main()
