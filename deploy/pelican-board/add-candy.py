"""Restore the candy benchmark beside the tile benchmark without cutting runs."""
import copy
import glob
import json
import os
from pathlib import Path
import secrets
import stat
import subprocess
import tempfile
import time
from datetime import datetime, timedelta, timezone
from urllib.request import urlopen


SERVICE = "sub2api-pelican"
SOURCE = Path("/opt/sub2api-pelican/board.py")
STATE = Path("/var/lib/sub2api-pelican/board.json")
PUBLIC = "http://127.0.0.1:18743/pelican-test/api/public"
HEALTH = "http://127.0.0.1:18743/healthz"
PRIOR_STATE_GLOB = "/var/lib/sub2api-pelican/board.json.before-tiles-30min.*"

PROMPTS = '''TILE_PROMPT = (
    "考虑一个由单位正方形组成的 15×15 网格，如果在这个网格上放置一些矩形瓷砖（这些瓷砖的大小可以不同）并使得每块瓷砖的每条边都落在网格线上，且每个单位正方形至多被一块瓷砖覆盖，求至少需要放置多少块瓷砖，才能使网格的每一行和每一列都恰好有一个单位正方形没有被任何瓷砖覆盖。"
    "请只回答整数，不要解释。不要运行代码或搜索，也不必证明最优。"
)
CANDY_PROMPT = (
    "A box begins with 18 red and 12 blue candies. Move one third of the red candies out of the "
    "box, then add 4 blue candies. Next remove 5 candies from the color with more candies. "
    "Finally take out exactly one candy of each color. How many candies remain in the box? "
    "Answer with only the integer, without words, punctuation, or Markdown."
)
CHECKS = {"pelican": PROMPT, "tile": TILE_PROMPT, "candy": CANDY_PROMPT}'''

RUN_CHECK_REPLACEMENT = '''        if name in VISUAL_CHECKS:
            output = svg_reference(output, target.credential)
            score = "reference" if output else "fail"
        else:
            output = public_text(output[:256], target.credential)
            expected = "20" if name == "tile" else "21"
            score = "pass" if output == expected else "fail"
        return check_result(score, elapsed, tokens, output, input_tokens, cached_tokens)'''


def public_state():
    with urlopen(PUBLIC, timeout=4) as response:
        return json.load(response)


def require_idle():
    for attempt in range(2):
        data = public_state()
        running = [target.get("group_id") for target in data.get("targets", []) if target.get("running")]
        if running:
            raise RuntimeError(f"巡检仍在运行，未修改服务: {running}")
        safe_after = datetime.now(timezone.utc) + timedelta(seconds=8)
        due_soon = []
        for target in data.get("targets", []):
            stamp = target.get("next_run_at")
            if stamp and datetime.fromisoformat(stamp.replace("Z", "+00:00")) <= safe_after:
                due_soon.append(target.get("group_id"))
        if due_soon:
            raise RuntimeError(f"巡检即将开始，未修改服务: {due_soon}")
        if attempt == 0:
            time.sleep(2)
    return {target.get("group_id"): bool(target.get("automatic")) for target in data.get("targets", [])}


def atomic_write(path, payload, metadata):
    fd, temporary = tempfile.mkstemp(prefix=".pelican-candy-", dir=path.parent)
    try:
        with os.fdopen(fd, "wb") as stream:
            stream.write(payload)
            stream.flush()
            os.fsync(stream.fileno())
        os.chmod(temporary, stat.S_IMODE(metadata.st_mode))
        os.chown(temporary, metadata.st_uid, metadata.st_gid)
        os.replace(temporary, path)
    finally:
        if os.path.exists(temporary):
            os.unlink(temporary)


def transform_source(original):
    text = original.decode("utf-8")
    start = text.index("CANDY_PROMPT = (")
    end = text.index("\nVISUAL_CHECKS =", start)
    updated = text[:start] + PROMPTS + text[end:]

    old = 'if check == "candy":'
    if updated.count(old) != 1:
        raise RuntimeError("无法定位答题 Token 上限设置")
    updated = updated.replace(old, 'if check in ("tile", "candy"):')
    old_timeout = 'timeout = CANDY_SECONDS if name == "candy" else VISUAL_SECONDS'
    if updated.count(old_timeout) != 1:
        raise RuntimeError("无法定位答题请求超时设置")
    updated = updated.replace(old_timeout, 'timeout = CANDY_SECONDS if name in ("tile", "candy") else VISUAL_SECONDS')

    old_scoring = '''        if name in VISUAL_CHECKS:
            output = svg_reference(output, target.credential)
            score = "reference" if output else "fail"
        else:
            output = public_text(output[:256], target.credential)
            score = "pass" if output == "20" else "fail"
        return check_result(score, elapsed, tokens, output, input_tokens, cached_tokens)'''
    if updated.count(old_scoring) != 1:
        raise RuntimeError("无法定位瓷砖测试判分逻辑")
    updated = updated.replace(old_scoring, RUN_CHECK_REPLACEMENT)
    compile(updated, str(SOURCE), "exec")
    for required in (
        '"tile": TILE_PROMPT', '"candy": CANDY_PROMPT',
        'expected = "20" if name == "tile" else "21"',
        "INTERVAL_MINUTES = 30", "MAX_STATE_BYTES =", "cached_tokens",
    ):
        if required not in updated:
            raise RuntimeError(f"更新后的服务缺少预期内容: {required}")
    return updated.encode("utf-8")


def migrate_state(current, prior):
    if current.get("version") != 1 or prior.get("version") != 1:
        raise RuntimeError("巡检状态版本不匹配")
    prior_targets = {target["group_id"]: target for target in prior.get("targets", [])}
    if not current.get("targets") or set(prior_targets) != {target["group_id"] for target in current["targets"]}:
        raise RuntimeError("当前巡检目标与糖果历史备份不匹配")
    migrated = copy.deepcopy(current)
    restored = 0
    represented = 0
    for target in migrated["targets"]:
        baseline = prior_targets[target["group_id"]]
        old_candy = {
            run.get("started_at"): run.get("checks", {}).get("candy")
            for run in baseline.get("history", [])
        }
        for run in target.get("history", []):
            checks = run.setdefault("checks", {})
            old = checks.get("candy")
            if not isinstance(old, dict):
                raise RuntimeError("当前历史中缺少临时瓷砖字段")
            if old.get("superseded", False):
                legacy = old_candy.get(run.get("started_at"))
                if not isinstance(legacy, dict):
                    raise RuntimeError("未能匹配一条已保存的旧糖果记录")
                candy = {**legacy, "input_tokens": None, "cached_tokens": None, "superseded": False}
                tile = {"status": "pending", "elapsed_ms": None, "output_tokens": None,
                        "input_tokens": None, "cached_tokens": None, "superseded": True, "text": ""}
                restored += 1
            else:
                tile = {**old, "superseded": False}
                candy = {"status": "pending", "elapsed_ms": None, "output_tokens": None,
                         "input_tokens": None, "cached_tokens": None, "superseded": True, "text": ""}
            checks["tile"] = tile
            checks["candy"] = candy
            represented += 1
    if restored == 0 or represented == 0:
        raise RuntimeError("没有可安全迁移的旧糖果历史")
    return migrated, restored


def restart_and_check(expected_automatic):
    subprocess.run(["systemctl", "restart", SERVICE], check=True, timeout=60)
    deadline = time.monotonic() + 60
    last_error = None
    while time.monotonic() < deadline:
        try:
            with urlopen(HEALTH, timeout=2) as response:
                if response.status == 200:
                    data = public_state()
                    if data.get("interval_minutes") != 30:
                        raise RuntimeError("API 未返回 30 分钟巡检周期")
                    actual = {target["group_id"]: bool(target.get("automatic")) for target in data["targets"]}
                    if actual != expected_automatic:
                        raise RuntimeError("自动巡检开关与切换前不一致")
                    if data["targets"] and data["targets"][0].get("history"):
                        checks = data["targets"][0]["history"][0].get("checks", {})
                        if not {"tile", "candy"}.issubset(checks):
                            raise RuntimeError("公开历史记录缺少独立瓷砖/糖果字段")
                    return data
        except Exception as exc:
            last_error = exc
            time.sleep(1)
    raise RuntimeError(f"服务健康检查失败: {last_error}")


def main():
    if os.geteuid() != 0:
        raise SystemExit("请以 root 运行")
    automatic = require_idle()
    original_source = SOURCE.read_bytes()
    updated_source = transform_source(original_source)
    original_state = STATE.read_bytes()
    state = json.loads(original_state)
    candidates = [Path(path) for path in glob.glob(PRIOR_STATE_GLOB)]
    if not candidates:
        raise RuntimeError("找不到瓷砖上线前保存的糖果历史备份")
    prior_path = max(candidates, key=lambda path: path.stat().st_mtime_ns)
    prior = json.loads(prior_path.read_bytes())
    migrated, restored = migrate_state(state, prior)
    state_payload = json.dumps(migrated, ensure_ascii=False, separators=(",", ":"), allow_nan=False).encode("utf-8")

    source_meta = SOURCE.stat()
    state_meta = STATE.stat()
    suffix = f"{int(time.time())}.{secrets.token_hex(4)}"
    source_backup = SOURCE.with_name(f"board.py.before-candy-return.{suffix}")
    state_backup = STATE.with_name(f"board.json.before-candy-return.{suffix}")
    source_backup.write_bytes(original_source)
    os.chmod(source_backup, stat.S_IMODE(source_meta.st_mode))
    os.chown(source_backup, source_meta.st_uid, source_meta.st_gid)
    state_backup.write_bytes(original_state)
    os.chmod(state_backup, stat.S_IMODE(state_meta.st_mode))
    os.chown(state_backup, state_meta.st_uid, state_meta.st_gid)

    atomic_write(STATE, state_payload, state_meta)
    atomic_write(SOURCE, updated_source, source_meta)
    try:
        data = restart_and_check(automatic)
    except Exception as deploy_error:
        atomic_write(SOURCE, original_source, source_meta)
        atomic_write(STATE, original_state, state_meta)
        subprocess.run(["systemctl", "restart", SERVICE], check=False, timeout=60)
        rollback_deadline = time.monotonic() + 60
        rollback_error = None
        while time.monotonic() < rollback_deadline:
            try:
                with urlopen(HEALTH, timeout=2) as response:
                    if response.status == 200 and public_state().get("interval_minutes") == 30:
                        raise RuntimeError("部署失败，原服务与历史数据已恢复") from deploy_error
            except RuntimeError:
                raise
            except Exception as exc:
                rollback_error = exc
                time.sleep(1)
        raise RuntimeError(f"部署失败且回滚健康检查未通过: {rollback_error}") from deploy_error
    print(f"updated: interval={data['interval_minutes']} min; restored candy records={restored}; target groups={len(data['targets'])}")
    print(f"source backup={source_backup}; state backup={state_backup}; candy history source={prior_path}")


if __name__ == "__main__":
    main()
