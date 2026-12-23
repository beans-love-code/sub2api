"""Safely update the Pelican board's benchmark and scheduler on its host."""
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
RESTORE_AUTOMATIC_GROUPS = {4, 57, 70, 99, 119}

REPLACEMENT = '''CANDY_PROMPT = (
    "考虑一个由单位正方形组成的 15×15 网格，如果在这个网格上放置一些矩形瓷砖（这些瓷砖的大小可以不同）并使得每块瓷砖的每条边都落在网格线上，且每个单位正方形至多被一块瓷砖覆盖，求至少需要放置多少块瓷砖，才能使网格的每一行和每一列都恰好有一个单位正方形没有被任何瓷砖覆盖。"
    "请只回答整数，不要解释。不要运行代码或搜索，也不必证明最优。"
)
CHECKS = {"pelican": PROMPT, "candy": CANDY_PROMPT}
VISUAL_CHECKS = ("pelican",)'''

CHECK_RESULT_REPLACEMENT = '''def check_result(status="pending", elapsed_ms=None, output_tokens=None, text="", input_tokens=None, cached_tokens=None, superseded=False):
    return {"status": status, "elapsed_ms": elapsed_ms, "output_tokens": output_tokens,
            "input_tokens": input_tokens, "cached_tokens": cached_tokens,
            "superseded": superseded, "text": text}'''

USAGE_REPLACEMENT = '''def valid_usage_count(value):
    return value if type(value) is int and 0 <= value <= 2**31 - 1 else None


def usage_metrics(protocol, document):
    if protocol == "responses":
        response = object_value(document.get("response")) or document
        usage = object_value(response.get("usage"))
        output = usage.get("output_tokens")
        input_tokens = usage.get("input_tokens")
        cached = object_value(usage.get("input_tokens_details")).get("cached_tokens")
    elif protocol == "messages":
        usage = object_value(document.get("usage")) or object_value(object_value(document.get("message")).get("usage"))
        output = usage.get("output_tokens")
        uncached = usage.get("input_tokens")
        cached = usage.get("cache_read_input_tokens")
        created = usage.get("cache_creation_input_tokens")
        input_tokens = sum(value if type(value) is int and value >= 0 else 0 for value in (uncached, cached, created))
        cached = valid_usage_count(cached)
    elif protocol == "gemini":
        usage = object_value(document.get("usageMetadata"))
        output = usage.get("candidatesTokenCount")
        input_tokens = usage.get("promptTokenCount")
        cached = usage.get("cachedContentTokenCount")
    else:
        usage = object_value(document.get("usage"))
        output = usage.get("completion_tokens")
        input_tokens = usage.get("prompt_tokens")
        cached = object_value(usage.get("prompt_tokens_details")).get("cached_tokens")
    return valid_usage_count(output), valid_usage_count(input_tokens), valid_usage_count(cached)


def read_result(response, protocol):
    generation = Generation()
    usage = (None, None, None)
    kind = (response.getheader("Content-Type") or "").split(";", 1)[0].strip().lower()
    if kind == "text/event-stream":
        def stream():
            for event, raw in sse_events(response):
                if raw.strip() == b"[DONE]":
                    return
                yield event, json_from_gateway(raw)

        documents = stream()
        streaming = True
    elif kind == "application/json":
        payload = read_json(response)
        documents = (("", value) for value in (payload if protocol == "gemini" and isinstance(payload, list) else [payload]))
        streaming = False
    else:
        raise ApiError(502, "模型返回的结果无法读取。")
    for event, value in documents:
        document = object_value(value)
        generation.consume(protocol, event, document, streaming=streaming)
        observed = usage_metrics(protocol, document)
        if any(item is not None for item in observed):
            usage = tuple(new if new is not None else old for old, new in zip(usage, observed))
    if not generation.terminal:
        raise ApiError(502, "模型响应提前结束。")
    output = "".join(generation.parts).strip()
    return output, *usage'''


def public_state():
    with urlopen(PUBLIC, timeout=3) as response:
        return json.load(response)


def require_idle():
    for _ in range(2):
        data = public_state()
        running = [target.get("group_id") for target in data.get("targets", []) if target.get("running")]
        if running:
            raise RuntimeError(f"巡检仍在运行，未修改服务: {running}")
        now = datetime.now(timezone.utc) + timedelta(seconds=4)
        due_soon = []
        for target in data.get("targets", []):
            stamp = target.get("next_run_at")
            if stamp and datetime.fromisoformat(stamp.replace("Z", "+00:00")) <= now:
                due_soon.append(target.get("group_id"))
        if due_soon:
            raise RuntimeError(f"巡检即将开始，未修改服务: {due_soon}")
        time.sleep(2)


def atomic_write(path, payload, mode):
    metadata = path.stat()
    fd, temporary = tempfile.mkstemp(prefix=".board-update-", dir=path.parent)
    try:
        with os.fdopen(fd, "wb") as stream:
            stream.write(payload)
            stream.flush()
            os.fsync(stream.fileno())
        os.chmod(temporary, mode)
        os.chown(temporary, metadata.st_uid, metadata.st_gid)
        os.replace(temporary, path)
    finally:
        if os.path.exists(temporary):
            os.unlink(temporary)


def restart_and_check():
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
                    enabled = {target.get("group_id") for target in data.get("targets", []) if target.get("automatic")}
                    if not RESTORE_AUTOMATIC_GROUPS.issubset(enabled):
                        raise RuntimeError("原已启用的自动巡检目标没有全部恢复")
                    return data
        except Exception as exc:
            last_error = exc
            time.sleep(1)
    raise RuntimeError(f"服务健康检查失败: {last_error}")


def transform_source(original):
    text = original.decode("utf-8")
    start = text.index("CREATIVE_PROMPT = (")
    end = text.index("\nSTATUSES =", start)
    updated = text[:start] + REPLACEMENT + text[end:]
    old_interval = "INTERVAL_MINUTES = 10"
    if updated.count(old_interval) != 1:
        raise RuntimeError("没有找到唯一的旧巡检周期")
    updated = updated.replace(old_interval, "INTERVAL_MINUTES = 30")
    old_score = 'score = "pass" if output == "21" else "fail"'
    if updated.count(old_score) != 1:
        raise RuntimeError("没有找到唯一的旧答案判分代码，退出且不修改文件")
    updated = updated.replace(old_score, 'score = "pass" if output == "20" else "fail"')

    start = updated.index("def check_result(")
    end = updated.index("\n\ndef usage_tokens(", start)
    updated = updated[:start] + CHECK_RESULT_REPLACEMENT + updated[end:]
    start = updated.index("def usage_tokens(")
    end = updated.index("\n\ndef request_for(", start)
    updated = updated[:start] + USAGE_REPLACEMENT + updated[end:]

    old_read = "output, tokens = read_result(response, PLATFORMS[target.platform])"
    if updated.count(old_read) != 1:
        raise RuntimeError("无法定位结果读取位置")
    updated = updated.replace(old_read, "output, tokens, input_tokens, cached_tokens = read_result(response, PLATFORMS[target.platform])")
    old_return = "return check_result(score, elapsed, tokens, output)"
    if updated.count(old_return) != 1:
        raise RuntimeError("无法定位成功结果构造位置")
    updated = updated.replace(old_return, "return check_result(score, elapsed, tokens, output, input_tokens, cached_tokens)")
    old_load = "checks[check] = check_result(status, elapsed, tokens, output)"
    if updated.count(old_load) != 1:
        raise RuntimeError("无法定位历史记录加载位置")
    updated = updated.replace(old_load, '''input_tokens = result.get("input_tokens")
            cached_tokens = result.get("cached_tokens")
            superseded = result.get("superseded", False)
            if type(superseded) is not bool:
                raise ValueError("invalid superseded marker")
            if any(value is not None and (type(value) is not int or value < 0) for value in (input_tokens, cached_tokens)):
                raise ValueError("invalid token usage")
            checks[check] = check_result(status, elapsed, tokens, output, input_tokens, cached_tokens, superseded)''')
    updated = updated.replace('''            if status == "pending":
                status = "error"''', '''            if status == "pending" and not result.get("superseded", False):
                status = "error"''')
    compile(updated, str(SOURCE), "exec")
    for required in ("MAX_STATE_BYTES =", "HISTORY_LIMIT =", "STATUSES =", "CANDY_SECONDS =", "INTERVAL_SECONDS = INTERVAL_MINUTES * 60"):
        if required not in updated:
            raise RuntimeError(f"更新后缺少服务定义: {required}")
    if updated.count('score = "pass" if output == "20" else "fail"') != 1:
        raise RuntimeError("更新后的瓷砖答案判定没有正确落位")
    if 'INTERVAL_MINUTES = 30' not in updated:
        raise RuntimeError("更新后的巡检周期不是 30 分钟")
    return updated.encode("utf-8")


def main():
    if os.geteuid() != 0:
        raise SystemExit("请以 root 运行")
    require_idle()
    original = SOURCE.read_bytes()
    updated = transform_source(original)

    backup = SOURCE.with_name("board.py.before-tiles-30min")
    if backup.exists() and backup.read_bytes() != original:
        raise RuntimeError(f"备份已存在但内容不同: {backup}")
    if not backup.exists():
        backup.write_bytes(original)
        os.chmod(backup, stat.S_IMODE(SOURCE.stat().st_mode))
    state_original = STATE.read_bytes()
    state_backup = STATE.with_name(f"board.json.before-tiles-30min.{int(time.time())}.{secrets.token_hex(3)}")
    state_meta = STATE.stat()
    state_backup.write_bytes(state_original)
    os.chmod(state_backup, stat.S_IMODE(state_meta.st_mode))
    os.chown(state_backup, state_meta.st_uid, state_meta.st_gid)
    state = json.loads(state_original)
    if state.get("version") != 1 or not isinstance(state.get("targets"), list):
        raise RuntimeError("巡检状态结构不匹配，未修改生产")
    superseded = 0
    for target in state["targets"]:
        if target.get("group_id") in RESTORE_AUTOMATIC_GROUPS:
            target["automatic"] = True
        for run in target.get("history", []):
            check = run.get("checks", {}).get("candy")
            if not isinstance(check, dict):
                continue
            check.update({"status": "pending", "elapsed_ms": None, "output_tokens": None,
                          "input_tokens": None, "cached_tokens": None, "text": "", "superseded": True})
            superseded += 1
    state_payload = json.dumps(state, ensure_ascii=False, separators=(",", ":"), allow_nan=False).encode("utf-8")
    atomic_write(STATE, state_payload, stat.S_IMODE(state_meta.st_mode))
    atomic_write(SOURCE, updated, stat.S_IMODE(SOURCE.stat().st_mode))
    try:
        data = restart_and_check()
    except Exception as deploy_error:
        atomic_write(SOURCE, original, stat.S_IMODE(SOURCE.stat().st_mode))
        atomic_write(STATE, state_original, stat.S_IMODE(state_meta.st_mode))
        subprocess.run(["systemctl", "restart", SERVICE], check=False, timeout=60)
        rollback_deadline = time.monotonic() + 60
        rollback_error = None
        while time.monotonic() < rollback_deadline:
            try:
                with urlopen(HEALTH, timeout=2) as response:
                    if response.status == 200:
                        data = public_state()
                        if data.get("interval_minutes") == 10:
                            raise RuntimeError("部署失败；旧版已恢复并健康") from deploy_error
                        raise RuntimeError("回滚服务健康，但 API 返回的旧周期不符") from deploy_error
            except RuntimeError:
                raise
            except Exception as exc:
                rollback_error = exc
                time.sleep(1)
        raise RuntimeError(f"部署失败且旧版回滚健康检查未通过: {rollback_error}") from deploy_error
    print(f"updated: interval={data['interval_minutes']} minutes; groups={len(data['targets'])}; superseded legacy candy results={superseded}; source backup={backup}; state backup={state_backup}")


if __name__ == "__main__":
    main()
