"""Channel registry helpers for KOJO ALERT multi-source monitoring."""
from __future__ import annotations
from urllib.parse import urlparse

def normalize_channel_ref(value: str | int | None) -> str:
    """Normalize @handles, t.me links and numeric Telegram channel IDs."""
    if value is None:
        return ""
    raw = str(value).strip()
    if not raw:
        return ""
    if raw.startswith(("https://", "http://")):
        path = [part for part in urlparse(raw).path.split("/") if part]
        if not path:
            return ""
        if path[0].lower() == "c" and len(path) > 1 and path[1].isdigit():
            return "-100" + path[1]
        raw = path[0]
        if raw.lower() in {"s", "joinchat"} and len(path) > 1:
            raw = path[1]
    return raw.strip().lstrip("@").rstrip("/").lower()

def parse_channel_refs(raw: str | None, fallback=()) -> tuple[str, ...]:
    """Parse comma-separated handles, links or IDs, preserving order and removing duplicates."""
    values = raw.split(",") if raw and raw.strip() else ([fallback] if isinstance(fallback, str) else list(fallback or ()))
    result, seen = [], set()
    for value in values:
        normalized = normalize_channel_ref(value)
        if normalized and normalized not in seen:
            seen.add(normalized)
            result.append(normalized)
    return tuple(result)

def channel_metadata(entity, configured_ref: str, test_refs=()) -> dict:
    """Return stable channel metadata from a resolved Telethon entity."""
    channel_id = int(entity.id)
    username = getattr(entity, "username", None)
    normalized_username = normalize_channel_ref(username)
    normalized_ref = normalize_channel_ref(configured_ref)
    candidates = {normalized_ref, normalized_username, str(channel_id), f"-100{channel_id}"}
    tests = {normalize_channel_ref(item) for item in test_refs}
    return {
        "id": channel_id,
        "label": f"@{username}" if username else f"Telegram channel {channel_id}",
        "username": username,
        "configured_ref": normalized_ref,
        "is_test": bool(candidates.intersection(tests)),
    }

def message_url(channel: dict, message_id: int) -> str:
    """Build a permalink to a public message or Telegram private-channel post."""
    if channel.get("username"):
        return f"https://t.me/{channel['username']}/{int(message_id)}"
    return f"https://t.me/c/{int(channel['id'])}/{int(message_id)}"
