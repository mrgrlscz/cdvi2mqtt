#!/usr/bin/env python3
"""Multi-controller MQTT bridge for CDVI Atrium A22 / A22K."""

import hashlib
import json
import os
import threading
import time
from collections import OrderedDict
from typing import Any, Dict, List, Optional, Tuple

import paho.mqtt.client as mqtt
import requests


class BoundedDeduplicator:
    """Thread-safe bounded LRU-like deduplicator for MQTT events."""

    def __init__(self, max_size: int = 2000) -> None:
        self._max_size = max_size
        self._seen: OrderedDict[str, None] = OrderedDict()
        self._lock = threading.Lock()

    def is_duplicate(self, key: str) -> bool:
        with self._lock:
            if key in self._seen:
                self._seen.move_to_end(key)
                return True
            self._seen[key] = None
            while len(self._seen) > self._max_size:
                self._seen.popitem(last=False)
            return False


def load_controllers() -> List[Dict[str, Any]]:
    """Parse enabled controllers from A22_CONTROLLERS_JSON."""
    raw = os.environ.get("A22_CONTROLLERS_JSON", "[]")
    controllers = json.loads(raw)
    return [c for c in controllers if c.get("enabled", True)]


def build_mqtt_client(prefix: str) -> mqtt.Client:
    """Create and connect the shared MQTT client with a birth/LWT status."""
    host = os.environ.get("MQTT_HOST", "127.0.0.1")
    port = int(os.environ.get("MQTT_PORT", "1883"))
    user = os.environ.get("MQTT_USER", "")
    password = os.environ.get("MQTT_PASSWORD", "")

    if hasattr(mqtt, "CallbackAPIVersion"):
        client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2)
    else:
        client = mqtt.Client()

    if user:
        client.username_pw_set(user, password)

    status_topic = f"{prefix}/bridge/status"
    client.will_set(status_topic, payload="offline", qos=1, retain=True)
    client.connect(host, port, keepalive=60)
    client.loop_start()
    client.publish(status_topic, payload="online", qos=1, retain=True)
    return client


def build_http_session(controller: Dict[str, Any]) -> requests.Session:
    """Create a per-controller requests session with optional auth."""
    session = requests.Session()
    user = controller.get("username") or os.environ.get("A22_USER", "")
    password = controller.get("password") or os.environ.get("A22_PASSWORD", "")
    if user:
        session.auth = (user, password)
    session.headers.update({"Accept": "application/json, text/plain, */*"})
    return session


def fetch_json_or_text(
    session: requests.Session,
    url: str,
    timeout: float,
) -> Tuple[Optional[Any], Optional[str]]:
    """Fetch an HTTP endpoint and return (parsed_json, raw_text)."""
    resp = session.get(url, timeout=timeout)
    resp.raise_for_status()
    content_type = resp.headers.get("Content-Type", "")
    text = resp.text.strip()
    if "application/json" in content_type or text.startswith(("{", "[")):
        return resp.json(), text
    return None, text


def extract_events(payload: Any, raw_text: Optional[str]) -> List[Dict[str, Any]]:
    """Normalize controller event responses into a list of event dicts."""
    if isinstance(payload, list):
        return [item for item in payload if isinstance(item, dict)]
    if isinstance(payload, dict):
        for key in ("events", "data", "items", "logs"):
            val = payload.get(key)
            if isinstance(val, list):
                return [item for item in val if isinstance(item, dict)]
        return [payload]
    if raw_text:
        return [{"raw": raw_text}]
    return []


def compute_event_key(controller_id: str, event: Dict[str, Any]) -> str:
    """Build a stable deduplication key for an A22 event."""
    for field in ("id", "event_id", "uuid", "seq", "index"):
        if event.get(field) is not None:
            return f"{controller_id}:{field}:{event[field]}"
    canonical = json.dumps(event, sort_keys=True, ensure_ascii=False)
    digest = hashlib.sha256(canonical.encode("utf-8")).hexdigest()[:16]
    return f"{controller_id}:sha256:{digest}"


def normalize_doors(payload: Any, raw_text: Optional[str]) -> List[Tuple[str, Dict[str, Any]]]:
    """Normalize door states into (door_id, state_dict) tuples."""
    doors: List[Tuple[str, Dict[str, Any]]] = []
    if isinstance(payload, dict):
        raw_doors = payload.get("doors")
        if isinstance(raw_doors, list):
            for idx, door in enumerate(raw_doors):
                if isinstance(door, dict):
                    door_id = str(door.get("id") or door.get("door_id") or idx + 1)
                    doors.append((door_id, door))
        elif isinstance(raw_doors, dict):
            for door_id, door in raw_doors.items():
                if isinstance(door, dict):
                    doors.append((str(door_id), door))
                else:
                    doors.append((str(door_id), {"state": door}))
        else:
            doors.append(("controller", payload))
    elif isinstance(payload, list):
        for idx, door in enumerate(payload):
            if isinstance(door, dict):
                door_id = str(door.get("id") or door.get("door_id") or idx + 1)
                doors.append((door_id, door))
    elif raw_text:
        doors.append(("controller", {"raw": raw_text}))
    return doors


def controller_worker(
    controller: Dict[str, Any],
    mqtt_client: mqtt.Client,
    prefix: str,
    a22_interval: float,
    doors_interval: float,
    event_size: int,
    stop_event: threading.Event,
) -> None:
    """Poll a single CDVI A22 controller and publish deduplicated MQTT updates."""
    ctrl_id = controller["id"]
    host = controller["host"]
    scheme = controller.get("scheme") or os.environ.get("A22_SCHEME", "http")
    timeout = float(controller.get("timeout") or os.environ.get("A22_TIMEOUT", "3.0"))

    # Configurable endpoint templates (override via env vars to match your firmware)
    events_path = controller.get("events_path") or os.environ.get(
        "A22_EVENTS_PATH", "/api/events?limit={size}"
    )
    doors_path = controller.get("doors_path") or os.environ.get(
        "A22_DOORS_PATH", "/api/doors"
    )

    base_topic = f"{prefix}/{ctrl_id}"
    events_url = f"{scheme}://{host}{events_path.format(size=event_size)}"
    doors_url = f"{scheme}://{host}{doors_path}"

    session = build_http_session(controller)
    dedup = BoundedDeduplicator(max_size=max(500, event_size * 200))
    last_door_payloads: Dict[str, str] = {}
    last_doors_poll = 0.0
    online_state: Optional[bool] = None

    print(f"[{ctrl_id}] Starting worker for {host} (event_size={event_size})")

    while not stop_event.is_set():
        now = time.monotonic()
        poll_ok = True

        # 1. Poll events and publish only unseen entries
        try:
            ev_json, ev_text = fetch_json_or_text(session, events_url, timeout)
            events = extract_events(ev_json, ev_text)
            for event in reversed(events):
                key = compute_event_key(ctrl_id, event)
                if dedup.is_duplicate(key):
                    continue
                mqtt_client.publish(
                    f"{base_topic}/events",
                    payload=json.dumps(event, ensure_ascii=False),
                    qos=1,
                    retain=False,
                )
        except Exception as exc:
            poll_ok = False
            print(f"[{ctrl_id}] Events poll error: {exc}")

        # 2. Poll doors periodically and publish only when state changes
        if now - last_doors_poll >= doors_interval:
            last_doors_poll = now
            try:
                door_json, door_text = fetch_json_or_text(session, doors_url, timeout)
                for door_id, door_state in normalize_doors(door_json, door_text):
                    serialized = json.dumps(door_state, sort_keys=True, ensure_ascii=False)
                    if last_door_payloads.get(door_id) != serialized:
                        last_door_payloads[door_id] = serialized
                        mqtt_client.publish(
                            f"{base_topic}/doors/{door_id}/state",
                            payload=serialized,
                            qos=1,
                            retain=True,
                        )
            except Exception as exc:
                poll_ok = False
                print(f"[{ctrl_id}] Doors poll error: {exc}")

        # 3. Publish controller availability only on state transition
        if online_state is not poll_ok:
            online_state = poll_ok
            mqtt_client.publish(
                f"{base_topic}/status",
                payload="online" if poll_ok else "offline",
                qos=1,
                retain=True,
            )

        stop_event.wait(a22_interval)

    session.close()
    mqtt_client.publish(f"{base_topic}/status", payload="offline", qos=1, retain=True)
    print(f"[{ctrl_id}] Worker stopped")


def main() -> None:
    prefix = os.environ.get("MQTT_BASE_PREFIX", "cdvi").strip("/")
    a22_interval = float(os.environ.get("A22_INTERVAL", "0.5"))
    doors_interval = float(os.environ.get("DOORS_INTERVAL", "5.0"))
    event_size = int(os.environ.get("A22_EVENT_SIZE", "10"))

    controllers = load_controllers()
    if not controllers:
        print("[bridge] No enabled controllers found in A22_CONTROLLERS_JSON")
        return

    mqtt_client = build_mqtt_client(prefix)
    stop_event = threading.Event()
    threads: List[threading.Thread] = []

    for ctrl in controllers:
        thread = threading.Thread(
            target=controller_worker,
            args=(ctrl, mqtt_client, prefix, a22_interval, doors_interval, event_size, stop_event),
            name=f"worker-{ctrl['id']}",
            daemon=True,
        )
        thread.start()
        threads.append(thread)

    try:
        while True:
            time.sleep(1.0)
    except KeyboardInterrupt:
        print("[bridge] Shutting down...")
        stop_event.set()
        for thread in threads:
            thread.join(timeout=5.0)
        mqtt_client.loop_stop()
        mqtt_client.disconnect()


if __name__ == "__main__":
    main()
