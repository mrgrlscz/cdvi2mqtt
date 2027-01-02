#!/usr/bin/env python3
"""Multi-controller MQTT bridge for CDVI Atrium A22 / A22K (XML/RC4 protocol)."""

import hashlib
import json
import os
import re
import signal
import threading
import time
import xml.etree.ElementTree as ET
from typing import Any

import paho.mqtt.client as mqtt
import requests

EVENT_LABELS: dict[str, str] = {
    "0": "Door Unlocked",           # Unlocked (indefinitely)
    "1": "Door Locked",             # Locked (normal state)
    "4": "Pre-Alarm",               # Opened too long after access granted
    "5": "In Alarm",                # Opened too long after access granted
    "6": "Door Forced",             # Contact Forced
    "8": "Access Granted",          # Card known and accepted
    "9": "Access Denied",           # Card unknown or rejected
    "10": "In Alarm Restore",       # Closed after alarm
    "11": "Door Restore",           # Contact Restored
    "12": "Door Enabled",           # Card access allowed
    "13": "Door Disabled",          # Do not allow card access
    "17": "Unlocked For Access",    # Unlocked (for delay)
    "18": "Locked After Access",    # Locked (after delay)
    "250": "Added",                 # Card,user or access level Added
    "251": "Configuration",         # Configuration Changed
    "252": "Deleted",               # Card,user or access level Deleted
}


def env_first(*names: str, default: str = "") -> str:
    for name in names:
        val = os.getenv(name)
        if val is not None and val.strip() != "":
            return val.strip()
    return default


def env_float(name: str, default: float) -> float:
    val = os.getenv(name)
    if val is None or not val.strip():
        return default
    return float(val.strip())


def env_int(name: str, default: int) -> int:
    val = os.getenv(name)
    if val is None or not val.strip():
        return default
    return int(val.strip())


def rc4(key: str | bytes, data: bytes) -> bytes:
    """Encrypt/decrypt payload using RC4."""
    k = key.encode("utf-8") if isinstance(key, str) else key
    if not k:
        return data
    s = list(range(256))
    j = 0
    klen = len(k)
    for i in range(256):
        j = (j + s[i] + k[i % klen]) % 256
        s[i], s[j] = s[j], s[i]
    i = j = 0
    out = bytearray()
    for byte in data:
        i = (i + 1) % 256
        j = (j + s[i]) % 256
        s[i], s[j] = s[j], s[i]
        out.append(byte ^ s[(s[i] + s[j]) % 256])
    return bytes(out)


def map_door_ha_state(lock_code: str) -> str:
    """Map Atrium lock status code to Home Assistant door state."""
    code = str(lock_code).strip()
    if code == "5":
        return "OPEN"
    if code == "4":
        return "UNLOCKED"
    return "LOCKED"


def _looks_like_badge(value: str, raw_card: str) -> bool:
    v = value.strip()
    if not v:
        return False
    if raw_card and v == raw_card:
        return True
    if v.startswith("[") and v.endswith("]"):
        return True
    return False


def _normalize_door_key(value: str) -> str:
    return re.sub(r"[^A-Z0-9:_-]+", "", value.strip().upper().replace("%3A", ":"))


class Atrium:
    """Client for a single CDVI Atrium A22/A22K controller over XML/RC4."""

    def __init__(
        self,
        host: str,
        user: str,
        password: str,
        timeout: float,
        default_event_size: int,
        door_names: dict[str, str] | None = None,
        door_suffix_map: dict[str, str] | None = None,
    ) -> None:
        self.base_url = f"http://{host.rstrip('/')}/"
        self.user = user
        self.password = password
        self.timeout = timeout
        self.default_event_size = default_event_size
        self.door_names = {
            "1": (door_names or {}).get("1", "").strip(),
            "2": (door_names or {}).get("2", "").strip(),
        }
        self.door_suffix_map = {
            "1": str((door_suffix_map or {}).get("1", "0")).strip(),
            "2": str((door_suffix_map or {}).get("2", "1")).strip(),
        }
        self.http = requests.Session()
        self.key: str = "0123456789ABCDEF"
        self.logged_in: bool = False
        self.io_lock = threading.Lock()
        self.last_obj_sn: str = "AA009913"
        self.last_card_by_user: dict[str, str] = {}

        # Mapping technique (jamais dépendant du nom affiché) : clé normalisée -> "1" ou "2"
        self.door_id_map: dict[str, str] = {}
        self.obj_id_to_door: dict[str, str] = {}
        self._seed_default_door_id_map()

    def _seed_default_door_id_map(self) -> None:
        sn = _normalize_door_key(self.last_obj_sn)
        for door_num, suffix in self.door_suffix_map.items():
            s = suffix.strip()
            if not s:
                continue
            self.door_id_map[_normalize_door_key(s)] = door_num
            if sn:
                self.door_id_map[f"{sn}:{_normalize_door_key(s)}"] = door_num

    def register_doors_from_xml(self, doors: list[dict[str, str]]) -> None:
        """Build door_id_map from doors.xml attributes/order without relying on labels."""
        suffix_to_door = {
            _normalize_door_key(v): k for k, v in self.door_suffix_map.items() if v.strip()
        }
        for idx, door in enumerate(doors):
            door_num = str(idx + 1) if idx in (0, 1) else None
            raw_id = str(door.get("id") or door.get("doors_id") or "").strip()
            norm_id = _normalize_door_key(raw_id)

            if norm_id and norm_id in suffix_to_door:
                door_num = suffix_to_door[norm_id]
            elif ":" in norm_id:
                tail = norm_id.rsplit(":", 1)[-1]
                if tail in suffix_to_door:
                    door_num = suffix_to_door[tail]

            if not door_num:
                continue

            if norm_id:
                self.door_id_map[norm_id] = door_num
                if ":" in norm_id:
                    self.door_id_map[norm_id.rsplit(":", 1)[-1]] = door_num
                else:
                    sn = _normalize_door_key(self.last_obj_sn)
                    if sn:
                        self.door_id_map[f"{sn}:{norm_id}"] = door_num

            for attr in ("obj_id", "sn", "serial"):
                val = _normalize_door_key(str(door.get(attr) or ""))
                if val:
                    self.door_id_map[val] = door_num

    def _resolve_door_num(self, event: dict[str, str], raw_door: str, obj_label: str) -> str | None:
        self._seed_default_door_id_map()

        candidates: list[str] = []
        for key in ("doors_id", "door_id", "door", "obj_id", "snd_obj_id", "ext_obj_id_1"):
            val = str(event.get(key) or "").strip()
            if val:
                candidates.append(val)

        obj_sn = str(event.get("obj_sn") or "").strip()
        if obj_sn:
            self.last_obj_sn = obj_sn
            norm_sn = _normalize_door_key(obj_sn)
            for cand in list(candidates):
                norm_cand = _normalize_door_key(cand)
                if norm_cand in ("0", "1"):
                    candidates.append(f"{norm_sn}:{norm_cand}")

        for cand in candidates:
            norm = _normalize_door_key(cand)
            if norm in self.door_id_map:
                return self.door_id_map[norm]
            if ":" in norm:
                tail = norm.rsplit(":", 1)[-1]
                if tail in self.door_id_map:
                    return self.door_id_map[tail]

        obj_type = str(event.get("obj_type") or "").strip()
        obj_id = _normalize_door_key(str(event.get("obj_id") or ""))
        if obj_type == "4" and obj_id and obj_id in self.obj_id_to_door:
            return self.obj_id_to_door[obj_id]

        # Repli legacy uniquement si aucun ID technique n'a permis de trancher
        combined = f"{raw_door} {obj_label}"
        if "Door 01" in combined:
            return "1"
        if "Door 02" in combined:
            return "2"
        return None

    def _resolve_door_name(self, door_num: str | None, raw_door: str, obj_label: str) -> str | None:
        if door_num and self.door_names.get(door_num):
            return self.door_names[door_num]
        return raw_door or obj_label or None

    def extract_parts(self, event: dict[str, str]) -> dict[str, Any]:
        """Normalize an Atrium EVENT attribute dictionary."""
        evt_code = str(event.get("obj_evt", "")).strip()
        evt_display = evt_code.zfill(2) if evt_code.isdigit() else (evt_code or "?")
        label = EVENT_LABELS[evt_code] if evt_code in EVENT_LABELS else "UNKNOWN EVENT"

        obj_label = (event.get("obj_label") or "").strip()
        snd_obj_label = (event.get("snd_obj_label") or "").strip()
        snd_obj_type = str(event.get("snd_obj_type", "")).strip()
        ext_obj_lbl_1 = (event.get("ext_obj_lbl_1") or "").strip()

        raw_door = ext_obj_lbl_1 or (obj_label if str(event.get("obj_type", "")).strip() == "4" else "")
        door_num = self._resolve_door_num(event, raw_door, obj_label)

        obj_type = str(event.get("obj_type") or "").strip()
        obj_id = _normalize_door_key(str(event.get("obj_id") or ""))
        if obj_type == "4" and obj_id and door_num:
            self.obj_id_to_door[obj_id] = door_num

        door_name = self._resolve_door_name(door_num, raw_door, obj_label)

        raw_card = (event.get("ext_card") or event.get("card") or event.get("card_no") or "").strip()
        raw_user = (
            snd_obj_label
            if snd_obj_type == "11"
            else (event.get("user") or event.get("user_label") or "").strip()
        )
        if evt_code == "9" or _looks_like_badge(raw_user, raw_card):
            user = ""
        else:
            user = raw_user

        source = (event.get("source") or snd_obj_label or "").strip()
        obj_sn = (event.get("obj_sn") or "").strip() or None

        if raw_card and user:
            self.last_card_by_user[user] = raw_card
            card = raw_card
        elif evt_code in ("13", "17") and user:
            card = self.last_card_by_user.get(user)
        else:
            card = raw_card or None

        parts: list[str] = []
        if door_name:
            parts.append(door_name)
        parts.append(label)
        if user:
            parts.append(f"by {user}")
        parts.append(evt_display)

        return {
            "status": label,
            "summary": " | ".join(parts),
            "obj_evt": int(evt_code) if evt_code.isdigit() else evt_code,
            "obj_label": obj_label or None,
            "door_name": door_name,
            "source": source or None,
            "door": door_num,
            "door_raw": raw_door or None,
            "user": user or None,
            "card": card,
            "obj_sn": obj_sn,
        }

    def request(
        self,
        method: str,
        page: str,
        params: dict[str, Any] | None = None,
        data: Any = None,
        headers: dict[str, str] | None = None,
    ) -> ET.Element:
        query = dict(params or {})
        query["_"] = int(time.time() * 1000)
        query["sid"] = self.key
        url = self.base_url + page.lstrip("/")
        resp = self.http.request(
            method,
            url,
            params=query,
            data=data,
            headers=headers,
            timeout=self.timeout,
        )
        resp.raise_for_status()
        text = resp.content.decode("utf-8", "replace")

        found = re.search(r"post_enc=([0-9A-Fa-f]*)&post_chk=([0-9A-Fa-f]+)", text)
        if found:
            raw = rc4(self.key, bytes.fromhex(found[1]))
            if sum(raw) & 0xFFFF != int(found[2], 16):
                raise RuntimeError("Invalid RC4 checksum")
            text = raw.decode("utf-8", "replace")
        return ET.fromstring(text.strip())

    def login(self) -> None:
        if not self.password:
            raise RuntimeError("Missing A22K password for controller")
        with self.io_lock:
            self.logged_in = False
            self.key = "0123456789ABCDEF"
            key = self.request("GET", "login.xml").findtext(".//KEY")
            if not key:
                raise RuntimeError("No KEY received from login.xml")
            self.key = key.strip()
            answer = self.request(
                "POST",
                "login.xml",
                data={
                    "login_user": rc4(self.key, self.user.encode()).hex().upper(),
                    "login_pass": hashlib.md5((self.key + self.password).encode()).hexdigest().upper(),
                },
            )
            if answer.find(".//REDIRECT") is None:
                raise RuntimeError("Login rejected: " + ET.tostring(answer, encoding="unicode"))
            new_key = (answer.findtext(".//KEY") or "").strip()
            if not new_key or new_key == "0123456789ABCDEF":
                raise RuntimeError("Invalid session KEY after login.xml")
            self.key = new_key
            self.logged_in = True

    def events(self, event_size: int | None = None) -> list[dict[str, str]]:
        size = event_size or self.default_event_size
        with self.io_lock:
            root = self.request(
                "GET",
                "events.xml",
                params={
                    "event_size": size,
                    "event_page_nb": 1,
                    "event_obj_type": "",
                    "event_obj_id": "",
                    "event_serial": 0,
                    "event_last_ts": -1,
                    "event_last_ser": -1,
                    "event_last_evt": -1,
                    "event_serial_start": 0,
                    "event_serial_end": "FFFFFFFF",
                },
            )
        items = [dict(e.attrib) for e in root.iter("EVENT")]
        for ev in reversed(items):
            sn = (ev.get("obj_sn") or "").strip()
            if sn:
                self.last_obj_sn = sn
                break
        return items

    def doors_state(self) -> list[dict[str, str]]:
        with self.io_lock:
            root = self.request("GET", "doors.xml", params={"page": 1, "per_page": 20})
        doors = [dict(d.attrib) for d in root.iter("DOOR")]
        self.register_doors_from_xml(doors)
        return doors

    def door_command(self, doors_id: str, doors_cmd: str = "unlock_T") -> ET.Element:
        payload = f"doors_cmd={doors_cmd}&doors_id={doors_id}".encode("utf-8")
        enc_hex = rc4(self.key, payload).hex().upper()
        chk_hex = f"{sum(payload) & 0xFFFF:04X}"
        with self.io_lock:
            return self.request(
                "POST",
                "doors.xml",
                data={"post_enc": enc_hex, "post_chk": chk_hex},
            )

    def close(self) -> None:
        self.http.close()


class ControllerWorker:
    """Polling and MQTT worker for a single CDVI A22/A22K controller."""

    def __init__(
        self,
        config: dict[str, Any],
        mqtt_client: mqtt.Client,
        prefix: str,
        poll_interval: float,
        doors_poll_interval: float,
        event_size: int,
        timeout: float,
        stop_event: threading.Event,
    ) -> None:
        self.ctrl_id = str(config.get("id") or config.get("name") or config["host"]).strip()
        self.topic_ctrl_id = self.ctrl_id.lower()
        self.host = str(config["host"]).strip()
        clean_prefix = prefix.strip("/").lower()
        self.base_topic = f"{clean_prefix}/{self.topic_ctrl_id}".rstrip("/")
        self.poll_interval = float(config.get("interval") or poll_interval)
        self.doors_poll_interval = float(config.get("doors_poll_interval") or doors_poll_interval)
        self.event_size = int(config.get("event_size") or event_size)
        ctrl_timeout = float(config.get("timeout") or timeout)

        user = str(
            config.get("username")
            or config.get("user")
            or env_first("A22K_USER", "A22K_USERNAME", "USER", default="admin")
        ).strip()
        password = str(
            config.get("password")
            or config.get("pass")
            or env_first("A22K_PASS", "A22K_PASSWORD", "PASSWORD", default="")
        ).strip()

        self.door_suffix_map = {
            "1": str(config.get("door_1_suffix") or env_first("A22K_DOOR_1_SUFFIX", default="0")),
            "2": str(config.get("door_2_suffix") or env_first("A22K_DOOR_2_SUFFIX", default="1")),
        }
        self.door_names = {
            "1": str(config.get("door_1_name") or "").strip(),
            "2": str(config.get("door_2_name") or "").strip(),
        }

        self.atrium = Atrium(
            host=self.host,
            user=user,
            password=password,
            timeout=ctrl_timeout,
            default_event_size=self.event_size,
            door_names=self.door_names,
            door_suffix_map=self.door_suffix_map,
        )
        self.mqtt = mqtt_client
        self.stop_event = stop_event
        self.poll_wakeup = threading.Event()
        self.last_nb: int | None = None
        self.last_doors_poll: float = 0.0
        self.last_door_states: dict[str, str] = {}
        self.recent_event_sigs: set[tuple[Any, ...]] = set()
        self.recent_event_order: list[tuple[Any, ...]] = []
        self.low_nb_streak: int = 0

    @property
    def cmd_topic(self) -> str:
        return f"{self.base_topic}/cmd"

    @property
    def availability_topic(self) -> str:
        return f"{self.base_topic}/availability"

    def reset_door_sync_cache(self) -> None:
        self.last_door_states.clear()
        self.last_doors_poll = 0.0

    def handle_command(self, payload_bytes: bytes) -> None:
        raw = payload_bytes.decode("utf-8", errors="replace").strip()
        if not raw:
            return
        try:
            payload = json.loads(raw)
        except Exception as exc:
            print(f"[{self.ctrl_id}] [CMD] Invalid JSON payload ({raw!r}): {exc}", flush=True)
            return

        cmd = str(payload.get("cmd") or payload.get("action") or "unlock_T").strip()
        sn = str(payload.get("sn") or self.atrium.last_obj_sn or "AA009913").strip()
        override_id = str(payload.get("doors_id") or "").strip()

        if override_id:
            doors_id = override_id
        else:
            door = str(payload.get("door", "")).strip()
            if door not in self.door_suffix_map:
                print(f"[{self.ctrl_id}] [CMD] Invalid door number: {door!r}", flush=True)
                return
            suffix = self.door_suffix_map[door]
            doors_id = f"{sn}%3A{suffix}"

        try:
            try:
                res = self.atrium.door_command(doors_id=doors_id, doors_cmd=cmd)
            except Exception:
                self.atrium.login()
                res = self.atrium.door_command(doors_id=doors_id, doors_cmd=cmd)
            print(
                f"[{self.ctrl_id}] [CMD] Sent {cmd} on {doors_id} -> {ET.tostring(res, encoding='unicode')}",
                flush=True,
            )
            self.last_doors_poll = 0.0
            self.poll_wakeup.set()
        except Exception as exc:
            print(f"[{self.ctrl_id}] [CMD] Command error {cmd} on {doors_id}: {exc}", flush=True)

    def _publish_event(self, ev: dict[str, str]) -> None:
        nb_raw = ev.get("nb") or ev.get("serial") or ""
        try:
            nb = int(nb_raw)
        except ValueError:
            nb = None

        evt_code = str(ev.get("obj_evt") or "").strip()
        event_time = (ev.get("time") or ev.get("event_time") or "").strip()
        obj_id = str(ev.get("obj_id") or "").strip()
        sig = (nb, evt_code, event_time, obj_id)

        if sig in self.recent_event_sigs:
            return

        if nb is not None and self.last_nb is not None:
            if nb <= self.last_nb:
                # Vrai reset usine uniquement si le compteur repart très bas (<= 5)
                # et reste bas sur 5 cycles consécutifs
                if nb <= 5 and self.last_nb > 50:
                    self.low_nb_streak += 1
                    if self.low_nb_streak < 5:
                        return
                    print(
                        f"[{self.ctrl_id}] Confirmed factory reset ({self.last_nb} -> {nb}).",
                        flush=True,
                    )
                    self.recent_event_sigs.clear()
                    self.recent_event_order.clear()
                    self.last_nb = None
                    self.low_nb_streak = 0
                else:
                    return
            else:
                self.low_nb_streak = 0

        parts = self.atrium.extract_parts(ev)
        now_ts = int(time.time())
        if not event_time:
            event_time = time.strftime("%Y-%m-%d %H:%M:%S")

        state_payload = {
            **parts,
            "nb": nb,
            "event_time": event_time,
            "timestamp": now_ts,
            "raw": None,
        }
        self.mqtt.publish(
            f"{self.base_topic}/state",
            payload=json.dumps(state_payload, ensure_ascii=False),
            qos=0,
            retain=False,
        )

        self.recent_event_sigs.add(sig)
        self.recent_event_order.append(sig)
        if len(self.recent_event_order) > 1000:
            oldest = self.recent_event_order.pop(0)
            self.recent_event_sigs.discard(oldest)

        if nb is not None:
            self.last_nb = nb if self.last_nb is None else max(self.last_nb, nb)

    def _sync_doors_state(self, force: bool = False) -> None:
        now = time.monotonic()
        if not force and (now - self.last_doors_poll) < self.doors_poll_interval:
            return
        self.last_doors_poll = now
        doors = self.atrium.doors_state()
        suffix_to_door = {v: k for k, v in self.door_suffix_map.items()}
        for door in doors:
            door_id = str(door.get("id", "")).strip()
            door_num = suffix_to_door.get(door_id)
            if not door_num:
                continue
            ha_state = map_door_ha_state(door.get("lock", ""))
            if force or self.last_door_states.get(door_num) != ha_state:
                self.mqtt.publish(
                    f"{self.base_topic}/door/{door_num}/state",
                    payload=ha_state,
                    qos=1,
                    retain=True,
                )
                self.last_door_states[door_num] = ha_state

    def run(self) -> None:
        print(f"[{self.ctrl_id}] Starting worker for {self.host} (event_size={self.event_size})", flush=True)
        error_streak = 0
        availability_published = False
        try:
            while not self.stop_event.is_set():
                try:
                    if not self.atrium.logged_in:
                        self.atrium.login()
                        self._sync_doors_state(force=True)
                    evs = self.atrium.events(event_size=self.event_size)
                    evs_sorted = sorted(evs, key=lambda e: int(e.get("nb") or e.get("serial") or 0))
                    for ev in evs_sorted:
                        self._publish_event(ev)
                    self._sync_doors_state()

                    if not availability_published or error_streak > 0:
                        info = self.mqtt.publish(self.availability_topic, payload="online", qos=1, retain=True)
                        print(f"[{self.ctrl_id}] Published {self.availability_topic}=online (rc={info.rc})", flush=True)
                        availability_published = True
                    if error_streak > 0:
                        print(f"[{self.ctrl_id}] Connection restored, resuming normal polling.", flush=True)
                        error_streak = 0
                except Exception as exc:
                    error_streak += 1
                    retry_delay = min(60.0, 2.0 * (2 ** min(error_streak - 1, 5)))
                    print(
                        f"[{self.ctrl_id}] Error ({error_streak}), retry in {retry_delay:.0f}s: {exc}",
                        flush=True,
                    )
                    self.atrium.logged_in = False
                    if error_streak >= 1:
                        self.mqtt.publish(self.availability_topic, payload="offline", qos=1, retain=True)
                        availability_published = False
                    self.stop_event.wait(retry_delay)
                    continue

                self.poll_wakeup.wait(timeout=self.poll_interval)
                self.poll_wakeup.clear()
        finally:
            self.mqtt.publish(self.availability_topic, payload="offline", qos=1, retain=True)
            self.atrium.close()
            print(f"[{self.ctrl_id}] Worker stopped", flush=True)


def load_controllers() -> list[dict[str, Any]]:
    """Load enabled controllers from A22_CONTROLLERS_JSON or single-host env fallback."""
    raw = os.environ.get("A22_CONTROLLERS_JSON", "").strip()
    if raw:
        controllers = json.loads(raw)
        return [c for c in controllers if isinstance(c, dict) and c.get("enabled", True)]

    host = env_first("A22K_HOST", default="")
    if host:
        return [{"id": "a22k_1", "host": host, "enabled": True}]
    return []


def main() -> None:
    prefix = env_first("MQTT_BASE_PREFIX", "MQTT_BASE_TOPIC", default="cdvi").rstrip("/").lower()
    mqtt_host = env_first("MQTT_HOST", default="127.0.0.1")
    mqtt_port = env_int("MQTT_PORT", 1883)
    mqtt_user = env_first("MQTT_USER", default="")
    mqtt_pass = env_first("MQTT_PASS", "MQTT_PASSWORD", default="")
    mqtt_client_id = env_first("MQTT_CLIENT_ID", default="cdvi2mqtt_bridge")

    poll_interval = env_float("A22_INTERVAL", env_float("A22K_INTERVAL", 0.2))
    doors_poll_interval = env_float("DOORS_INTERVAL", env_float("A22K_DOORS_POLL_INTERVAL", 10.0))
    event_size = env_int("A22_EVENT_SIZE", env_int("A22K_EVENT_SIZE", 5))
    timeout = env_float("A22_TIMEOUT", env_float("A22K_TIMEOUT", 10.0))

    controllers = load_controllers()
    if not controllers:
        print("[bridge] No enabled controllers found.", flush=True)
        return

    stop_event = threading.Event()
    workers_by_cmd_topic: dict[str, ControllerWorker] = {}
    workers_lock = threading.Lock()

    if hasattr(mqtt, "CallbackAPIVersion"):
        client = mqtt.Client(
            callback_api_version=mqtt.CallbackAPIVersion.VERSION2,
            client_id=mqtt_client_id,
        )
    else:
        client = mqtt.Client(client_id=mqtt_client_id)

    if mqtt_user:
        client.username_pw_set(mqtt_user, mqtt_pass)

    bridge_status_topic = f"{prefix}/bridge/availability"
    client.will_set(bridge_status_topic, payload="offline", qos=1, retain=True)

    def on_connect(
        mqtt_client: mqtt.Client,
        userdata: Any,
        flags: Any,
        rc: Any,
        properties: Any = None,
    ) -> None:
        mqtt_client.publish(bridge_status_topic, payload="online", qos=1, retain=True)
        with workers_lock:
            for worker in workers_by_cmd_topic.values():
                mqtt_client.subscribe(worker.cmd_topic, qos=1)
                mqtt_client.publish(worker.availability_topic, payload="online", qos=1, retain=True)
                worker.reset_door_sync_cache()
                worker.poll_wakeup.set()

    def on_message(mqtt_client: mqtt.Client, userdata: Any, msg: mqtt.MQTTMessage) -> None:
        with workers_lock:
            worker = workers_by_cmd_topic.get(msg.topic)
        if worker:
            worker.handle_command(msg.payload)

    client.on_connect = on_connect
    client.on_message = on_message

    threads: list[threading.Thread] = []
    for ctrl in controllers:
        worker = ControllerWorker(
            config=ctrl,
            mqtt_client=client,
            prefix=prefix,
            poll_interval=poll_interval,
            doors_poll_interval=doors_poll_interval,
            event_size=event_size,
            timeout=timeout,
            stop_event=stop_event,
        )
        with workers_lock:
            workers_by_cmd_topic[worker.cmd_topic] = worker
        thread = threading.Thread(
            target=worker.run,
            name=f"worker-{worker.ctrl_id}",
            daemon=True,
        )
        threads.append(thread)

    def _handle_stop(signum: int, frame: Any) -> None:
        stop_event.set()
        with workers_lock:
            for worker in workers_by_cmd_topic.values():
                worker.poll_wakeup.set()

    signal.signal(signal.SIGTERM, _handle_stop)
    signal.signal(signal.SIGINT, _handle_stop)

    client.connect(mqtt_host, mqtt_port, keepalive=30)
    client.loop_start()

    for thread in threads:
        thread.start()

    try:
        while not stop_event.is_set():
            stop_event.wait(1.0)
    finally:
        stop_event.set()
        for thread in threads:
            thread.join(timeout=5.0)
        client.publish(bridge_status_topic, payload="offline", qos=1, retain=True)
        client.loop_stop()
        client.disconnect()


if __name__ == "__main__":
    main()
