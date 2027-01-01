#!/usr/bin/env python3
"""Multi-controller MQTT bridge for CDVI Atrium A22 / A22K."""

import json
import os
import threading
import time
from typing import Any, Dict, List

import paho.mqtt.client as mqtt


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


def controller_worker(
    controller: Dict[str, Any],
    mqtt_client: mqtt.Client,
    prefix: str,
    a22_interval: float,
    doors_interval: float,
    event_size: int,
    stop_event: threading.Event,
) -> None:
    """Poll a single CDVI A22 controller and publish state/events to MQTT."""
    ctrl_id = controller["id"]
    host = controller["host"]
    base_topic = f"{prefix}/{ctrl_id}"
    last_doors_poll = 0.0

    print(f"[{ctrl_id}] Starting worker for {host} (event_size={event_size})")
    mqtt_client.publish(f"{base_topic}/status", payload="online", qos=1, retain=True)

    while not stop_event.is_set():
        now = time.monotonic()

        # TODO: Replace with real CDVI A22 status/event polling requests
        mqtt_client.publish(
            f"{base_topic}/heartbeat",
            payload=json.dumps({"id": ctrl_id, "host": host, "ts": int(time.time())}),
            qos=0,
            retain=False,
        )

        if now - last_doors_poll >= doors_interval:
            # TODO: Replace with real CDVI A22 doors state polling request
            last_doors_poll = now

        stop_event.wait(a22_interval)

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
