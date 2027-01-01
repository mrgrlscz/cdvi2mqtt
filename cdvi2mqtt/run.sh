#!/bin/sh
set -e

# Export global MQTT and polling settings from Home Assistant app options
export MQTT_HOST
MQTT_HOST=$(jq -r '.mqtt_host // "127.0.0.1"' /data/options.json)
export MQTT_PORT
MQTT_PORT=$(jq -r '.mqtt_port // 1883' /data/options.json)
export MQTT_USER
MQTT_USER=$(jq -r '.mqtt_user // ""' /data/options.json)
export MQTT_PASSWORD
MQTT_PASSWORD=$(jq -r '.mqtt_password // ""' /data/options.json)
export MQTT_BASE_PREFIX
MQTT_BASE_PREFIX=$(jq -r '.mqtt_base_prefix // "cdvi"' /data/options.json)
export A22_INTERVAL
A22_INTERVAL=$(jq -r '.a22_interval // 0.5' /data/options.json)
export DOORS_INTERVAL
DOORS_INTERVAL=$(jq -r '.doors_interval // 5.0' /data/options.json)
export A22_EVENT_SIZE
A22_EVENT_SIZE=$(jq -r '.event_size // 10' /data/options.json)

# Serialize controller list as compact JSON for multi-thread Python execution
export A22_CONTROLLERS_JSON
A22_CONTROLLERS_JSON=$(jq -c '.controllers // []' /data/options.json)

exec python3 -u /app/a22_bridge.py
