#!/usr/bin/with-contenv bashio
set -e

# Export global MQTT and polling settings from Home Assistant app options
export MQTT_HOST
MQTT_HOST=$(bashio::config 'mqtt_host')
export MQTT_PORT
MQTT_PORT=$(bashio::config 'mqtt_port')
export MQTT_USER
MQTT_USER=$(bashio::config 'mqtt_user')
export MQTT_PASSWORD
MQTT_PASSWORD=$(bashio::config 'mqtt_password')
export MQTT_BASE_PREFIX
MQTT_BASE_PREFIX=$(bashio::config 'mqtt_base_prefix')
export A22_INTERVAL
A22_INTERVAL=$(bashio::config 'a22_interval')
export DOORS_INTERVAL
DOORS_INTERVAL=$(bashio::config 'doors_interval')
export A22_EVENT_SIZE
A22_EVENT_SIZE=$(bashio::config 'event_size')

# Serialize controller list as compact JSON for multi-thread Python execution
export A22_CONTROLLERS_JSON
A22_CONTROLLERS_JSON=$(jq -c '.controllers // []' /data/options.json)

exec python3 -u /app/a22_bridge.py
