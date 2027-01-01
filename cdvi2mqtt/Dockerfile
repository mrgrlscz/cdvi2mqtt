ARG BUILD_FROM=alpine:3.20
FROM ${BUILD_FROM}

# Install Python runtime, MQTT client, HTTP client, and JSON helper
RUN apk add --no-cache python3 py3-paho-mqtt py3-requests jq

WORKDIR /app
COPY a22_bridge.py run.sh /app/
RUN chmod +x /app/run.sh

CMD [ "/app/run.sh" ]
