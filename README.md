<div align="center">

# Vigilo Cloud Geo Server

### Geospatial Camera Registry and Proximity Stream Coordinator

[![FastAPI](https://img.shields.io/badge/FastAPI-0.115+-009688?style=flat-square&logo=fastapi&logoColor=white)](https://fastapi.tiangolo.com)
[![Redis](https://img.shields.io/badge/Redis-Geospatial%20Store-DC382D?style=flat-square&logo=redis&logoColor=white)](https://redis.io)
[![WebSockets](https://img.shields.io/badge/WebSockets-Reverse%20Tunnel-010101?style=flat-square)](https://websockets.readthedocs.io)
[![MediaMTX](https://img.shields.io/badge/MediaMTX-Stream%20Relay-384252?style=flat-square)](https://github.com/bluenviron/mediamtx)

<br/>

<p align="center">
<b>vigilo-geo-server</b> is the central cloud coordinator bridging on-premises Edge nodes with client web and mobile applications. It maintains a real-time geospatial index of all active cameras, matches passenger GPS coordinates to the closest camera within a strict 500-meter geofence, and manages on-demand live video distribution via short-lived HMAC stream tokens.
</p>

<br/>

### Key Capabilities

Proximity Geofencing: Restricts camera access strictly to users within 500 meters.<br/>
Reverse WebSocket Ingestion: Authenticates edge nodes and coordinates video relays.<br/>
Nearest-Camera Auto-Routing: Matches WGS84 coordinates with 15m hysteresis buffer.<br/>
Token-Gated Playback: Issues short-lived HMAC tokens to prevent unauthorized viewing.<br/>
Automated Stream Reaper: Terminates idle video streams when no heartbeats are received.

<br/>

### Quick Start

```bash
# Install dependencies
pip install -r requirements.txt

# Start geo server
uvicorn main:app --host 0.0.0.0 --port 8001
```

<br/>

Part of the **[Vigilo](https://github.com/vigilo-hq)** ecosystem.

</div>
