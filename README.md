# Vigilo Cloud Geo Server (`vigilo-geo-server`)

Cloud routing, geospatial camera registry, and stream relay coordinator bridging on-premise **Vigilo Edge Servers** (`vigilo-edge-api`) with the public **Next.js User Frontend** (`vigilo-user-interface`).

## Architecture

1. **Reverse Outbound WebSocket (`WS /ws/edge`)**:
   - On-premise Edge Servers inside station LANs initiate outbound `ws://` / `wss://` connections authenticated via `Authorization: Bearer <EDGE_API_KEY>`.
   - Pushes initial `register_node`, 1Hz `telemetry_batch`, and immediate `camera_updated` / `camera_removed` events.
   - Receives `{"action": "start_stream" | "stop_stream", "cam_id": "..."}` commands over the same socket.
2. **Geospatial Nearest-Camera API (`GET /api/nearest-camera`)**:
   - Filters strictly to `active == True` and `is_public == True` cameras.
   - Applies a **15-meter geo-hysteresis buffer** around `current_cam_id` to prevent rapid feed switching while walking.
   - Triggers `start_stream` on demand and returns live crowd surge status plus MediaMTX **WebRTC (WHEP)** and **LL-HLS** playback URLs.
3. **Idle Stream Reaper**:
   - Background loop checks passenger heartbeats every 5 seconds and issues `stop_stream` if a camera has no passenger queries/heartbeats for 30 seconds.

## Quick Start (Local Development)

```bash
python3 -m venv venv
source venv/bin/activate
pip install -r requirements.txt

python main.py --host 0.0.0.0 --port 8001
```

## Full Stack with MediaMTX & Redis (Docker Compose)

```bash
docker compose up -d --build
```

Services exposed:
- `8001`: Geo Server HTTP & `WS /ws/edge`
- `8554`: MediaMTX RTSP ingest (`{GEO_MEDIA_PUSH_URL}/{EDGE_NODE_ID}/{cam_id}`)
- `8888`: MediaMTX Low-Latency HLS playback
- `8889`: MediaMTX WebRTC / WHEP playback
- `6379`: Redis geospatial index (`GEOADD`)
