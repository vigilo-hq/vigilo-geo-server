import argparse
import asyncio
import base64
from contextlib import asynccontextmanager
import json
from typing import Any, Dict, Optional

from fastapi import FastAPI, Query, WebSocket, WebSocketDisconnect, Response, Request
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import JSONResponse, StreamingResponse
import uvicorn

from config import (
    CORS_ORIGINS,
    EDGE_API_KEYS,
    GEO_HYSTERESIS_METERS,
    HOST,
    MEDIAMTX_HLS_BASE_URL,
    MEDIAMTX_WEBRTC_BASE_URL,
    PORT,
    REAPER_INTERVAL_SECONDS,
    REDIS_URL,
    STREAM_IDLE_TIMEOUT_SECONDS,
)
from connection_manager import EdgeConnectionManager
from geo_store import GeoRegistryStore
from reaper import idle_stream_reaper_loop


def create_app(
    *,
    redis_url: str = REDIS_URL,
    hysteresis_meters: float = GEO_HYSTERESIS_METERS,
    idle_timeout_seconds: float = STREAM_IDLE_TIMEOUT_SECONDS,
    reaper_interval_seconds: float = REAPER_INTERVAL_SECONDS,
) -> FastAPI:
    store = GeoRegistryStore(redis_url=redis_url, hysteresis_meters=hysteresis_meters)
    conn_manager = EdgeConnectionManager()
    reaper_stop_event = asyncio.Event()

    @asynccontextmanager
    async def lifespan(app_instance: FastAPI):
        await store.init()
        reaper_stop_event.clear()
        reaper_task = asyncio.create_task(
            idle_stream_reaper_loop(
                store=store,
                conn_manager=conn_manager,
                stop_event=reaper_stop_event,
                idle_timeout_seconds=idle_timeout_seconds,
                interval_seconds=reaper_interval_seconds,
            ),
            name="idle-stream-reaper",
        )
        yield
        reaper_stop_event.set()
        reaper_task.cancel()
        try:
            await reaper_task
        except asyncio.CancelledError:
            pass
        await store.close()

    app_instance = FastAPI(
        title="Vigilo Cloud Geo Server",
        description="Geospatial camera registry, passenger GPS matching, and MediaMTX stream relay coordinator.",
        version="1.0.0",
        lifespan=lifespan,
    )

    app_instance.state.store = store
    app_instance.state.conn_manager = conn_manager

    app_instance.add_middleware(
        CORSMiddleware,
        allow_origins=CORS_ORIGINS or ["*"],
        allow_credentials=True,
        allow_methods=["*"],
        allow_headers=["*"],
    )

    def _extract_bearer_token(websocket: WebSocket) -> Optional[str]:
        auth_header = websocket.headers.get("authorization", "")
        if auth_header.lower().startswith("bearer "):
            return auth_header[7:].strip()
        token_param = websocket.query_params.get("token")
        return token_param.strip() if token_param else None

    def _build_playback_urls(edge_node_id: str, cam_id: str) -> Dict[str, str]:
        stream_path = f"{edge_node_id}/{cam_id}"
        return {
            "stream_path": stream_path,
            "stream_url": f"/api/cameras/{cam_id}/stream",
            "mjpeg_url": f"/api/cameras/{cam_id}/stream",
            "webrtc_whep_url": f"{MEDIAMTX_WEBRTC_BASE_URL}/{stream_path}/whep",
            "webrtc_player_url": f"{MEDIAMTX_WEBRTC_BASE_URL}/{stream_path}",
            "hls_url": f"{MEDIAMTX_HLS_BASE_URL}/{stream_path}/index.m3u8",
        }

    @app_instance.api_route("/", methods=["GET", "HEAD"])
    async def root():
        """Root status and API sitemap for Vigilo Cloud Geo Server."""
        stats = await store.get_stats()
        nodes = await conn_manager.connected_nodes()
        return {
            "service": "Vigilo Cloud Geo Server",
            "version": "1.0.0",
            "status": "OPERATIONAL",
            "connected_edge_nodes": len(nodes),
            "edge_nodes": nodes,
            "endpoints": {
                "health": "/health",
                "cameras": "/api/cameras",
                "nearest_camera": "/api/nearest-camera?lat={lat}&lon={lon}",
                "swagger_docs": "/docs",
                "redoc": "/redoc",
                "edge_websocket": "/ws/edge",
            },
            **stats,
        }

    @app_instance.get("/favicon.ico", include_in_schema=False)
    async def favicon():
        return Response(status_code=204)

    @app_instance.api_route("/health", methods=["GET", "HEAD"])
    async def healthcheck():
        stats = await store.get_stats()
        nodes = await conn_manager.connected_nodes()
        return {
            "status": "healthy",
            "connected_edge_nodes": len(nodes),
            "edge_nodes": nodes,
            **stats,
        }

    @app_instance.get("/api/cameras")
    async def list_public_cameras():
        """Returns all currently active, public-approved cameras across connected stations."""
        cameras = await store.list_public_cameras()
        for cam in cameras:
            cam["playback"] = _build_playback_urls(cam["edge_node_id"], cam["cam_id"])
        return {"count": len(cameras), "cameras": cameras}

    @app_instance.get("/api/nearest-camera")
    async def get_nearest_camera(
        lat: float = Query(..., ge=-90.0, le=90.0, description="Passenger WGS84 latitude"),
        lon: float = Query(..., ge=-180.0, le=180.0, description="Passenger WGS84 longitude"),
        current_cam_id: Optional[str] = Query(None, description="Currently viewed camera ID for 15m hysteresis"),
        radius_m: Optional[float] = Query(None, gt=0.0, description="Optional max search radius in meters"),
    ):
        """
        Matches incoming passenger GPS coordinates to the nearest active public camera
        (with 15m geo-hysteresis), triggers outbound Edge-to-MediaMTX streaming if idle,
        and returns live crowd telemetry + WebRTC/LL-HLS playback URLs.
        """
        match = await store.find_nearest_camera(
            lat=lat,
            lon=lon,
            current_cam_id=current_cam_id,
            max_radius_m=radius_m,
        )
        if match is None:
            return JSONResponse(
                status_code=404,
                content={
                    "matched": False,
                    "detail": "No active public cameras available near your coordinates",
                },
            )

        cam = match.camera
        should_emit_start = await store.mark_stream_requested(cam.edge_node_id, cam.cam_id)
        if should_emit_start:
            await conn_manager.send_command(cam.edge_node_id, "start_stream", cam.cam_id)

        playback = _build_playback_urls(cam.edge_node_id, cam.cam_id)
        return {
            "matched": True,
            "distance_meters": match.distance_meters,
            "hysteresis_retained": match.hysteresis_retained,
            "cam_id": cam.cam_id,
            "edge_node_id": cam.edge_node_id,
            "station_name": cam.station_name,
            "name": cam.name,
            "zone": cam.zone,
            "lat": cam.lat,
            "lon": cam.lon,
            "is_public": cam.is_public,
            "active": cam.active,
            "is_streaming_to_cloud": cam.is_streaming_to_cloud,
            "status": cam.status,
            "is_crowd": cam.is_crowd,
            "crowd_probability": cam.crowd_probability,
            "person_count": cam.person_count,
            "people_per_megapixel": cam.people_per_megapixel,
            "dense_clusters_count": cam.dense_clusters_count,
            "gatherings_count": cam.gatherings_count,
            "updated_at": cam.updated_at,
            **playback,
            "playback": playback,
        }

    @app_instance.post("/api/cameras/{cam_id}/heartbeat")
    async def passenger_heartbeat(cam_id: str):
        """Refreshes the 30s idle stream reaper heartbeat for an actively watched camera."""
        rec = await store.touch_heartbeat(cam_id)
        if rec is None:
            return JSONResponse(
                status_code=404,
                content={"status": "not_found", "detail": f"Active public camera {cam_id} not found"},
            )
        return {"status": "ok", "cam_id": rec.cam_id, "edge_node_id": rec.edge_node_id}

    @app_instance.get("/api/cameras/{cam_id}/stream")
    async def get_camera_stream(cam_id: str, request: Request):
        """
        Relays live annotated MJPEG frames pushed from on-premise Edge Server
        over the reverse WebSocket tunnel. Zero inbound port opening or tunnels required.
        """
        rec = await store.find_camera_by_id(cam_id)
        if rec is not None:
            should_emit_start = await store.mark_stream_requested(rec.edge_node_id, rec.cam_id)
            if should_emit_start:
                await conn_manager.send_command(rec.edge_node_id, "start_stream", rec.cam_id)

        async def frame_generator():
            try:
                while True:
                    if await request.is_disconnected():
                        break
                    frame_bytes = await store.get_camera_frame(cam_id)
                    if frame_bytes is None:
                        await asyncio.sleep(0.06)
                        continue
                    yield (
                        b"--frame\r\n"
                        b"Content-Type: image/jpeg\r\n\r\n" + frame_bytes + b"\r\n"
                    )
                    await asyncio.sleep(0.04)
            except (asyncio.CancelledError, GeneratorExit):
                pass

        return StreamingResponse(
            frame_generator(),
            media_type="multipart/x-mixed-replace; boundary=frame",
        )

    @app_instance.websocket("/ws/edge")
    async def edge_websocket_endpoint(websocket: WebSocket):
        """
        Reverse-outbound WebSocket endpoint for on-premise Vigilo Edge Servers.
        Authenticates Bearer token, ingests camera registrations & 1Hz telemetry,
        and issues `start_stream` / `stop_stream` commands.
        """
        token = _extract_bearer_token(websocket)
        if not token or token not in EDGE_API_KEYS:
            await websocket.close(code=4001, reason="Unauthorized Edge API Key")
            return

        await websocket.accept()
        edge_node_id: Optional[str] = websocket.headers.get("x-edge-node-id")

        try:
            while True:
                raw_msg = await websocket.receive_text()
                try:
                    msg: Dict[str, Any] = json.loads(raw_msg)
                except json.JSONDecodeError:
                    continue

                msg_type = msg.get("type")
                msg_node_id = str(msg.get("edge_node_id") or edge_node_id or "").strip()
                if msg_node_id and msg_node_id != edge_node_id:
                    edge_node_id = msg_node_id
                    await conn_manager.connect(edge_node_id, websocket)

                if not edge_node_id:
                    continue

                if msg_type == "register_node":
                    station_name = str(msg.get("station_name") or "")
                    cameras = msg.get("cameras") or []
                    await store.register_node(edge_node_id, station_name, cameras)
                    await websocket.send_json(
                        {"type": "ack", "event": "register_node", "edge_node_id": edge_node_id}
                    )

                elif msg_type == "telemetry_batch":
                    cameras = msg.get("cameras") or []
                    to_stop = await store.update_telemetry_batch(edge_node_id, cameras)
                    for rec in to_stop:
                        await conn_manager.send_command(edge_node_id, "stop_stream", rec.cam_id)

                elif msg_type == "camera_updated":
                    camera = msg.get("camera") or {}
                    rec, needs_stop = await store.upsert_camera(edge_node_id, camera)
                    if rec is not None and needs_stop:
                        await conn_manager.send_command(edge_node_id, "stop_stream", rec.cam_id)

                elif msg_type == "camera_removed":
                    cam_id = str(msg.get("cam_id") or "").strip()
                    if cam_id:
                        await store.remove_camera(edge_node_id, cam_id)

                elif msg_type == "video_frame":
                    cam_id = str(msg.get("cam_id") or "").strip()
                    frame_b64 = msg.get("frame_base64")
                    if cam_id and frame_b64:
                        try:
                            frame_data = base64.b64decode(frame_b64)
                            await store.set_camera_frame(cam_id, frame_data)
                        except Exception:
                            pass

        except WebSocketDisconnect:
            pass
        except Exception as exc:
            print(f"[WS /ws/edge] Session error for {edge_node_id}: {exc}")
        finally:
            if edge_node_id:
                await conn_manager.disconnect(edge_node_id, websocket)
                await store.mark_node_offline(edge_node_id)

    return app_instance


app = create_app()


def parse_args():
    parser = argparse.ArgumentParser(description="Vigilo Cloud Geo Server")
    parser.add_argument("--host", default=HOST, help="Host interface to bind")
    parser.add_argument("--port", type=int, default=PORT, help="Port to listen on")
    return parser.parse_args()


if __name__ == "__main__":
    args = parse_args()
    uvicorn.run("main:app", host=args.host, port=args.port, log_level="info")
