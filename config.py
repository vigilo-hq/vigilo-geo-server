import os
import secrets
from typing import Set


def _parse_api_keys() -> Set[str]:
    raw = os.getenv("EDGE_API_KEYS") or os.getenv("EDGE_API_KEY") or "vigilo-dev-edge-key"
    return {k.strip() for k in raw.split(",") if k.strip()}


HOST = os.getenv("HOST", "0.0.0.0")
PORT = int(os.getenv("PORT", "8001"))

EDGE_API_KEYS: Set[str] = _parse_api_keys()

# Optional Redis backend for GEOADD / geospatial state; falls back to in-memory store if empty/unavailable
REDIS_URL = os.getenv("REDIS_URL", "").strip()

# MediaMTX public playback base URLs returned to Next.js User Frontend
MEDIAMTX_WEBRTC_BASE_URL = os.getenv("MEDIAMTX_WEBRTC_BASE_URL", "http://localhost:8889").rstrip("/")
MEDIAMTX_HLS_BASE_URL = os.getenv("MEDIAMTX_HLS_BASE_URL", "http://localhost:8888").rstrip("/")
MEDIAMTX_RTSP_BASE_URL = os.getenv("MEDIAMTX_RTSP_BASE_URL", "rtsp://localhost:8554").rstrip("/")

# Geospatial matching & stream lifecycle tuning
GEO_HYSTERESIS_METERS = float(os.getenv("GEO_HYSTERESIS_METERS", "15.0"))
GEO_DEFAULT_RADIUS_METERS = float(os.getenv("GEO_DEFAULT_RADIUS_METERS", "500.0"))
GEO_MAX_RADIUS_METERS = float(os.getenv("GEO_MAX_RADIUS_METERS", "2000.0"))
STREAM_TOKEN_SECRET = os.getenv("STREAM_TOKEN_SECRET", "").strip() or secrets.token_urlsafe(32)
STREAM_TOKEN_TTL_SECONDS = int(os.getenv("STREAM_TOKEN_TTL_SECONDS", "120"))
STREAM_IDLE_TIMEOUT_SECONDS = float(os.getenv("STREAM_IDLE_TIMEOUT_SECONDS", "30.0"))
REAPER_INTERVAL_SECONDS = float(os.getenv("REAPER_INTERVAL_SECONDS", "5.0"))

CORS_ORIGINS = [
    origin.strip()
    for origin in os.getenv("CORS_ORIGINS", "*").split(",")
    if origin.strip()
]
