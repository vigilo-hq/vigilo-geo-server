import asyncio
from dataclasses import dataclass, field, asdict
import math
import time
from typing import Any, Dict, List, Optional, Tuple

try:
    import redis.asyncio as aioredis
except ImportError:
    aioredis = None  # type: ignore

from config import (
    GEO_DEFAULT_RADIUS_METERS,
    GEO_HYSTERESIS_METERS,
    GEO_MAX_RADIUS_METERS,
    REDIS_URL,
)

EARTH_RADIUS_M = 6_371_000.0
REDIS_GEO_KEY = "vigilo:cameras:geo"


def haversine_meters(lat1: float, lon1: float, lat2: float, lon2: float) -> float:
    """Computes great-circle distance in meters between two WGS84 coordinates."""
    phi1 = math.radians(lat1)
    phi2 = math.radians(lat2)
    d_phi = math.radians(lat2 - lat1)
    d_lambda = math.radians(lon2 - lon1)

    a = math.sin(d_phi / 2.0) ** 2 + math.cos(phi1) * math.cos(phi2) * (math.sin(d_lambda / 2.0) ** 2)
    c = 2.0 * math.atan2(math.sqrt(a), math.sqrt(1.0 - a))
    return EARTH_RADIUS_M * c


def _make_key(edge_node_id: str, cam_id: str) -> str:
    return f"{edge_node_id}::{cam_id}"


@dataclass
class CameraRecord:
    cam_id: str
    edge_node_id: str
    station_name: str = ""
    name: str = ""
    zone: str = ""
    lat: Optional[float] = None
    lon: Optional[float] = None
    is_public: bool = True
    active: bool = True
    edge_online: bool = True
    is_streaming_to_cloud: bool = False
    status: str = "ONLINE"
    is_crowd: bool = False
    crowd_probability: float = 0.0
    person_count: int = 0
    people_per_megapixel: float = 0.0
    dense_clusters_count: int = 0
    gatherings_count: int = 0
    stream_requested: bool = False
    last_start_cmd_at: float = 0.0
    last_passenger_heartbeat: float = 0.0
    updated_at: str = field(default_factory=lambda: time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()))

    @property
    def store_key(self) -> str:
        return _make_key(self.edge_node_id, self.cam_id)

    def is_eligible_for_public(self) -> bool:
        return (
            self.edge_online
            and self.active
            and self.is_public
            and self.lat is not None
            and self.lon is not None
        )

    def to_public_dict(self) -> Dict[str, Any]:
        return {
            "cam_id": self.cam_id,
            "edge_node_id": self.edge_node_id,
            "station_name": self.station_name,
            "name": self.name,
            "zone": self.zone,
            "lat": self.lat,
            "lon": self.lon,
            "is_public": self.is_public,
            "active": self.active,
            "is_streaming_to_cloud": self.is_streaming_to_cloud,
            "status": self.status,
            "is_crowd": self.is_crowd,
            "crowd_probability": self.crowd_probability,
            "person_count": self.person_count,
            "people_per_megapixel": self.people_per_megapixel,
            "dense_clusters_count": self.dense_clusters_count,
            "gatherings_count": self.gatherings_count,
            "updated_at": self.updated_at,
        }


@dataclass
class NearestMatchResult:
    camera: CameraRecord
    distance_meters: float
    hysteresis_retained: bool


class GeoRegistryStore:
    """
    Real-time geospatial camera registry and live crowd state store.
    Uses Redis GEOADD + hashes when REDIS_URL is configured and reachable,
    backed by an in-memory geospatial index with exact Haversine matching
    and 15m geo-hysteresis buffering.
    """

    def __init__(
        self,
        redis_url: str = REDIS_URL,
        hysteresis_meters: float = GEO_HYSTERESIS_METERS,
        default_radius_meters: float = GEO_DEFAULT_RADIUS_METERS,
        max_radius_meters: float = GEO_MAX_RADIUS_METERS,
    ):
        self.redis_url = redis_url
        self.hysteresis_meters = float(hysteresis_meters)
        self.default_radius_meters = float(default_radius_meters)
        self.max_radius_meters = float(max_radius_meters)
        self._lock = asyncio.Lock()
        self._cameras: Dict[str, CameraRecord] = {}
        self._frames: Dict[str, Tuple[bytes, float]] = {}
        self._redis: Any = None
        self._redis_connected: bool = False

    def resolve_search_radius(self, requested_radius_m: Optional[float] = None) -> float:
        """Resolves the effective geofence search radius, capped by max_radius_meters."""
        if requested_radius_m is None:
            return min(self.default_radius_meters, self.max_radius_meters)
        return max(1.0, min(float(requested_radius_m), self.max_radius_meters))

    async def init(self):
        """Connects to Redis if configured; otherwise runs cleanly in memory."""
        if not self.redis_url or aioredis is None:
            self._redis = None
            self._redis_connected = False
            return
        try:
            client = aioredis.from_url(self.redis_url, decode_responses=True)
            await client.ping()
            self._redis = client
            self._redis_connected = True
            print(f"[GeoRegistryStore] Connected to Redis geospatial backend ({self.redis_url})")
        except Exception as exc:
            self._redis = None
            self._redis_connected = False
            print(f"[GeoRegistryStore] Redis unavailable ({exc}); using in-memory geospatial store.")

    async def close(self):
        if self._redis is not None:
            try:
                await self._redis.aclose()
            except Exception:
                pass
            self._redis = None
            self._redis_connected = False

    @property
    def redis_enabled(self) -> bool:
        return self._redis_connected

    async def _redis_sync_camera(self, rec: CameraRecord):
        if not self._redis_connected or self._redis is None:
            return
        try:
            member = rec.store_key
            if rec.is_eligible_for_public() and rec.lat is not None and rec.lon is not None:
                await self._redis.geoadd(REDIS_GEO_KEY, (rec.lon, rec.lat, member))
            else:
                await self._redis.zrem(REDIS_GEO_KEY, member)
            await self._redis.hset(
                f"vigilo:camera:{member}",
                mapping={
                    k: ("" if v is None else str(v))
                    for k, v in asdict(rec).items()
                },
            )
        except Exception as exc:
            print(f"[GeoRegistryStore] Redis sync warning: {exc}")

    async def _redis_remove_camera(self, store_key: str):
        if not self._redis_connected or self._redis is None:
            return
        try:
            await self._redis.zrem(REDIS_GEO_KEY, store_key)
            await self._redis.delete(f"vigilo:camera:{store_key}")
        except Exception as exc:
            print(f"[GeoRegistryStore] Redis delete warning: {exc}")

    def _build_record(
        self,
        edge_node_id: str,
        station_name: str,
        raw: Dict[str, Any],
        existing: Optional[CameraRecord] = None,
    ) -> Optional[CameraRecord]:
        cam_id = str(raw.get("cam_id") or raw.get("id") or "").strip()
        if not cam_id:
            return None

        lat_val = raw.get("lat")
        lon_val = raw.get("lon")
        lat = float(lat_val) if lat_val is not None else (existing.lat if existing else None)
        lon = float(lon_val) if lon_val is not None else (existing.lon if existing else None)

        return CameraRecord(
            cam_id=cam_id,
            edge_node_id=edge_node_id,
            station_name=station_name or (existing.station_name if existing else ""),
            name=str(raw.get("name", existing.name if existing else cam_id)),
            zone=str(raw.get("zone", existing.zone if existing else "")),
            lat=lat,
            lon=lon,
            is_public=bool(raw.get("is_public", existing.is_public if existing else True)),
            active=bool(raw.get("active", existing.active if existing else True)),
            edge_online=True,
            is_streaming_to_cloud=bool(
                raw.get("is_streaming_to_cloud", existing.is_streaming_to_cloud if existing else False)
            ),
            status=str(raw.get("status", existing.status if existing else "ONLINE")),
            is_crowd=bool(raw.get("is_crowd", existing.is_crowd if existing else False)),
            crowd_probability=float(raw.get("crowd_probability", existing.crowd_probability if existing else 0.0)),
            person_count=int(raw.get("person_count", raw.get("people_count", existing.person_count if existing else 0))),
            people_per_megapixel=float(
                raw.get("people_per_megapixel", raw.get("density_per_megapixel", existing.people_per_megapixel if existing else 0.0))
            ),
            dense_clusters_count=int(
                raw.get("dense_clusters_count", existing.dense_clusters_count if existing else 0)
            ),
            gatherings_count=int(raw.get("gatherings_count", existing.gatherings_count if existing else 0)),
            stream_requested=existing.stream_requested if existing else False,
            last_passenger_heartbeat=existing.last_passenger_heartbeat if existing else 0.0,
            updated_at=time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
        )

    async def register_node(self, edge_node_id: str, station_name: str, cameras: List[Dict[str, Any]]):
        """Reconciles the full camera list reported by an Edge Server on WS connect."""
        to_sync: List[CameraRecord] = []
        to_remove: List[str] = []

        async with self._lock:
            seen_keys = set()
            for raw in cameras:
                cam_id = str(raw.get("cam_id") or raw.get("id") or "").strip()
                if not cam_id:
                    continue
                key = _make_key(edge_node_id, cam_id)
                existing = self._cameras.get(key)
                rec = self._build_record(edge_node_id, station_name, raw, existing=existing)
                if rec is None:
                    continue
                self._cameras[key] = rec
                seen_keys.add(key)
                to_sync.append(rec)

            # Remove cameras previously registered for this node that no longer exist
            for key, rec in list(self._cameras.items()):
                if rec.edge_node_id == edge_node_id and key not in seen_keys:
                    self._cameras.pop(key, None)
                    to_remove.append(key)

        for rec in to_sync:
            await self._redis_sync_camera(rec)
        for key in to_remove:
            await self._redis_remove_camera(key)

    async def update_telemetry_batch(self, edge_node_id: str, cameras: List[Dict[str, Any]]) -> List[CameraRecord]:
        """Updates live telemetry metrics for all cameras in a batch; returns any cameras requiring stop_stream."""
        to_sync: List[CameraRecord] = []
        should_stop: List[CameraRecord] = []

        async with self._lock:
            for raw in cameras:
                cam_id = str(raw.get("cam_id") or raw.get("id") or "").strip()
                if not cam_id:
                    continue
                key = _make_key(edge_node_id, cam_id)
                existing = self._cameras.get(key)
                station_name = existing.station_name if existing else ""
                rec = self._build_record(edge_node_id, station_name, raw, existing=existing)
                if rec is None:
                    continue
                if (not rec.is_public or not rec.active) and rec.stream_requested:
                    rec.stream_requested = False
                    should_stop.append(rec)
                self._cameras[key] = rec
                to_sync.append(rec)

        for rec in to_sync:
            await self._redis_sync_camera(rec)
        return should_stop

    async def upsert_camera(self, edge_node_id: str, camera: Dict[str, Any]) -> Tuple[Optional[CameraRecord], bool]:
        """Updates/inserts a single camera; returns (record, needs_stop_stream)."""
        cam_id = str(camera.get("cam_id") or camera.get("id") or "").strip()
        if not cam_id:
            return None, False

        needs_stop = False
        async with self._lock:
            key = _make_key(edge_node_id, cam_id)
            existing = self._cameras.get(key)
            rec = self._build_record(
                edge_node_id,
                existing.station_name if existing else "",
                camera,
                existing=existing,
            )
            if rec is None:
                return None, False
            if (not rec.is_public or not rec.active) and (rec.stream_requested or rec.is_streaming_to_cloud):
                rec.stream_requested = False
                needs_stop = True
            self._cameras[key] = rec

        await self._redis_sync_camera(rec)
        return rec, needs_stop

    async def remove_camera(self, edge_node_id: str, cam_id: str) -> bool:
        key = _make_key(edge_node_id, cam_id)
        async with self._lock:
            removed = self._cameras.pop(key, None) is not None
        if removed:
            await self._redis_remove_camera(key)
        return removed

    async def mark_node_offline(self, edge_node_id: str):
        to_sync: List[CameraRecord] = []
        async with self._lock:
            for rec in self._cameras.values():
                if rec.edge_node_id == edge_node_id:
                    rec.edge_online = False
                    rec.is_streaming_to_cloud = False
                    rec.stream_requested = False
                    rec.status = "OFFLINE"
                    rec.updated_at = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())
                    to_sync.append(rec)
        for rec in to_sync:
            await self._redis_sync_camera(rec)

    async def find_nearest_camera(
        self,
        lat: float,
        lon: float,
        current_cam_id: Optional[str] = None,
        max_radius_m: Optional[float] = None,
    ) -> Optional[NearestMatchResult]:
        """
        Finds the closest active & public camera to (lat, lon) within the enforced geofence radius.
        Applies a geo-hysteresis buffer (default 15m) if `current_cam_id` is still eligible
        and within `best_distance + hysteresis_meters`.
        """
        effective_radius_m = self.resolve_search_radius(max_radius_m)
        async with self._lock:
            eligible: List[Tuple[CameraRecord, float]] = []
            for rec in self._cameras.values():
                if not rec.is_eligible_for_public():
                    continue
                assert rec.lat is not None and rec.lon is not None
                dist = haversine_meters(lat, lon, rec.lat, rec.lon)
                if dist > effective_radius_m:
                    continue
                eligible.append((rec, dist))

            if not eligible:
                return None

            eligible.sort(key=lambda item: item[1])
            best_cam, best_dist = eligible[0]

            if current_cam_id:
                for rec, dist in eligible:
                    if rec.cam_id == current_cam_id or rec.store_key == current_cam_id:
                        if dist <= best_dist + self.hysteresis_meters:
                            return NearestMatchResult(
                                camera=rec,
                                distance_meters=round(dist, 2),
                                hysteresis_retained=(rec.store_key != best_cam.store_key),
                            )
                        break

            return NearestMatchResult(
                camera=best_cam,
                distance_meters=round(best_dist, 2),
                hysteresis_retained=False,
            )

    async def mark_stream_requested(self, edge_node_id: str, cam_id: str) -> bool:
        """
        Marks stream_requested=True and updates last_passenger_heartbeat.
        Returns True if a `start_stream` command should be emitted (newly requested,
        or stream not yet active on edge after a 5s retry grace window).
        """
        key = _make_key(edge_node_id, cam_id)
        now = time.monotonic()
        async with self._lock:
            rec = self._cameras.get(key)
            if rec is None:
                return False
            rec.last_passenger_heartbeat = now
            should_emit = (not rec.stream_requested) or (
                not rec.is_streaming_to_cloud and (now - rec.last_start_cmd_at) > 5.0
            )
            rec.stream_requested = True
            if should_emit:
                rec.last_start_cmd_at = now
            return should_emit

    async def touch_heartbeat(self, cam_id: str) -> Optional[CameraRecord]:
        """Refreshes passenger heartbeat for an active camera by cam_id or store_key."""
        now = time.monotonic()
        async with self._lock:
            for rec in self._cameras.values():
                if (rec.cam_id == cam_id or rec.store_key == cam_id) and rec.is_eligible_for_public():
                    rec.last_passenger_heartbeat = now
                    return rec
        return None

    async def get_idle_streams(self, idle_timeout_seconds: float) -> List[CameraRecord]:
        """Returns cameras with active cloud streams whose last passenger heartbeat exceeded idle_timeout."""
        now = time.monotonic()
        expired: List[CameraRecord] = []
        async with self._lock:
            for rec in self._cameras.values():
                if rec.stream_requested or rec.is_streaming_to_cloud:
                    if rec.last_passenger_heartbeat <= 0.0:
                        rec.last_passenger_heartbeat = now
                        continue
                    if (now - rec.last_passenger_heartbeat) > idle_timeout_seconds:
                        expired.append(rec)
        return expired

    async def clear_stream_requested(self, edge_node_id: str, cam_id: str):
        key = _make_key(edge_node_id, cam_id)
        async with self._lock:
            rec = self._cameras.get(key)
            if rec is not None:
                rec.stream_requested = False
                rec.is_streaming_to_cloud = False

    async def set_camera_frame(self, cam_id: str, frame_bytes: bytes):
        """Stores the latest annotated JPEG frame received from edge via reverse WebSocket."""
        async with self._lock:
            self._frames[cam_id] = (frame_bytes, time.monotonic())

    async def get_camera_frame(self, cam_id: str, max_age_seconds: float = 6.0) -> Optional[bytes]:
        """Returns the latest annotated JPEG frame if fresh within max_age_seconds."""
        async with self._lock:
            val = self._frames.get(cam_id)
            if not val:
                return None
            frame_bytes, ts = val
            if (time.monotonic() - ts) > max_age_seconds:
                return None
            return frame_bytes

    async def find_camera_by_id(self, cam_id: str) -> Optional[CameraRecord]:
        """Finds a registered camera record by camera ID."""
        async with self._lock:
            for rec in self._cameras.values():
                if rec.cam_id == cam_id or rec.store_key == cam_id:
                    return rec
            return None

    async def list_nearby_cameras(
        self,
        lat: float,
        lon: float,
        max_radius_m: Optional[float] = None,
    ) -> List[Dict[str, Any]]:
        """Returns active public cameras within the geofence radius, sorted closest first."""
        effective_radius_m = self.resolve_search_radius(max_radius_m)
        async with self._lock:
            nearby: List[Tuple[CameraRecord, float]] = []
            for rec in self._cameras.values():
                if not rec.is_eligible_for_public():
                    continue
                assert rec.lat is not None and rec.lon is not None
                dist = haversine_meters(lat, lon, rec.lat, rec.lon)
                if dist <= effective_radius_m:
                    nearby.append((rec, dist))

            nearby.sort(key=lambda item: item[1])
            results: List[Dict[str, Any]] = []
            for rec, dist in nearby:
                data = rec.to_public_dict()
                data["distance_meters"] = round(dist, 2)
                results.append(data)
            return results

    async def is_camera_within_radius(
        self,
        cam_id: str,
        lat: float,
        lon: float,
        max_radius_m: Optional[float] = None,
    ) -> Optional[CameraRecord]:
        """Returns the CameraRecord if it is eligible for public access and within radius of (lat, lon)."""
        effective_radius_m = self.resolve_search_radius(max_radius_m)
        async with self._lock:
            for rec in self._cameras.values():
                if rec.cam_id == cam_id or rec.store_key == cam_id:
                    if not rec.is_eligible_for_public():
                        return None
                    assert rec.lat is not None and rec.lon is not None
                    if haversine_meters(lat, lon, rec.lat, rec.lon) <= effective_radius_m:
                        return rec
                    return None
            return None

    async def list_public_cameras(self) -> List[Dict[str, Any]]:
        async with self._lock:
            return [
                rec.to_public_dict()
                for rec in self._cameras.values()
                if rec.is_eligible_for_public()
            ]

    async def list_all_cameras(self) -> List[Dict[str, Any]]:
        async with self._lock:
            return [
                rec.to_public_dict()
                for rec in self._cameras.values()
                if rec.edge_online
            ]

    async def get_stats(self) -> Dict[str, Any]:
        async with self._lock:
            total = len(self._cameras)
            online = sum(1 for r in self._cameras.values() if r.edge_online)
            public_active = sum(1 for r in self._cameras.values() if r.is_eligible_for_public())
            streaming = sum(1 for r in self._cameras.values() if r.stream_requested or r.is_streaming_to_cloud)
        return {
            "total_cameras": total,
            "online_cameras": online,
            "public_active_cameras": public_active,
            "active_cloud_streams": streaming,
            "redis_enabled": self._redis_connected,
        }
