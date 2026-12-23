"""
CaptureMoments — Cloud-Based Photographer Booking & Scheduling Platform
Single-file Flask backend with dual-mode persistence:
  - AWS Mode:   Amazon DynamoDB + Amazon SNS + Amazon CloudWatch (via IAM Role / Boto3 default chain)
  - Local Mode: Persistent JSON store at instance/demo_data.json + local SNS & CloudWatch telemetry simulation

Security note: No AWS access keys or secrets are hardcoded anywhere.
Configure non-secret parameters via environment variables (see .env.example).
"""

from __future__ import annotations

import csv
import io
import json
import logging
import os
import re
import secrets
import threading
import time
import uuid
from collections import deque
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal
from functools import wraps
from typing import Any

from flask import (
    Flask,
    Response,
    g,
    jsonify,
    redirect,
    render_template,
    request,
    session,
    url_for,
)
from werkzeug.security import check_password_hash, generate_password_hash

try:
    from dotenv import load_dotenv

    load_dotenv()
except ImportError:
    pass

try:
    import boto3
    from botocore.config import Config as BotoConfig
    from botocore.exceptions import BotoCoreError, ClientError, NoCredentialsError

    BOTO3_AVAILABLE = True
except ImportError:
    boto3 = None
    BotoConfig = None
    BotoCoreError = Exception
    ClientError = Exception
    NoCredentialsError = Exception
    BOTO3_AVAILABLE = False

# ---------------------------------------------------------------------------
# Configuration (non-secret environment variables only)
# ---------------------------------------------------------------------------

BASE_DIR = os.path.dirname(os.path.abspath(__file__))
INSTANCE_DIR = os.path.join(BASE_DIR, "instance")
DEMO_DATA_PATH = os.path.join(INSTANCE_DIR, "demo_data.json")
os.makedirs(INSTANCE_DIR, exist_ok=True)

AWS_REGION = os.environ.get("AWS_REGION", "ap-south-1")
STORAGE_MODE_CONFIG = os.environ.get("STORAGE_MODE", "auto").strip().lower()
SNS_TOPIC_ARN = os.environ.get("SNS_TOPIC_ARN", "").strip()
CLOUDWATCH_NAMESPACE = os.environ.get("CLOUDWATCH_NAMESPACE", "CaptureMoments/App")
ENABLE_CLOUDWATCH_METRICS = os.environ.get("ENABLE_CLOUDWATCH_METRICS", "false").strip().lower() in (
    "1",
    "true",
    "yes",
)

TABLE_NAMES = {
    "users": os.environ.get("CAPTUREMOMENTS_USERS_TABLE", "CaptureMoments_Users"),
    "photographers": os.environ.get(
        "CAPTUREMOMENTS_PHOTOGRAPHERS_TABLE", "CaptureMoments_Photographers"
    ),
    "availability": os.environ.get(
        "CAPTUREMOMENTS_AVAILABILITY_TABLE", "CaptureMoments_Availability"
    ),
    "bookings": os.environ.get("CAPTUREMOMENTS_BOOKINGS_TABLE", "CaptureMoments_Bookings"),
    "reviews": os.environ.get("CAPTUREMOMENTS_REVIEWS_TABLE", "CaptureMoments_Reviews"),
    "notifications": os.environ.get(
        "CAPTUREMOMENTS_NOTIFICATIONS_TABLE", "CaptureMoments_Notifications"
    ),
}

ALLOWED_BOOKING_STATUSES = {"pending", "confirmed", "declined", "completed", "cancelled"}
ALLOWED_STATUS_TRANSITIONS = {
    "pending": {"confirmed", "declined", "cancelled"},
    "confirmed": {"completed", "cancelled", "declined"},
    "completed": set(),
    "declined": {"pending"},
    "cancelled": {"pending"},
}
ALLOWED_SPECIALTIES = [
    "Wedding",
    "Portrait",
    "Fashion",
    "Event",
    "Product",
    "Destination",
]
TIME_SLOTS_PRESET = [
    ("07:00", "09:00", "Golden Morning"),
    ("10:00", "12:00", "Mid-Morning Studio"),
    ("14:00", "16:00", "Afternoon Session"),
    ("16:30", "18:30", "Golden Hour"),
    ("19:00", "21:30", "Evening / Gala"),
]

EMAIL_RE = re.compile(r"^[^@\s]+@[^@\s]+\.[^@\s]+$")

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
)
logger = logging.getLogger("CaptureMoments")

app = Flask(
    __name__,
    template_folder=os.path.join(BASE_DIR, "templates"),
    static_folder=os.path.join(BASE_DIR, "static"),
)
app.secret_key = os.environ.get("SECRET_KEY") or secrets.token_hex(32)
app.config["SESSION_COOKIE_HTTPONLY"] = True
app.config["SESSION_COOKIE_SAMESITE"] = "Lax"
app.config["JSON_SORT_KEYS"] = False


# ---------------------------------------------------------------------------
# Helpers: Serialization, Validation, CloudWatch Telemetry
# ---------------------------------------------------------------------------


def utc_now_iso() -> str:
    return datetime.now(timezone.utc).replace(microsecond=0).isoformat().replace("+00:00", "Z")


def to_dynamo(value: Any) -> Any:
    if isinstance(value, float):
        return Decimal(str(value))
    if isinstance(value, dict):
        return {k: to_dynamo(v) for k, v in value.items() if v is not None}
    if isinstance(value, list):
        return [to_dynamo(v) for v in value]
    return value


def from_dynamo(value: Any) -> Any:
    if isinstance(value, Decimal):
        return int(value) if value == int(value) else float(value)
    if isinstance(value, dict):
        return {k: from_dynamo(v) for k, v in value.items()}
    if isinstance(value, list):
        return [from_dynamo(v) for v in value]
    return value


def validate_email(email: str) -> bool:
    return bool(email and EMAIL_RE.match(email.strip()))


def safe_csv_cell(value: Any) -> str:
    text = str(value if value is not None else "")
    if text and text[0] in ("=", "+", "-", "@", "\t", "\r"):
        return "'" + text
    return text


def public_user(user: dict[str, Any]) -> dict[str, Any]:
    return {k: v for k, v in user.items() if k != "password_hash"}


def generate_id(prefix: str) -> str:
    return f"{prefix}-{uuid.uuid4().hex[:10]}"


class TelemetryMonitor:
    """Tracks API performance metrics locally and optionally emits to Amazon CloudWatch."""

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self.started_at = utc_now_iso()
        self.total_requests = 0
        self.api_requests = 0
        self.error_count = 0
        self.latencies_ms: deque[float] = deque(maxlen=250)
        self.recent_events: deque[dict[str, Any]] = deque(maxlen=40)
        self.status_counts: dict[str, int] = {"2xx": 0, "3xx": 0, "4xx": 0, "5xx": 0}
        self._cw_client: Any = None

    def configure_cloudwatch(self, client: Any) -> None:
        self._cw_client = client

    def record(self, method: str, path: str, status_code: int, latency_ms: float) -> None:
        with self._lock:
            self.total_requests += 1
            if path.startswith("/api/"):
                self.api_requests += 1
            if status_code >= 400:
                self.error_count += 1
            bucket = f"{status_code // 100}xx"
            self.status_counts[bucket] = self.status_counts.get(bucket, 0) + 1
            self.latencies_ms.append(round(latency_ms, 2))
            if path.startswith("/api/") and path != "/api/health":
                self.recent_events.appendleft(
                    {
                        "timestamp": utc_now_iso(),
                        "method": method,
                        "path": path,
                        "status": status_code,
                        "latency_ms": round(latency_ms, 2),
                    }
                )

    def emit_metric(self, metric_name: str, value: float, unit: str = "Count") -> bool:
        if not (ENABLE_CLOUDWATCH_METRICS and self._cw_client):
            return False
        try:
            self._cw_client.put_metric_data(
                Namespace=CLOUDWATCH_NAMESPACE,
                MetricData=[
                    {
                        "MetricName": metric_name,
                        "Value": float(value),
                        "Unit": unit,
                        "Timestamp": datetime.now(timezone.utc),
                    }
                ],
            )
            return True
        except (BotoCoreError, ClientError, Exception) as exc:
            logger.warning("CloudWatch metric publish skipped (%s): %s", metric_name, exc)
            return False

    def snapshot(self) -> dict[str, Any]:
        with self._lock:
            lats = list(self.latencies_ms)
            avg_ms = round(sum(lats) / len(lats), 2) if lats else 0.0
            p95_ms = 0.0
            if lats:
                ordered = sorted(lats)
                idx = min(len(ordered) - 1, int(len(ordered) * 0.95))
                p95_ms = ordered[idx]
            return {
                "started_at": self.started_at,
                "total_requests": self.total_requests,
                "api_requests": self.api_requests,
                "error_count": self.error_count,
                "error_rate_pct": round((self.error_count / self.total_requests) * 100, 2)
                if self.total_requests
                else 0.0,
                "avg_latency_ms": avg_ms,
                "p95_latency_ms": p95_ms,
                "status_counts": dict(self.status_counts),
                "recent_requests": list(self.recent_events)[:12],
                "cloudwatch_namespace": CLOUDWATCH_NAMESPACE,
                "cloudwatch_publishing": bool(ENABLE_CLOUDWATCH_METRICS and self._cw_client),
            }


telemetry = TelemetryMonitor()


# ---------------------------------------------------------------------------
# Seed Data Generator (Domain-specific: CaptureMoments Photography Platform)
# ---------------------------------------------------------------------------


def build_seed_data() -> dict[str, Any]:
    today = date.today()
    now_iso = utc_now_iso()

    users = [
        {
            "user_id": "usr-client-aarav",
            "name": "Aarav Mehta",
            "email": "aarav.mehta@example.com",
            "phone": "+91 98201 44120",
            "role": "client",
            "city": "Mumbai",
            "notify_email": True,
            "password_hash": generate_password_hash("ClientDemo@123"),
            "created_at": now_iso,
        },
        {
            "user_id": "usr-client-nisha",
            "name": "Nisha Reddy",
            "email": "nisha.reddy@example.com",
            "phone": "+91 98804 22190",
            "role": "client",
            "city": "Bengaluru",
            "notify_email": True,
            "password_hash": generate_password_hash("ClientDemo@123"),
            "created_at": now_iso,
        },
        {
            "user_id": "usr-photo-ananya",
            "name": "Ananya Deshmukh",
            "email": "ananya@capturemoments.studio",
            "phone": "+91 99280 51011",
            "role": "photographer",
            "photographer_id": "ph-ananya",
            "city": "Udaipur",
            "notify_email": True,
            "password_hash": generate_password_hash("StudioDemo@123"),
            "created_at": now_iso,
        },
        {
            "user_id": "usr-admin-studio",
            "name": "Devika Sharma",
            "email": "admin@capturemoments.studio",
            "phone": "+91 98111 70001",
            "role": "admin",
            "city": "New Delhi",
            "notify_email": True,
            "password_hash": generate_password_hash("AdminDemo@123"),
            "created_at": now_iso,
        },
    ]

    photographers = [
        {
            "photographer_id": "ph-ananya",
            "name": "Ananya Deshmukh",
            "studio_name": "Marigold & Light Studio",
            "specialty": "Wedding",
            "secondary_specialties": ["Destination", "Portrait"],
            "city": "Udaipur",
            "experience_years": 9,
            "hourly_rate": 12500,
            "rating": 4.9,
            "review_count": 3,
            "completed_shoots": 184,
            "response_time": "Within 2 hours",
            "featured": True,
            "verified": True,
            "email": "ananya@capturemoments.studio",
            "phone": "+91 99280 51011",
            "bio": (
                "Specializing in sunlit heritage weddings and intimate elopements across "
                "Rajasthan and Goa. My approach balances documentary honesty with refined "
                "editorial framing on digital and medium-format film."
            ),
            "equipment": "Leica SL2-S, Canon EOS R5, 35mm & 85mm f/1.4 primes, Contax 645 film",
            "cover_image": "/static/images/photographer_wedding.jpg",
            "portfolio_images": [
                "/static/images/photographer_wedding.jpg",
                "/static/images/hero_studio.jpg",
                "/static/images/photographer_event.jpg",
            ],
            "packages": [
                {
                    "name": "Intimate Elopement",
                    "duration_hours": 3,
                    "price": 34000,
                    "deliverables": "120 curated edited stills, online gallery within 7 days",
                },
                {
                    "name": "Signature Celebration",
                    "duration_hours": 6,
                    "price": 68000,
                    "deliverables": "350 high-res edited photos, 2nd shooter, sneak peek in 48h",
                },
                {
                    "name": "Full Weekend Story",
                    "duration_hours": 12,
                    "price": 128000,
                    "deliverables": "750+ images, heirloom linen album, film roll coverage",
                },
            ],
            "created_at": now_iso,
        },
        {
            "photographer_id": "ph-rohan",
            "name": "Rohan Kulkarni",
            "studio_name": "Still Frame Portraits",
            "specialty": "Portrait",
            "secondary_specialties": ["Fashion", "Event"],
            "city": "Mumbai",
            "experience_years": 7,
            "hourly_rate": 6500,
            "rating": 4.9,
            "review_count": 2,
            "completed_shoots": 265,
            "response_time": "Within 1 hour",
            "featured": True,
            "verified": True,
            "email": "rohan@capturemoments.studio",
            "phone": "+91 98204 88321",
            "bio": (
                "Natural-light portrait studio crafting calm, honest headshots for founders, "
                "authors, architects, and creative families. Every session is unhurried with "
                "guided posing and museum-grade skin-tone grading."
            ),
            "equipment": "Hasselblad X2D 100C, Profoto B10X strobe kit, window diffusion scrims",
            "cover_image": "/static/images/photographer_portrait.jpg",
            "portfolio_images": [
                "/static/images/photographer_portrait.jpg",
                "/static/images/photographer_fashion.jpg",
                "/static/images/hero_studio.jpg",
            ],
            "packages": [
                {
                    "name": "Essential Headshot",
                    "duration_hours": 1,
                    "price": 8500,
                    "deliverables": "12 retouched portraits, 2 wardrobe looks, 72h delivery",
                },
                {
                    "name": "Creative Portfolio",
                    "duration_hours": 2,
                    "price": 16500,
                    "deliverables": "30 edited portraits, studio & outdoor light, print rights",
                },
                {
                    "name": "Founder Brand Day",
                    "duration_hours": 5,
                    "price": 36000,
                    "deliverables": "85 cohesive campaign portraits, team shots, press kit",
                },
            ],
            "created_at": now_iso,
        },
        {
            "photographer_id": "ph-meera",
            "name": "Meera Krishnan",
            "studio_name": "Atelier K Editorial",
            "specialty": "Fashion",
            "secondary_specialties": ["Product", "Portrait"],
            "city": "Bengaluru",
            "experience_years": 8,
            "hourly_rate": 10500,
            "rating": 4.8,
            "review_count": 1,
            "completed_shoots": 142,
            "response_time": "Within 3 hours",
            "featured": True,
            "verified": True,
            "email": "meera@capturemoments.studio",
            "phone": "+91 98450 67123",
            "bio": (
                "Lookbook, textile campaign, and architectural fashion photographer working "
                "with independent Indian couture labels and design publications. Known for "
                "sculpted natural shadows and tactile earth palettes."
            ),
            "equipment": "Sony A7R V, Fujifilm GFX 100S, tethered Capture One studio cart",
            "cover_image": "/static/images/photographer_fashion.jpg",
            "portfolio_images": [
                "/static/images/photographer_fashion.jpg",
                "/static/images/photographer_product.jpg",
                "/static/images/photographer_portrait.jpg",
            ],
            "packages": [
                {
                    "name": "Capsule Lookbook",
                    "duration_hours": 3,
                    "price": 32000,
                    "deliverables": "40 color-graded campaign images, tethered live selection",
                },
                {
                    "name": "Seasonal Campaign",
                    "duration_hours": 6,
                    "price": 62000,
                    "deliverables": "95 editorial frames, art direction prep, commercial license",
                },
                {
                    "name": "Full Production Day",
                    "duration_hours": 10,
                    "price": 98000,
                    "deliverables": "180+ campaign stills, lighting assistant, next-day selects",
                },
            ],
            "created_at": now_iso,
        },
        {
            "photographer_id": "ph-kabir",
            "name": "Kabir Malhotra",
            "studio_name": "Afterglow Events",
            "specialty": "Event",
            "secondary_specialties": ["Wedding", "Portrait"],
            "city": "New Delhi",
            "experience_years": 10,
            "hourly_rate": 9000,
            "rating": 4.9,
            "review_count": 1,
            "completed_shoots": 310,
            "response_time": "Within 2 hours",
            "featured": True,
            "verified": True,
            "email": "kabir@capturemoments.studio",
            "phone": "+91 98114 33445",
            "bio": (
                "Candid coverage for candlelit galas, gallery openings, corporate summits, "
                "and private milestone dinners. Thrives in low-light rooms without intrusive "
                "flash, preserving genuine warmth and atmosphere."
            ),
            "equipment": "Dual Canon EOS R3 bodies, 24-70mm & 70-200mm f/2.8, fast prime kit",
            "cover_image": "/static/images/photographer_event.jpg",
            "portfolio_images": [
                "/static/images/photographer_event.jpg",
                "/static/images/photographer_wedding.jpg",
                "/static/images/hero_studio.jpg",
            ],
            "packages": [
                {
                    "name": "Evening Gathering",
                    "duration_hours": 3,
                    "price": 26000,
                    "deliverables": "150 candid stills, same-night 10-photo press preview",
                },
                {
                    "name": "Gala & Dinner",
                    "duration_hours": 6,
                    "price": 51000,
                    "deliverables": "320 edited images, keynote & table ambience coverage",
                },
                {
                    "name": "Multi-Day Summit",
                    "duration_hours": 12,
                    "price": 96000,
                    "deliverables": "650+ photos, dedicated live-upload editor, brand rights",
                },
            ],
            "created_at": now_iso,
        },
        {
            "photographer_id": "ph-priya",
            "name": "Priya Nair",
            "studio_name": "Object & Form Studio",
            "specialty": "Product",
            "secondary_specialties": ["Fashion"],
            "city": "Mumbai",
            "experience_years": 6,
            "hourly_rate": 7500,
            "rating": 4.8,
            "review_count": 1,
            "completed_shoots": 198,
            "response_time": "Within 2 hours",
            "featured": True,
            "verified": True,
            "email": "priya@capturemoments.studio",
            "phone": "+91 98209 55110",
            "bio": (
                "Still-life and commercial product photography for skincare, fragrance, "
                "ceramics, and gourmet brands. Combining sculptural travertine props, crisp "
                "morning light, and pixel-accurate color calibration."
            ),
            "equipment": "Nikon Z8, 90mm macro lens, optical snoots, curated stone & linen props",
            "cover_image": "/static/images/photographer_product.jpg",
            "portfolio_images": [
                "/static/images/photographer_product.jpg",
                "/static/images/photographer_fashion.jpg",
                "/static/images/photographer_portrait.jpg",
            ],
            "packages": [
                {
                    "name": "Hero SKU Pack",
                    "duration_hours": 2,
                    "price": 18000,
                    "deliverables": "15 styled product frames, e-commerce & social crops",
                },
                {
                    "name": "Collection Launch",
                    "duration_hours": 5,
                    "price": 42000,
                    "deliverables": "40 editorial still-life shots, prop styling included",
                },
                {
                    "name": "Brand Retainer Day",
                    "duration_hours": 8,
                    "price": 68000,
                    "deliverables": "75+ catalog & campaign images, full commercial buyout",
                },
            ],
            "created_at": now_iso,
        },
        {
            "photographer_id": "ph-vikram",
            "name": "Vikramaditya Rao",
            "studio_name": "Solis Courtyard",
            "specialty": "Destination",
            "secondary_specialties": ["Wedding", "Event"],
            "city": "Goa",
            "experience_years": 11,
            "hourly_rate": 11500,
            "rating": 5.0,
            "review_count": 1,
            "completed_shoots": 156,
            "response_time": "Within 4 hours",
            "featured": True,
            "verified": True,
            "email": "vikram@capturemoments.studio",
            "phone": "+91 98231 77420",
            "bio": (
                "Sun-drenched architectural destination photography for couples, boutique "
                "hospitality launches, and coastal celebrations across Goa, Alibaug, and Europe."
            ),
            "equipment": "Leica M11, Sony A1, Mavic 3 Cine aerial kit, archival lighting",
            "cover_image": "/static/images/hero_studio.jpg",
            "portfolio_images": [
                "/static/images/hero_studio.jpg",
                "/static/images/photographer_wedding.jpg",
                "/static/images/photographer_event.jpg",
            ],
            "packages": [
                {
                    "name": "Golden Hour Couple",
                    "duration_hours": 2,
                    "price": 24000,
                    "deliverables": "85 sunlit frames across 2 scenic locations",
                },
                {
                    "name": "Courtyard Editorial",
                    "duration_hours": 5,
                    "price": 56000,
                    "deliverables": "240 edited stills, drone establishing shots",
                },
                {
                    "name": "Destination Weekend",
                    "duration_hours": 14,
                    "price": 135000,
                    "deliverables": "800+ images, travel within India included, fine-art box",
                },
            ],
            "created_at": now_iso,
        },
    ]

    # Build 14 days of realistic availability slots for each photographer
    availability: list[dict[str, Any]] = []
    slot_patterns = [
        ("07:00", "09:00"),
        ("10:00", "12:00"),
        ("16:30", "18:30"),
        ("19:00", "21:30"),
    ]
    for p_idx, photographer in enumerate(photographers):
        pid = photographer["photographer_id"]
        for day_offset in range(1, 15):
            slot_date = (today + timedelta(days=day_offset)).isoformat()
            chosen_times = slot_patterns if day_offset % 2 == 0 else slot_patterns[:3]
            for s_idx, (start_t, end_t) in enumerate(chosen_times):
                slot_key = f"{slot_date}#{start_t}"
                slot_id = f"slt-{pid[3:]}-{day_offset:02d}-{s_idx}"
                status = "available"
                if (p_idx + day_offset + s_idx) % 11 == 0:
                    status = "blocked"
                availability.append(
                    {
                        "slot_id": slot_id,
                        "photographer_id": pid,
                        "slot_key": slot_key,
                        "date": slot_date,
                        "start_time": start_t,
                        "end_time": end_t,
                        "status": status,
                        "booking_id": None,
                        "updated_at": now_iso,
                    }
                )

    def claim_slot(pid: str, day_offset: int, start_t: str, booking_id: str) -> dict[str, Any]:
        target_date = (today + timedelta(days=day_offset)).isoformat()
        target_key = f"{target_date}#{start_t}"
        for s in availability:
            if s["photographer_id"] == pid and s["slot_key"] == target_key:
                s["status"] = "booked"
                s["booking_id"] = booking_id
                return s
        slot = {
            "slot_id": f"slt-{pid[3:]}-seed-{booking_id[-4:]}",
            "photographer_id": pid,
            "slot_key": target_key,
            "date": target_date,
            "start_time": start_t,
            "end_time": "18:30" if start_t == "16:30" else "12:00",
            "status": "booked",
            "booking_id": booking_id,
            "updated_at": now_iso,
        }
        availability.append(slot)
        return slot

    s1 = claim_slot("ph-ananya", 3, "16:30", "bk-1001")
    s2 = claim_slot("ph-rohan", 2, "10:00", "bk-1002")
    s3 = claim_slot("ph-meera", 5, "10:00", "bk-1003")
    s4 = claim_slot("ph-kabir", 6, "19:00", "bk-1004")

    bookings = [
        {
            "booking_id": "bk-1001",
            "client_id": "usr-client-aarav",
            "client_name": "Aarav Mehta",
            "client_email": "aarav.mehta@example.com",
            "client_phone": "+91 98201 44120",
            "photographer_id": "ph-ananya",
            "photographer_name": "Ananya Deshmukh",
            "studio_name": "Marigold & Light Studio",
            "slot_id": s1["slot_id"],
            "slot_key": s1["slot_key"],
            "event_date": s1["date"],
            "start_time": s1["start_time"],
            "end_time": s1["end_time"],
            "event_type": "Wedding",
            "package_name": "Signature Celebration",
            "location": "Taj Lake Courtyard, Udaipur",
            "notes": "Sunset ceremony followed by family portraits under olive courtyard.",
            "total_amount": 68000,
            "deposit_amount": 20400,
            "status": "confirmed",
            "created_at": now_iso,
            "updated_at": now_iso,
        },
        {
            "booking_id": "bk-1002",
            "client_id": "usr-client-nisha",
            "client_name": "Nisha Reddy",
            "client_email": "nisha.reddy@example.com",
            "client_phone": "+91 98804 22190",
            "photographer_id": "ph-rohan",
            "photographer_name": "Rohan Kulkarni",
            "studio_name": "Still Frame Portraits",
            "slot_id": s2["slot_id"],
            "slot_key": s2["slot_key"],
            "event_date": s2["date"],
            "start_time": s2["start_time"],
            "end_time": s2["end_time"],
            "event_type": "Portrait",
            "package_name": "Creative Portfolio",
            "location": "Bandra West Daylight Studio, Mumbai",
            "notes": "Editorial author headshots in warm neutral wardrobe.",
            "total_amount": 16500,
            "deposit_amount": 4950,
            "status": "pending",
            "created_at": now_iso,
            "updated_at": now_iso,
        },
        {
            "booking_id": "bk-1003",
            "client_id": "usr-client-nisha",
            "client_name": "Nisha Reddy",
            "client_email": "nisha.reddy@example.com",
            "client_phone": "+91 98804 22190",
            "photographer_id": "ph-meera",
            "photographer_name": "Meera Krishnan",
            "studio_name": "Atelier K Editorial",
            "slot_id": s3["slot_id"],
            "slot_key": s3["slot_key"],
            "event_date": s3["date"],
            "start_time": s3["start_time"],
            "end_time": s3["end_time"],
            "event_type": "Fashion",
            "package_name": "Capsule Lookbook",
            "location": "Indiranagar Travertine House, Bengaluru",
            "notes": "Handloom linen Autumn capsule — 6 garments, single model.",
            "total_amount": 32000,
            "deposit_amount": 9600,
            "status": "confirmed",
            "created_at": now_iso,
            "updated_at": now_iso,
        },
        {
            "booking_id": "bk-1004",
            "client_id": "usr-client-aarav",
            "client_name": "Aarav Mehta",
            "client_email": "aarav.mehta@example.com",
            "client_phone": "+91 98201 44120",
            "photographer_id": "ph-kabir",
            "photographer_name": "Kabir Malhotra",
            "studio_name": "Afterglow Events",
            "slot_id": s4["slot_id"],
            "slot_key": s4["slot_key"],
            "event_date": s4["date"],
            "start_time": s4["start_time"],
            "end_time": s4["end_time"],
            "event_type": "Event",
            "package_name": "Evening Gathering",
            "location": "The Glasshouse Pavilion, New Delhi",
            "notes": "Annual architecture awards dinner with candlelight reception.",
            "total_amount": 26000,
            "deposit_amount": 7800,
            "status": "pending",
            "created_at": now_iso,
            "updated_at": now_iso,
        },
        {
            "booking_id": "bk-1005",
            "client_id": "usr-client-aarav",
            "client_name": "Aarav Mehta",
            "client_email": "aarav.mehta@example.com",
            "client_phone": "+91 98201 44120",
            "photographer_id": "ph-priya",
            "photographer_name": "Priya Nair",
            "studio_name": "Object & Form Studio",
            "slot_id": "slt-priya-past-01",
            "slot_key": f"{(today - timedelta(days=7)).isoformat()}#10:00",
            "event_date": (today - timedelta(days=7)).isoformat(),
            "start_time": "10:00",
            "end_time": "12:00",
            "event_type": "Product",
            "package_name": "Hero SKU Pack",
            "location": "Kala Ghoda Studio, Mumbai",
            "notes": "Botanical fragrance & stoneware launch set.",
            "total_amount": 18000,
            "deposit_amount": 5400,
            "status": "completed",
            "created_at": now_iso,
            "updated_at": now_iso,
        },
        {
            "booking_id": "bk-1006",
            "client_id": "usr-client-nisha",
            "client_name": "Nisha Reddy",
            "client_email": "nisha.reddy@example.com",
            "client_phone": "+91 98804 22190",
            "photographer_id": "ph-vikram",
            "photographer_name": "Vikramaditya Rao",
            "studio_name": "Solis Courtyard",
            "slot_id": "slt-vikram-past-02",
            "slot_key": f"{(today - timedelta(days=12)).isoformat()}#16:30",
            "event_date": (today - timedelta(days=12)).isoformat(),
            "start_time": "16:30",
            "end_time": "18:30",
            "event_type": "Destination",
            "package_name": "Golden Hour Couple",
            "location": "Assagao Heritage Villa, Goa",
            "notes": "Intimate anniversary portraits in courtyard & terrace.",
            "total_amount": 24000,
            "deposit_amount": 7200,
            "status": "completed",
            "created_at": now_iso,
            "updated_at": now_iso,
        },
    ]

    reviews = [
        {
            "review_id": "rev-001",
            "photographer_id": "ph-ananya",
            "author_name": "Kavya & Siddharth",
            "rating": 5,
            "comment": "Every image looks like a still from a classic film. Calm direction and quick gallery delivery.",
            "created_at": (today - timedelta(days=18)).isoformat(),
        },
        {
            "review_id": "rev-002",
            "photographer_id": "ph-ananya",
            "author_name": "Rhea Banerjee",
            "rating": 5,
            "comment": "Ananya captured the golden hour courtyard light flawlessly without ever interrupting the moment.",
            "created_at": (today - timedelta(days=34)).isoformat(),
        },
        {
            "review_id": "rev-003",
            "photographer_id": "ph-ananya",
            "author_name": "Tanvi & Arjun",
            "rating": 4.8,
            "comment": "Thoughtful communication from booking confirmation to final album proofing.",
            "created_at": (today - timedelta(days=52)).isoformat(),
        },
        {
            "review_id": "rev-004",
            "photographer_id": "ph-rohan",
            "author_name": "Siddhant Verma",
            "rating": 5,
            "comment": "I usually hate being photographed, yet Rohan made the studio session effortless and natural.",
            "created_at": (today - timedelta(days=11)).isoformat(),
        },
        {
            "review_id": "rev-005",
            "photographer_id": "ph-rohan",
            "author_name": "Divya Menon",
            "rating": 4.8,
            "comment": "Warm tones, crisp focus, and received my press headshots in under 48 hours.",
            "created_at": (today - timedelta(days=27)).isoformat(),
        },
        {
            "review_id": "rev-006",
            "photographer_id": "ph-meera",
            "author_name": "Soraia Textiles",
            "rating": 4.8,
            "comment": "Elevated our autumn linen lookbook beyond expectations. Exceptional eye for architecture.",
            "created_at": (today - timedelta(days=15)).isoformat(),
        },
        {
            "review_id": "rev-007",
            "photographer_id": "ph-kabir",
            "author_name": "Aria Design Council",
            "rating": 4.9,
            "comment": "Seamless low-light gala coverage. Delivered press-ready selects the very same night.",
            "created_at": (today - timedelta(days=9)).isoformat(),
        },
        {
            "review_id": "rev-008",
            "photographer_id": "ph-priya",
            "author_name": "Kama Botanicals",
            "rating": 4.8,
            "comment": "The travertine shadows and amber glass reflections sold out our launch page.",
            "created_at": (today - timedelta(days=6)).isoformat(),
        },
        {
            "review_id": "rev-009",
            "photographer_id": "ph-vikram",
            "author_name": "Nisha Reddy",
            "rating": 5,
            "comment": "Unforgettable courtyard session in Goa. Every frame feels timeless and unforced.",
            "created_at": (today - timedelta(days=10)).isoformat(),
        },
    ]

    notifications = [
        {
            "notification_id": "ntf-2001",
            "created_at": now_iso,
            "event_type": "BOOKING_CONFIRMED",
            "recipient": "aarav.mehta@example.com",
            "recipient_role": "client",
            "subject": "CaptureMoments: Booking Confirmed — Marigold & Light Studio",
            "message": f"Your Wedding session (bk-1001) with Ananya Deshmukh on {s1['date']} at {s1['start_time']} is confirmed.",
            "booking_id": "bk-1001",
            "channel": "local-simulation",
            "sns_message_id": "local-sim-bk1001-confirm",
            "status": "simulated",
        },
        {
            "notification_id": "ntf-2002",
            "created_at": now_iso,
            "event_type": "BOOKING_CREATED",
            "recipient": "rohan@capturemoments.studio",
            "recipient_role": "photographer",
            "subject": "CaptureMoments: New Booking Request — bk-1002",
            "message": f"Nisha Reddy requested Creative Portfolio on {s2['date']} ({s2['start_time']}–{s2['end_time']}). Please review.",
            "booking_id": "bk-1002",
            "channel": "local-simulation",
            "sns_message_id": "local-sim-bk1002-new",
            "status": "simulated",
        },
        {
            "notification_id": "ntf-2003",
            "created_at": now_iso,
            "event_type": "BOOKING_CONFIRMED",
            "recipient": "nisha.reddy@example.com",
            "recipient_role": "client",
            "subject": "CaptureMoments: Booking Confirmed — Atelier K Editorial",
            "message": f"Meera Krishnan confirmed Capsule Lookbook (bk-1003) for {s3['date']} at {s3['start_time']}.",
            "booking_id": "bk-1003",
            "channel": "local-simulation",
            "sns_message_id": "local-sim-bk1003-confirm",
            "status": "simulated",
        },
        {
            "notification_id": "ntf-2004",
            "created_at": now_iso,
            "event_type": "BOOKING_COMPLETED",
            "recipient": "aarav.mehta@example.com",
            "recipient_role": "client",
            "subject": "CaptureMoments: Shoot Completed — Share Your Review",
            "message": "Your Product session (bk-1005) with Priya Nair is complete. Leave a review to help future clients.",
            "booking_id": "bk-1005",
            "channel": "local-simulation",
            "sns_message_id": "local-sim-bk1005-done",
            "status": "simulated",
        },
    ]

    return {
        "meta": {
            "platform": "CaptureMoments",
            "schema_version": 1,
            "seeded_at": now_iso,
        },
        "users": users,
        "photographers": photographers,
        "availability": availability,
        "bookings": bookings,
        "reviews": reviews,
        "notifications": notifications,
    }


# ---------------------------------------------------------------------------
# Dual-Mode Repository (AWS DynamoDB/SNS/CloudWatch vs Local JSON Store)
# ---------------------------------------------------------------------------


class CaptureMomentsStore:
    """Unified repository abstracting AWS DynamoDB/SNS and persistent local JSON mode."""

    def __init__(self) -> None:
        self._lock = threading.RLock()
        self.mode = "local"
        self.aws_status_detail = "Running in Local Demo Mode (instance/demo_data.json)."
        self.dynamodb = None
        self.tables: dict[str, Any] = {}
        self.sns_client = None
        self.cloudwatch_client = None
        self._init_backend()

    def _init_backend(self) -> None:
        if STORAGE_MODE_CONFIG == "local":
            self.mode = "local"
            self.aws_status_detail = "Local Demo Mode forced via STORAGE_MODE=local."
            self._ensure_local_file()
            return

        if not BOTO3_AVAILABLE:
            self.mode = "local"
            self.aws_status_detail = "Boto3 unavailable; running in Local Demo Mode."
            self._ensure_local_file()
            return

        try:
            cfg = BotoConfig(
                region_name=AWS_REGION,
                connect_timeout=2,
                read_timeout=3,
                retries={"max_attempts": 1},
            )
            ddb = boto3.resource("dynamodb", config=cfg)
            ddb_client = boto3.client("dynamodb", config=cfg)
            # Verify access to core photographers table using IAM role / default chain
            ddb_client.describe_table(TableName=TABLE_NAMES["photographers"])
            self.dynamodb = ddb
            self.tables = {key: ddb.Table(name) for key, name in TABLE_NAMES.items()}
            self.sns_client = boto3.client("sns", config=cfg)
            self.cloudwatch_client = boto3.client("cloudwatch", config=cfg)
            telemetry.configure_cloudwatch(self.cloudwatch_client)
            self.mode = "aws"
            self.aws_status_detail = f"Connected to Amazon DynamoDB in {AWS_REGION} via IAM credential chain."
            logger.info("CaptureMoments initialized in AWS mode (%s)", AWS_REGION)
        except (NoCredentialsError, ClientError, BotoCoreError, Exception) as exc:
            if STORAGE_MODE_CONFIG == "aws":
                logger.error("AWS mode requested but unavailable: %s", exc)
                self.aws_status_detail = (
                    f"AWS mode unavailable ({type(exc).__name__}). Falling back to Local Demo Mode."
                )
            else:
                self.aws_status_detail = (
                    f"No active AWS IAM role/tables detected ({type(exc).__name__}); "
                    "running safely in Local Demo Mode."
                )
            self.mode = "local"
            self._ensure_local_file()

    def _ensure_local_file(self) -> None:
        with self._lock:
            if not os.path.exists(DEMO_DATA_PATH):
                self._write_local(build_seed_data())
                logger.info("Seeded local demo database at %s", DEMO_DATA_PATH)
            else:
                try:
                    with open(DEMO_DATA_PATH, "r", encoding="utf-8") as f:
                        data = json.load(f)
                    if not isinstance(data, dict) or "photographers" not in data:
                        self._write_local(build_seed_data())
                except (OSError, json.JSONDecodeError):
                    self._write_local(build_seed_data())

    def _read_local(self) -> dict[str, Any]:
        with self._lock:
            self._ensure_local_file()
            with open(DEMO_DATA_PATH, "r", encoding="utf-8") as f:
                return json.load(f)

    def _write_local(self, data: dict[str, Any]) -> None:
        with self._lock:
            tmp_path = DEMO_DATA_PATH + ".tmp"
            with open(tmp_path, "w", encoding="utf-8") as f:
                json.dump(data, f, indent=2)
            os.replace(tmp_path, DEMO_DATA_PATH)

    # --- Generic scan helper for AWS ---
    def _aws_scan_all(self, table_key: str) -> list[dict[str, Any]]:
        table = self.tables[table_key]
        items: list[dict[str, Any]] = []
        resp = table.scan()
        items.extend(from_dynamo(resp.get("Items", [])))
        while "LastEvaluatedKey" in resp:
            resp = table.scan(ExclusiveStartKey=resp["LastEvaluatedKey"])
            items.extend(from_dynamo(resp.get("Items", [])))
        return items

    # --- Users ---
    def list_users(self) -> list[dict[str, Any]]:
        if self.mode == "aws":
            return self._aws_scan_all("users")
        return list(self._read_local().get("users", []))

    def get_user_by_email(self, email: str) -> dict[str, Any] | None:
        norm = email.strip().lower()
        for u in self.list_users():
            if u.get("email", "").lower() == norm:
                return u
        return None

    def get_user_by_id(self, user_id: str) -> dict[str, Any] | None:
        if self.mode == "aws":
            resp = self.tables["users"].get_item(Key={"user_id": user_id})
            item = resp.get("Item")
            return from_dynamo(item) if item else None
        for u in self._read_local().get("users", []):
            if u.get("user_id") == user_id:
                return u
        return None

    def save_user(self, user: dict[str, Any]) -> dict[str, Any]:
        if self.mode == "aws":
            self.tables["users"].put_item(Item=to_dynamo(user))
            return user
        with self._lock:
            data = self._read_local()
            users = data.setdefault("users", [])
            for idx, existing in enumerate(users):
                if existing.get("user_id") == user["user_id"]:
                    users[idx] = user
                    break
            else:
                users.append(user)
            self._write_local(data)
        return user

    # --- Photographers ---
    def list_photographers(self) -> list[dict[str, Any]]:
        if self.mode == "aws":
            return self._aws_scan_all("photographers")
        return list(self._read_local().get("photographers", []))

    def get_photographer(self, photographer_id: str) -> dict[str, Any] | None:
        if self.mode == "aws":
            resp = self.tables["photographers"].get_item(Key={"photographer_id": photographer_id})
            item = resp.get("Item")
            return from_dynamo(item) if item else None
        for p in self._read_local().get("photographers", []):
            if p.get("photographer_id") == photographer_id:
                return p
        return None

    def save_photographer(self, photographer: dict[str, Any]) -> dict[str, Any]:
        if self.mode == "aws":
            self.tables["photographers"].put_item(Item=to_dynamo(photographer))
            return photographer
        with self._lock:
            data = self._read_local()
            items = data.setdefault("photographers", [])
            for idx, existing in enumerate(items):
                if existing.get("photographer_id") == photographer["photographer_id"]:
                    items[idx] = photographer
                    break
            else:
                items.append(photographer)
            self._write_local(data)
        return photographer

    def delete_photographer(self, photographer_id: str) -> bool:
        if self.mode == "aws":
            self.tables["photographers"].delete_item(Key={"photographer_id": photographer_id})
            return True
        with self._lock:
            data = self._read_local()
            before = len(data.get("photographers", []))
            data["photographers"] = [
                p for p in data.get("photographers", []) if p.get("photographer_id") != photographer_id
            ]
            data["availability"] = [
                s for s in data.get("availability", []) if s.get("photographer_id") != photographer_id
            ]
            if len(data["photographers"]) < before:
                self._write_local(data)
                return True
            return False

    # --- Availability ---
    def list_availability(self, photographer_id: str | None = None) -> list[dict[str, Any]]:
        if self.mode == "aws":
            if photographer_id:
                from boto3.dynamodb.conditions import Key

                resp = self.tables["availability"].query(
                    KeyConditionExpression=Key("photographer_id").eq(photographer_id)
                )
                return from_dynamo(resp.get("Items", []))
            return self._aws_scan_all("availability")
        items = list(self._read_local().get("availability", []))
        if photographer_id:
            items = [s for s in items if s.get("photographer_id") == photographer_id]
        return items

    def get_slot_by_id(self, slot_id: str) -> dict[str, Any] | None:
        for s in self.list_availability():
            if s.get("slot_id") == slot_id:
                return s
        return None

    def save_slot(self, slot: dict[str, Any]) -> dict[str, Any]:
        if self.mode == "aws":
            self.tables["availability"].put_item(Item=to_dynamo(slot))
            return slot
        with self._lock:
            data = self._read_local()
            items = data.setdefault("availability", [])
            for idx, existing in enumerate(items):
                if (
                    existing.get("slot_id") == slot["slot_id"]
                    or (
                        existing.get("photographer_id") == slot["photographer_id"]
                        and existing.get("slot_key") == slot["slot_key"]
                    )
                ):
                    items[idx] = slot
                    break
            else:
                items.append(slot)
            self._write_local(data)
        return slot

    def delete_slot(self, slot_id: str) -> tuple[bool, str]:
        if self.mode == "aws":
            slot = self.get_slot_by_id(slot_id)
            if not slot:
                return False, "Slot not found."
            if slot.get("status") == "booked":
                return False, "Cannot delete a booked slot. Cancel or reschedule the booking first."
            self.tables["availability"].delete_item(
                Key={"photographer_id": slot["photographer_id"], "slot_key": slot["slot_key"]}
            )
            return True, "Deleted"
        with self._lock:
            data = self._read_local()
            items = data.get("availability", [])
            target = next((s for s in items if s.get("slot_id") == slot_id), None)
            if not target:
                return False, "Slot not found."
            if target.get("status") == "booked":
                return False, "Cannot delete a booked slot. Cancel or reschedule the booking first."
            data["availability"] = [s for s in items if s.get("slot_id") != slot_id]
            self._write_local(data)
            return True, "Deleted"

    # --- Bookings ---
    def list_bookings(self) -> list[dict[str, Any]]:
        if self.mode == "aws":
            return self._aws_scan_all("bookings")
        return list(self._read_local().get("bookings", []))

    def get_booking(self, booking_id: str) -> dict[str, Any] | None:
        if self.mode == "aws":
            resp = self.tables["bookings"].get_item(Key={"booking_id": booking_id})
            item = resp.get("Item")
            return from_dynamo(item) if item else None
        for b in self._read_local().get("bookings", []):
            if b.get("booking_id") == booking_id:
                return b
        return None

    def create_booking_atomic(
        self, booking: dict[str, Any], slot: dict[str, Any]
    ) -> tuple[bool, str]:
        """Reserves the availability slot atomically and persists the booking."""
        if self.mode == "aws":
            try:
                self.tables["availability"].update_item(
                    Key={"photographer_id": slot["photographer_id"], "slot_key": slot["slot_key"]},
                    UpdateExpression="SET #st = :booked, booking_id = :bid, updated_at = :ts",
                    ConditionExpression="#st = :avail",
                    ExpressionAttributeNames={"#st": "status"},
                    ExpressionAttributeValues={
                        ":booked": "booked",
                        ":avail": "available",
                        ":bid": booking["booking_id"],
                        ":ts": utc_now_iso(),
                    },
                )
            except ClientError as exc:
                if exc.response.get("Error", {}).get("Code") == "ConditionalCheckFailedException":
                    return False, "This time slot was just reserved by another client. Please select a different slot."
                raise
            self.tables["bookings"].put_item(Item=to_dynamo(booking))
            return True, "Booked"

        with self._lock:
            data = self._read_local()
            for s in data.setdefault("availability", []):
                if s.get("slot_id") == slot["slot_id"]:
                    if s.get("status") != "available":
                        return False, "This time slot is no longer available. Please choose another slot."
                    s["status"] = "booked"
                    s["booking_id"] = booking["booking_id"]
                    s["updated_at"] = utc_now_iso()
                    break
            else:
                return False, "Selected time slot could not be found."
            data.setdefault("bookings", []).insert(0, booking)
            self._write_local(data)
            return True, "Booked"

    def save_booking(self, booking: dict[str, Any]) -> dict[str, Any]:
        if self.mode == "aws":
            self.tables["bookings"].put_item(Item=to_dynamo(booking))
            return booking
        with self._lock:
            data = self._read_local()
            items = data.setdefault("bookings", [])
            for idx, existing in enumerate(items):
                if existing.get("booking_id") == booking["booking_id"]:
                    items[idx] = booking
                    break
            else:
                items.insert(0, booking)
            self._write_local(data)
        return booking

    def release_slot(self, photographer_id: str, slot_key: str, booking_id: str) -> None:
        if self.mode == "aws":
            try:
                self.tables["availability"].update_item(
                    Key={"photographer_id": photographer_id, "slot_key": slot_key},
                    UpdateExpression="SET #st = :avail, booking_id = :none_val, updated_at = :ts",
                    ConditionExpression="booking_id = :bid",
                    ExpressionAttributeNames={"#st": "status"},
                    ExpressionAttributeValues={
                        ":avail": "available",
                        ":none_val": None,
                        ":bid": booking_id,
                        ":ts": utc_now_iso(),
                    },
                )
            except ClientError:
                pass
            return
        with self._lock:
            data = self._read_local()
            for s in data.get("availability", []):
                if s.get("photographer_id") == photographer_id and s.get("slot_key") == slot_key:
                    if s.get("booking_id") == booking_id:
                        s["status"] = "available"
                        s["booking_id"] = None
                        s["updated_at"] = utc_now_iso()
                        self._write_local(data)
                    break

    def delete_booking(self, booking_id: str) -> bool:
        booking = self.get_booking(booking_id)
        if not booking:
            return False
        if booking.get("status") in ("pending", "confirmed"):
            self.release_slot(
                booking["photographer_id"], booking.get("slot_key", ""), booking_id
            )
        if self.mode == "aws":
            self.tables["bookings"].delete_item(Key={"booking_id": booking_id})
            return True
        with self._lock:
            data = self._read_local()
            data["bookings"] = [b for b in data.get("bookings", []) if b.get("booking_id") != booking_id]
            self._write_local(data)
            return True

    # --- Reviews ---
    def list_reviews(self, photographer_id: str | None = None) -> list[dict[str, Any]]:
        if self.mode == "aws":
            if photographer_id:
                from boto3.dynamodb.conditions import Key

                resp = self.tables["reviews"].query(
                    KeyConditionExpression=Key("photographer_id").eq(photographer_id)
                )
                return from_dynamo(resp.get("Items", []))
            return self._aws_scan_all("reviews")
        items = list(self._read_local().get("reviews", []))
        if photographer_id:
            items = [r for r in items if r.get("photographer_id") == photographer_id]
        return items

    def save_review(self, review: dict[str, Any]) -> dict[str, Any]:
        if self.mode == "aws":
            self.tables["reviews"].put_item(Item=to_dynamo(review))
        else:
            with self._lock:
                data = self._read_local()
                data.setdefault("reviews", []).insert(0, review)
                self._write_local(data)
        # Recalculate photographer aggregate rating
        reviews = self.list_reviews(review["photographer_id"])
        photographer = self.get_photographer(review["photographer_id"])
        if photographer and reviews:
            avg = round(sum(float(r.get("rating", 5)) for r in reviews) / len(reviews), 1)
            photographer["rating"] = avg
            photographer["review_count"] = len(reviews)
            self.save_photographer(photographer)
        return review

    # --- Notifications (Amazon SNS + local simulation log) ---
    def list_notifications(self) -> list[dict[str, Any]]:
        if self.mode == "aws":
            items = self._aws_scan_all("notifications")
        else:
            items = list(self._read_local().get("notifications", []))
        items.sort(key=lambda x: x.get("created_at", ""), reverse=True)
        return items

    def dispatch_notification(
        self,
        event_type: str,
        recipient: str,
        recipient_role: str,
        subject: str,
        message: str,
        booking_id: str | None = None,
    ) -> dict[str, Any]:
        notification_id = generate_id("ntf")
        now_iso = utc_now_iso()
        channel = "local-simulation"
        status = "simulated"
        sns_message_id = f"local-sim-{uuid.uuid4().hex[:12]}"

        if self.mode == "aws" and self.sns_client and SNS_TOPIC_ARN:
            try:
                resp = self.sns_client.publish(
                    TopicArn=SNS_TOPIC_ARN,
                    Subject=subject[:100],
                    Message=json.dumps(
                        {
                            "event_type": event_type,
                            "recipient": recipient,
                            "recipient_role": recipient_role,
                            "booking_id": booking_id,
                            "message": message,
                            "timestamp": now_iso,
                        }
                    ),
                    MessageAttributes={
                        "event_type": {"DataType": "String", "StringValue": event_type},
                        "recipient_role": {"DataType": "String", "StringValue": recipient_role},
                    },
                )
                channel = "amazon-sns"
                status = "delivered"
                sns_message_id = resp.get("MessageId", sns_message_id)
                telemetry.emit_metric("NotificationSent", 1)
            except (BotoCoreError, ClientError, Exception) as exc:
                logger.warning("Amazon SNS publish failed; logged locally: %s", exc)
                channel = "amazon-sns-fallback"
                status = "failed"
                sns_message_id = f"sns-err-{type(exc).__name__}"
        else:
            logger.info("[LOCAL SNS SIM] %s -> %s (%s): %s", event_type, recipient, subject, message)

        record = {
            "notification_id": notification_id,
            "created_at": now_iso,
            "event_type": event_type,
            "recipient": recipient,
            "recipient_role": recipient_role,
            "subject": subject,
            "message": message,
            "booking_id": booking_id,
            "channel": channel,
            "sns_message_id": sns_message_id,
            "status": status,
        }

        if self.mode == "aws":
            try:
                self.tables["notifications"].put_item(Item=to_dynamo(record))
            except (BotoCoreError, ClientError) as exc:
                logger.warning("Could not persist notification log to DynamoDB: %s", exc)
        else:
            with self._lock:
                data = self._read_local()
                data.setdefault("notifications", []).insert(0, record)
                # Keep log clean and bounded
                data["notifications"] = data["notifications"][:200]
                self._write_local(data)

        return record


store = CaptureMomentsStore()


# ---------------------------------------------------------------------------
# Request Lifecycle & Telemetry Middleware
# ---------------------------------------------------------------------------


@app.before_request
def _start_timer() -> None:
    g.req_start = time.perf_counter()


@app.after_request
def _record_metrics(response: Response) -> Response:
    start = getattr(g, "req_start", None)
    if start is not None and not request.path.startswith("/static/"):
        elapsed_ms = (time.perf_counter() - start) * 1000
        telemetry.record(request.method, request.path, response.status_code, elapsed_ms)
        if request.path.startswith("/api/") and request.path != "/api/health":
            telemetry.emit_metric("ApiLatencyMs", elapsed_ms, "Milliseconds")
            if response.status_code >= 500:
                telemetry.emit_metric("ApiErrorCount", 1)
    # Lightweight security headers
    response.headers.setdefault("X-Content-Type-Options", "nosniff")
    response.headers.setdefault("X-Frame-Options", "SAMEORIGIN")
    response.headers.setdefault("Referrer-Policy", "strict-origin-when-cross-origin")
    return response


def current_user() -> dict[str, Any] | None:
    uid = session.get("user_id")
    if not uid:
        return None
    u = store.get_user_by_id(uid)
    return public_user(u) if u else None


@app.context_processor
def inject_globals() -> dict[str, Any]:
    return {
        "active_user": current_user(),
        "storage_mode": store.mode,
        "specialties": ALLOWED_SPECIALTIES,
    }


def login_required(fn):
    @wraps(fn)
    def wrapper(*args, **kwargs):
        if not current_user():
            return jsonify({"error": "Please sign in to perform this action."}), 401
        return fn(*args, **kwargs)

    return wrapper


# ---------------------------------------------------------------------------
# HTML Page Routes
# ---------------------------------------------------------------------------


@app.route("/favicon.ico")
def favicon():
    return ("", 204)


@app.route("/")
def index():
    return render_template("index.html")


@app.route("/photographers")
def photographers_page():
    return render_template("photographers.html")


@app.route("/photographer/<photographer_id>")
def photographer_detail_page(photographer_id: str):
    photographer = store.get_photographer(photographer_id)
    if not photographer:
        return render_template("photographers.html", missing_message="Photographer studio not found."), 404
    return render_template("photographer_detail.html", photographer_id=photographer_id)


@app.route("/bookings")
def bookings_page():
    return render_template("bookings.html")


@app.route("/schedule")
def schedule_page():
    return render_template("schedule.html")


@app.route("/notifications")
def notifications_page():
    return render_template("notifications.html")


@app.route("/auth")
@app.route("/login")
def auth_page():
    if current_user() and request.args.get("switch") != "1":
        return redirect(url_for("bookings_page"))
    return render_template("auth.html")


# ---------------------------------------------------------------------------
# REST API: Health & Platform Telemetry
# ---------------------------------------------------------------------------


@app.route("/api/health", methods=["GET"])
def api_health():
    return jsonify(
        {
            "status": "healthy",
            "service": "CaptureMoments",
            "mode": store.mode,
            "timestamp": utc_now_iso(),
        }
    )


@app.route("/api/status", methods=["GET"])
def api_status():
    bookings = store.list_bookings()
    photographers = store.list_photographers()
    slots = store.list_availability()
    notifications = store.list_notifications()
    users = store.list_users()

    by_status: dict[str, int] = {k: 0 for k in ALLOWED_BOOKING_STATUSES}
    gross_revenue = 0
    for b in bookings:
        st = b.get("status", "pending")
        by_status[st] = by_status.get(st, 0) + 1
        if st in ("confirmed", "completed"):
            gross_revenue += int(b.get("total_amount", 0))

    available_slots = sum(1 for s in slots if s.get("status") == "available")
    booked_slots = sum(1 for s in slots if s.get("status") == "booked")

    return jsonify(
        {
            "platform": "CaptureMoments",
            "mode": store.mode,
            "mode_label": "AWS Cloud Mode" if store.mode == "aws" else "Local Demo Mode",
            "aws_detail": store.aws_status_detail,
            "aws_region": AWS_REGION,
            "dynamodb_tables": TABLE_NAMES,
            "sns_topic_configured": bool(SNS_TOPIC_ARN),
            "sns_topic_arn": SNS_TOPIC_ARN or "Not configured (local SNS simulation active)",
            "iam_auth_method": "EC2 IAM Instance Profile / Boto3 Default Chain",
            "metrics": {
                "photographers": len(photographers),
                "clients": sum(1 for u in users if u.get("role") == "client"),
                "bookings_total": len(bookings),
                "bookings_by_status": by_status,
                "confirmed_revenue": gross_revenue,
                "available_slots": available_slots,
                "booked_slots": booked_slots,
                "notifications_sent": len(notifications),
            },
            "cloudwatch": telemetry.snapshot(),
        }
    )


# ---------------------------------------------------------------------------
# REST API: Authentication & Profile
# ---------------------------------------------------------------------------


@app.route("/api/auth/me", methods=["GET"])
def api_auth_me():
    user = current_user()
    return jsonify({"authenticated": bool(user), "user": user, "mode": store.mode})


@app.route("/api/auth/register", methods=["POST"])
def api_auth_register():
    payload = request.get_json(silent=True) or {}
    name = str(payload.get("name", "")).strip()
    email = str(payload.get("email", "")).strip().lower()
    phone = str(payload.get("phone", "")).strip()
    password = str(payload.get("password", ""))
    role = str(payload.get("role", "client")).strip().lower()
    city = str(payload.get("city", "Mumbai")).strip() or "Mumbai"

    if len(name) < 2:
        return jsonify({"error": "Please enter your full name."}), 400
    if not validate_email(email):
        return jsonify({"error": "Please enter a valid email address."}), 400
    if len(password) < 6:
        return jsonify({"error": "Password must be at least 6 characters long."}), 400
    if role not in ("client", "photographer"):
        role = "client"
    if store.get_user_by_email(email):
        return jsonify({"error": "An account with this email already exists."}), 409

    user_id = generate_id("usr")
    now_iso = utc_now_iso()
    user: dict[str, Any] = {
        "user_id": user_id,
        "name": name,
        "email": email,
        "phone": phone,
        "role": role,
        "city": city,
        "notify_email": True,
        "password_hash": generate_password_hash(password),
        "created_at": now_iso,
    }

    if role == "photographer":
        pid = generate_id("ph")
        specialty = str(payload.get("specialty", "Portrait")).strip()
        if specialty not in ALLOWED_SPECIALTIES:
            specialty = "Portrait"
        studio_name = str(payload.get("studio_name", f"{name} Studio")).strip() or f"{name} Studio"
        hourly_rate = max(1500, int(payload.get("hourly_rate", 7000) or 7000))
        cover_map = {
            "Wedding": "/static/images/photographer_wedding.jpg",
            "Portrait": "/static/images/photographer_portrait.jpg",
            "Fashion": "/static/images/photographer_fashion.jpg",
            "Event": "/static/images/photographer_event.jpg",
            "Product": "/static/images/photographer_product.jpg",
            "Destination": "/static/images/hero_studio.jpg",
        }
        cover = cover_map.get(specialty, "/static/images/photographer_portrait.jpg")
        photographer = {
            "photographer_id": pid,
            "name": name,
            "studio_name": studio_name,
            "specialty": specialty,
            "secondary_specialties": [],
            "city": city,
            "experience_years": 3,
            "hourly_rate": hourly_rate,
            "rating": 5.0,
            "review_count": 0,
            "completed_shoots": 0,
            "response_time": "Within 3 hours",
            "featured": False,
            "verified": True,
            "email": email,
            "phone": phone,
            "bio": str(payload.get("bio", "")).strip()
            or f"Independent {specialty.lower()} photographer based in {city}.",
            "equipment": "Full-frame mirrorless system & natural light kit",
            "cover_image": cover,
            "portfolio_images": [cover],
            "packages": [
                {
                    "name": "Essential Session",
                    "duration_hours": 2,
                    "price": hourly_rate * 2,
                    "deliverables": "30 edited high-res photographs, online gallery",
                },
                {
                    "name": "Signature Session",
                    "duration_hours": 4,
                    "price": int(hourly_rate * 3.8),
                    "deliverables": "85 edited photos, wardrobe guidance, 5-day delivery",
                },
            ],
            "created_at": now_iso,
        }
        store.save_photographer(photographer)
        user["photographer_id"] = pid
        # Seed 3 upcoming open slots so new studio is immediately bookable
        today = date.today()
        for d_off in (2, 4, 6):
            s_date = (today + timedelta(days=d_off)).isoformat()
            store.save_slot(
                {
                    "slot_id": generate_id("slt"),
                    "photographer_id": pid,
                    "slot_key": f"{s_date}#10:00",
                    "date": s_date,
                    "start_time": "10:00",
                    "end_time": "12:00",
                    "status": "available",
                    "booking_id": None,
                    "updated_at": now_iso,
                }
            )

    store.save_user(user)
    session["user_id"] = user_id

    store.dispatch_notification(
        event_type="ACCOUNT_CREATED",
        recipient=email,
        recipient_role=role,
        subject="Welcome to CaptureMoments",
        message=f"Hello {name}, your {role} account is ready on CaptureMoments.",
    )
    return jsonify({"user": public_user(user), "message": "Account created successfully."}), 201


@app.route("/api/auth/login", methods=["POST"])
def api_auth_login():
    payload = request.get_json(silent=True) or {}
    email = str(payload.get("email", "")).strip().lower()
    password = str(payload.get("password", ""))
    if not validate_email(email) or not password:
        return jsonify({"error": "Email and password are required."}), 400

    user = store.get_user_by_email(email)
    if not user or not check_password_hash(user.get("password_hash", ""), password):
        return jsonify({"error": "Invalid email or password."}), 401

    session["user_id"] = user["user_id"]
    return jsonify({"user": public_user(user), "message": f"Welcome back, {user['name']}."})


@app.route("/api/auth/logout", methods=["POST"])
def api_auth_logout():
    session.clear()
    return jsonify({"message": "Signed out successfully."})


# ---------------------------------------------------------------------------
# REST API: Photographers CRUD
# ---------------------------------------------------------------------------


@app.route("/api/photographers", methods=["GET"])
def api_list_photographers():
    items = store.list_photographers()
    all_slots = store.list_availability()

    available_by_ph: dict[str, list[dict[str, Any]]] = {}
    for s in all_slots:
        if s.get("status") == "available" and s.get("date", "") >= date.today().isoformat():
            available_by_ph.setdefault(s["photographer_id"], []).append(s)

    specialty = request.args.get("specialty", "").strip()
    city = request.args.get("city", "").strip().lower()
    q = request.args.get("q", "").strip().lower()
    target_date = request.args.get("date", "").strip()
    featured_only = request.args.get("featured", "").strip().lower() == "true"
    sort_by = request.args.get("sort", "featured").strip()

    try:
        max_rate = float(request.args["max_rate"]) if request.args.get("max_rate") else None
    except ValueError:
        max_rate = None
    try:
        min_rating = float(request.args["min_rating"]) if request.args.get("min_rating") else None
    except ValueError:
        min_rating = None

    filtered: list[dict[str, Any]] = []
    for p in items:
        ph_slots = sorted(
            available_by_ph.get(p["photographer_id"], []), key=lambda x: x.get("slot_key", "")
        )
        if specialty and specialty.lower() != "all":
            specs = [p.get("specialty", "").lower()] + [
                s.lower() for s in p.get("secondary_specialties", [])
            ]
            if specialty.lower() not in specs:
                continue
        if city and city != "all" and city not in p.get("city", "").lower():
            continue
        if q:
            haystack = " ".join(
                [
                    p.get("name", ""),
                    p.get("studio_name", ""),
                    p.get("specialty", ""),
                    p.get("city", ""),
                    p.get("bio", ""),
                ]
            ).lower()
            if q not in haystack:
                continue
        if max_rate is not None and float(p.get("hourly_rate", 0)) > max_rate:
            continue
        if min_rating is not None and float(p.get("rating", 0)) < min_rating:
            continue
        if featured_only and not p.get("featured"):
            continue
        if target_date and not any(s.get("date") == target_date for s in ph_slots):
            continue

        enriched = dict(p)
        enriched["open_slot_count"] = len(ph_slots)
        enriched["next_available"] = (
            f"{ph_slots[0]['date']} · {ph_slots[0]['start_time']}" if ph_slots else None
        )
        filtered.append(enriched)

    if sort_by == "price_asc":
        filtered.sort(key=lambda x: float(x.get("hourly_rate", 0)))
    elif sort_by == "price_desc":
        filtered.sort(key=lambda x: float(x.get("hourly_rate", 0)), reverse=True)
    elif sort_by == "rating":
        filtered.sort(key=lambda x: float(x.get("rating", 0)), reverse=True)
    elif sort_by == "availability":
        filtered.sort(key=lambda x: x.get("open_slot_count", 0), reverse=True)
    else:
        filtered.sort(
            key=lambda x: (bool(x.get("featured")), float(x.get("rating", 0))), reverse=True
        )

    cities = sorted({p.get("city", "") for p in items if p.get("city")})
    return jsonify(
        {
            "photographers": filtered,
            "count": len(filtered),
            "cities": cities,
            "specialties": ALLOWED_SPECIALTIES,
        }
    )


@app.route("/api/photographers/<photographer_id>", methods=["GET"])
def api_get_photographer(photographer_id: str):
    photographer = store.get_photographer(photographer_id)
    if not photographer:
        return jsonify({"error": "Photographer not found."}), 404
    slots = sorted(
        store.list_availability(photographer_id), key=lambda x: x.get("slot_key", "")
    )
    reviews = sorted(
        store.list_reviews(photographer_id), key=lambda x: x.get("created_at", ""), reverse=True
    )
    return jsonify(
        {
            "photographer": photographer,
            "availability": slots,
            "reviews": reviews,
        }
    )


@app.route("/api/photographers", methods=["POST"])
@login_required
def api_create_photographer():
    user = current_user()
    if not user or user.get("role") != "admin":
        return jsonify({"error": "Only platform administrators can add studios directly."}), 403
    payload = request.get_json(silent=True) or {}
    name = str(payload.get("name", "")).strip()
    studio_name = str(payload.get("studio_name", "")).strip()
    specialty = str(payload.get("specialty", "Portrait")).strip()
    city = str(payload.get("city", "Mumbai")).strip()
    email = str(payload.get("email", "")).strip().lower()
    if not name or not studio_name or not validate_email(email):
        return jsonify({"error": "Name, studio name, and a valid email are required."}), 400
    try:
        hourly_rate = max(1000, int(payload.get("hourly_rate", 8000)))
    except (TypeError, ValueError):
        return jsonify({"error": "Hourly rate must be a valid number."}), 400

    cover_map = {
        "Wedding": "/static/images/photographer_wedding.jpg",
        "Portrait": "/static/images/photographer_portrait.jpg",
        "Fashion": "/static/images/photographer_fashion.jpg",
        "Event": "/static/images/photographer_event.jpg",
        "Product": "/static/images/photographer_product.jpg",
        "Destination": "/static/images/hero_studio.jpg",
    }
    cover = cover_map.get(specialty, "/static/images/photographer_portrait.jpg")
    photographer = {
        "photographer_id": generate_id("ph"),
        "name": name,
        "studio_name": studio_name,
        "specialty": specialty if specialty in ALLOWED_SPECIALTIES else "Portrait",
        "secondary_specialties": [],
        "city": city,
        "experience_years": int(payload.get("experience_years", 4) or 4),
        "hourly_rate": hourly_rate,
        "rating": 5.0,
        "review_count": 0,
        "completed_shoots": 0,
        "response_time": "Within 2 hours",
        "featured": bool(payload.get("featured", False)),
        "verified": True,
        "email": email,
        "phone": str(payload.get("phone", "")).strip(),
        "bio": str(payload.get("bio", "")).strip() or f"{studio_name} specializing in {specialty}.",
        "equipment": str(payload.get("equipment", "Professional mirrorless system")).strip(),
        "cover_image": cover,
        "portfolio_images": [cover],
        "packages": [
            {
                "name": "Standard Session",
                "duration_hours": 2,
                "price": hourly_rate * 2,
                "deliverables": "40 edited high-resolution images",
            },
            {
                "name": "Extended Session",
                "duration_hours": 5,
                "price": int(hourly_rate * 4.5),
                "deliverables": "120 edited images with priority turnaround",
            },
        ],
        "created_at": utc_now_iso(),
    }
    store.save_photographer(photographer)
    return jsonify({"photographer": photographer, "message": "Photographer profile created."}), 201


@app.route("/api/photographers/<photographer_id>", methods=["PUT"])
@login_required
def api_update_photographer(photographer_id: str):
    user = current_user()
    photographer = store.get_photographer(photographer_id)
    if not photographer:
        return jsonify({"error": "Photographer not found."}), 404
    if not user or (
        user.get("role") != "admin" and user.get("photographer_id") != photographer_id
    ):
        return jsonify({"error": "You do not have permission to edit this studio profile."}), 403

    payload = request.get_json(silent=True) or {}
    for field in ("name", "studio_name", "city", "bio", "equipment", "phone", "response_time"):
        if field in payload and str(payload[field]).strip():
            photographer[field] = str(payload[field]).strip()
    if "specialty" in payload and payload["specialty"] in ALLOWED_SPECIALTIES:
        photographer["specialty"] = payload["specialty"]
    if "hourly_rate" in payload:
        try:
            photographer["hourly_rate"] = max(1000, int(payload["hourly_rate"]))
        except (TypeError, ValueError):
            return jsonify({"error": "Hourly rate must be a valid integer."}), 400
    if "experience_years" in payload:
        try:
            photographer["experience_years"] = max(0, int(payload["experience_years"]))
        except (TypeError, ValueError):
            pass

    store.save_photographer(photographer)
    return jsonify({"photographer": photographer, "message": "Studio profile updated."})


@app.route("/api/photographers/<photographer_id>", methods=["DELETE"])
@login_required
def api_delete_photographer(photographer_id: str):
    user = current_user()
    if not user or user.get("role") != "admin":
        return jsonify({"error": "Admin access required."}), 403
    if not store.delete_photographer(photographer_id):
        return jsonify({"error": "Photographer not found."}), 404
    return jsonify({"message": "Photographer removed."})


# ---------------------------------------------------------------------------
# REST API: Availability Schedule CRUD
# ---------------------------------------------------------------------------


@app.route("/api/availability", methods=["GET"])
def api_list_availability():
    photographer_id = request.args.get("photographer_id", "").strip() or None
    date_filter = request.args.get("date", "").strip()
    status_filter = request.args.get("status", "").strip().lower()

    slots = store.list_availability(photographer_id)
    if date_filter:
        slots = [s for s in slots if s.get("date") == date_filter]
    if status_filter and status_filter != "all":
        slots = [s for s in slots if s.get("status") == status_filter]
    slots.sort(key=lambda x: x.get("slot_key", ""))
    return jsonify({"slots": slots, "count": len(slots), "presets": TIME_SLOTS_PRESET})


@app.route("/api/availability", methods=["POST"])
@login_required
def api_create_availability():
    user = current_user()
    payload = request.get_json(silent=True) or {}
    photographer_id = str(payload.get("photographer_id", "")).strip()
    if not photographer_id:
        photographer_id = user.get("photographer_id", "") if user else ""

    if not photographer_id or not store.get_photographer(photographer_id):
        return jsonify({"error": "Please select a valid photographer profile."}), 400
    if not user or (
        user.get("role") != "admin" and user.get("photographer_id") != photographer_id
    ):
        return jsonify({"error": "Not authorized to modify this photographer's schedule."}), 403

    slot_date = str(payload.get("date", "")).strip()
    start_time = str(payload.get("start_time", "")).strip()
    end_time = str(payload.get("end_time", "")).strip()
    days_count = 1
    try:
        days_count = min(14, max(1, int(payload.get("repeat_days", 1) or 1)))
    except (TypeError, ValueError):
        days_count = 1

    try:
        parsed_date = date.fromisoformat(slot_date)
    except ValueError:
        return jsonify({"error": "Please provide a valid date (YYYY-MM-DD)."}), 400
    if not re.match(r"^\d{2}:\d{2}$", start_time) or not re.match(r"^\d{2}:\d{2}$", end_time):
        return jsonify({"error": "Please provide valid HH:MM start and end times."}), 400
    if end_time <= start_time:
        return jsonify({"error": "End time must be after start time."}), 400

    existing_keys = {s["slot_key"] for s in store.list_availability(photographer_id)}
    created: list[dict[str, Any]] = []
    skipped = 0
    now_iso = utc_now_iso()

    for offset in range(days_count):
        d_str = (parsed_date + timedelta(days=offset)).isoformat()
        slot_key = f"{d_str}#{start_time}"
        if slot_key in existing_keys:
            skipped += 1
            continue
        slot = {
            "slot_id": generate_id("slt"),
            "photographer_id": photographer_id,
            "slot_key": slot_key,
            "date": d_str,
            "start_time": start_time,
            "end_time": end_time,
            "status": "available",
            "booking_id": None,
            "updated_at": now_iso,
        }
        store.save_slot(slot)
        created.append(slot)
        existing_keys.add(slot_key)

    if not created:
        return jsonify({"error": "All requested time slots already exist."}), 409

    msg = f"Added {len(created)} open time slot(s)."
    if skipped:
        msg += f" ({skipped} duplicate(s) skipped.)"
    return jsonify({"slots": created, "message": msg}), 201


@app.route("/api/availability/<slot_id>", methods=["PUT"])
@login_required
def api_update_availability(slot_id: str):
    user = current_user()
    slot = store.get_slot_by_id(slot_id)
    if not slot:
        return jsonify({"error": "Slot not found."}), 404
    if not user or (
        user.get("role") != "admin" and user.get("photographer_id") != slot["photographer_id"]
    ):
        return jsonify({"error": "Not authorized to modify this slot."}), 403
    if slot.get("status") == "booked":
        return jsonify({"error": "Booked slots cannot be blocked. Manage the booking instead."}), 409

    payload = request.get_json(silent=True) or {}
    new_status = str(payload.get("status", "")).strip().lower()
    if new_status not in ("available", "blocked"):
        new_status = "blocked" if slot.get("status") == "available" else "available"
    slot["status"] = new_status
    slot["updated_at"] = utc_now_iso()
    store.save_slot(slot)
    return jsonify({"slot": slot, "message": f"Slot marked as {new_status}."})


@app.route("/api/availability/<slot_id>", methods=["DELETE"])
@login_required
def api_delete_availability(slot_id: str):
    user = current_user()
    slot = store.get_slot_by_id(slot_id)
    if not slot:
        return jsonify({"error": "Slot not found."}), 404
    if not user or (
        user.get("role") != "admin" and user.get("photographer_id") != slot["photographer_id"]
    ):
        return jsonify({"error": "Not authorized to delete this slot."}), 403
    ok, msg = store.delete_slot(slot_id)
    if not ok:
        return jsonify({"error": msg}), 409
    return jsonify({"message": "Time slot removed."})


# ---------------------------------------------------------------------------
# REST API: Bookings CRUD & Full Lifecycle + SNS Dispatch
# ---------------------------------------------------------------------------


@app.route("/api/bookings", methods=["GET"])
def api_list_bookings():
    user = current_user()
    bookings = store.list_bookings()

    status_filter = request.args.get("status", "").strip().lower()
    photographer_id = request.args.get("photographer_id", "").strip()
    q = request.args.get("q", "").strip().lower()
    scope = request.args.get("scope", "").strip().lower()

    # Role-aware filtering (Admin sees all; photographer sees their studio; client sees own email)
    if user and scope != "all":
        if user.get("role") == "photographer" and user.get("photographer_id"):
            bookings = [b for b in bookings if b.get("photographer_id") == user["photographer_id"]]
        elif user.get("role") == "client":
            bookings = [
                b
                for b in bookings
                if b.get("client_id") == user["user_id"]
                or b.get("client_email", "").lower() == user.get("email", "").lower()
            ]

    if status_filter and status_filter != "all":
        bookings = [b for b in bookings if b.get("status") == status_filter]
    if photographer_id:
        bookings = [b for b in bookings if b.get("photographer_id") == photographer_id]
    if q:
        bookings = [
            b
            for b in bookings
            if q
            in " ".join(
                [
                    b.get("booking_id", ""),
                    b.get("client_name", ""),
                    b.get("client_email", ""),
                    b.get("photographer_name", ""),
                    b.get("studio_name", ""),
                    b.get("location", ""),
                    b.get("event_type", ""),
                ]
            ).lower()
        ]

    bookings.sort(key=lambda x: x.get("event_date", ""), reverse=True)
    return jsonify({"bookings": bookings, "count": len(bookings)})


@app.route("/api/bookings/<booking_id>", methods=["GET"])
def api_get_booking(booking_id: str):
    booking = store.get_booking(booking_id)
    if not booking:
        return jsonify({"error": "Booking not found."}), 404
    return jsonify({"booking": booking})


@app.route("/api/bookings", methods=["POST"])
def api_create_booking():
    payload = request.get_json(silent=True) or {}
    user = current_user()

    photographer_id = str(payload.get("photographer_id", "")).strip()
    slot_id = str(payload.get("slot_id", "")).strip()
    client_name = str(payload.get("client_name") or (user["name"] if user else "")).strip()
    client_email = str(payload.get("client_email") or (user["email"] if user else "")).strip().lower()
    client_phone = str(payload.get("client_phone") or (user.get("phone", "") if user else "")).strip()
    package_name = str(payload.get("package_name", "")).strip()
    location = str(payload.get("location", "")).strip()
    notes = str(payload.get("notes", "")).strip()
    event_type = str(payload.get("event_type", "")).strip()

    photographer = store.get_photographer(photographer_id)
    if not photographer:
        return jsonify({"error": "Selected photographer does not exist."}), 404
    slot = store.get_slot_by_id(slot_id)
    if not slot or slot.get("photographer_id") != photographer_id:
        return jsonify({"error": "Please select a valid available time slot."}), 400
    if slot.get("status") != "available":
        return jsonify({"error": "That time slot is already booked or blocked."}), 409
    if len(client_name) < 2:
        return jsonify({"error": "Please enter the client's full name."}), 400
    if not validate_email(client_email):
        return jsonify({"error": "Please provide a valid email address for booking updates."}), 400
    if len(location) < 3:
        return jsonify({"error": "Please enter the event location or studio address."}), 400

    # Resolve package pricing server-side (never trust client-supplied totals)
    selected_pkg = None
    for pkg in photographer.get("packages", []):
        if pkg.get("name") == package_name:
            selected_pkg = pkg
            break
    if not selected_pkg and photographer.get("packages"):
        selected_pkg = photographer["packages"][0]
        package_name = selected_pkg["name"]

    total_amount = int(selected_pkg["price"]) if selected_pkg else int(photographer["hourly_rate"] * 2)
    deposit_amount = int(round(total_amount * 0.3))
    booking_id = f"bk-{uuid.uuid4().hex[:6]}"
    now_iso = utc_now_iso()

    booking = {
        "booking_id": booking_id,
        "client_id": user["user_id"] if user else f"guest-{uuid.uuid4().hex[:8]}",
        "client_name": client_name,
        "client_email": client_email,
        "client_phone": client_phone,
        "photographer_id": photographer_id,
        "photographer_name": photographer["name"],
        "studio_name": photographer["studio_name"],
        "slot_id": slot["slot_id"],
        "slot_key": slot["slot_key"],
        "event_date": slot["date"],
        "start_time": slot["start_time"],
        "end_time": slot["end_time"],
        "event_type": event_type or photographer["specialty"],
        "package_name": package_name or "Standard Session",
        "location": location,
        "notes": notes,
        "total_amount": total_amount,
        "deposit_amount": deposit_amount,
        "status": "pending",
        "created_at": now_iso,
        "updated_at": now_iso,
    }

    ok, err_msg = store.create_booking_atomic(booking, slot)
    if not ok:
        return jsonify({"error": err_msg}), 409

    telemetry.emit_metric("BookingCreated", 1)

    # Dispatch SNS notifications to both client and photographer
    n_client = store.dispatch_notification(
        event_type="BOOKING_CREATED",
        recipient=client_email,
        recipient_role="client",
        subject=f"CaptureMoments: Reservation Received ({booking_id})",
        message=(
            f"Hi {client_name}, your request for {photographer['studio_name']} "
            f"({package_name}) on {slot['date']} at {slot['start_time']} has been received. "
            f"Estimated total: INR {total_amount:,}."
        ),
        booking_id=booking_id,
    )
    store.dispatch_notification(
        event_type="BOOKING_CREATED",
        recipient=photographer["email"],
        recipient_role="photographer",
        subject=f"CaptureMoments: New Booking Request ({booking_id})",
        message=(
            f"{client_name} requested {package_name} on {slot['date']} "
            f"({slot['start_time']}–{slot['end_time']}) at {location}."
        ),
        booking_id=booking_id,
    )

    return (
        jsonify(
            {
                "booking": booking,
                "notification": n_client,
                "message": "Booking request submitted! Confirmation sent via notification service.",
            }
        ),
        201,
    )


@app.route("/api/bookings/<booking_id>", methods=["PUT"])
def api_update_booking(booking_id: str):
    booking = store.get_booking(booking_id)
    if not booking:
        return jsonify({"error": "Booking not found."}), 404

    payload = request.get_json(silent=True) or {}
    photographer = store.get_photographer(booking["photographer_id"])
    now_iso = utc_now_iso()
    rescheduled = False
    old_date_label = f"{booking['event_date']} {booking['start_time']}"

    # Handle reschedule request
    new_slot_id = str(payload.get("new_slot_id", "")).strip()
    if new_slot_id and new_slot_id != booking.get("slot_id"):
        new_slot = store.get_slot_by_id(new_slot_id)
        if not new_slot or new_slot.get("photographer_id") != booking["photographer_id"]:
            return jsonify({"error": "Selected replacement slot is invalid."}), 400
        if new_slot.get("status") != "available":
            return jsonify({"error": "Selected replacement slot is no longer available."}), 409

        old_slot_key = booking.get("slot_key", "")
        # Reserve new slot
        new_slot["status"] = "booked"
        new_slot["booking_id"] = booking_id
        new_slot["updated_at"] = now_iso
        store.save_slot(new_slot)
        # Release old slot
        store.release_slot(booking["photographer_id"], old_slot_key, booking_id)

        booking["slot_id"] = new_slot["slot_id"]
        booking["slot_key"] = new_slot["slot_key"]
        booking["event_date"] = new_slot["date"]
        booking["start_time"] = new_slot["start_time"]
        booking["end_time"] = new_slot["end_time"]
        rescheduled = True

    if "location" in payload and str(payload["location"]).strip():
        booking["location"] = str(payload["location"]).strip()
    if "notes" in payload:
        booking["notes"] = str(payload["notes"]).strip()

    status_changed = False
    new_status = str(payload.get("status", "")).strip().lower()
    if new_status and new_status != booking["status"]:
        if new_status not in ALLOWED_BOOKING_STATUSES:
            return jsonify({"error": f"Invalid status '{new_status}'."}), 400
        allowed_next = ALLOWED_STATUS_TRANSITIONS.get(booking["status"], set())
        if new_status not in allowed_next:
            return (
                jsonify(
                    {
                        "error": f"Cannot transition booking from '{booking['status']}' to '{new_status}'."
                    }
                ),
                409,
            )
        booking["status"] = new_status
        status_changed = True
        if new_status in ("cancelled", "declined"):
            store.release_slot(booking["photographer_id"], booking.get("slot_key", ""), booking_id)
        if new_status == "completed" and photographer:
            photographer["completed_shoots"] = int(photographer.get("completed_shoots", 0)) + 1
            store.save_photographer(photographer)

    booking["updated_at"] = now_iso
    store.save_booking(booking)

    # Dispatch relevant SNS notifications
    event_map = {
        "confirmed": ("BOOKING_CONFIRMED", "Booking Confirmed"),
        "declined": ("BOOKING_DECLINED", "Booking Declined — Slot Reopened"),
        "cancelled": ("BOOKING_CANCELLED", "Booking Cancelled"),
        "completed": ("BOOKING_COMPLETED", "Session Completed — Leave a Review"),
        "pending": ("BOOKING_REOPENED", "Booking Reopened"),
    }
    if rescheduled:
        store.dispatch_notification(
            event_type="BOOKING_RESCHEDULED",
            recipient=booking["client_email"],
            recipient_role="client",
            subject=f"CaptureMoments: Booking Rescheduled ({booking_id})",
            message=(
                f"Your session with {booking['photographer_name']} moved from {old_date_label} "
                f"to {booking['event_date']} at {booking['start_time']}."
            ),
            booking_id=booking_id,
        )
        if photographer:
            store.dispatch_notification(
                event_type="BOOKING_RESCHEDULED",
                recipient=photographer["email"],
                recipient_role="photographer",
                subject=f"CaptureMoments: Session Rescheduled ({booking_id})",
                message=(
                    f"{booking['client_name']} rescheduled {booking_id} from {old_date_label} "
                    f"to {booking['event_date']} at {booking['start_time']}."
                ),
                booking_id=booking_id,
            )
    if status_changed:
        ev_type, ev_label = event_map[booking["status"]]
        store.dispatch_notification(
            event_type=ev_type,
            recipient=booking["client_email"],
            recipient_role="client",
            subject=f"CaptureMoments: {ev_label} ({booking_id})",
            message=(
                f"Booking {booking_id} with {booking['studio_name']} on {booking['event_date']} "
                f"is now '{booking['status']}'."
            ),
            booking_id=booking_id,
        )
        if booking["status"] == "cancelled" and photographer:
            store.dispatch_notification(
                event_type="BOOKING_CANCELLED",
                recipient=photographer["email"],
                recipient_role="photographer",
                subject=f"CaptureMoments: Booking Cancelled ({booking_id})",
                message=f"Slot {booking['event_date']} {booking['start_time']} is now reopened.",
                booking_id=booking_id,
            )

    return jsonify({"booking": booking, "message": "Booking updated successfully."})


@app.route("/api/bookings/<booking_id>", methods=["DELETE"])
@login_required
def api_delete_booking(booking_id: str):
    user = current_user()
    if not user or user.get("role") != "admin":
        return jsonify({"error": "Only administrators can permanently delete booking records."}), 403
    if not store.delete_booking(booking_id):
        return jsonify({"error": "Booking not found."}), 404
    return jsonify({"message": "Booking record deleted."})


@app.route("/api/bookings/export", methods=["GET"])
def api_export_bookings():
    bookings = store.list_bookings()
    buf = io.StringIO()
    writer = csv.writer(buf)
    writer.writerow(
        [
            "Booking ID",
            "Status",
            "Client Name",
            "Client Email",
            "Photographer",
            "Studio",
            "Event Date",
            "Start Time",
            "End Time",
            "Package",
            "Location",
            "Total INR",
            "Deposit INR",
        ]
    )
    for b in bookings:
        writer.writerow(
            [
                safe_csv_cell(b.get("booking_id")),
                safe_csv_cell(b.get("status")),
                safe_csv_cell(b.get("client_name")),
                safe_csv_cell(b.get("client_email")),
                safe_csv_cell(b.get("photographer_name")),
                safe_csv_cell(b.get("studio_name")),
                safe_csv_cell(b.get("event_date")),
                safe_csv_cell(b.get("start_time")),
                safe_csv_cell(b.get("end_time")),
                safe_csv_cell(b.get("package_name")),
                safe_csv_cell(b.get("location")),
                safe_csv_cell(b.get("total_amount")),
                safe_csv_cell(b.get("deposit_amount")),
            ]
        )
    return Response(
        buf.getvalue(),
        mimetype="text/csv",
        headers={"Content-Disposition": "attachment; filename=capturemoments_bookings.csv"},
    )


# ---------------------------------------------------------------------------
# REST API: Reviews & Clients
# ---------------------------------------------------------------------------


@app.route("/api/reviews", methods=["GET"])
def api_list_reviews():
    photographer_id = request.args.get("photographer_id", "").strip() or None
    reviews = store.list_reviews(photographer_id)
    reviews.sort(key=lambda x: x.get("created_at", ""), reverse=True)
    return jsonify({"reviews": reviews, "count": len(reviews)})


@app.route("/api/reviews", methods=["POST"])
def api_create_review():
    payload = request.get_json(silent=True) or {}
    photographer_id = str(payload.get("photographer_id", "")).strip()
    author_name = str(payload.get("author_name", "")).strip()
    comment = str(payload.get("comment", "")).strip()
    try:
        rating = float(payload.get("rating", 5))
    except (TypeError, ValueError):
        return jsonify({"error": "Rating must be a number between 1 and 5."}), 400

    if not store.get_photographer(photographer_id):
        return jsonify({"error": "Photographer not found."}), 404
    if not author_name or len(comment) < 5:
        return jsonify({"error": "Please provide your name and a brief review comment."}), 400
    rating = max(1.0, min(5.0, rating))

    review = {
        "review_id": generate_id("rev"),
        "photographer_id": photographer_id,
        "author_name": author_name,
        "rating": round(rating, 1),
        "comment": comment,
        "created_at": date.today().isoformat(),
    }
    store.save_review(review)
    updated_ph = store.get_photographer(photographer_id)
    return (
        jsonify(
            {
                "review": review,
                "photographer_rating": updated_ph.get("rating") if updated_ph else rating,
                "message": "Thank you for sharing your review!",
            }
        ),
        201,
    )


@app.route("/api/clients", methods=["GET"])
def api_list_clients():
    users = [public_user(u) for u in store.list_users() if u.get("role") == "client"]
    bookings = store.list_bookings()
    enriched = []
    for u in users:
        u_bookings = [
            b
            for b in bookings
            if b.get("client_id") == u["user_id"]
            or b.get("client_email", "").lower() == u.get("email", "").lower()
        ]
        spend = sum(
            int(b.get("total_amount", 0))
            for b in u_bookings
            if b.get("status") in ("confirmed", "completed")
        )
        enriched.append(
            {
                **u,
                "booking_count": len(u_bookings),
                "total_spend": spend,
            }
        )
    return jsonify({"clients": enriched, "count": len(enriched)})


# ---------------------------------------------------------------------------
# REST API: Amazon SNS Notifications
# ---------------------------------------------------------------------------


@app.route("/api/notifications", methods=["GET"])
def api_list_notifications():
    event_type = request.args.get("event_type", "").strip().upper()
    status_filter = request.args.get("status", "").strip().lower()
    items = store.list_notifications()
    if event_type and event_type != "ALL":
        items = [n for n in items if n.get("event_type") == event_type]
    if status_filter and status_filter != "all":
        items = [n for n in items if n.get("status") == status_filter]
    return jsonify(
        {
            "notifications": items,
            "count": len(items),
            "mode": store.mode,
            "sns_topic_arn": SNS_TOPIC_ARN or None,
        }
    )


@app.route("/api/notifications/test", methods=["POST"])
def api_test_notification():
    payload = request.get_json(silent=True) or {}
    recipient = str(payload.get("recipient", "admin@capturemoments.studio")).strip()
    subject = str(payload.get("subject", "CaptureMoments SNS Test Notification")).strip()
    message = str(
        payload.get(
            "message",
            "Verification alert dispatched from the CaptureMoments Notification & Monitoring console.",
        )
    ).strip()
    if not validate_email(recipient):
        return jsonify({"error": "Please enter a valid recipient email."}), 400
    record = store.dispatch_notification(
        event_type="SYSTEM_TEST",
        recipient=recipient,
        recipient_role="admin",
        subject=subject,
        message=message,
    )
    return (
        jsonify(
            {
                "notification": record,
                "message": (
                    "Published to Amazon SNS topic."
                    if record["channel"] == "amazon-sns"
                    else "SNS notification simulated locally and persisted."
                ),
            }
        ),
        201,
    )


# ---------------------------------------------------------------------------
# Error Handlers
# ---------------------------------------------------------------------------


@app.errorhandler(404)
def handle_404(_err):
    if request.path.startswith("/api/"):
        return jsonify({"error": "API endpoint not found."}), 404
    return render_template("index.html"), 404


@app.errorhandler(500)
def handle_500(err):
    logger.exception("Unhandled server error: %s", err)
    if request.path.startswith("/api/"):
        return jsonify({"error": "An internal server error occurred."}), 500
    return render_template("index.html"), 500


# ---------------------------------------------------------------------------
# Entrypoint
# ---------------------------------------------------------------------------


if __name__ == "__main__":
    host = os.environ.get("FLASK_HOST", "127.0.0.1")
    port = int(os.environ.get("FLASK_PORT", "5000"))
    debug = os.environ.get("FLASK_DEBUG", "false").strip().lower() in ("1", "true", "yes")
    logger.info("Starting CaptureMoments on http://%s:%s (mode=%s)", host, port, store.mode)
    app.run(host=host, port=port, debug=debug)
