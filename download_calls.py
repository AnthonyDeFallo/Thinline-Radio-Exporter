#!/usr/bin/env python3
"""Download every archived ThinLine Radio call for one system on one date.

Uses the same listener websocket the web scanner uses, so untranscribed calls
are included. Audio is saved with a manifest and any available transcripts.

Examples:
  python3 download_calls.py --url https://radio.example.com --list-systems
  python3 download_calls.py --url https://radio.example.com --system 42 --date 2026-12-30
  python3 download_calls.py --url https://radio.example.com --system "County Fire" --date 2026-12-30 --talkgroup 101
  python3 download_calls.py --url https://radio.example.com --system "County Fire" --date 2026-12-30 --start-time 8PM
"""

from __future__ import annotations

import argparse
import base64
import csv
import hashlib
import json
import os
import re
import shutil
import socket
import ssl
import struct
import subprocess
import sys
import tempfile
import time
import urllib.error
import urllib.parse
import urllib.request
from dataclasses import dataclass
from datetime import date, datetime, timedelta, timezone
from datetime import time as clock_time
from pathlib import Path
from typing import Any
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

SEARCH_PAGE_SIZE = 500
WS_GUID = "258EAFA5-E914-47DA-95CA-C5AB0DC85B11"
USER_AGENT = "thinline-radio-call-download/1.0"


class DownloadError(Exception):
    """A recoverable or fatal download failure with a user-facing message."""


def log(message: str) -> None:
    print(message, file=sys.stderr, flush=True)


def sanitize_filename(value: str, fallback: str = "unknown") -> str:
    cleaned = re.sub(r"[^\w.\-]+", "_", value.strip(), flags=re.UNICODE)
    cleaned = cleaned.strip("._")
    return cleaned[:80] or fallback


def parse_timestamp(value: Any) -> datetime:
    if isinstance(value, (int, float)):
        # ThinLine stores call times as Unix milliseconds.
        seconds = float(value) / 1000.0 if float(value) > 10_000_000_000 else float(value)
        return datetime.fromtimestamp(seconds, tz=timezone.utc)
    if not isinstance(value, str) or not value.strip():
        raise DownloadError(f"Call timestamp is missing or invalid: {value!r}")
    text = value.strip()
    if text.endswith("Z"):
        text = text[:-1] + "+00:00"
    try:
        parsed = datetime.fromisoformat(text)
    except ValueError as exc:
        raise DownloadError(f"Could not parse call timestamp {value!r}") from exc
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=timezone.utc)
    return parsed.astimezone(timezone.utc)


def parse_clock(value: str) -> clock_time:
    text = " ".join(value.strip().upper().replace(".", "").split())
    for fmt in ("%H:%M", "%H:%M:%S", "%I:%M %p", "%I:%M%p", "%I %p", "%I%p"):
        try:
            return datetime.strptime(text, fmt).time()
        except ValueError:
            continue
    raise DownloadError("--start-time must look like 20:00, 20:00:00, or 8:00 PM")


def day_bounds(day: date, tz: ZoneInfo, start_time: clock_time | None = None) -> tuple[datetime, datetime]:
    midnight = datetime(day.year, day.month, day.day, tzinfo=tz)
    start = midnight if start_time is None else datetime.combine(day, start_time, tzinfo=tz)
    end = midnight + timedelta(days=1)
    return start, end


def extension_for(mime: str, audio_name: str) -> str:
    suffix = Path(audio_name).suffix.lower() if audio_name else ""
    if suffix in {".mp3", ".m4a", ".aac", ".wav", ".ogg", ".opus", ".flac", ".webm"}:
        return suffix
    mapping = {
        "audio/mpeg": ".mp3",
        "audio/mp3": ".mp3",
        "audio/mp4": ".m4a",
        "audio/x-m4a": ".m4a",
        "audio/aac": ".aac",
        "audio/wav": ".wav",
        "audio/x-wav": ".wav",
        "audio/wave": ".wav",
        "audio/ogg": ".ogg",
        "audio/flac": ".flac",
        "audio/webm": ".webm",
    }
    return mapping.get((mime or "").split(";")[0].strip().lower(), ".bin")


def decode_audio_payload(call: dict[str, Any]) -> bytes:
    audio_type = str(call.get("audioType") or "")
    if audio_type == "EncryptedAES256GCM":
        raise DownloadError(
            "This server encrypts websocket audio. Pass --pin so the script can "
            "download the stored recording from /api/calls/{id}/audio instead."
        )
    audio = call.get("audio")
    if not isinstance(audio, dict):
        raise DownloadError("Call response did not include audio")
    data = audio.get("data")
    if isinstance(data, str):
        try:
            return base64.b64decode(data)
        except (ValueError, TypeError) as exc:
            raise DownloadError("Call audio was not valid base64") from exc
    if isinstance(data, list):
        try:
            return bytes(int(item) & 0xFF for item in data)
        except (TypeError, ValueError) as exc:
            raise DownloadError("Call audio was not a byte array") from exc
    raise DownloadError("Call audio payload was empty")


class WebSocketClient:
    """Minimal RFC 6455 client for ThinLine Radio's JSON websocket."""

    def __init__(self, url: str, timeout: float = 60.0) -> None:
        self.url = url
        self.timeout = timeout
        self.sock: ssl.SSLSocket | socket.socket | None = None
        self._buffer = bytearray()

    def connect(self) -> None:
        parsed = urllib.parse.urlparse(self.url)
        if parsed.scheme not in {"ws", "wss"}:
            raise DownloadError(f"Unsupported websocket URL: {self.url}")
        host = parsed.hostname
        if not host:
            raise DownloadError(f"Websocket URL is missing a host: {self.url}")
        port = parsed.port or (443 if parsed.scheme == "wss" else 80)
        path = parsed.path or "/"
        if parsed.query:
            path = f"{path}?{parsed.query}"

        raw = socket.create_connection((host, port), timeout=self.timeout)
        raw.settimeout(self.timeout)
        if parsed.scheme == "wss":
            context = ssl.create_default_context()
            sock: ssl.SSLSocket | socket.socket = context.wrap_socket(raw, server_hostname=host)
        else:
            sock = raw

        key = base64.b64encode(os.urandom(16)).decode("ascii")
        request = (
            f"GET {path} HTTP/1.1\r\n"
            f"Host: {parsed.netloc}\r\n"
            "Upgrade: websocket\r\n"
            "Connection: Upgrade\r\n"
            f"Sec-WebSocket-Key: {key}\r\n"
            "Sec-WebSocket-Version: 13\r\n"
            f"User-Agent: {USER_AGENT}\r\n"
            "\r\n"
        )
        sock.sendall(request.encode("ascii"))
        header = self._read_http_headers(sock)
        status_line = header.split("\r\n", 1)[0]
        if " 101 " not in status_line:
            sock.close()
            raise DownloadError(f"Websocket upgrade failed: {status_line}")
        accept = ""
        for line in header.split("\r\n")[1:]:
            if line.lower().startswith("sec-websocket-accept:"):
                accept = line.split(":", 1)[1].strip()
        expected = base64.b64encode(hashlib.sha1((key + WS_GUID).encode("ascii")).digest()).decode("ascii")
        if accept != expected:
            sock.close()
            raise DownloadError("Websocket upgrade returned an invalid accept key")
        self.sock = sock

    def close(self) -> None:
        if self.sock is None:
            return
        try:
            self._send_frame(0x8, b"")
        except OSError:
            pass
        try:
            self.sock.close()
        except OSError:
            pass
        self.sock = None

    def send_json(self, payload: list[Any]) -> None:
        self._send_frame(0x1, json.dumps(payload, separators=(",", ":")).encode("utf-8"))

    def recv_json(self, timeout: float | None = None) -> list[Any]:
        deadline = time.monotonic() + (self.timeout if timeout is None else timeout)
        while True:
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                raise DownloadError("Timed out waiting for the ThinLine Radio websocket")
            try:
                opcode, payload = self._recv_frame(remaining)
            except TimeoutError as exc:
                raise DownloadError("Timed out waiting for the ThinLine Radio websocket") from exc
            if opcode == 0x9:
                self._send_frame(0xA, payload)
                continue
            if opcode == 0xA:
                continue
            if opcode == 0x8:
                raise DownloadError("ThinLine Radio closed the websocket")
            if opcode not in {0x1, 0x2}:
                continue
            try:
                message = json.loads(payload.decode("utf-8"))
            except (UnicodeDecodeError, json.JSONDecodeError) as exc:
                raise DownloadError("ThinLine Radio sent a websocket message that was not JSON") from exc
            if not isinstance(message, list) or not message:
                raise DownloadError("ThinLine Radio sent an unexpected websocket message")
            return message

    def _read_http_headers(self, sock: socket.socket) -> str:
        data = bytearray()
        while b"\r\n\r\n" not in data:
            chunk = sock.recv(4096)
            if not chunk:
                raise DownloadError("Connection closed during websocket handshake")
            data.extend(chunk)
            if len(data) > 65536:
                raise DownloadError("Websocket handshake response was too large")
        header, _, rest = data.partition(b"\r\n\r\n")
        self._buffer.extend(rest)
        return header.decode("iso-8859-1")

    def _send_frame(self, opcode: int, payload: bytes) -> None:
        if self.sock is None:
            raise DownloadError("Websocket is not connected")
        mask = os.urandom(4)
        header = bytearray([0x80 | opcode])
        length = len(payload)
        if length < 126:
            header.append(0x80 | length)
        elif length < 65536:
            header.append(0x80 | 126)
            header.extend(struct.pack("!H", length))
        else:
            header.append(0x80 | 127)
            header.extend(struct.pack("!Q", length))
        masked = bytes(b ^ mask[i % 4] for i, b in enumerate(payload))
        self.sock.sendall(bytes(header) + mask + masked)

    def _recv_frame(self, timeout: float) -> tuple[int, bytes]:
        if self.sock is None:
            raise DownloadError("Websocket is not connected")
        self.sock.settimeout(timeout)
        assembled = bytearray()
        message_opcode = 0
        while True:
            first = self._read_exact(1)[0]
            second = self._read_exact(1)[0]
            fin = bool(first & 0x80)
            opcode = first & 0x0F
            masked = bool(second & 0x80)
            length = second & 0x7F
            if length == 126:
                length = struct.unpack("!H", self._read_exact(2))[0]
            elif length == 127:
                length = struct.unpack("!Q", self._read_exact(8))[0]
            mask = self._read_exact(4) if masked else b""
            payload = self._read_exact(length)
            if masked:
                payload = bytes(b ^ mask[i % 4] for i, b in enumerate(payload))
            if opcode in {0x8, 0x9, 0xA}:
                return opcode, payload
            if opcode != 0x0:
                message_opcode = opcode
            assembled.extend(payload)
            if fin:
                return message_opcode, bytes(assembled)

    def _read_exact(self, size: int) -> bytes:
        if self.sock is None:
            raise DownloadError("Websocket is not connected")
        while len(self._buffer) < size:
            chunk = self.sock.recv(max(4096, size - len(self._buffer)))
            if not chunk:
                raise DownloadError("ThinLine Radio closed the websocket")
            self._buffer.extend(chunk)
        data = bytes(self._buffer[:size])
        del self._buffer[:size]
        return data


@dataclass
class SystemInfo:
    ref: int
    label: str
    talkgroups: dict[int, str]


class ThinLineSession:
    def __init__(self, base_url: str, pin: str | None, timeout: float) -> None:
        self.base_url = base_url.rstrip("/")
        self.pin = pin
        self.timeout = timeout
        self.ws = WebSocketClient(websocket_url(self.base_url), timeout=timeout)
        self.config: dict[str, Any] = {}
        self.systems: list[SystemInfo] = []

    def connect(self) -> None:
        self.ws.connect()
        # ThinLine stays silent until the client speaks, and it answers VER
        # without sending config. The web scanner follows VER with PIN or CFG.
        self.ws.send_json(["VER"])
        pin_sent = False
        if self.pin:
            self._send_pin()
            pin_sent = True
        else:
            self.ws.send_json(["CFG"])
        deadline = time.monotonic() + self.timeout
        while time.monotonic() < deadline:
            message = self.ws.recv_json(timeout=max(1.0, deadline - time.monotonic()))
            command = message[0]
            payload = message[1] if len(message) > 1 else None
            if command in {"VER", "PNS", "LSC"}:
                continue
            if command == "PIN":
                if not self.pin:
                    raise DownloadError(
                        "This ThinLine Radio server requires a listener PIN. "
                        "Pass --pin or set TLR_PIN."
                    )
                if pin_sent:
                    raise DownloadError("ThinLine Radio rejected the listener PIN")
                self._send_pin()
                pin_sent = True
                continue
            if command == "MAX":
                raise DownloadError(
                    f"ThinLine Radio refused the connection because the listener limit was reached ({payload})"
                )
            if command == "XPR":
                raise DownloadError("The listener PIN is expired")
            if command == "ERR":
                raise DownloadError(f"ThinLine Radio error: {payload}")
            if command == "CFG" and isinstance(payload, dict):
                self.config = payload
                self.systems = parse_systems(payload.get("systems"))
                return
        raise DownloadError("Timed out waiting for ThinLine Radio configuration")

    def _send_pin(self) -> None:
        encoded = base64.b64encode(self.pin.encode("utf-8")).decode("ascii")
        self.ws.send_json(["PIN", encoded])

    def close(self) -> None:
        self.ws.close()

    def search_page(
        self,
        system_ref: int,
        start: datetime,
        offset: int,
        talkgroup_refs: list[int] | None,
    ) -> dict[str, Any]:
        options: dict[str, Any] = {
            # ThinLine parses this with time.RFC3339, which rejects fractional seconds.
            "date": start.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
            "system": system_ref,
            "limit": SEARCH_PAGE_SIZE,
            "offset": offset,
            "sort": 1,
        }
        if talkgroup_refs:
            if len(talkgroup_refs) == 1:
                options["talkgroup"] = talkgroup_refs[0]
            else:
                options["talkgroups"] = talkgroup_refs
        self.ws.send_json(["LCL", options])
        deadline = time.monotonic() + self.timeout
        while time.monotonic() < deadline:
            message = self.ws.recv_json(timeout=max(1.0, deadline - time.monotonic()))
            command = message[0]
            payload = message[1] if len(message) > 1 else None
            if command == "ERR":
                raise DownloadError(f"Archive search failed: {payload}")
            if command == "LCL" and isinstance(payload, dict):
                return payload
        raise DownloadError("Timed out waiting for archive search results")

    def fetch_call(self, call_id: int, download: bool = False) -> dict[str, Any]:
        if download:
            self.ws.send_json(["CAL", str(call_id), "d"])
        else:
            self.ws.send_json(["CAL", str(call_id)])
        deadline = time.monotonic() + self.timeout
        while time.monotonic() < deadline:
            message = self.ws.recv_json(timeout=max(1.0, deadline - time.monotonic()))
            command = message[0]
            payload = message[1] if len(message) > 1 else None
            flag = message[2] if len(message) > 2 else None
            if command == "ERR":
                text = str(payload)
                if "rate limit" in text.lower():
                    raise DownloadError(text)
                raise DownloadError(f"Could not fetch call {call_id}: {payload}")
            if command == "CAL" and isinstance(payload, dict) and int(payload.get("id") or 0) == call_id:
                if flag in {None, "d", "p"}:
                    return payload
        raise DownloadError(f"Timed out waiting for call {call_id}")


def websocket_url(base_url: str) -> str:
    parsed = urllib.parse.urlparse(base_url)
    if parsed.scheme not in {"http", "https", "ws", "wss"}:
        raise DownloadError("URL must start with http://, https://, ws://, or wss://")
    scheme = {"http": "ws", "https": "wss", "ws": "ws", "wss": "wss"}[parsed.scheme]
    host = parsed.netloc
    if not host:
        raise DownloadError("URL is missing a host")
    return f"{scheme}://{host}/"


def http_base(base_url: str) -> str:
    parsed = urllib.parse.urlparse(base_url)
    scheme = {"ws": "http", "wss": "https"}.get(parsed.scheme, parsed.scheme)
    if scheme not in {"http", "https"} or not parsed.netloc:
        raise DownloadError("URL must include http:// or https:// and a host")
    return f"{scheme}://{parsed.netloc}"


def parse_systems(raw: Any) -> list[SystemInfo]:
    systems: list[SystemInfo] = []
    if not isinstance(raw, list):
        return systems
    for item in raw:
        if not isinstance(item, dict):
            continue
        ref = item.get("systemRef", item.get("id"))
        try:
            system_ref = int(ref)
        except (TypeError, ValueError):
            continue
        talkgroups: dict[int, str] = {}
        for talkgroup in item.get("talkgroups") or []:
            if not isinstance(talkgroup, dict):
                continue
            tg_ref = talkgroup.get("talkgroupRef", talkgroup.get("id"))
            try:
                talkgroups[int(tg_ref)] = str(talkgroup.get("label") or talkgroup.get("name") or tg_ref)
            except (TypeError, ValueError):
                continue
        systems.append(
            SystemInfo(
                ref=system_ref,
                label=str(item.get("label") or system_ref),
                talkgroups=talkgroups,
            )
        )
    return systems


def resolve_system(systems: list[SystemInfo], requested: str) -> SystemInfo:
    needle = requested.strip()
    if not needle:
        raise DownloadError("System is required")
    if needle.isdigit():
        ref = int(needle)
        for system in systems:
            if system.ref == ref:
                return system
        raise DownloadError(f"No accessible system has ref {ref}")
    matches = [system for system in systems if system.label.lower() == needle.lower()]
    if len(matches) == 1:
        return matches[0]
    if len(matches) > 1:
        refs = ", ".join(str(system.ref) for system in matches)
        raise DownloadError(f"Several systems are labeled {needle!r}. Use one of these refs: {refs}")
    partial = [system for system in systems if needle.lower() in system.label.lower()]
    if len(partial) == 1:
        return partial[0]
    available = ", ".join(f"{system.ref} ({system.label})" for system in systems) or "none"
    raise DownloadError(f"No accessible system matched {requested!r}. Available: {available}")


def resolve_talkgroups(system: SystemInfo, requested: list[str]) -> list[int]:
    refs: list[int] = []
    for item in requested:
        needle = item.strip()
        if not needle:
            continue
        if needle.isdigit():
            refs.append(int(needle))
            continue
        matches = [ref for ref, label in system.talkgroups.items() if label.lower() == needle.lower()]
        if len(matches) != 1:
            raise DownloadError(f"Talkgroup {item!r} did not match exactly one talkgroup on {system.label}")
        refs.append(matches[0])
    return refs


def resolve_timezone(requested: str | None, config: dict[str, Any]) -> ZoneInfo:
    candidates = [requested, config.get("timeZone"), "UTC"]
    for candidate in candidates:
        if not candidate:
            continue
        try:
            return ZoneInfo(str(candidate))
        except ZoneInfoNotFoundError:
            if candidate == requested:
                raise DownloadError(f"Unknown timezone: {requested}")
    return ZoneInfo("UTC")


def download_audio_http(base_url: str, call_id: int, pin: str, timeout: float) -> tuple[bytes, str, str]:
    url = f"{http_base(base_url)}/api/calls/{call_id}/audio"
    request = urllib.request.Request(
        url,
        headers={
            "Authorization": f"Bearer {pin}",
            "User-Agent": USER_AGENT,
            "Accept": "*/*",
        },
    )
    try:
        with urllib.request.urlopen(request, timeout=timeout) as response:
            body = response.read()
            mime = response.headers.get_content_type() or ""
            disposition = response.headers.get("Content-Disposition") or ""
    except urllib.error.HTTPError as exc:
        detail = exc.read().decode("utf-8", errors="replace").strip()
        raise DownloadError(f"HTTP audio download for call {call_id} failed ({exc.code}): {detail or exc.reason}") from exc
    except urllib.error.URLError as exc:
        raise DownloadError(f"HTTP audio download for call {call_id} failed: {exc.reason}") from exc
    if not body:
        raise DownloadError(f"HTTP audio download for call {call_id} returned no audio")
    filename = ""
    match = re.search(r'filename="?([^";]+)"?', disposition)
    if match:
        filename = match.group(1)
    return body, mime, filename


def list_calls(
    session: ThinLineSession,
    system: SystemInfo,
    start: datetime,
    end: datetime,
    talkgroup_refs: list[int] | None,
) -> list[dict[str, Any]]:
    calls: list[dict[str, Any]] = []
    seen: set[int] = set()
    offset = 0
    while True:
        page = session.search_page(system.ref, start, offset, talkgroup_refs)
        results = page.get("results") or []
        if not isinstance(results, list):
            raise DownloadError("Archive search returned an unexpected result list")
        reached_end = False
        for item in results:
            if not isinstance(item, dict):
                continue
            try:
                call_id = int(item.get("id"))
            except (TypeError, ValueError):
                continue
            stamp = parse_timestamp(item.get("dateTime"))
            if stamp < start.astimezone(timezone.utc):
                continue
            if stamp >= end.astimezone(timezone.utc):
                reached_end = True
                break
            if call_id in seen:
                continue
            seen.add(call_id)
            calls.append(item)
        log(f"Found {len(calls)} calls so far")
        if reached_end or not page.get("hasMore") or not results:
            break
        offset += len(results)
        if offset > 1_000_000:
            raise DownloadError("Archive search did not finish; stopping to avoid an unbounded download")
    return calls


def output_stem(
    stamp: datetime,
    talkgroup_label: str,
    talkgroup_ref: int,
    call_id: int,
    sequence: int | None = None,
    system_label: str | None = None,
    sequence_width: int = 4,
) -> str:
    """Name files so a folder listing stays in time order: date, time, talkgroup, call id."""
    parts: list[str] = []
    if sequence is not None:
        parts.append(f"{sequence:0{sequence_width}d}")
    parts.append(stamp.strftime("%Y-%m-%d_%H-%M-%S"))
    if system_label:
        parts.append(sanitize_filename(system_label, "system"))
    parts.append(sanitize_filename(talkgroup_label, str(talkgroup_ref)))
    parts.append(str(call_id))
    return "_".join(parts)


def existing_audio(audio_dir: Path, call_id: int, extension: str | None = None) -> Path | None:
    pattern = f"*_{call_id}{extension}" if extension else f"*_{call_id}.*"
    matches = sorted(audio_dir.glob(pattern))
    for path in matches:
        if path.is_file() and path.stat().st_size > 0:
            return path
    return None


def convert_to_mp3(audio: bytes, source_ext: str) -> bytes:
    ffmpeg = shutil.which("ffmpeg")
    if not ffmpeg:
        raise DownloadError("ffmpeg is required for --mp3, and it was not found on this computer")
    with tempfile.TemporaryDirectory() as tmp:
        source = Path(tmp) / f"source{source_ext or '.bin'}"
        target = Path(tmp) / "call.mp3"
        source.write_bytes(audio)
        result = subprocess.run(
            [
                ffmpeg,
                "-hide_banner",
                "-loglevel",
                "error",
                "-y",
                "-i",
                str(source),
                "-codec:a",
                "libmp3lame",
                "-q:a",
                "4",
                str(target),
            ],
            capture_output=True,
            text=True,
            check=False,
        )
        if result.returncode != 0 or not target.is_file() or target.stat().st_size == 0:
            detail = (result.stderr or result.stdout or "ffmpeg failed").strip()
            raise DownloadError(f"Could not convert audio to MP3: {detail}")
        return target.read_bytes()


def write_manifest(path: Path, rows: list[dict[str, Any]]) -> None:
    fieldnames = [
        "call_id",
        "date_time",
        "system_ref",
        "system_label",
        "talkgroup_ref",
        "talkgroup_label",
        "duration",
        "frequency",
        "source",
        "audio_file",
        "transcript_file",
        "transcript",
    ]
    with path.open("w", newline="", encoding="utf-8") as handle:
        writer = csv.DictWriter(handle, fieldnames=fieldnames)
        writer.writeheader()
        writer.writerows(rows)


def download_one(
    session: ThinLineSession,
    call_id: int,
    pin: str | None,
    timeout: float,
) -> tuple[bytes, str, str, dict[str, Any]]:
    metadata: dict[str, Any] = {}
    if pin:
        try:
            audio, mime, filename = download_audio_http(session.base_url, call_id, pin, timeout)
            try:
                metadata = session.fetch_call(call_id, download=False)
            except DownloadError:
                metadata = {}
            return audio, mime, filename, metadata
        except DownloadError as exc:
            log(f"HTTP download for call {call_id} failed, trying websocket: {exc}")
    metadata = session.fetch_call(call_id, download=True)
    audio = decode_audio_payload(metadata)
    mime = str(metadata.get("audioType") or "")
    filename = str(metadata.get("audioName") or "")
    return audio, mime, filename, metadata


def run(args: argparse.Namespace) -> int:
    pin = args.pin or os.environ.get("TLR_PIN") or None
    start_time = parse_clock(args.start_time) if args.start_time else None
    session = ThinLineSession(args.url, pin, args.timeout)
    try:
        session.connect()
        if args.list_systems:
            if not session.systems:
                log("No systems are visible to this account.")
                return 1
            for system in session.systems:
                print(f"{system.ref}\t{system.label}")
            return 0

        if not args.system or not args.date:
            raise DownloadError("--system and --date are required unless --list-systems is used")

        systems: list[SystemInfo] = []
        seen_systems: set[int] = set()
        for requested in args.system:
            system = resolve_system(session.systems, requested)
            if system.ref in seen_systems:
                continue
            seen_systems.add(system.ref)
            systems.append(system)
        combined = len(systems) > 1
        talkgroups_by_system = {
            system.ref: resolve_talkgroups(system, args.talkgroup or []) for system in systems
        }
        tz = resolve_timezone(args.tz, session.config)
        try:
            day = date.fromisoformat(args.date)
        except ValueError as exc:
            raise DownloadError("--date must be YYYY-MM-DD") from exc
        start, end = day_bounds(day, tz, start_time)
        selected: list[tuple[SystemInfo, dict[str, Any]]] = []
        for system in systems:
            log(
                f"Searching {system.label} ({system.ref}) for {day.isoformat()} "
                f"in {tz.key} ({start.isoformat()} to {end.isoformat()})"
            )
            talkgroup_refs = talkgroups_by_system[system.ref]
            calls = list_calls(session, system, start, end, talkgroup_refs or None)
            selected.extend((system, item) for item in calls)
            log(f"{len(calls)} calls on {system.label} for {day.isoformat()}")
        selected.sort(
            key=lambda pair: (parse_timestamp(pair[1].get("dateTime")), int(pair[1].get("id") or 0))
        )
        log(f"{len(selected)} calls across {len(systems)} system{'s' if combined else ''} for {day.isoformat()}")
        if args.mp3 and not shutil.which("ffmpeg"):
            raise DownloadError("ffmpeg is required for --mp3, and it was not found on this computer")

        label_part = "_".join(sanitize_filename(system.label, str(system.ref)) for system in systems)
        folder = f"{day.isoformat()}_{label_part}"
        if start_time is not None:
            folder = f"{day.isoformat()}_{start_time.strftime('%H%M')}_{label_part}"
        out_dir = Path(args.out) / folder
        audio_dir = out_dir / "audio"
        transcript_dir = out_dir / "transcripts"
        if not args.dry_run:
            audio_dir.mkdir(parents=True, exist_ok=True)
            transcript_dir.mkdir(parents=True, exist_ok=True)

        rows: list[dict[str, Any]] = []
        failures = 0
        sequence_width = max(4, len(str(len(selected))))
        for index, (system, item) in enumerate(selected, start=1):
            call_id = int(item["id"])
            stamp = parse_timestamp(item.get("dateTime")).astimezone(tz)
            talkgroup_ref = int(item.get("talkgroup") or 0)
            talkgroup_label = system.talkgroups.get(talkgroup_ref, str(talkgroup_ref))
            audio_name = ""
            transcript_name = ""
            transcript = ""
            if args.dry_run:
                log(
                    f"[{index}/{len(selected)}] {stamp.isoformat()} "
                    f"{system.label} call {call_id} {talkgroup_label}"
                )
            else:
                wanted_ext = ".mp3" if args.mp3 else None
                existing = existing_audio(audio_dir, call_id, wanted_ext)
                metadata: dict[str, Any] = {}
                stem = output_stem(
                    stamp,
                    talkgroup_label,
                    talkgroup_ref,
                    call_id,
                    sequence=index if combined else None,
                    system_label=system.label if combined else None,
                    sequence_width=sequence_width,
                )
                try:
                    if existing and not args.force:
                        audio_name = existing.name
                        log(f"[{index}/{len(selected)}] already have call {call_id}")
                        try:
                            metadata = session.fetch_call(call_id, download=False)
                        except DownloadError:
                            metadata = {}
                    else:
                        audio, mime, filename, metadata = download_one(session, call_id, pin, args.timeout)
                        ext = extension_for(mime, filename)
                        if args.mp3 and ext != ".mp3":
                            audio = convert_to_mp3(audio, ext)
                            ext = ".mp3"
                        audio_name = f"{stem}{ext}"
                        target = audio_dir / audio_name
                        target.write_bytes(audio)
                        log(f"[{index}/{len(selected)}] saved {audio_name} ({len(audio)} bytes)")
                    transcript = str(metadata.get("transcript") or "").strip()
                    if transcript:
                        transcript_name = f"{stem}.txt"
                        (transcript_dir / transcript_name).write_text(transcript + "\n", encoding="utf-8")
                except DownloadError as exc:
                    failures += 1
                    log(f"[{index}/{len(selected)}] call {call_id} failed: {exc}")
                    if "rate limit" in str(exc).lower():
                        time.sleep(args.retry_wait)
                        try:
                            audio, mime, filename, metadata = download_one(session, call_id, pin, args.timeout)
                            ext = extension_for(mime, filename)
                            if args.mp3 and ext != ".mp3":
                                audio = convert_to_mp3(audio, ext)
                                ext = ".mp3"
                            audio_name = f"{stem}{ext}"
                            (audio_dir / audio_name).write_bytes(audio)
                            failures -= 1
                            transcript = str(metadata.get("transcript") or "").strip()
                            if transcript:
                                transcript_name = f"{stem}.txt"
                                (transcript_dir / transcript_name).write_text(transcript + "\n", encoding="utf-8")
                            log(f"[{index}/{len(selected)}] saved {audio_name} after waiting out the rate limit")
                        except DownloadError as retry_exc:
                            log(f"[{index}/{len(selected)}] call {call_id} failed again: {retry_exc}")
                if args.pause > 0:
                    time.sleep(args.pause)

            rows.append(
                {
                    "call_id": call_id,
                    "date_time": stamp.isoformat(),
                    "system_ref": system.ref,
                    "system_label": system.label,
                    "talkgroup_ref": talkgroup_ref,
                    "talkgroup_label": talkgroup_label,
                    "duration": item.get("duration") or "",
                    "frequency": item.get("frequency") or "",
                    "source": item.get("source") or "",
                    "audio_file": audio_name,
                    "transcript_file": transcript_name,
                    "transcript": transcript,
                }
            )

        if not args.dry_run:
            write_manifest(out_dir / "manifest.csv", rows)
            (out_dir / "calls.json").write_text(json.dumps(rows, indent=2) + "\n", encoding="utf-8")
            log(f"Wrote {out_dir}")
        if failures:
            log(f"{failures} calls could not be downloaded")
            return 2
        return 0
    finally:
        session.close()


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Download ThinLine Radio calls for one or more systems on one date."
    )
    parser.add_argument("--url", required=True, help="ThinLine Radio base URL, for example https://radio.example.com")
    parser.add_argument(
        "--system",
        action="append",
        help="System ref or label. Repeat to combine several systems in time order.",
    )
    parser.add_argument("--date", help="Calendar date as YYYY-MM-DD")
    parser.add_argument(
        "--start-time",
        help="Only download calls at or after this local time, for example 20:00 or 8:00 PM",
    )
    parser.add_argument("--talkgroup", action="append", help="Talkgroup ref or label. Repeat to include several.")
    parser.add_argument("--pin", help="Listener PIN. Defaults to the TLR_PIN environment variable.")
    parser.add_argument("--tz", help="Timezone for the calendar date. Defaults to the server timezone, then UTC.")
    parser.add_argument("--out", default="downloads", help="Output directory (default: downloads)")
    parser.add_argument("--list-systems", action="store_true", help="Print systems this account can access and exit")
    parser.add_argument("--dry-run", action="store_true", help="List matching calls without downloading audio")
    parser.add_argument("--force", action="store_true", help="Download audio again even if the file already exists")
    parser.add_argument("--mp3", action="store_true", help="Convert each recording to MP3 with ffmpeg on this computer")
    parser.add_argument("--timeout", type=float, default=60.0, help="Network timeout in seconds")
    parser.add_argument("--pause", type=float, default=0.15, help="Seconds to wait between downloads")
    parser.add_argument("--retry-wait", type=float, default=20.0, help="Seconds to wait after a download rate limit")
    return parser


def main(argv: list[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    try:
        return run(args)
    except DownloadError as exc:
        log(str(exc))
        return 1
    except TimeoutError:
        log("Timed out waiting for ThinLine Radio")
        return 1
    except KeyboardInterrupt:
        log("Stopped")
        return 130


if __name__ == "__main__":
    sys.exit(main())
