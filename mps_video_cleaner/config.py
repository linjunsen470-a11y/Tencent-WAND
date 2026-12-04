"""Configuration loading and validation for Tencent Cloud MPS video cleaner."""

from __future__ import annotations

import os
from dataclasses import dataclass
from pathlib import Path

VALID_ERASE_MODES = frozenset({"subtitle", "supreme"})
VALID_SUBTITLE_MODELS = frozenset({"standard", "area"})
VALID_SEPARATE_TYPES = frozenset({"normal", "music"})
VALID_SEPARATE_TRACKS = frozenset({"vocal", "background"})
VALID_CONTAINERS = frozenset({"mp4", "flv", "mov", "mkv"})


def load_dotenv(dotenv_path: Path | None = None) -> None:
    """Load simple KEY=VALUE pairs from a .env file without overriding existing env vars."""
    path = dotenv_path or Path.cwd() / ".env"
    if not path.is_file():
        return
    for raw_line in path.read_text(encoding="utf-8").splitlines():
        line = raw_line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, _, value = line.partition("=")
        key = key.strip()
        value = value.strip().strip('"').strip("'")
        if key and key not in os.environ:
            os.environ[key] = value


def _parse_bool(raw: str | None, *, default: bool) -> bool:
    if raw is None or not raw.strip():
        return default
    lowered = raw.strip().lower()
    if lowered in {"1", "true", "yes", "on"}:
        return True
    if lowered in {"0", "false", "no", "off"}:
        return False
    return default


def _parse_optional_int(raw: str | None, *, env_name: str, errors: list[str]) -> int | None:
    if raw is None:
        return None
    stripped = raw.strip()
    if not stripped:
        return None
    try:
        return int(stripped)
    except ValueError:
        errors.append(f"环境变量 {env_name} 必须是整数，当前值: {raw!r}")
        return None


def _parse_int_with_default(
    raw: str | None,
    *,
    default: int,
    env_name: str,
    errors: list[str],
) -> int:
    if raw is None or not raw.strip():
        return default
    try:
        return int(raw.strip())
    except ValueError:
        errors.append(f"环境变量 {env_name} 必须是整数，当前值: {raw!r}")
        return default


@dataclass(frozen=True)
class MpsConfig:
    secret_id: str
    secret_key: str
    cos_bucket: str
    cos_region: str
    session_token: str = ""
    cos_work_prefix: str = "mps_video_cleaner"
    mps_region: str = ""
    mps_endpoint: str = "mps.tencentcloudapi.com"
    schedule_id: int | None = None
    erase_mode: str = "subtitle"
    subtitle_model: str = "standard"
    erase_template_id: int | None = None
    transcode_template_id: int | None = None
    audio_separate_enabled: bool = True
    audio_separate_type: str = "normal"
    audio_separate_track: str = "vocal"
    audio_denoise_enabled: bool = False
    video_codec: str = "h264"
    container: str = "mp4"
    poll_interval: int = 5
    poll_timeout: int = 1800
    parse_errors: tuple[str, ...] = ()

    @property
    def effective_mps_region(self) -> str:
        return self.mps_region or self.cos_region or "ap-guangzhou"

    @classmethod
    def from_env(
        cls,
        *,
        schedule_id_override: int | None = None,
        erase_mode_override: str | None = None,
        subtitle_model_override: str | None = None,
        erase_template_id_override: int | None = None,
        transcode_template_id_override: int | None = None,
        audio_separate_enabled_override: bool | None = None,
        audio_separate_type_override: str | None = None,
        audio_separate_track_override: str | None = None,
        audio_denoise_enabled_override: bool | None = None,
        dotenv_path: Path | None = None,
    ) -> "MpsConfig":
        load_dotenv(dotenv_path)
        parse_errors: list[str] = []

        secret_id = (
            os.getenv("TENCENTCLOUD_SECRET_ID")
            or os.getenv("TENCENT_SECRET_ID")
            or ""
        ).strip()
        secret_key = (
            os.getenv("TENCENTCLOUD_SECRET_KEY")
            or os.getenv("TENCENT_SECRET_KEY")
            or ""
        ).strip()
        session_token = (
            os.getenv("TENCENTCLOUD_SESSION_TOKEN")
            or os.getenv("TENCENT_SESSION_TOKEN")
            or ""
        ).strip()

        cos_bucket = os.getenv("COS_BUCKET", "").strip()
        cos_region = os.getenv("COS_REGION", "").strip()
        cos_work_prefix = (
            os.getenv("COS_WORK_PREFIX", "mps_video_cleaner").strip().strip("/")
            or "mps_video_cleaner"
        )

        mps_region = os.getenv("MPS_REGION", "").strip()
        mps_endpoint = (
            os.getenv("MPS_ENDPOINT", "mps.tencentcloudapi.com").strip()
            or "mps.tencentcloudapi.com"
        )

        schedule_id = (
            schedule_id_override
            if schedule_id_override is not None
            else _parse_optional_int(
                os.getenv("MPS_SCHEDULE_ID"),
                env_name="MPS_SCHEDULE_ID",
                errors=parse_errors,
            )
        )
        erase_template_id = (
            erase_template_id_override
            if erase_template_id_override is not None
            else _parse_optional_int(
                os.getenv("MPS_ERASE_TEMPLATE_ID"),
                env_name="MPS_ERASE_TEMPLATE_ID",
                errors=parse_errors,
            )
        )
        transcode_template_id = (
            transcode_template_id_override
            if transcode_template_id_override is not None
            else _parse_optional_int(
                os.getenv("MPS_TRANSCODE_TEMPLATE_ID"),
                env_name="MPS_TRANSCODE_TEMPLATE_ID",
                errors=parse_errors,
            )
        )

        erase_mode = (
            erase_mode_override
            if erase_mode_override is not None
            else os.getenv("MPS_ERASE_MODE", "subtitle")
        ).strip().lower() or "subtitle"

        subtitle_model = (
            subtitle_model_override
            if subtitle_model_override is not None
            else os.getenv("MPS_SUBTITLE_MODEL", "standard")
        ).strip().lower() or "standard"

        audio_separate_enabled = (
            audio_separate_enabled_override
            if audio_separate_enabled_override is not None
            else _parse_bool(os.getenv("MPS_AUDIO_SEPARATE_ENABLED"), default=True)
        )
        audio_separate_type = (
            audio_separate_type_override
            if audio_separate_type_override is not None
            else os.getenv("MPS_AUDIO_SEPARATE_TYPE", "normal")
        ).strip().lower() or "normal"
        audio_separate_track = (
            audio_separate_track_override
            if audio_separate_track_override is not None
            else os.getenv("MPS_AUDIO_SEPARATE_TRACK", "vocal")
        ).strip().lower() or "vocal"

        audio_denoise_enabled = (
            audio_denoise_enabled_override
            if audio_denoise_enabled_override is not None
            else _parse_bool(os.getenv("MPS_AUDIO_DENOISE_ENABLED"), default=False)
        )

        video_codec = os.getenv("MPS_VIDEO_CODEC", "h264").strip().lower() or "h264"
        container = os.getenv("MPS_CONTAINER", "mp4").strip().lower() or "mp4"

        poll_interval = _parse_int_with_default(
            os.getenv("MPS_POLL_INTERVAL"),
            default=5,
            env_name="MPS_POLL_INTERVAL",
            errors=parse_errors,
        )
        poll_timeout = _parse_int_with_default(
            os.getenv("MPS_POLL_TIMEOUT"),
            default=1800,
            env_name="MPS_POLL_TIMEOUT",
            errors=parse_errors,
        )

        return cls(
            secret_id=secret_id,
            secret_key=secret_key,
            session_token=session_token,
            cos_bucket=cos_bucket,
            cos_region=cos_region,
            cos_work_prefix=cos_work_prefix,
            mps_region=mps_region,
            mps_endpoint=mps_endpoint,
            schedule_id=schedule_id,
            erase_mode=erase_mode,
            subtitle_model=subtitle_model,
            erase_template_id=erase_template_id,
            transcode_template_id=transcode_template_id,
            audio_separate_enabled=audio_separate_enabled,
            audio_separate_type=audio_separate_type,
            audio_separate_track=audio_separate_track,
            audio_denoise_enabled=audio_denoise_enabled,
            video_codec=video_codec,
            container=container,
            poll_interval=max(1, poll_interval),
            poll_timeout=max(10, poll_timeout),
            parse_errors=tuple(parse_errors),
        )

    def validate(self) -> list[str]:
        errors = list(self.parse_errors)
        if not self.secret_id:
            errors.append("缺少环境变量 TENCENTCLOUD_SECRET_ID（腾讯云 SecretId）")
        if not self.secret_key:
            errors.append("缺少环境变量 TENCENTCLOUD_SECRET_KEY（腾讯云 SecretKey）")
        if not self.cos_bucket:
            errors.append("缺少环境变量 COS_BUCKET（用于上传与承接 MPS 输出的 COS 存储桶名称）")
        if not self.cos_region:
            errors.append("缺少环境变量 COS_REGION（COS 存储桶地域，如 ap-guangzhou）")

        if self.schedule_id is not None and self.schedule_id <= 0:
            errors.append(f"MPS_SCHEDULE_ID 必须为正整数，当前值: {self.schedule_id}")
        if self.erase_template_id is not None and self.erase_template_id <= 0:
            errors.append(
                f"MPS_ERASE_TEMPLATE_ID 必须为正整数，当前值: {self.erase_template_id}"
            )
        if self.transcode_template_id is not None and self.transcode_template_id <= 0:
            errors.append(
                f"MPS_TRANSCODE_TEMPLATE_ID 必须为正整数，当前值: {self.transcode_template_id}"
            )

        if self.erase_mode not in VALID_ERASE_MODES:
            errors.append(
                f"MPS_ERASE_MODE 无效: {self.erase_mode!r}（仅支持 {sorted(VALID_ERASE_MODES)}）"
            )
        if self.subtitle_model not in VALID_SUBTITLE_MODELS:
            errors.append(
                f"MPS_SUBTITLE_MODEL 无效: {self.subtitle_model!r}（仅支持 {sorted(VALID_SUBTITLE_MODELS)}）"
            )
        if self.audio_separate_type not in VALID_SEPARATE_TYPES:
            errors.append(
                f"MPS_AUDIO_SEPARATE_TYPE 无效: {self.audio_separate_type!r}（仅支持 {sorted(VALID_SEPARATE_TYPES)}）"
            )
        if self.audio_separate_track not in VALID_SEPARATE_TRACKS:
            errors.append(
                f"MPS_AUDIO_SEPARATE_TRACK 无效: {self.audio_separate_track!r}（仅支持 {sorted(VALID_SEPARATE_TRACKS)}）"
            )
        if self.container not in VALID_CONTAINERS:
            errors.append(
                f"MPS_CONTAINER 无效: {self.container!r}（仅支持 {sorted(VALID_CONTAINERS)}）"
            )
        return errors
