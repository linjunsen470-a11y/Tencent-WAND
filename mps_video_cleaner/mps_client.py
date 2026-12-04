"""Tencent Cloud MPS & COS API client wrapper for smart erasure and vocal isolation."""

from __future__ import annotations

import json
import re
import time
import uuid
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Callable, Sequence
from urllib.parse import unquote, urlparse

from .config import MpsConfig

# Preset SmartErase template ID for "智能擦除-大模型至尊版" (docs: product/862/119629)
SUPREME_ERASE_TEMPLATE_ID = 303

# Directly downloadable single-file video containers (excludes audio-only & HLS/DASH manifests)
DIRECT_DOWNLOAD_VIDEO_FORMATS: frozenset[str] = frozenset(
    {"mp4", "mov", "mkv", "flv", "ts", "webm", "avi", "m4v"}
)
PLAYLIST_EXTENSIONS: frozenset[str] = frozenset({".m3u8", ".mpd"})


class MpsClientError(RuntimeError):
    """Raised when a Tencent Cloud MPS or COS API call fails."""


@dataclass(frozen=True)
class CosObjectRef:
    bucket: str
    region: str
    key: str  # normalized without leading '/'

    def __post_init__(self) -> None:
        object.__setattr__(self, "key", normalize_cos_key(self.key))

    @property
    def mps_object(self) -> str:
        return normalize_mps_object(self.key)

    @property
    def uri(self) -> str:
        return f"cos://{self.bucket}/{self.key}"


@dataclass(frozen=True)
class MediaSourceRef:
    source_type: str  # "COS" | "URL"
    cos_object: CosObjectRef | None = None
    url: str | None = None
    uploaded_by_cleaner: bool = False

    def to_mps_input_info(self) -> dict[str, Any]:
        if self.source_type == "URL":
            if not self.url:
                raise MpsClientError("URL 输入缺少有效的链接地址")
            return {
                "Type": "URL",
                "UrlInputInfo": {"Url": self.url},
            }
        if self.source_type == "COS":
            if self.cos_object is None:
                raise MpsClientError("COS 输入缺少有效的对象引用")
            return {
                "Type": "COS",
                "CosInputInfo": {
                    "Bucket": self.cos_object.bucket,
                    "Region": self.cos_object.region,
                    "Object": self.cos_object.mps_object,
                },
            }
        raise MpsClientError(f"不支持的 MPS 输入类型: {self.source_type}")


@dataclass
class EnvironmentCheckResult:
    ok: bool
    cos_bucket: str
    cos_region: str
    mps_region: str
    schedule_id: int | None
    erase_mode: str
    erase_template_id: int | None
    transcode_template_id: int | None
    cos_accessible: bool
    mps_accessible: bool
    messages: list[str]


@dataclass
class ExecutionResult:
    task_id: str
    status: str
    output_object: CosObjectRef
    erase_task_id: str | None = None
    transcode_task_id: str | None = None
    schedule_task_id: str | None = None
    intermediate_objects: list[CosObjectRef] = field(default_factory=list)
    raw_result: dict[str, Any] | None = None


def is_http_url(value: str) -> bool:
    parsed = urlparse(value)
    return parsed.scheme in {"http", "https"} and bool(parsed.netloc)


def normalize_cos_key(key: str) -> str:
    return key.strip().lstrip("/")


def normalize_mps_object(key: str) -> str:
    clean = normalize_cos_key(key)
    return f"/{clean}" if clean else "/"


def normalize_mps_dir(path: str) -> str:
    clean = path.strip().strip("/")
    return f"/{clean}/" if clean else "/"


def parse_cos_uri(value: str, *, default_region: str) -> CosObjectRef | None:
    """Parse `cos://bucket/path/to/file.mp4` or `cos://bucket@region/path/to/file.mp4`."""
    parsed = urlparse(value)
    if parsed.scheme.lower() != "cos":
        return None
    netloc = parsed.netloc.strip()
    if not netloc:
        raise MpsClientError(f"无效的 COS URI（缺少 Bucket）: {value}")
    if "@" in netloc:
        bucket, region = netloc.split("@", 1)
    else:
        bucket, region = netloc, default_region
    bucket = bucket.strip()
    region = region.strip()
    key = normalize_cos_key(unquote(parsed.path))
    if not bucket or not key:
        raise MpsClientError(f"无效的 COS URI（需包含 Bucket 与对象路径）: {value}")
    if not region:
        raise MpsClientError(
            f"COS URI 未指定地域且未配置 COS_REGION: {value}"
        )
    return CosObjectRef(bucket=bucket, region=region, key=key)


def _sanitize_filename(name: str) -> str:
    cleaned = re.sub(r"[^A-Za-z0-9._-]+", "_", name).strip("_")
    return cleaned or "video.mp4"


def _is_direct_video_path(path: str) -> bool:
    suffix = Path(path.strip()).suffix.lower()
    if suffix in PLAYLIST_EXTENSIONS:
        return False
    if suffix.startswith("."):
        return suffix[1:] in DIRECT_DOWNLOAD_VIDEO_FORMATS
    return False


def _extract_cos_output_ref(
    path: str | None,
    output_storage: dict[str, Any] | None,
    *,
    default_bucket: str,
    default_region: str,
) -> CosObjectRef | None:
    if not path or not str(path).strip():
        return None
    bucket = default_bucket
    region = default_region
    if isinstance(output_storage, dict):
        cos_storage = output_storage.get("CosOutputStorage")
        if isinstance(cos_storage, dict):
            bucket = str(cos_storage.get("Bucket") or bucket).strip()
            region = str(cos_storage.get("Region") or region).strip()
    if not bucket or not region:
        return None
    return CosObjectRef(bucket=bucket, region=region, key=str(path))


class TencentMpsClient:
    """Wrapper over Tencent Cloud MPS (v20190612) and COS Python SDKs."""

    def __init__(self, config: MpsConfig) -> None:
        self.config = config
        self._mps_client: Any = None
        self._cos_clients: dict[str, Any] = {}

    def _get_mps_client(self) -> Any:
        if self._mps_client is not None:
            return self._mps_client
        try:
            from tencentcloud.common import credential
            from tencentcloud.common.profile.client_profile import ClientProfile
            from tencentcloud.common.profile.http_profile import HttpProfile
            from tencentcloud.mps.v20190612 import mps_client
        except ImportError as exc:
            raise MpsClientError(
                "未安装 tencentcloud-sdk-python-mps，请先运行: pip install -r requirements.txt"
            ) from exc

        cred = credential.Credential(
            self.config.secret_id,
            self.config.secret_key,
            token=self.config.session_token or None,
        )
        http_profile = HttpProfile()
        http_profile.endpoint = self.config.mps_endpoint
        client_profile = ClientProfile()
        client_profile.httpProfile = http_profile
        self._mps_client = mps_client.MpsClient(
            cred,
            self.config.effective_mps_region,
            client_profile,
        )
        return self._mps_client

    def _get_cos_client(self, region: str | None = None) -> Any:
        target_region = (region or self.config.cos_region).strip()
        if target_region in self._cos_clients:
            return self._cos_clients[target_region]
        try:
            from qcloud_cos import CosConfig, CosS3Client
        except ImportError as exc:
            raise MpsClientError(
                "未安装 cos-python-sdk-v5，请先运行: pip install -r requirements.txt"
            ) from exc

        cos_cfg = CosConfig(
            Region=target_region,
            SecretId=self.config.secret_id,
            SecretKey=self.config.secret_key,
            Token=self.config.session_token or None,
            Scheme="https",
        )
        client = CosS3Client(cos_cfg)
        self._cos_clients[target_region] = client
        return client

    def _call_mps(self, action: str, payload: dict[str, Any]) -> dict[str, Any]:
        client = self._get_mps_client()
        method = getattr(client, action, None)
        if method is None:
            raise MpsClientError(f"MPS SDK 不支持接口: {action}")

        try:
            from tencentcloud.mps.v20190612 import models as mps_models

            req_cls = getattr(mps_models, f"{action}Request", None)
            if req_cls is not None:
                req = req_cls()
                req.from_json_string(json.dumps(payload, ensure_ascii=False))
            else:
                req = payload
        except ImportError:
            # Allow unit tests with mock/fake clients when SDK is not installed
            req = payload

        try:
            resp = method(req)
        except MpsClientError:
            raise
        except Exception as exc:
            raise MpsClientError(f"MPS API {action} 调用失败: {exc}") from exc

        if isinstance(resp, dict):
            return resp
        if hasattr(resp, "to_json_string"):
            return json.loads(resp.to_json_string())
        raise MpsClientError(f"MPS API {action} 返回了无法解析的响应类型: {type(resp).__name__}")

    def _default_output_storage(self) -> dict[str, Any]:
        return {
            "Type": "COS",
            "CosOutputStorage": {
                "Bucket": self.config.cos_bucket,
                "Region": self.config.cos_region,
            },
        }

    def check_environment(self) -> EnvironmentCheckResult:
        """Dry-run check: verify credentials, COS bucket access, and MPS API/templates."""
        errors = self.config.validate()
        if errors:
            return EnvironmentCheckResult(
                ok=False,
                cos_bucket=self.config.cos_bucket,
                cos_region=self.config.cos_region,
                mps_region=self.config.effective_mps_region,
                schedule_id=self.config.schedule_id,
                erase_mode=self.config.erase_mode,
                erase_template_id=self.config.erase_template_id,
                transcode_template_id=self.config.transcode_template_id,
                cos_accessible=False,
                mps_accessible=False,
                messages=errors,
            )

        messages: list[str] = []
        cos_accessible = False
        mps_accessible = False

        try:
            cos_client = self._get_cos_client(self.config.cos_region)
            cos_client.head_bucket(Bucket=self.config.cos_bucket)
            cos_accessible = True
            messages.append(
                f"COS 存储桶 `{self.config.cos_bucket}` ({self.config.cos_region}) 连通性校验通过。"
            )
        except Exception as exc:
            messages.append(f"COS 存储桶校验失败: {exc}")

        try:
            if self.config.schedule_id is not None:
                data = self._call_mps(
                    "DescribeSchedules",
                    {"ScheduleIds": [self.config.schedule_id]},
                )
                schedules = data.get("ScheduleInfoSet") or []
                if not schedules:
                    messages.append(
                        f"MPS 编排 ID `{self.config.schedule_id}` 不存在或无权限访问。"
                    )
                else:
                    mps_accessible = True
                    sched = schedules[0]
                    messages.append(
                        f"MPS 编排 ID `{self.config.schedule_id}` 校验通过"
                        f"（名称={sched.get('ScheduleName', '')}，状态={sched.get('Status', '')}）。"
                    )
            else:
                erase_ok = True
                transcode_ok = True

                if self.config.erase_template_id is not None:
                    data = self._call_mps(
                        "DescribeSmartEraseTemplates",
                        {"Definitions": [self.config.erase_template_id]},
                    )
                    items = data.get("SmartEraseTemplateSet") or []
                    if not items:
                        erase_ok = False
                        messages.append(
                            f"自定义智能擦除模板 ID `{self.config.erase_template_id}` 不存在。"
                        )
                    else:
                        messages.append(
                            f"智能擦除模板 ID `{self.config.erase_template_id}` 校验通过"
                            f"（名称={items[0].get('Name', '')}）。"
                        )
                elif self.config.erase_mode == "supreme":
                    data = self._call_mps(
                        "DescribeSmartEraseTemplates",
                        {"Definitions": [SUPREME_ERASE_TEMPLATE_ID]},
                    )
                    items = data.get("SmartEraseTemplateSet") or []
                    if not items:
                        erase_ok = False
                        messages.append(
                            f"预设智能擦除大模型至尊版模板 `{SUPREME_ERASE_TEMPLATE_ID}` 查询不到，请确认账号已开通对应能力。"
                        )
                    else:
                        messages.append(
                            f"MPS 智能擦除校验通过：将使用 {SUPREME_ERASE_TEMPLATE_ID} 号预设模板（大模型至尊版）。"
                        )
                else:
                    self._call_mps("DescribeSmartEraseTemplates", {"Limit": 1})
                    messages.append(
                        f"MPS 智能擦除连通性通过：默认使用内联 RawParameter 去字幕自动擦除"
                        f"（SubtitleModel={self.config.subtitle_model}）。"
                    )

                if self.config.transcode_template_id is not None:
                    data = self._call_mps(
                        "DescribeTranscodeTemplates",
                        {"Definitions": [self.config.transcode_template_id]},
                    )
                    items = data.get("TranscodeTemplateSet") or []
                    if not items:
                        transcode_ok = False
                        messages.append(
                            f"自定义转码模板 ID `{self.config.transcode_template_id}` 不存在。"
                        )
                    else:
                        messages.append(
                            f"转码模板 ID `{self.config.transcode_template_id}` 校验通过"
                            f"（名称={items[0].get('Name', '')}）。"
                        )
                else:
                    audio_parts: list[str] = []
                    if self.config.audio_separate_enabled:
                        audio_parts.append(
                            f"人声分离(Type={self.config.audio_separate_type}, Track={self.config.audio_separate_track})"
                        )
                    if self.config.audio_denoise_enabled:
                        audio_parts.append("音频降噪(Denoise=ON)")
                    audio_desc = " + ".join(audio_parts) if audio_parts else "无额外音频增强"
                    messages.append(
                        f"第 2 步转码将使用内联 RawParameter（{self.config.video_codec}/{self.config.container}，"
                        f"随源画质，{audio_desc}）。"
                    )

                mps_accessible = erase_ok and transcode_ok
        except MpsClientError as exc:
            messages.append(f"MPS API 校验失败: {exc}")

        return EnvironmentCheckResult(
            ok=cos_accessible and mps_accessible,
            cos_bucket=self.config.cos_bucket,
            cos_region=self.config.cos_region,
            mps_region=self.config.effective_mps_region,
            schedule_id=self.config.schedule_id,
            erase_mode=self.config.erase_mode,
            erase_template_id=self.config.erase_template_id,
            transcode_template_id=self.config.transcode_template_id,
            cos_accessible=cos_accessible,
            mps_accessible=mps_accessible,
            messages=messages,
        )

    def prepare_input(self, source: str, *, run_id: str | None = None) -> MediaSourceRef:
        """Prepare a local file, HTTP(S) URL, or existing `cos://` URI for MPS processing."""
        if is_http_url(source):
            return MediaSourceRef(
                source_type="URL",
                url=source,
                uploaded_by_cleaner=False,
            )

        cos_ref = parse_cos_uri(source, default_region=self.config.cos_region)
        if cos_ref is not None:
            return MediaSourceRef(
                source_type="COS",
                cos_object=cos_ref,
                uploaded_by_cleaner=False,
            )

        local_path = Path(source)
        if not local_path.is_file():
            raise MpsClientError(f"本地视频文件不存在: {local_path}")

        effective_run_id = run_id or uuid.uuid4().hex[:12]
        safe_name = _sanitize_filename(local_path.name)
        key = normalize_cos_key(
            f"{self.config.cos_work_prefix}/tmp/{effective_run_id}/{safe_name}"
        )
        cos_client = self._get_cos_client(self.config.cos_region)
        try:
            cos_client.upload_file(
                Bucket=self.config.cos_bucket,
                LocalFilePath=str(local_path.resolve()),
                Key=key,
            )
        except Exception as exc:
            raise MpsClientError(f"上传本地视频到 COS 失败 ({local_path} -> {key}): {exc}") from exc

        return MediaSourceRef(
            source_type="COS",
            cos_object=CosObjectRef(
                bucket=self.config.cos_bucket,
                region=self.config.cos_region,
                key=key,
            ),
            uploaded_by_cleaner=True,
        )

    def build_smart_erase_task(self) -> dict[str, Any]:
        """Build the `SmartEraseTask` payload for ProcessMedia (doc 862/119629)."""
        if self.config.erase_template_id is not None:
            return {"Definition": self.config.erase_template_id}
        if self.config.erase_mode == "supreme":
            return {"Definition": SUPREME_ERASE_TEMPLATE_ID}
        return {
            "Definition": 0,
            "RawParameter": {
                "EraseType": "subtitle",
                "EraseSubtitleConfig": {
                    "SubtitleEraseMethod": "auto",
                    "SubtitleModel": self.config.subtitle_model,
                },
            },
        }

    def build_transcode_task(self) -> dict[str, Any]:
        """Build a single `TranscodeTaskInput` payload for ProcessMedia (doc 862/118702)."""
        if self.config.transcode_template_id is not None:
            return {"Definition": self.config.transcode_template_id}

        audio_enhance: dict[str, Any] = {}
        if self.config.audio_separate_enabled:
            audio_enhance["Separate"] = {
                "Switch": "ON",
                "Type": self.config.audio_separate_type,
                "Track": self.config.audio_separate_track,
            }
        if self.config.audio_denoise_enabled:
            audio_enhance["Denoise"] = {"Switch": "ON"}

        raw_param: dict[str, Any] = {
            "Container": self.config.container,
            "RemoveVideo": 0,
            "RemoveAudio": 0,
            "VideoTemplate": {
                "Codec": self.config.video_codec,
                "Bitrate": 0,
                "Fps": 0,
                "Width": 0,
                "Height": 0,
            },
            "AudioTemplate": {
                "Codec": "aac",
                "Bitrate": 0,
                "SampleRate": 0,
                "AudioChannel": 2,
            },
        }
        if audio_enhance:
            raw_param["EnhanceConfig"] = {"AudioEnhance": audio_enhance}

        return {
            "Definition": 0,
            "RawParameter": raw_param,
        }

    def start_smart_erase(self, input_info: dict[str, Any], *, output_dir: str) -> str:
        payload = {
            "InputInfo": input_info,
            "OutputStorage": self._default_output_storage(),
            "OutputDir": normalize_mps_dir(output_dir),
            "SmartEraseTask": self.build_smart_erase_task(),
        }
        data = self._call_mps("ProcessMedia", payload)
        task_id = str(data.get("TaskId") or "").strip()
        if not task_id:
            raise MpsClientError(f"ProcessMedia (SmartEraseTask) 未返回 TaskId: {data}")
        return task_id

    def start_transcode(self, input_info: dict[str, Any], *, output_dir: str) -> str:
        payload = {
            "InputInfo": input_info,
            "OutputStorage": self._default_output_storage(),
            "OutputDir": normalize_mps_dir(output_dir),
            "MediaProcessTask": {
                "TranscodeTaskSet": [self.build_transcode_task()],
            },
        }
        data = self._call_mps("ProcessMedia", payload)
        task_id = str(data.get("TaskId") or "").strip()
        if not task_id:
            raise MpsClientError(f"ProcessMedia (TranscodeTaskSet) 未返回 TaskId: {data}")
        return task_id

    def start_schedule(self, input_info: dict[str, Any], *, output_dir: str) -> str:
        if self.config.schedule_id is None:
            raise MpsClientError("未配置 MPS_SCHEDULE_ID，无法发起编排任务")
        payload = {
            "InputInfo": input_info,
            "OutputStorage": self._default_output_storage(),
            "OutputDir": normalize_mps_dir(output_dir),
            "ScheduleId": self.config.schedule_id,
        }
        data = self._call_mps("ProcessMedia", payload)
        task_id = str(data.get("TaskId") or "").strip()
        if not task_id:
            raise MpsClientError(f"ProcessMedia (ScheduleId={self.config.schedule_id}) 未返回 TaskId: {data}")
        return task_id

    def wait_for_task(self, task_id: str) -> dict[str, Any]:
        """Poll `DescribeTaskDetail` until the task reaches `FINISH`."""
        deadline = time.monotonic() + self.config.poll_timeout
        while time.monotonic() < deadline:
            data = self._call_mps("DescribeTaskDetail", {"TaskId": task_id})
            status = str(data.get("Status") or "").upper()
            if status == "FINISH":
                return data
            if status in {"FAILED", "FAIL", "ERROR", "CANCELED"}:
                raise MpsClientError(f"MPS 任务异常终止 (TaskId={task_id}, Status={status}): {data}")
            time.sleep(self.config.poll_interval)
        raise MpsClientError(f"MPS 任务轮询超时 (TaskId={task_id})")

    def _extract_smart_erase_output(self, detail: dict[str, Any], *, task_id: str) -> CosObjectRef:
        workflow = detail.get("WorkflowTask") or {}
        if workflow.get("ErrCode") not in (0, None):
            raise MpsClientError(
                f"MPS 智能擦除工作流失败 (TaskId={task_id}, ErrCode={workflow.get('ErrCode')}): "
                f"{workflow.get('Message', '')}"
            )

        erase_res = workflow.get("SmartEraseTaskResult")
        if not isinstance(erase_res, dict):
            raise MpsClientError(
                f"MPS 智能擦除完成但响应缺少 WorkflowTask.SmartEraseTaskResult (TaskId={task_id}): {detail}"
            )

        status = str(erase_res.get("Status") or "").upper()
        err_ext = str(erase_res.get("ErrCodeExt") or "").strip()
        if status != "SUCCESS" or err_ext:
            raise MpsClientError(
                f"MPS 智能擦除子任务失败 (TaskId={task_id}, Status={status}, "
                f"ErrCodeExt={err_ext}): {erase_res.get('Message', '')}"
            )

        output = erase_res.get("Output") or {}
        out_path = output.get("Path") or output.get("ErasedVideoPath")
        ref = _extract_cos_output_ref(
            out_path,
            output.get("OutputStorage"),
            default_bucket=self.config.cos_bucket,
            default_region=self.config.cos_region,
        )
        if ref is None or not _is_direct_video_path(ref.key):
            raise MpsClientError(
                f"MPS 智能擦除完成但未返回可直接下载的视频路径 (TaskId={task_id}, Path={out_path!r}): {erase_res}"
            )
        return ref

    def _extract_transcode_output(self, detail: dict[str, Any], *, task_id: str) -> CosObjectRef:
        workflow = detail.get("WorkflowTask") or {}
        if workflow.get("ErrCode") not in (0, None):
            raise MpsClientError(
                f"MPS 转码工作流失败 (TaskId={task_id}, ErrCode={workflow.get('ErrCode')}): "
                f"{workflow.get('Message', '')}"
            )

        result_set = workflow.get("MediaProcessResultSet") or []
        transcode_task: dict[str, Any] | None = None
        for item in result_set:
            if not isinstance(item, dict):
                continue
            if item.get("Type") == "Transcode" and isinstance(item.get("TranscodeTask"), dict):
                transcode_task = item["TranscodeTask"]
                break

        if transcode_task is None:
            raise MpsClientError(
                f"MPS 转码完成但未找到 Transcode 结果 (TaskId={task_id}): {detail}"
            )

        status = str(transcode_task.get("Status") or "").upper()
        err_ext = str(transcode_task.get("ErrCodeExt") or "").strip()
        err_code = transcode_task.get("ErrCode")
        if status != "SUCCESS" or err_ext or err_code not in (0, None):
            raise MpsClientError(
                f"MPS 转码子任务失败 (TaskId={task_id}, Status={status}, "
                f"ErrCodeExt={err_ext}, ErrCode={err_code}): {transcode_task.get('Message', '')}"
            )

        output = transcode_task.get("Output") or {}
        out_path = output.get("Path")
        ref = _extract_cos_output_ref(
            out_path,
            output.get("OutputStorage"),
            default_bucket=self.config.cos_bucket,
            default_region=self.config.cos_region,
        )
        if ref is None or not _is_direct_video_path(ref.key):
            raise MpsClientError(
                f"MPS 转码完成但未返回可直接下载的单文件视频路径 (TaskId={task_id}, Path={out_path!r}): {transcode_task}"
            )
        return ref

    def _extract_schedule_outputs(
        self,
        detail: dict[str, Any],
        *,
        task_id: str,
        source_cos: CosObjectRef | None,
    ) -> tuple[CosObjectRef, list[CosObjectRef]]:
        sched = detail.get("ScheduleTask") or {}
        if sched.get("ErrCode") not in (0, None):
            raise MpsClientError(
                f"MPS 编排任务失败 (TaskId={task_id}, ErrCode={sched.get('ErrCode')}): "
                f"{sched.get('Message', '')}"
            )

        activities = sched.get("ActivityResultSet") or []
        if not activities:
            raise MpsClientError(
                f"MPS 编排任务完成但 ActivityResultSet 为空 (TaskId={task_id}): {detail}"
            )

        transcode_refs: list[CosObjectRef] = []
        erase_refs: list[CosObjectRef] = []
        all_generated: list[CosObjectRef] = []

        for act in activities:
            if not isinstance(act, dict):
                continue
            res_item = act.get("ActivityResItem") or {}
            if not isinstance(res_item, dict):
                continue

            for key_name, bucket_list in (
                ("TranscodeTask", transcode_refs),
                ("SmartEraseTask", erase_refs),
            ):
                sub = res_item.get(key_name)
                if not isinstance(sub, dict):
                    continue
                sub_status = str(sub.get("Status") or "").upper()
                sub_err = str(sub.get("ErrCodeExt") or "").strip()
                if sub_status == "FAIL" or sub_err:
                    raise MpsClientError(
                        f"MPS 编排子任务 {key_name} 失败 (TaskId={task_id}, "
                        f"Status={sub_status}, ErrCodeExt={sub_err}): {sub.get('Message', '')}"
                    )
                output = sub.get("Output") or {}
                out_path = output.get("Path") or output.get("ErasedVideoPath")
                ref = _extract_cos_output_ref(
                    out_path,
                    output.get("OutputStorage"),
                    default_bucket=self.config.cos_bucket,
                    default_region=self.config.cos_region,
                )
                if ref is not None:
                    if source_cos is not None and (ref.bucket, ref.key) == (
                        source_cos.bucket,
                        source_cos.key,
                    ):
                        continue
                    if ref not in all_generated:
                        all_generated.append(ref)
                    if _is_direct_video_path(ref.key):
                        bucket_list.append(ref)

            # Also check any other failed activity nodes inside the schedule
            for node_key, node_val in res_item.items():
                if node_key in {"TranscodeTask", "SmartEraseTask"} or not isinstance(node_val, dict):
                    continue
                node_status = str(node_val.get("Status") or "").upper()
                node_err = str(node_val.get("ErrCodeExt") or "").strip()
                if node_status == "FAIL" or node_err:
                    raise MpsClientError(
                        f"MPS 编排子任务 {node_key} 失败 (TaskId={task_id}, "
                        f"Status={node_status}, ErrCodeExt={node_err}): {node_val.get('Message', '')}"
                    )

        # Prefer the final Transcode output when present, else the final SmartErase output
        final_ref = (
            transcode_refs[-1]
            if transcode_refs
            else (erase_refs[-1] if erase_refs else None)
        )
        if final_ref is None:
            raise MpsClientError(
                f"MPS 编排任务已完成 (TaskId={task_id})，但未在 ActivityResultSet 中找到可确认的"
                f"单文件视频输出产物；为避免误将原片当作已处理成品，已中止下载。"
            )

        intermediates = [
            obj for obj in all_generated if (obj.bucket, obj.key) != (final_ref.bucket, final_ref.key)
        ]
        return final_ref, intermediates

    def run_cleaning_pipeline(
        self,
        source_ref: MediaSourceRef,
        *,
        run_id: str | None = None,
        on_intermediate_object: Callable[[CosObjectRef], None] | None = None,
    ) -> ExecutionResult:
        """Execute SmartErase + Transcode vocal isolation, or a pre-configured MPS Schedule."""
        effective_run_id = run_id or uuid.uuid4().hex[:12]
        base_dir = f"/{self.config.cos_work_prefix}/runs/{effective_run_id}"
        input_info = source_ref.to_mps_input_info()

        if self.config.schedule_id is not None:
            sched_task_id = self.start_schedule(
                input_info,
                output_dir=f"{base_dir}/schedule/",
            )
            detail = self.wait_for_task(sched_task_id)
            final_obj, intermediates = self._extract_schedule_outputs(
                detail,
                task_id=sched_task_id,
                source_cos=source_ref.cos_object,
            )
            if on_intermediate_object is not None:
                for inter in intermediates:
                    on_intermediate_object(inter)
            return ExecutionResult(
                task_id=sched_task_id,
                status="FINISH",
                output_object=final_obj,
                schedule_task_id=sched_task_id,
                intermediate_objects=intermediates,
                raw_result={"schedule": detail},
            )

        # Step 1: SmartErase (subtitle removal or 303 supreme model / custom template)
        erase_task_id = self.start_smart_erase(
            input_info,
            output_dir=f"{base_dir}/erase/",
        )
        erase_detail = self.wait_for_task(erase_task_id)
        erased_obj = self._extract_smart_erase_output(erase_detail, task_id=erase_task_id)
        if on_intermediate_object is not None:
            on_intermediate_object(erased_obj)

        # Step 2: Transcode with AudioEnhance.Separate (vocal isolation) / optional Denoise
        step2_input = {
            "Type": "COS",
            "CosInputInfo": {
                "Bucket": erased_obj.bucket,
                "Region": erased_obj.region,
                "Object": erased_obj.mps_object,
            },
        }
        transcode_task_id = self.start_transcode(
            step2_input,
            output_dir=f"{base_dir}/transcode/",
        )
        transcode_detail = self.wait_for_task(transcode_task_id)
        final_obj = self._extract_transcode_output(transcode_detail, task_id=transcode_task_id)

        return ExecutionResult(
            task_id=f"{erase_task_id}+{transcode_task_id}",
            status="FINISH",
            output_object=final_obj,
            erase_task_id=erase_task_id,
            transcode_task_id=transcode_task_id,
            intermediate_objects=[erased_obj],
            raw_result={
                "erase": erase_detail,
                "transcode": transcode_detail,
            },
        )

    def download_cos_object(self, obj: CosObjectRef, destination: Path) -> Path:
        """Download a processed COS object to local disk."""
        destination.parent.mkdir(parents=True, exist_ok=True)
        cos_client = self._get_cos_client(obj.region)
        try:
            cos_client.download_file(
                Bucket=obj.bucket,
                Key=obj.key,
                DestFilePath=str(destination),
            )
        except Exception as exc:
            raise MpsClientError(
                f"从 COS 下载成品视频失败 ({obj.uri} -> {destination}): {exc}"
            ) from exc
        return destination

    def delete_cos_objects(
        self,
        objects: Sequence[CosObjectRef],
    ) -> tuple[list[CosObjectRef], list[CosObjectRef]]:
        """Delete temporary/intermediate COS objects, returning `(deleted, failed)`."""
        unique_objs: list[CosObjectRef] = []
        seen: set[tuple[str, str]] = set()
        for obj in objects:
            ident = (obj.bucket, obj.key)
            if obj.bucket and obj.key and ident not in seen:
                seen.add(ident)
                unique_objs.append(obj)

        deleted: list[CosObjectRef] = []
        failed: list[CosObjectRef] = []
        for obj in unique_objs:
            try:
                cos_client = self._get_cos_client(obj.region)
                cos_client.delete_object(Bucket=obj.bucket, Key=obj.key)
                deleted.append(obj)
            except Exception:
                failed.append(obj)
        return deleted, failed
