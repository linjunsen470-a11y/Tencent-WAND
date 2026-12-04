"""Single-video and batch processing pipeline for Tencent Cloud MPS cleaner."""

from __future__ import annotations

import json
import time
import uuid
from dataclasses import asdict, dataclass, field
from pathlib import Path
from urllib.parse import unquote, urlparse

from .mps_client import CosObjectRef, TencentMpsClient, is_http_url

VIDEO_EXTENSIONS = {".mp4", ".mov", ".mkv", ".avi", ".flv", ".webm", ".m4v", ".ts"}


@dataclass
class VideoJobReport:
    source: str
    status: str
    source_cos_uri: str | None = None
    output_cos_uri: str | None = None
    task_id: str | None = None
    erase_task_id: str | None = None
    transcode_task_id: str | None = None
    schedule_task_id: str | None = None
    output_path: str | None = None
    cleaned_remote: bool = False
    cleaned_cos_objects: list[str] = field(default_factory=list)
    failed_cleanup_cos_objects: list[str] = field(default_factory=list)
    elapsed_seconds: float = 0.0
    error: str | None = None


def _is_cos_uri(value: str) -> bool:
    return urlparse(value).scheme.lower() == "cos"


def collect_inputs(input_target: str) -> list[str]:
    """Resolve a single HTTP(S) URL, a `cos://` URI, a local video file, or a directory."""
    if is_http_url(input_target) or _is_cos_uri(input_target):
        return [input_target]

    path = Path(input_target)
    if path.is_file():
        return [str(path)]
    if path.is_dir():
        return sorted(
            str(p)
            for p in path.rglob("*")
            if p.is_file() and p.suffix.lower() in VIDEO_EXTENSIONS
        )
    raise FileNotFoundError(f"输入路径不存在: {input_target}")


def derive_output_path(
    source: str,
    output_dir: Path,
    index: int,
    *,
    input_root: Path | None = None,
    used_paths: set[Path] | None = None,
    default_suffix: str = ".mp4",
) -> Path:
    """Compute a collision-free local output path for a video source.

    When processing a local directory (`input_root`), preserves the relative subdirectory
    structure under `output_dir` so `a/clip.mp4` and `b/clip.mp4` map to
    `output_dir/a/clip_cleaned.mp4` and `output_dir/b/clip_cleaned.mp4`. Any remaining
    collisions within the batch receive a deterministic numeric suffix (`_2`, `_3`, ...).
    """
    rel_parent = Path()
    if is_http_url(source) or _is_cos_uri(source):
        parsed = urlparse(source)
        path_part = Path(unquote(parsed.path))
        stem = path_part.stem or f"video_{index + 1}"
        suffix = path_part.suffix or default_suffix
    else:
        p = Path(source)
        stem = p.stem
        suffix = p.suffix or default_suffix
        if input_root is not None and input_root.is_dir():
            try:
                rel_parent = p.resolve().relative_to(input_root.resolve()).parent
            except ValueError:
                rel_parent = Path()

    target_dir = output_dir / rel_parent
    candidate = target_dir / f"{stem}_cleaned{suffix}"

    if used_paths is not None:
        counter = 2
        while candidate.resolve() in used_paths:
            candidate = target_dir / f"{stem}_cleaned_{counter}{suffix}"
            counter += 1
        used_paths.add(candidate.resolve())

    return candidate


def process_single_video(
    client: TencentMpsClient,
    source: str,
    output_path: Path,
    *,
    cleanup_remote: bool = True,
) -> VideoJobReport:
    """Prepare input, run Tencent Cloud MPS cleaning pipeline, download, and clean up COS.

    When `cleanup_remote=True`, cleans up any temporary source uploaded by this tool as well
    as all intermediate and final COS outputs in a `finally` block. Pre-existing user COS
    source objects (`cos://bucket/key`) are NEVER deleted.
    """
    start = time.monotonic()
    run_id = uuid.uuid4().hex[:12]
    source_cos_uri: str | None = None
    output_cos_uri: str | None = None
    task_id: str | None = None
    erase_task_id: str | None = None
    transcode_task_id: str | None = None
    schedule_task_id: str | None = None
    saved_path: Path | None = None
    error_message: str | None = None

    temp_cos_objects: list[CosObjectRef] = []
    protected_source_ident: tuple[str, str] | None = None
    cleaned_remote = False
    cleaned_cos_objects: list[str] = []
    failed_cleanup_cos_objects: list[str] = []

    def _track_temp_obj(obj: CosObjectRef | None) -> None:
        if obj is None or not obj.bucket or not obj.key:
            return
        ident = (obj.bucket, obj.key)
        if protected_source_ident is not None and ident == protected_source_ident:
            return
        if all((existing.bucket, existing.key) != ident for existing in temp_cos_objects):
            temp_cos_objects.append(obj)

    try:
        source_ref = client.prepare_input(source, run_id=run_id)
        if source_ref.cos_object is not None:
            source_cos_uri = source_ref.cos_object.uri
            if source_ref.uploaded_by_cleaner:
                _track_temp_obj(source_ref.cos_object)
            else:
                # Pre-existing user COS object must never be deleted
                protected_source_ident = (
                    source_ref.cos_object.bucket,
                    source_ref.cos_object.key,
                )

        exec_result = client.run_cleaning_pipeline(
            source_ref,
            run_id=run_id,
            on_intermediate_object=_track_temp_obj,
        )
        task_id = exec_result.task_id
        erase_task_id = exec_result.erase_task_id
        transcode_task_id = exec_result.transcode_task_id
        schedule_task_id = exec_result.schedule_task_id
        output_cos_uri = exec_result.output_object.uri

        for inter_obj in exec_result.intermediate_objects:
            _track_temp_obj(inter_obj)
        _track_temp_obj(exec_result.output_object)

        saved_path = client.download_cos_object(exec_result.output_object, output_path)
    except Exception as exc:
        error_message = str(exc)
    finally:
        if cleanup_remote and temp_cos_objects:
            try:
                deleted, failed = client.delete_cos_objects(temp_cos_objects)
                cleaned_cos_objects = [obj.uri for obj in deleted]
                failed_cleanup_cos_objects = [obj.uri for obj in failed]
                cleaned_remote = len(failed_cleanup_cos_objects) == 0
            except Exception:
                failed_cleanup_cos_objects = [obj.uri for obj in temp_cos_objects]
                cleaned_remote = False

    elapsed = round(time.monotonic() - start, 2)
    if error_message is None and saved_path is not None:
        return VideoJobReport(
            source=source,
            status="success",
            source_cos_uri=source_cos_uri,
            output_cos_uri=output_cos_uri,
            task_id=task_id,
            erase_task_id=erase_task_id,
            transcode_task_id=transcode_task_id,
            schedule_task_id=schedule_task_id,
            output_path=str(saved_path),
            cleaned_remote=cleaned_remote,
            cleaned_cos_objects=cleaned_cos_objects,
            failed_cleanup_cos_objects=failed_cleanup_cos_objects,
            elapsed_seconds=elapsed,
        )

    return VideoJobReport(
        source=source,
        status="failed",
        source_cos_uri=source_cos_uri,
        output_cos_uri=output_cos_uri,
        task_id=task_id,
        erase_task_id=erase_task_id,
        transcode_task_id=transcode_task_id,
        schedule_task_id=schedule_task_id,
        output_path=None,
        cleaned_remote=cleaned_remote,
        cleaned_cos_objects=cleaned_cos_objects,
        failed_cleanup_cos_objects=failed_cleanup_cos_objects,
        elapsed_seconds=elapsed,
        error=error_message or "未知错误",
    )


def run_batch(
    client: TencentMpsClient,
    input_target: str,
    output_dir: Path,
    *,
    cleanup_remote: bool = True,
    report_path: Path | None = None,
) -> list[VideoJobReport]:
    """Process one video or a directory of videos and optionally write a JSON report."""
    sources = collect_inputs(input_target)
    input_root = (
        None
        if (is_http_url(input_target) or _is_cos_uri(input_target))
        else (Path(input_target) if Path(input_target).is_dir() else None)
    )

    default_suffix = f".{client.config.container}" if getattr(client, "config", None) else ".mp4"
    output_dir.mkdir(parents=True, exist_ok=True)
    used_paths: set[Path] = set()
    reports: list[VideoJobReport] = []
    for idx, src in enumerate(sources):
        out_file = derive_output_path(
            src,
            output_dir,
            idx,
            input_root=input_root,
            used_paths=used_paths,
            default_suffix=default_suffix,
        )
        report = process_single_video(
            client,
            src,
            out_file,
            cleanup_remote=cleanup_remote,
        )
        reports.append(report)

    if report_path is not None:
        report_path.parent.mkdir(parents=True, exist_ok=True)
        report_path.write_text(
            json.dumps([asdict(r) for r in reports], ensure_ascii=False, indent=2),
            encoding="utf-8",
        )
    return reports
