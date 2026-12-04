"""Single-video and batch processing pipeline for Tencent Cloud MPS cleaner."""

from __future__ import annotations

import json
import os
import time
import uuid
from dataclasses import asdict, dataclass, field
from pathlib import Path
from urllib.parse import unquote, urlparse

from .mps_client import (
    CosObjectRef,
    MpsTaskInProgressError,
    TencentMpsClient,
    is_http_url,
    sanitize_text_urls,
    sanitize_url_for_display,
)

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
    preserved_cos_objects: list[str] = field(default_factory=list)
    elapsed_seconds: float = 0.0
    error: str | None = None


def _is_cos_uri(value: str) -> bool:
    return urlparse(value).scheme.lower() == "cos"


def _normalize_suffix(suffix: str | None) -> str:
    if not suffix:
        return ""
    cleaned = suffix.strip().lower()
    if not cleaned:
        return ""
    return cleaned if cleaned.startswith(".") else f".{cleaned}"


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
    output_suffix: str | None = None,
) -> Path:
    """Compute a collision-free local output path for a video source.

    - Preserves the relative subdirectory structure when processing a local directory (`input_root`).
    - When `output_suffix` is provided, uses that extension (e.g. `.mp4` / `.mkv`) instead of the
      input file's original suffix.
    - Checks BOTH `used_paths` (reserved inputs/outputs) AND existing filesystem entries so
      pre-existing files on disk are never overwritten.
    """
    rel_parent = Path()
    if is_http_url(source) or _is_cos_uri(source):
        parsed = urlparse(source)
        path_part = Path(unquote(parsed.path))
        stem = path_part.stem or f"video_{index + 1}"
        source_suffix = path_part.suffix
    else:
        p = Path(source)
        stem = p.stem
        source_suffix = p.suffix
        if input_root is not None and input_root.is_dir():
            try:
                rel_parent = p.resolve().relative_to(input_root.resolve()).parent
            except ValueError:
                rel_parent = Path()

    suffix = (
        _normalize_suffix(output_suffix)
        or _normalize_suffix(source_suffix)
        or _normalize_suffix(default_suffix)
        or ".mp4"
    )
    target_dir = output_dir / rel_parent
    candidate = target_dir / f"{stem}_cleaned{suffix}"

    counter = 2
    while (used_paths is not None and candidate.resolve() in used_paths) or os.path.lexists(
        candidate
    ):
        candidate = target_dir / f"{stem}_cleaned_{counter}{suffix}"
        counter += 1

    if used_paths is not None:
        used_paths.add(candidate.resolve())

    return candidate


def reserve_output_path(
    base_path: Path,
    *,
    used_paths: set[Path] | None = None,
    output_suffix: str | None = None,
) -> Path:
    """Atomically reserve an unused destination path on disk via `O_CREAT | O_EXCL`.

    Applies `output_suffix` (when provided) to align the local filename extension with the
    actual generated video container, skips any path present in `used_paths` or on disk,
    and returns the exclusively created placeholder path.
    """
    norm_suffix = _normalize_suffix(output_suffix)
    target_suffix = norm_suffix or _normalize_suffix(base_path.suffix) or ".mp4"
    stem = base_path.stem or "video_cleaned"
    parent = base_path.parent
    parent.mkdir(parents=True, exist_ok=True)

    candidate = parent / f"{stem}{target_suffix}"
    counter = 2
    while True:
        resolved = candidate.resolve()
        if used_paths is not None and resolved in used_paths:
            candidate = parent / f"{stem}_{counter}{target_suffix}"
            counter += 1
            continue
        try:
            fd = os.open(str(candidate), os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o644)
        except FileExistsError:
            candidate = parent / f"{stem}_{counter}{target_suffix}"
            counter += 1
            continue
        os.close(fd)
        if used_paths is not None:
            used_paths.add(resolved)
        return candidate


def process_single_video(
    client: TencentMpsClient,
    source: str,
    output_path: Path,
    *,
    cleanup_remote: bool = True,
    used_paths: set[Path] | None = None,
) -> VideoJobReport:
    """Prepare input, run Tencent Cloud MPS cleaning pipeline, download, and clean up COS.

    Safety guarantees:
    - Only auto-deletes COS objects verified to belong to THIS run's bucket/region/prefix.
    - Pre-existing user COS source objects (`cos://bucket/key`) are NEVER deleted.
    - On polling timeout (`MpsTaskTimeoutError`), preserves the active cloud task's input
      object on COS and still records all submitted stage task IDs.
    - On local download failure, preserves the completed final COS output object so the user
      can re-download it without paying for re-processing.
    - Strips query strings / credentials from HTTP(S) URLs in reports and error messages.
    """
    start = time.monotonic()
    run_id = uuid.uuid4().hex[:12]
    display_source = sanitize_url_for_display(source)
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
    preserved_cos_objects: list[str] = []
    uploaded_source_obj: CosObjectRef | None = None
    last_intermediate_obj: CosObjectRef | None = None
    active_cloud_input: CosObjectRef | None = None
    cleaned_remote = False
    cleaned_cos_objects: list[str] = []
    failed_cleanup_cos_objects: list[str] = []

    def _record_preserved(obj: CosObjectRef | None) -> None:
        if obj is None or not obj.bucket or not obj.key:
            return
        if obj.uri not in preserved_cos_objects:
            preserved_cos_objects.append(obj.uri)

    def _untrack_temp_obj(obj: CosObjectRef | None) -> None:
        if obj is None:
            return
        target = (obj.bucket, obj.key)
        temp_cos_objects[:] = [
            existing for existing in temp_cos_objects if (existing.bucket, existing.key) != target
        ]

    def _track_temp_obj(obj: CosObjectRef | None) -> None:
        nonlocal last_intermediate_obj
        if obj is None or not obj.bucket or not obj.key:
            return
        ident = (obj.bucket, obj.key)
        if protected_source_ident is not None and ident == protected_source_ident:
            return
        last_intermediate_obj = obj
        if not client.is_run_owned_cos_object(obj, run_id=run_id):
            _record_preserved(obj)
            return
        if all((existing.bucket, existing.key) != ident for existing in temp_cos_objects):
            temp_cos_objects.append(obj)

    def _on_task_submitted(stage: str, submitted_id: str) -> None:
        nonlocal task_id, erase_task_id, transcode_task_id, schedule_task_id, active_cloud_input
        if stage == "erase":
            erase_task_id = submitted_id
            task_id = submitted_id
            active_cloud_input = uploaded_source_obj
        elif stage == "transcode":
            transcode_task_id = submitted_id
            task_id = (
                f"{erase_task_id}+{submitted_id}" if erase_task_id else submitted_id
            )
            active_cloud_input = last_intermediate_obj
        elif stage == "schedule":
            schedule_task_id = submitted_id
            task_id = submitted_id
            active_cloud_input = uploaded_source_obj

    def _on_task_terminated(_stage: str, _terminated_id: str) -> None:
        nonlocal active_cloud_input
        active_cloud_input = None

    try:
        source_ref = client.prepare_input(source, run_id=run_id)
        if source_ref.cos_object is not None:
            source_cos_uri = source_ref.cos_object.uri
            if source_ref.uploaded_by_cleaner:
                uploaded_source_obj = source_ref.cos_object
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
            on_task_submitted=_on_task_submitted,
            on_task_terminated=_on_task_terminated,
            on_preserved_object=_record_preserved,
        )
        active_cloud_input = None
        task_id = exec_result.task_id
        erase_task_id = exec_result.erase_task_id or erase_task_id
        transcode_task_id = exec_result.transcode_task_id or transcode_task_id
        schedule_task_id = exec_result.schedule_task_id or schedule_task_id
        output_cos_uri = exec_result.output_object.uri

        for inter_obj in exec_result.intermediate_objects:
            _track_temp_obj(inter_obj)

        actual_suffix = Path(exec_result.output_object.key).suffix
        reserved_path = reserve_output_path(
            output_path,
            used_paths=used_paths,
            output_suffix=actual_suffix or None,
        )
        try:
            saved_path = client.download_cos_object(exec_result.output_object, reserved_path)
        except Exception as dl_exc:
            # Remove the empty/partial exclusively-reserved file and keep the final COS artifact
            try:
                reserved_path.unlink(missing_ok=True)
            except OSError:
                pass
            if used_paths is not None:
                used_paths.discard(reserved_path.resolve())
            _record_preserved(exec_result.output_object)
            error_message = sanitize_text_urls(
                f"{dl_exc}；已保留云端成品 COS 对象以便重新下载: {exec_result.output_object.uri}"
            )
        else:
            # Only enqueue the final COS output for deletion AFTER local download succeeded
            _track_temp_obj(exec_result.output_object)
    except MpsTaskInProgressError as exc:
        in_progress_input = exc.active_input_object or active_cloud_input
        if in_progress_input is not None:
            _untrack_temp_obj(in_progress_input)
            _record_preserved(in_progress_input)
            error_message = sanitize_text_urls(
                f"{exc}；已保留活动任务输入 COS 对象: {in_progress_input.uri}"
            )
        else:
            error_message = sanitize_text_urls(str(exc))
    except Exception as exc:
        if active_cloud_input is not None:
            _untrack_temp_obj(active_cloud_input)
            _record_preserved(active_cloud_input)
            error_message = sanitize_text_urls(
                f"{exc}；云端任务可能仍在执行，已保留活动任务输入 COS 对象: {active_cloud_input.uri}"
            )
        else:
            error_message = sanitize_text_urls(str(exc))
    finally:
        if cleanup_remote and temp_cos_objects:
            try:
                deleted, failed = client.delete_cos_objects(temp_cos_objects)
                cleaned_cos_objects = [obj.uri for obj in deleted]
                failed_cleanup_cos_objects = [obj.uri for obj in failed]
                cleaned_remote = (
                    len(failed_cleanup_cos_objects) == 0 and len(preserved_cos_objects) == 0
                )
            except Exception:
                failed_cleanup_cos_objects = [obj.uri for obj in temp_cos_objects]
                cleaned_remote = False

    elapsed = round(time.monotonic() - start, 2)
    if error_message is None and saved_path is not None:
        return VideoJobReport(
            source=display_source,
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
            preserved_cos_objects=preserved_cos_objects,
            elapsed_seconds=elapsed,
        )

    return VideoJobReport(
        source=display_source,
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
        preserved_cos_objects=preserved_cos_objects,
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

    cfg = getattr(client, "config", None)
    default_suffix = f".{cfg.container}" if cfg and getattr(cfg, "container", None) else ".mp4"
    configured_output_suffix = (
        default_suffix
        if cfg is not None
        and getattr(cfg, "schedule_id", None) is None
        and getattr(cfg, "transcode_template_id", None) is None
        else None
    )

    output_dir.mkdir(parents=True, exist_ok=True)
    # Pre-reserve all local input paths so input_dir == output_dir never overwrites an unprocessed input
    used_paths: set[Path] = {
        Path(src).resolve()
        for src in sources
        if not is_http_url(src) and not _is_cos_uri(src)
    }
    reports: list[VideoJobReport] = []
    for idx, src in enumerate(sources):
        tentative_out = derive_output_path(
            src,
            output_dir,
            idx,
            input_root=input_root,
            used_paths=None,
            default_suffix=default_suffix,
            output_suffix=configured_output_suffix,
        )
        report = process_single_video(
            client,
            src,
            tentative_out,
            cleanup_remote=cleanup_remote,
            used_paths=used_paths,
        )
        reports.append(report)

    if report_path is not None:
        report_path.parent.mkdir(parents=True, exist_ok=True)
        report_path.write_text(
            json.dumps([asdict(r) for r in reports], ensure_ascii=False, indent=2),
            encoding="utf-8",
        )
    return reports
