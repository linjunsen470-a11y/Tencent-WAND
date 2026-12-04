"""CLI entry point for Tencent Cloud MPS subtitle erasure and vocal isolation."""

from __future__ import annotations

import argparse
import sys
from pathlib import Path

from .config import MpsConfig
from .mps_client import SUPREME_ERASE_TEMPLATE_ID, TencentMpsClient
from .pipeline import run_batch


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="mps-video-cleaner",
        description=(
            "基于腾讯云媒体处理（MPS）云端能力，自动完成视频智能擦除（去字幕 / 303 大模型全屏擦除）"
            "与音视频转码人声分离（去背景音乐 / 可选降噪），支持本地文件、目录批量、公网 URL 与 COS 对象。"
        ),
    )
    parser.add_argument(
        "input",
        nargs="?",
        help=(
            "输入视频来源：本地单个视频文件、包含视频的目录、公网 HTTP(S) URL 或 "
            "COS 对象路径（cos://bucket/key 或 cos://bucket@region/key）；--dry-run 模式下可省略。"
        ),
    )
    parser.add_argument(
        "-o",
        "--output-dir",
        default="./output",
        help="成品视频本地保存目录（默认: ./output）。",
    )
    parser.add_argument(
        "--schedule-id",
        type=int,
        default=None,
        help="覆盖环境变量 MPS_SCHEDULE_ID，使用腾讯云 MPS 控制台预建的编排 ID 执行处理。",
    )
    parser.add_argument(
        "--erase-mode",
        choices=("subtitle", "supreme"),
        default=None,
        help=(
            "智能擦除模式：subtitle（默认，自动去字幕）或 supreme"
            f"（{SUPREME_ERASE_TEMPLATE_ID} 号预设大模型至尊版，全屏去字/Logo/台标/贴图）。"
        ),
    )
    parser.add_argument(
        "--subtitle-model",
        choices=("standard", "area"),
        default=None,
        help="去字幕模型（仅 --erase-mode=subtitle 时生效）：standard（推荐）或 area（强力区域模型）。",
    )
    parser.add_argument(
        "--erase-template-id",
        type=int,
        default=None,
        help="覆盖环境变量 MPS_ERASE_TEMPLATE_ID，指定自定义智能擦除模板 ID。",
    )
    parser.add_argument(
        "--transcode-template-id",
        type=int,
        default=None,
        help="覆盖环境变量 MPS_TRANSCODE_TEMPLATE_ID，指定自定义音视频转码模板 ID。",
    )
    parser.add_argument(
        "--separate-type",
        choices=("normal", "music"),
        default=None,
        help="音频分离场景类型：normal（人声背景声，默认）或 music（演唱伴奏）。",
    )
    parser.add_argument(
        "--separate-track",
        choices=("vocal", "background"),
        default=None,
        help="音频分离输出音轨：vocal（纯人声，默认）或 background（背景声/伴奏）。",
    )
    parser.add_argument(
        "--no-audio-separate",
        action="store_true",
        help="关闭第 2 步转码中的音频人声分离（默认开启）。",
    )
    parser.add_argument(
        "--denoise",
        action="store_true",
        help="在第 2 步转码中额外开启音频降噪（AudioEnhance.Denoise=ON）。",
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="仅校验环境变量、COS 存储桶与 MPS 模板/编排连通性，不上传视频、不触发扣费任务。",
    )
    parser.add_argument(
        "--keep-remote",
        action="store_true",
        help="保留 COS 上的临时上传原视频、中间产物与输出文件（默认下载后自动删除以节省存储费用）。",
    )
    parser.add_argument(
        "--report",
        default=None,
        help="将处理报告保存为 JSON 文件的路径（可选）。",
    )
    return parser


def main(argv: list[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)

    config = MpsConfig.from_env(
        schedule_id_override=args.schedule_id,
        erase_mode_override=args.erase_mode,
        subtitle_model_override=args.subtitle_model,
        erase_template_id_override=args.erase_template_id,
        transcode_template_id_override=args.transcode_template_id,
        audio_separate_enabled_override=False if args.no_audio_separate else None,
        audio_separate_type_override=args.separate_type,
        audio_separate_track_override=args.separate_track,
        audio_denoise_enabled_override=True if args.denoise else None,
    )
    client = TencentMpsClient(config)

    if args.dry_run:
        check = client.check_environment()
        print("=== Tencent Cloud MPS Dry-Run 校验结果 ===")
        print(f"COS Bucket:          {check.cos_bucket or '(未设置)'}")
        print(f"COS Region:          {check.cos_region or '(未设置)'}")
        print(f"MPS Region:          {check.mps_region}")
        print(
            f"ScheduleId:          {check.schedule_id if check.schedule_id is not None else '(未设置，将执行两步云端串联)'}"
        )
        print(
            f"EraseMode/Template:  {check.erase_template_id if check.erase_template_id is not None else check.erase_mode}"
        )
        print(
            f"TranscodeTemplate:   {check.transcode_template_id if check.transcode_template_id is not None else '(内联 RawParameter)'}"
        )
        for msg in check.messages:
            print(f"- {msg}")
        return 0 if check.ok else 1

    errors = config.validate()
    if errors:
        for err in errors:
            print(f"ERROR: {err}", file=sys.stderr)
        return 2

    if not args.input:
        parser.error("非 --dry-run 模式下必须提供 input（本地视频文件、目录、公网 URL 或 cos:// 路径）。")

    report_path = Path(args.report) if args.report else None
    reports = run_batch(
        client,
        args.input,
        Path(args.output_dir),
        cleanup_remote=not args.keep_remote,
        report_path=report_path,
    )

    if not reports:
        print("未找到可处理的视频文件。")
        return 0

    print("\n=== 处理报告 ===")
    failed = 0
    for r in reports:
        if r.status == "success":
            print(
                f"[OK]   {r.source}\n"
                f"       TaskId={r.task_id} | 耗时={r.elapsed_seconds}s | "
                f"已清理临时COS对象={r.cleaned_remote}\n"
                f"       输出={r.output_path}"
            )
            if args.keep_remote and r.output_cos_uri:
                print(f"       云端COS输出={r.output_cos_uri}")
            if r.preserved_cos_objects:
                print(f"       保留的COS对象={', '.join(r.preserved_cos_objects)}")
        else:
            failed += 1
            print(
                f"[FAIL] {r.source}\n"
                f"       TaskId={r.task_id} | 耗时={r.elapsed_seconds}s | "
                f"已清理临时COS对象={r.cleaned_remote}\n"
                f"       错误={r.error}"
            )
            if r.preserved_cos_objects:
                print(f"       保留的COS对象={', '.join(r.preserved_cos_objects)}")

    if report_path:
        print(f"\nJSON 报告已写入: {report_path}")

    return 0 if failed == 0 else 1


if __name__ == "__main__":
    raise SystemExit(main())
