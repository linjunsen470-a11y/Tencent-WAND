"""Unit tests for Tencent Cloud MPS video cleaner (mps_video_cleaner)."""

from __future__ import annotations

import json
import os
import tempfile
import unittest
from pathlib import Path
from typing import Any
from unittest.mock import MagicMock, patch

from mps_video_cleaner.cli import main
from mps_video_cleaner.config import MpsConfig
from mps_video_cleaner.mps_client import (
    SUPREME_ERASE_TEMPLATE_ID,
    CosObjectRef,
    EnvironmentCheckResult,
    ExecutionResult,
    MediaSourceRef,
    MpsClientError,
    TencentMpsClient,
    parse_cos_uri,
)
from mps_video_cleaner.pipeline import (
    collect_inputs,
    derive_output_path,
    process_single_video,
    run_batch,
)


class FakeMpsClient:
    """Strict fake mimicking Tencent Cloud MPS SDK `MpsClient` request/response JSON contract."""

    def __init__(self, handlers: dict[str, Any]) -> None:
        self.handlers = handlers
        self.calls: list[tuple[str, dict[str, Any]]] = []

    def _dispatch(self, action: str, req: Any) -> dict[str, Any]:
        if isinstance(req, dict):
            payload = req
        elif hasattr(req, "to_json_string"):
            payload = json.loads(req.to_json_string())
        else:
            raise AssertionError(f"Unexpected request type for {action}: {type(req)}")
        self.calls.append((action, payload))
        handler = self.handlers[action]
        if callable(handler):
            return handler(payload)
        if isinstance(handler, list):
            return handler.pop(0)
        return handler

    def ProcessMedia(self, req: Any) -> dict[str, Any]:
        return self._dispatch("ProcessMedia", req)

    def DescribeTaskDetail(self, req: Any) -> dict[str, Any]:
        return self._dispatch("DescribeTaskDetail", req)

    def DescribeSchedules(self, req: Any) -> dict[str, Any]:
        return self._dispatch("DescribeSchedules", req)

    def DescribeSmartEraseTemplates(self, req: Any) -> dict[str, Any]:
        return self._dispatch("DescribeSmartEraseTemplates", req)

    def DescribeTranscodeTemplates(self, req: Any) -> dict[str, Any]:
        return self._dispatch("DescribeTranscodeTemplates", req)


class FakeCosClient:
    """In-memory fake mimicking `qcloud_cos.CosS3Client`."""

    def __init__(self, *, fail_delete_keys: set[str] | None = None) -> None:
        self.head_bucket_calls: list[str] = []
        self.uploads: list[tuple[str, str, str]] = []
        self.downloads: list[tuple[str, str, str]] = []
        self.deletes: list[tuple[str, str]] = []
        self.fail_delete_keys = fail_delete_keys or set()

    def head_bucket(self, *, Bucket: str) -> dict[str, Any]:
        self.head_bucket_calls.append(Bucket)
        return {}

    def upload_file(self, *, Bucket: str, LocalFilePath: str, Key: str) -> dict[str, Any]:
        self.uploads.append((Bucket, LocalFilePath, Key))
        return {"ETag": "fake-etag"}

    def download_file(self, *, Bucket: str, Key: str, DestFilePath: str) -> None:
        self.downloads.append((Bucket, Key, DestFilePath))
        Path(DestFilePath).parent.mkdir(parents=True, exist_ok=True)
        Path(DestFilePath).write_bytes(f"downloaded:{Bucket}/{Key}".encode("utf-8"))

    def delete_object(self, *, Bucket: str, Key: str) -> dict[str, Any]:
        if Key in self.fail_delete_keys:
            raise RuntimeError(f"simulated COS delete error for {Key}")
        self.deletes.append((Bucket, Key))
        return {}


def _make_config(**overrides: Any) -> MpsConfig:
    base = {
        "secret_id": "test-secret-id",
        "secret_key": "test-secret-key",
        "cos_bucket": "demo-bucket-1250000000",
        "cos_region": "ap-guangzhou",
        "poll_interval": 0,
        "poll_timeout": 30,
    }
    base.update(overrides)
    return MpsConfig(**base)


class TestConfig(unittest.TestCase):
    def test_from_env_loads_dotenv_without_overriding_existing(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            dotenv = Path(tmp) / ".env"
            dotenv.write_text(
                "\n".join(
                    [
                        "TENCENTCLOUD_SECRET_ID=from_dotenv_id",
                        "TENCENTCLOUD_SECRET_KEY=from_dotenv_key",
                        "COS_BUCKET=bucket-1250000000",
                        "COS_REGION=ap-shanghai",
                        "MPS_ERASE_MODE=supreme",
                        "MPS_AUDIO_DENOISE_ENABLED=true",
                    ]
                ),
                encoding="utf-8",
            )
            with patch.dict(
                os.environ,
                {"TENCENTCLOUD_SECRET_ID": "from_env_id"},
                clear=True,
            ):
                cfg = MpsConfig.from_env(dotenv_path=dotenv)
                self.assertEqual(cfg.secret_id, "from_env_id")
                self.assertEqual(cfg.secret_key, "from_dotenv_key")
                self.assertEqual(cfg.cos_bucket, "bucket-1250000000")
                self.assertEqual(cfg.cos_region, "ap-shanghai")
                self.assertEqual(cfg.effective_mps_region, "ap-shanghai")
                self.assertEqual(cfg.erase_mode, "supreme")
                self.assertTrue(cfg.audio_denoise_enabled)
                self.assertEqual(cfg.validate(), [])

    def test_validate_reports_missing_and_invalid_fields(self) -> None:
        cfg = MpsConfig(
            secret_id="",
            secret_key="",
            cos_bucket="",
            cos_region="",
            schedule_id=0,
            erase_mode="invalid",
            subtitle_model="bad",
            audio_separate_type="wrong",
            audio_separate_track="other",
            container="avi",
        )
        errors = cfg.validate()
        self.assertGreaterEqual(len(errors), 9)


class TestCosUriAndPayloads(unittest.TestCase):
    def test_parse_cos_uri_with_and_without_region(self) -> None:
        ref1 = parse_cos_uri("cos://my-bucket-125/videos/demo.mp4", default_region="ap-guangzhou")
        self.assertEqual(ref1, CosObjectRef("my-bucket-125", "ap-guangzhou", "videos/demo.mp4"))
        self.assertEqual(ref1.mps_object, "/videos/demo.mp4")

        ref2 = parse_cos_uri(
            "cos://other-bucket-125@ap-beijing/dir/clip.mov",
            default_region="ap-guangzhou",
        )
        self.assertEqual(ref2, CosObjectRef("other-bucket-125", "ap-beijing", "dir/clip.mov"))

        with self.assertRaises(MpsClientError):
            parse_cos_uri("cos://only-bucket", default_region="ap-guangzhou")

    def test_build_smart_erase_task_modes(self) -> None:
        # Default: subtitle auto standard
        c1 = TencentMpsClient(_make_config())
        self.assertEqual(
            c1.build_smart_erase_task(),
            {
                "Definition": 0,
                "RawParameter": {
                    "EraseType": "subtitle",
                    "EraseSubtitleConfig": {
                        "SubtitleEraseMethod": "auto",
                        "SubtitleModel": "standard",
                    },
                },
            },
        )

        # Area model
        c2 = TencentMpsClient(_make_config(subtitle_model="area"))
        self.assertEqual(
            c2.build_smart_erase_task()["RawParameter"]["EraseSubtitleConfig"]["SubtitleModel"],
            "area",
        )

        # 303 supreme preset
        c3 = TencentMpsClient(_make_config(erase_mode="supreme"))
        self.assertEqual(c3.build_smart_erase_task(), {"Definition": SUPREME_ERASE_TEMPLATE_ID})

        # Custom template overrides mode
        c4 = TencentMpsClient(_make_config(erase_mode="supreme", erase_template_id=10500))
        self.assertEqual(c4.build_smart_erase_task(), {"Definition": 10500})

    def test_build_transcode_task_modes(self) -> None:
        # Default: Separate normal+vocal, Denoise OFF, follow-source H.264/MP4
        c1 = TencentMpsClient(_make_config())
        t1 = c1.build_transcode_task()
        self.assertEqual(t1["Definition"], 0)
        raw = t1["RawParameter"]
        self.assertEqual(raw["Container"], "mp4")
        self.assertEqual(raw["VideoTemplate"], {"Codec": "h264", "Bitrate": 0, "Fps": 0, "Width": 0, "Height": 0})
        self.assertEqual(
            raw["EnhanceConfig"],
            {
                "AudioEnhance": {
                    "Separate": {"Switch": "ON", "Type": "normal", "Track": "vocal"}
                }
            },
        )

        # With Denoise enabled
        c2 = TencentMpsClient(_make_config(audio_denoise_enabled=True))
        enhance2 = c2.build_transcode_task()["RawParameter"]["EnhanceConfig"]["AudioEnhance"]
        self.assertEqual(enhance2["Denoise"], {"Switch": "ON"})
        self.assertEqual(enhance2["Separate"]["Track"], "vocal")

        # Custom transcode template ID
        c3 = TencentMpsClient(_make_config(transcode_template_id=100800))
        self.assertEqual(c3.build_transcode_task(), {"Definition": 100800})


class TestTencentMpsClientPipeline(unittest.TestCase):
    def test_two_step_serial_pipeline_url_input(self) -> None:
        fake_mps = FakeMpsClient(
            {
                "ProcessMedia": [
                    {"TaskId": "task-erase-1"},
                    {"TaskId": "task-trans-2"},
                ],
                "DescribeTaskDetail": [
                    {"Status": "PROCESSING"},
                    {
                        "Status": "FINISH",
                        "TaskType": "WorkflowTask",
                        "WorkflowTask": {
                            "ErrCode": 0,
                            "SmartEraseTaskResult": {
                                "Status": "SUCCESS",
                                "ErrCodeExt": "",
                                "Output": {
                                    "Path": "/mps_video_cleaner/runs/r1/erase/demo_erased.mp4",
                                    "OutputStorage": {
                                        "Type": "COS",
                                        "CosOutputStorage": {
                                            "Bucket": "demo-bucket-1250000000",
                                            "Region": "ap-guangzhou",
                                        },
                                    },
                                },
                            },
                        },
                    },
                    {
                        "Status": "FINISH",
                        "TaskType": "WorkflowTask",
                        "WorkflowTask": {
                            "ErrCode": 0,
                            "MediaProcessResultSet": [
                                {
                                    "Type": "Transcode",
                                    "TranscodeTask": {
                                        "Status": "SUCCESS",
                                        "ErrCodeExt": "",
                                        "ErrCode": 0,
                                        "Output": {
                                            "Path": "/mps_video_cleaner/runs/r1/transcode/demo_final.mp4",
                                            "OutputStorage": {
                                                "Type": "COS",
                                                "CosOutputStorage": {
                                                    "Bucket": "demo-bucket-1250000000",
                                                    "Region": "ap-guangzhou",
                                                },
                                            },
                                        },
                                    },
                                }
                            ],
                        },
                    },
                ],
            }
        )
        client = TencentMpsClient(_make_config())
        client._mps_client = fake_mps

        tracked_intermediates: list[CosObjectRef] = []
        src_ref = client.prepare_input("https://cdn.example.com/demo.mp4", run_id="r1")
        self.assertEqual(src_ref.source_type, "URL")
        self.assertFalse(src_ref.uploaded_by_cleaner)

        res = client.run_cleaning_pipeline(
            src_ref,
            run_id="r1",
            on_intermediate_object=tracked_intermediates.append,
        )

        self.assertEqual(res.task_id, "task-erase-1+task-trans-2")
        self.assertEqual(res.erase_task_id, "task-erase-1")
        self.assertEqual(res.transcode_task_id, "task-trans-2")
        self.assertEqual(
            res.output_object,
            CosObjectRef(
                "demo-bucket-1250000000",
                "ap-guangzhou",
                "mps_video_cleaner/runs/r1/transcode/demo_final.mp4",
            ),
        )
        self.assertEqual(len(tracked_intermediates), 1)
        self.assertEqual(
            tracked_intermediates[0].key,
            "mps_video_cleaner/runs/r1/erase/demo_erased.mp4",
        )

        # Verify Step 2 received Step 1's erased COS object as input
        pm_calls = [p for action, p in fake_mps.calls if action == "ProcessMedia"]
        self.assertEqual(len(pm_calls), 2)
        self.assertEqual(pm_calls[0]["InputInfo"]["Type"], "URL")
        self.assertIn("SmartEraseTask", pm_calls[0])
        self.assertEqual(pm_calls[1]["InputInfo"]["Type"], "COS")
        self.assertEqual(
            pm_calls[1]["InputInfo"]["CosInputInfo"]["Object"],
            "/mps_video_cleaner/runs/r1/erase/demo_erased.mp4",
        )
        self.assertIn("MediaProcessTask", pm_calls[1])

    def test_schedule_pipeline_extracts_final_and_intermediates(self) -> None:
        fake_mps = FakeMpsClient(
            {
                "ProcessMedia": [{"TaskId": "task-sched-99"}],
                "DescribeTaskDetail": [
                    {
                        "Status": "FINISH",
                        "TaskType": "ScheduleTask",
                        "ScheduleTask": {
                            "ErrCode": 0,
                            "ActivityResultSet": [
                                {
                                    "ActivityType": "action-SmartErase",
                                    "ActivityResItem": {
                                        "SmartEraseTask": {
                                            "Status": "SUCCESS",
                                            "ErrCodeExt": "",
                                            "Output": {
                                                "Path": "/runs/sched/erased.mp4",
                                            },
                                        }
                                    },
                                },
                                {
                                    "ActivityType": "action-trans",
                                    "ActivityResItem": {
                                        "TranscodeTask": {
                                            "Status": "SUCCESS",
                                            "ErrCodeExt": "",
                                            "Output": {
                                                "Path": "/runs/sched/final_vocal.mp4",
                                            },
                                        }
                                    },
                                },
                            ],
                        },
                    }
                ],
            }
        )
        client = TencentMpsClient(_make_config(schedule_id=8888))
        client._mps_client = fake_mps

        src_ref = MediaSourceRef(source_type="URL", url="https://example.com/a.mp4")
        res = client.run_cleaning_pipeline(src_ref, run_id="s1")

        self.assertEqual(res.schedule_task_id, "task-sched-99")
        self.assertEqual(res.output_object.key, "runs/sched/final_vocal.mp4")
        self.assertEqual([o.key for o in res.intermediate_objects], ["runs/sched/erased.mp4"])

    def test_schedule_rejects_missing_video_output(self) -> None:
        fake_mps = FakeMpsClient(
            {
                "ProcessMedia": [{"TaskId": "task-sched-empty"}],
                "DescribeTaskDetail": [
                    {
                        "Status": "FINISH",
                        "TaskType": "ScheduleTask",
                        "ScheduleTask": {
                            "ErrCode": 0,
                            "ActivityResultSet": [
                                {
                                    "ActivityType": "action-trans",
                                    "ActivityResItem": {
                                        "TranscodeTask": {
                                            "Status": "SUCCESS",
                                            "ErrCodeExt": "",
                                            "Output": {"Path": "/runs/sched/playlist.m3u8"},
                                        }
                                    },
                                }
                            ],
                        },
                    }
                ],
            }
        )
        client = TencentMpsClient(_make_config(schedule_id=8888))
        client._mps_client = fake_mps

        with self.assertRaises(MpsClientError):
            client.run_cleaning_pipeline(
                MediaSourceRef(source_type="URL", url="https://example.com/a.mp4"),
                run_id="s2",
            )

    def test_smart_erase_failure_raises_error(self) -> None:
        fake_mps = FakeMpsClient(
            {
                "ProcessMedia": [{"TaskId": "task-erase-fail"}],
                "DescribeTaskDetail": [
                    {
                        "Status": "FINISH",
                        "WorkflowTask": {
                            "ErrCode": 0,
                            "SmartEraseTaskResult": {
                                "Status": "FAIL",
                                "ErrCodeExt": "InternalError",
                                "Message": "erase engine failed",
                            },
                        },
                    }
                ],
            }
        )
        client = TencentMpsClient(_make_config())
        client._mps_client = fake_mps

        with self.assertRaises(MpsClientError) as ctx:
            client.run_cleaning_pipeline(
                MediaSourceRef(source_type="URL", url="https://example.com/a.mp4"),
                run_id="f1",
            )
        self.assertIn("InternalError", str(ctx.exception))

    def test_check_environment_dry_run_success(self) -> None:
        fake_mps = FakeMpsClient(
            {
                "DescribeSmartEraseTemplates": {"TotalCount": 1, "SmartEraseTemplateSet": [{"Definition": 303, "Name": "supreme"}]},
            }
        )
        fake_cos = FakeCosClient()
        client = TencentMpsClient(_make_config(erase_mode="supreme"))
        client._mps_client = fake_mps
        client._cos_clients["ap-guangzhou"] = fake_cos

        res = client.check_environment()
        self.assertTrue(res.ok)
        self.assertTrue(res.cos_accessible)
        self.assertTrue(res.mps_accessible)
        self.assertEqual(fake_cos.head_bucket_calls, ["demo-bucket-1250000000"])


class TestPipelineAndCleanup(unittest.TestCase):
    def test_derive_output_path_preserves_subdirs_and_deduplicates(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp) / "in"
            out_dir = Path(tmp) / "out"
            (root / "a").mkdir(parents=True)
            (root / "b").mkdir(parents=True)
            f1 = root / "a" / "clip.mp4"
            f2 = root / "b" / "clip.mp4"
            f1.write_bytes(b"1")
            f2.write_bytes(b"2")

            used: set[Path] = set()
            o1 = derive_output_path(str(f1), out_dir, 0, input_root=root, used_paths=used)
            o2 = derive_output_path(str(f2), out_dir, 1, input_root=root, used_paths=used)
            self.assertEqual(o1, out_dir / "a" / "clip_cleaned.mp4")
            self.assertEqual(o2, out_dir / "b" / "clip_cleaned.mp4")
            self.assertNotEqual(o1, o2)

            used_urls: set[Path] = set()
            u1 = derive_output_path("https://cdn1.example.com/v/sample.mp4", out_dir, 0, used_paths=used_urls)
            u2 = derive_output_path("cos://bucket-125/v/sample.mp4", out_dir, 1, used_paths=used_urls)
            self.assertEqual(u1, out_dir / "sample_cleaned.mp4")
            self.assertEqual(u2, out_dir / "sample_cleaned_2.mp4")

    def test_collect_inputs_supports_cos_uri_and_directory(self) -> None:
        self.assertEqual(
            collect_inputs("cos://my-bucket/dir/demo.mp4"),
            ["cos://my-bucket/dir/demo.mp4"],
        )

    def test_existing_cos_source_is_never_deleted_on_cleanup(self) -> None:
        fake_cos = FakeCosClient()
        client = TencentMpsClient(_make_config())
        client._cos_clients["ap-guangzhou"] = fake_cos

        existing_src = CosObjectRef("demo-bucket-1250000000", "ap-guangzhou", "user_originals/raw.mp4")
        inter_obj = CosObjectRef("demo-bucket-1250000000", "ap-guangzhou", "mps_video_cleaner/runs/x/erase/raw.mp4")
        final_obj = CosObjectRef("demo-bucket-1250000000", "ap-guangzhou", "mps_video_cleaner/runs/x/transcode/raw.mp4")

        with tempfile.TemporaryDirectory() as tmp:
            out_path = Path(tmp) / "raw_cleaned.mp4"
            with patch.object(
                client,
                "run_cleaning_pipeline",
                return_value=ExecutionResult(
                    task_id="e1+t1",
                    status="FINISH",
                    output_object=final_obj,
                    erase_task_id="e1",
                    transcode_task_id="t1",
                    intermediate_objects=[inter_obj],
                ),
            ):
                report = process_single_video(
                    client,
                    existing_src.uri,
                    out_path,
                    cleanup_remote=True,
                )

            self.assertEqual(report.status, "success")
            self.assertTrue(report.cleaned_remote)
            self.assertTrue(out_path.is_file())
            deleted_keys = [k for _b, k in fake_cos.deletes]
            self.assertNotIn("user_originals/raw.mp4", deleted_keys)
            self.assertEqual(
                deleted_keys,
                [
                    "mps_video_cleaner/runs/x/erase/raw.mp4",
                    "mps_video_cleaner/runs/x/transcode/raw.mp4",
                ],
            )

    def test_cleanup_runs_when_step2_fails_after_upload_and_step1(self) -> None:
        fake_cos = FakeCosClient()
        client = TencentMpsClient(_make_config())
        client._cos_clients["ap-guangzhou"] = fake_cos

        erased_obj = CosObjectRef("demo-bucket-1250000000", "ap-guangzhou", "mps_video_cleaner/runs/x/erase/leaked.mp4")

        def fail_on_step2(_src_ref, *, run_id=None, on_intermediate_object=None):
            if on_intermediate_object is not None:
                on_intermediate_object(erased_obj)
            raise MpsClientError("simulated step 2 failure")

        with tempfile.TemporaryDirectory() as tmp:
            src_file = Path(tmp) / "input.mp4"
            src_file.write_bytes(b"video-data")
            with patch.object(client, "run_cleaning_pipeline", side_effect=fail_on_step2):
                report = process_single_video(
                    client,
                    str(src_file),
                    Path(tmp) / "out.mp4",
                    cleanup_remote=True,
                )

            self.assertEqual(report.status, "failed")
            self.assertTrue(report.cleaned_remote)
            self.assertEqual(len(fake_cos.uploads), 1)
            uploaded_key = fake_cos.uploads[0][2]
            deleted_keys = [k for _b, k in fake_cos.deletes]
            self.assertEqual(deleted_keys, [uploaded_key, erased_obj.key])

    def test_partial_cos_cleanup_failure_marks_cleaned_remote_false(self) -> None:
        inter_obj = CosObjectRef("demo-bucket-1250000000", "ap-guangzhou", "runs/r1/erase/a.mp4")
        final_obj = CosObjectRef("demo-bucket-1250000000", "ap-guangzhou", "runs/r1/transcode/a.mp4")
        fake_cos = FakeCosClient(fail_delete_keys={inter_obj.key})
        client = TencentMpsClient(_make_config())
        client._cos_clients["ap-guangzhou"] = fake_cos

        with tempfile.TemporaryDirectory() as tmp:
            out_path = Path(tmp) / "a_cleaned.mp4"
            with patch.object(
                client,
                "run_cleaning_pipeline",
                return_value=ExecutionResult(
                    task_id="e1+t1",
                    status="FINISH",
                    output_object=final_obj,
                    intermediate_objects=[inter_obj],
                ),
            ):
                report = process_single_video(
                    client,
                    "https://example.com/a.mp4",
                    out_path,
                    cleanup_remote=True,
                )

            self.assertEqual(report.status, "success")
            self.assertFalse(report.cleaned_remote)
            self.assertEqual(report.cleaned_cos_objects, [final_obj.uri])
            self.assertEqual(report.failed_cleanup_cos_objects, [inter_obj.uri])

    def test_run_batch_writes_report_and_respects_keep_remote(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            in_dir = root / "in"
            out_dir = root / "out"
            (in_dir / "a").mkdir(parents=True)
            (in_dir / "b").mkdir(parents=True)
            (in_dir / "a" / "clip.mp4").write_bytes(b"va")
            (in_dir / "b" / "clip.mp4").write_bytes(b"vb")
            report_file = root / "report.json"

            fake_cos = FakeCosClient()
            client = TencentMpsClient(_make_config())
            client._cos_clients["ap-guangzhou"] = fake_cos

            with patch.object(
                client,
                "run_cleaning_pipeline",
                side_effect=[
                    ExecutionResult(
                        task_id="ea+ta",
                        status="FINISH",
                        output_object=CosObjectRef("demo-bucket-1250000000", "ap-guangzhou", "out/a.mp4"),
                    ),
                    ExecutionResult(
                        task_id="eb+tb",
                        status="FINISH",
                        output_object=CosObjectRef("demo-bucket-1250000000", "ap-guangzhou", "out/b.mp4"),
                    ),
                ],
            ):
                reports = run_batch(
                    client,
                    str(in_dir),
                    out_dir,
                    cleanup_remote=False,
                    report_path=report_file,
                )

            self.assertEqual(len(reports), 2)
            self.assertTrue(all(r.status == "success" for r in reports))
            self.assertEqual(fake_cos.deletes, [])
            self.assertTrue(report_file.is_file())
            saved = json.loads(report_file.read_text(encoding="utf-8"))
            self.assertEqual(len(saved), 2)
            self.assertNotEqual(saved[0]["output_path"], saved[1]["output_path"])


class TestCliDryRun(unittest.TestCase):
    def test_cli_dry_run_ok(self) -> None:
        with patch("mps_video_cleaner.cli.TencentMpsClient") as mock_cls:
            mock_cls.return_value.check_environment.return_value = EnvironmentCheckResult(
                ok=True,
                cos_bucket="demo-bucket-1250000000",
                cos_region="ap-guangzhou",
                mps_region="ap-guangzhou",
                schedule_id=None,
                erase_mode="subtitle",
                erase_template_id=None,
                transcode_template_id=None,
                cos_accessible=True,
                mps_accessible=True,
                messages=["COS 校验通过", "MPS 校验通过"],
            )
            exit_code = main(["--dry-run"])
            self.assertEqual(exit_code, 0)

    def test_cli_passes_overrides_to_config(self) -> None:
        with patch("mps_video_cleaner.cli.TencentMpsClient") as mock_cls:
            mock_cls.return_value.check_environment.return_value = EnvironmentCheckResult(
                ok=True,
                cos_bucket="b",
                cos_region="ap-guangzhou",
                mps_region="ap-guangzhou",
                schedule_id=None,
                erase_mode="supreme",
                erase_template_id=None,
                transcode_template_id=None,
                cos_accessible=True,
                mps_accessible=True,
                messages=[],
            )
            exit_code = main(
                [
                    "--dry-run",
                    "--erase-mode",
                    "supreme",
                    "--denoise",
                    "--separate-type",
                    "music",
                    "--separate-track",
                    "background",
                ]
            )
            self.assertEqual(exit_code, 0)
            cfg: MpsConfig = mock_cls.call_args.args[0]
            self.assertEqual(cfg.erase_mode, "supreme")
            self.assertTrue(cfg.audio_denoise_enabled)
            self.assertEqual(cfg.audio_separate_type, "music")
            self.assertEqual(cfg.audio_separate_track, "background")


if __name__ == "__main__":
    unittest.main()
