"""Unit tests for Tencent Cloud MPS video cleaner (mps_video_cleaner)."""

from __future__ import annotations

import io
import json
import os
import tempfile
import unittest
from contextlib import redirect_stdout
from pathlib import Path
from typing import Any
from unittest.mock import patch

from mps_video_cleaner.cli import main
from mps_video_cleaner.config import MpsConfig
from mps_video_cleaner.mps_client import (
    SUPREME_ERASE_TEMPLATE_ID,
    CosObjectRef,
    EnvironmentCheckResult,
    ExecutionResult,
    MediaSourceRef,
    MpsClientError,
    MpsTaskTimeoutError,
    TencentMpsClient,
    parse_cos_uri,
    sanitize_text_urls,
    sanitize_url_for_display,
)
from mps_video_cleaner.pipeline import (
    collect_inputs,
    derive_output_path,
    process_single_video,
    reserve_output_path,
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

    def __init__(
        self,
        *,
        fail_delete_keys: set[str] | None = None,
        fail_download_error: Exception | None = None,
    ) -> None:
        self.head_bucket_calls: list[str] = []
        self.uploads: list[tuple[str, str, str]] = []
        self.downloads: list[tuple[str, str, str]] = []
        self.deletes: list[tuple[str, str]] = []
        self.fail_delete_keys = fail_delete_keys or set()
        self.fail_download_error = fail_download_error

    def head_bucket(self, *, Bucket: str) -> dict[str, Any]:
        self.head_bucket_calls.append(Bucket)
        return {}

    def upload_file(self, *, Bucket: str, LocalFilePath: str, Key: str) -> dict[str, Any]:
        self.uploads.append((Bucket, LocalFilePath, Key))
        return {"ETag": "fake-etag"}

    def download_file(self, *, Bucket: str, Key: str, DestFilePath: str) -> None:
        self.downloads.append((Bucket, Key, DestFilePath))
        if self.fail_download_error is not None:
            raise self.fail_download_error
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


class TestConfigAndRequirements(unittest.TestCase):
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

    def test_requirements_minimum_mps_sdk_version(self) -> None:
        req_text = (Path(__file__).resolve().parents[1] / "requirements.txt").read_text(
            encoding="utf-8"
        )
        self.assertIn("tencentcloud-sdk-python-mps>=3.1.220", req_text)


class TestCosUriSanitizationAndPayloads(unittest.TestCase):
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

    def test_url_sanitization_strips_signed_query_fragment_and_userinfo(self) -> None:
        signed = (
            "https://user:pass@bucket-125.cos.ap-guangzhou.myqcloud.com/v/demo.mp4"
            "?q-sign-algorithm=sha1&q-signature=secret123#frag"
        )
        self.assertEqual(
            sanitize_url_for_display(signed),
            "https://bucket-125.cos.ap-guangzhou.myqcloud.com/v/demo.mp4",
        )
        err_text = f"fetch failed for {signed}, code=403"
        sanitized_err = sanitize_text_urls(err_text)
        self.assertNotIn("secret123", sanitized_err)
        self.assertNotIn("user:pass", sanitized_err)
        self.assertIn("https://bucket-125.cos.ap-guangzhou.myqcloud.com/v/demo.mp4", sanitized_err)

    def test_build_smart_erase_task_modes(self) -> None:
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

        c2 = TencentMpsClient(_make_config(subtitle_model="area"))
        self.assertEqual(
            c2.build_smart_erase_task()["RawParameter"]["EraseSubtitleConfig"]["SubtitleModel"],
            "area",
        )

        c3 = TencentMpsClient(_make_config(erase_mode="supreme"))
        self.assertEqual(c3.build_smart_erase_task(), {"Definition": SUPREME_ERASE_TEMPLATE_ID})

        c4 = TencentMpsClient(_make_config(erase_mode="supreme", erase_template_id=10500))
        self.assertEqual(c4.build_smart_erase_task(), {"Definition": 10500})

    def test_build_transcode_task_modes(self) -> None:
        c1 = TencentMpsClient(_make_config())
        t1 = c1.build_transcode_task()
        self.assertEqual(t1["Definition"], 0)
        raw = t1["RawParameter"]
        self.assertEqual(raw["Container"], "mp4")
        self.assertEqual(
            raw["VideoTemplate"],
            {"Codec": "h264", "Bitrate": 0, "Fps": 0, "Width": 0, "Height": 0},
        )
        self.assertEqual(
            raw["EnhanceConfig"],
            {
                "AudioEnhance": {
                    "Separate": {"Switch": "ON", "Type": "normal", "Track": "vocal"}
                }
            },
        )

        c2 = TencentMpsClient(_make_config(audio_denoise_enabled=True))
        enhance2 = c2.build_transcode_task()["RawParameter"]["EnhanceConfig"]["AudioEnhance"]
        self.assertEqual(enhance2["Denoise"], {"Switch": "ON"})
        self.assertEqual(enhance2["Separate"]["Track"], "vocal")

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
        submitted: list[tuple[str, str]] = []
        src_ref = client.prepare_input("https://cdn.example.com/demo.mp4?token=abc", run_id="r1")
        self.assertEqual(src_ref.source_type, "URL")
        self.assertFalse(src_ref.uploaded_by_cleaner)

        res = client.run_cleaning_pipeline(
            src_ref,
            run_id="r1",
            on_intermediate_object=tracked_intermediates.append,
            on_task_submitted=lambda stage, tid: submitted.append((stage, tid)),
        )

        self.assertEqual(submitted, [("erase", "task-erase-1"), ("transcode", "task-trans-2")])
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

        pm_calls = [p for action, p in fake_mps.calls if action == "ProcessMedia"]
        self.assertEqual(len(pm_calls), 2)
        # Full signed URL must still be passed to MPS ProcessMedia
        self.assertEqual(
            pm_calls[0]["InputInfo"]["UrlInputInfo"]["Url"],
            "https://cdn.example.com/demo.mp4?token=abc",
        )
        self.assertEqual(
            pm_calls[1]["InputInfo"]["CosInputInfo"]["Object"],
            "/mps_video_cleaner/runs/r1/erase/demo_erased.mp4",
        )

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
                                                "Path": "/mps_video_cleaner/runs/s1/schedule/erased.mp4",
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
                                                "Path": "/mps_video_cleaner/runs/s1/schedule/final_vocal.mp4",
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
        self.assertEqual(res.output_object.key, "mps_video_cleaner/runs/s1/schedule/final_vocal.mp4")
        self.assertEqual(
            [o.key for o in res.intermediate_objects],
            ["mps_video_cleaner/runs/s1/schedule/erased.mp4"],
        )

    def test_schedule_tracks_erased_artifact_before_raising_downstream_failure(self) -> None:
        """Audit/Codex P2: successful upstream SmartErase output is reported for cleanup when downstream Transcode fails."""
        fake_mps = FakeMpsClient(
            {
                "ProcessMedia": [{"TaskId": "task-sched-partial-fail"}],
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
                                                "Path": "/mps_video_cleaner/runs/s_fail/schedule/erased.mp4",
                                                "OutputStorage": {
                                                    "Type": "COS",
                                                    "CosOutputStorage": {
                                                        "Bucket": "demo-bucket-1250000000",
                                                        "Region": "ap-guangzhou",
                                                    },
                                                },
                                            },
                                        }
                                    },
                                },
                                {
                                    "ActivityType": "action-trans",
                                    "ActivityResItem": {
                                        "TranscodeTask": {
                                            "Status": "FAIL",
                                            "ErrCodeExt": "TranscodeError",
                                            "Message": "audio separate failed",
                                        }
                                    },
                                },
                            ],
                        },
                    }
                ],
            }
        )
        fake_cos = FakeCosClient()
        client = TencentMpsClient(_make_config(schedule_id=8888))
        client._mps_client = fake_mps
        client._cos_clients["ap-guangzhou"] = fake_cos

        with tempfile.TemporaryDirectory() as tmp, patch("mps_video_cleaner.pipeline.uuid.uuid4") as mock_uuid:
            mock_uuid.return_value.hex = "s_fail123456"
            # Update mock response path to match run_id prefix
            fake_mps.handlers["DescribeTaskDetail"][0]["ScheduleTask"]["ActivityResultSet"][0][
                "ActivityResItem"
            ]["SmartEraseTask"]["Output"]["Path"] = "/mps_video_cleaner/runs/s_fail123456/schedule/erased.mp4"

            report = process_single_video(
                client,
                "https://example.com/a.mp4",
                Path(tmp) / "a_cleaned.mp4",
                cleanup_remote=True,
            )

        self.assertEqual(report.status, "failed")
        self.assertEqual(report.schedule_task_id, "task-sched-partial-fail")
        self.assertTrue(report.cleaned_remote)
        self.assertEqual(
            [k for _b, k in fake_cos.deletes],
            ["mps_video_cleaner/runs/s_fail123456/schedule/erased.mp4"],
        )

    def test_schedule_rejects_s3_output_without_mapping_to_default_cos(self) -> None:
        """Audit P1: non-COS storage (AWS-S3) must never be mapped onto the default COS bucket or deleted."""
        fake_mps = FakeMpsClient(
            {
                "ProcessMedia": [{"TaskId": "task-sched-s3"}],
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
                                            "Output": {
                                                "Path": "/shared/important_video.mp4",
                                                "OutputStorage": {
                                                    "Type": "AWS-S3",
                                                    "S3OutputStorage": {
                                                        "S3Bucket": "my-s3-bucket",
                                                        "S3Region": "us-east-1",
                                                    },
                                                },
                                            },
                                        }
                                    },
                                }
                            ],
                        },
                    }
                ],
            }
        )
        fake_cos = FakeCosClient()
        client = TencentMpsClient(_make_config(schedule_id=8888))
        client._mps_client = fake_mps
        client._cos_clients["ap-guangzhou"] = fake_cos

        with tempfile.TemporaryDirectory() as tmp:
            report = process_single_video(
                client,
                "https://example.com/a.mp4",
                Path(tmp) / "a_cleaned.mp4",
                cleanup_remote=True,
            )

        self.assertEqual(report.status, "failed")
        self.assertIn("AWS-S3", report.error or "")
        self.assertEqual(fake_cos.deletes, [])

    def test_schedule_external_cos_prefix_is_never_deleted(self) -> None:
        """Audit P1: COS outputs outside this run's owned bucket/prefix must NOT be auto-deleted."""
        fake_mps = FakeMpsClient(
            {
                "ProcessMedia": [{"TaskId": "task-sched-ext"}],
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
                                                "Path": "/archive/do_not_delete_inter.mp4",
                                                "OutputStorage": {
                                                    "Type": "COS",
                                                    "CosOutputStorage": {
                                                        "Bucket": "demo-bucket-1250000000",
                                                        "Region": "ap-guangzhou",
                                                    },
                                                },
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
                                                "Path": "/prod-outputs/final.mp4",
                                                "OutputStorage": {
                                                    "Type": "COS",
                                                    "CosOutputStorage": {
                                                        "Bucket": "other-prod-bucket-125",
                                                        "Region": "ap-guangzhou",
                                                    },
                                                },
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
        fake_cos = FakeCosClient()
        client = TencentMpsClient(_make_config(schedule_id=8888))
        client._mps_client = fake_mps
        client._cos_clients["ap-guangzhou"] = fake_cos

        with tempfile.TemporaryDirectory() as tmp:
            report = process_single_video(
                client,
                "https://example.com/a.mp4",
                Path(tmp) / "a_cleaned.mp4",
                cleanup_remote=True,
            )

        self.assertEqual(report.status, "success")
        self.assertEqual(fake_cos.deletes, [])
        self.assertIn(
            "cos://demo-bucket-1250000000/archive/do_not_delete_inter.mp4",
            report.preserved_cos_objects,
        )
        self.assertIn(
            "cos://other-prod-bucket-125/prod-outputs/final.mp4",
            report.preserved_cos_objects,
        )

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
                "DescribeSmartEraseTemplates": {
                    "TotalCount": 1,
                    "SmartEraseTemplateSet": [{"Definition": 303, "Name": "supreme"}],
                },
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


class TestPipelineSafetyAndCleanup(unittest.TestCase):
    def test_derive_output_path_checks_existing_files_and_uses_output_suffix(self) -> None:
        """Audit P1 & P2: avoid overwriting existing files on disk and prefer output container suffix."""
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp) / "in"
            out_dir = Path(tmp) / "out"
            (root / "a").mkdir(parents=True)
            (root / "b").mkdir(parents=True)
            (out_dir / "a").mkdir(parents=True)
            f1 = root / "a" / "clip.mov"
            f2 = root / "b" / "clip.avi"
            f1.write_bytes(b"1")
            f2.write_bytes(b"2")
            # Pre-existing cleaned file on disk must NOT be selected
            (out_dir / "a" / "clip_cleaned.mp4").write_bytes(b"existing-output")

            used: set[Path] = set()
            o1 = derive_output_path(
                str(f1), out_dir, 0, input_root=root, used_paths=used, output_suffix=".mp4"
            )
            o2 = derive_output_path(
                str(f2), out_dir, 1, input_root=root, used_paths=used, output_suffix=".mkv"
            )
            self.assertEqual(o1, out_dir / "a" / "clip_cleaned_2.mp4")
            self.assertEqual(o2, out_dir / "b" / "clip_cleaned.mkv")

    def test_run_batch_same_input_output_dir_never_overwrites_unprocessed_input(self) -> None:
        """Audit P1: when input_dir == output_dir and clip_cleaned.mp4 is also an input, neither is overwritten."""
        with tempfile.TemporaryDirectory() as tmp:
            work_dir = Path(tmp) / "videos"
            work_dir.mkdir()
            orig1 = work_dir / "clip.mov"
            orig2 = work_dir / "clip_cleaned.mp4"
            orig1.write_bytes(b"original-mov")
            orig2.write_bytes(b"original-second-input")

            fake_cos = FakeCosClient()
            client = TencentMpsClient(_make_config(container="mp4"))
            client._cos_clients["ap-guangzhou"] = fake_cos

            def fake_pipeline(src_ref, *, run_id=None, **_kwargs):
                rid = run_id or "r"
                out_obj = CosObjectRef(
                    "demo-bucket-1250000000",
                    "ap-guangzhou",
                    f"mps_video_cleaner/runs/{rid}/transcode/out.mp4",
                )
                return ExecutionResult(task_id=f"t-{rid}", status="FINISH", output_object=out_obj)

            with patch.object(client, "run_cleaning_pipeline", side_effect=fake_pipeline):
                reports = run_batch(client, str(work_dir), work_dir, cleanup_remote=True)

            self.assertEqual(len(reports), 2)
            self.assertTrue(all(r.status == "success" for r in reports))
            # Original input files must remain completely intact
            self.assertEqual(orig1.read_bytes(), b"original-mov")
            self.assertEqual(orig2.read_bytes(), b"original-second-input")
            # Output for clip.mov must use .mp4 extension AND skip existing clip_cleaned.mp4
            by_source = {r.source: Path(r.output_path or "") for r in reports}
            self.assertEqual(by_source[str(orig1)], work_dir / "clip_cleaned_2.mp4")
            self.assertEqual(by_source[str(orig2)], work_dir / "clip_cleaned_cleaned.mp4")

    def test_process_single_video_derives_extension_from_actual_cos_output(self) -> None:
        """Audit P2: final local extension always matches the actual generated COS object."""
        fake_cos = FakeCosClient()
        client = TencentMpsClient(_make_config(schedule_id=123))
        client._cos_clients["ap-guangzhou"] = fake_cos

        def fake_pipeline(_src_ref, *, run_id=None, **_kwargs):
            rid = run_id or "r"
            return ExecutionResult(
                task_id="sched-1",
                status="FINISH",
                output_object=CosObjectRef(
                    "demo-bucket-1250000000",
                    "ap-guangzhou",
                    f"mps_video_cleaner/runs/{rid}/schedule/result.mkv",
                ),
            )

        with tempfile.TemporaryDirectory() as tmp:
            src = Path(tmp) / "clip.mov"
            src.write_bytes(b"mov-data")
            with patch.object(client, "run_cleaning_pipeline", side_effect=fake_pipeline):
                report = process_single_video(
                    client,
                    str(src),
                    Path(tmp) / "out" / "clip_cleaned.mov",
                    cleanup_remote=True,
                )

            self.assertEqual(report.status, "success")
            self.assertEqual(Path(report.output_path or "").name, "clip_cleaned.mkv")
            self.assertTrue(Path(report.output_path or "").is_file())

    def test_download_failure_preserves_final_cos_output_and_cleans_intermediates(self) -> None:
        """Audit P2: local download failure (e.g. disk full) keeps final COS output while cleaning intermediates."""
        fake_cos = FakeCosClient(fail_download_error=OSError("No space left on device"))
        client = TencentMpsClient(_make_config())
        client._cos_clients["ap-guangzhou"] = fake_cos

        captured_uris: dict[str, str] = {}

        def fake_pipeline(_src_ref, *, run_id=None, on_intermediate_object=None, **_kwargs):
            rid = run_id or "r"
            inter = CosObjectRef(
                "demo-bucket-1250000000",
                "ap-guangzhou",
                f"mps_video_cleaner/runs/{rid}/erase/a.mp4",
            )
            final = CosObjectRef(
                "demo-bucket-1250000000",
                "ap-guangzhou",
                f"mps_video_cleaner/runs/{rid}/transcode/a_final.mp4",
            )
            captured_uris["inter"] = inter.uri
            captured_uris["final"] = final.uri
            if on_intermediate_object is not None:
                on_intermediate_object(inter)
            return ExecutionResult(
                task_id="e1+t1",
                status="FINISH",
                output_object=final,
                erase_task_id="e1",
                transcode_task_id="t1",
                intermediate_objects=[inter],
            )

        with tempfile.TemporaryDirectory() as tmp:
            src = Path(tmp) / "clip.mp4"
            src.write_bytes(b"video")
            out_path = Path(tmp) / "out" / "clip_cleaned.mp4"
            with patch.object(client, "run_cleaning_pipeline", side_effect=fake_pipeline):
                report = process_single_video(
                    client,
                    str(src),
                    out_path,
                    cleanup_remote=True,
                )

            self.assertEqual(report.status, "failed")
            self.assertEqual(report.output_cos_uri, captured_uris["final"])
            self.assertIn(captured_uris["final"], report.preserved_cos_objects)
            self.assertIn(captured_uris["final"], report.error or "")
            # Empty placeholder file must be cleaned up on local disk
            self.assertFalse(out_path.exists())
            # Uploaded source and erased intermediate WERE cleaned, final output was NOT deleted
            deleted_uris = [f"cos://{b}/{k}" for b, k in fake_cos.deletes]
            self.assertIn(captured_uris["inter"], deleted_uris)
            self.assertNotIn(captured_uris["final"], deleted_uris)

    def test_polling_timeout_records_task_ids_and_preserves_active_input(self) -> None:
        """Audit P2: polling timeout records submitted stage task IDs and preserves active cloud task input."""
        fake_cos = FakeCosClient()
        client = TencentMpsClient(_make_config())
        client._cos_clients["ap-guangzhou"] = fake_cos

        captured: dict[str, str] = {}

        def timeout_in_step2(
            src_ref, *, run_id=None, on_intermediate_object=None, on_task_submitted=None, **_kwargs
        ):
            rid = run_id or "r"
            if on_task_submitted is not None:
                on_task_submitted("erase", "task-erase-99")
            erased = CosObjectRef(
                "demo-bucket-1250000000",
                "ap-guangzhou",
                f"mps_video_cleaner/runs/{rid}/erase/step1.mp4",
            )
            captured["erased_uri"] = erased.uri
            if on_intermediate_object is not None:
                on_intermediate_object(erased)
            if on_task_submitted is not None:
                on_task_submitted("transcode", "task-trans-88")
            raise MpsTaskTimeoutError(
                "MPS 任务轮询超时 (Stage=transcode, TaskId=task-trans-88)",
                task_id="task-trans-88",
                stage="transcode",
                active_input_object=erased,
            )

        with tempfile.TemporaryDirectory() as tmp:
            src = Path(tmp) / "clip.mp4"
            src.write_bytes(b"video")
            with patch.object(client, "run_cleaning_pipeline", side_effect=timeout_in_step2):
                report = process_single_video(
                    client,
                    str(src),
                    Path(tmp) / "out.mp4",
                    cleanup_remote=True,
                )

        self.assertEqual(report.status, "failed")
        self.assertEqual(report.erase_task_id, "task-erase-99")
        self.assertEqual(report.transcode_task_id, "task-trans-88")
        self.assertEqual(report.task_id, "task-erase-99+task-trans-88")
        # Step 2's active input (erased intermediate) MUST be preserved, while Step 1's finished upload can be cleaned
        deleted_uris = [f"cos://{b}/{k}" for b, k in fake_cos.deletes]
        self.assertNotIn(captured["erased_uri"], deleted_uris)
        self.assertIn(captured["erased_uri"], report.preserved_cos_objects)
        self.assertEqual(len(deleted_uris), 1)
        self.assertEqual(deleted_uris[0], report.source_cos_uri)

    def test_describe_task_detail_error_in_erase_preserves_uploaded_source(self) -> None:
        """PR #2 Audit P1: DescribeTaskDetail network/rate-limit failure after erase submit keeps uploaded source."""

        def fail_query(_payload: dict[str, Any]) -> dict[str, Any]:
            raise RuntimeError("RequestLimitExceeded")

        fake_mps = FakeMpsClient(
            {
                "ProcessMedia": [{"TaskId": "task-erase-netfail"}],
                "DescribeTaskDetail": fail_query,
            }
        )
        fake_cos = FakeCosClient()
        client = TencentMpsClient(_make_config())
        client._mps_client = fake_mps
        client._cos_clients["ap-guangzhou"] = fake_cos

        with tempfile.TemporaryDirectory() as tmp:
            src = Path(tmp) / "clip.mp4"
            src.write_bytes(b"video")
            report = process_single_video(
                client,
                str(src),
                Path(tmp) / "out.mp4",
                cleanup_remote=True,
            )

        self.assertEqual(report.status, "failed")
        self.assertEqual(report.erase_task_id, "task-erase-netfail")
        self.assertEqual(report.task_id, "task-erase-netfail")
        self.assertEqual(fake_cos.deletes, [])
        self.assertIn(report.source_cos_uri, report.preserved_cos_objects)
        self.assertFalse(report.cleaned_remote)

    def test_describe_task_detail_error_in_transcode_preserves_erased_input(self) -> None:
        """PR #2 Audit P1: DescribeTaskDetail error during transcode preserves Step 1's erased video input."""
        query_count = {"n": 0}

        def query_handler(_payload: dict[str, Any]) -> dict[str, Any]:
            query_count["n"] += 1
            if query_count["n"] == 1:
                return {
                    "Status": "FINISH",
                    "TaskType": "WorkflowTask",
                    "WorkflowTask": {
                        "ErrCode": 0,
                        "SmartEraseTaskResult": {
                            "Status": "SUCCESS",
                            "ErrCodeExt": "",
                            "Output": {
                                "Path": "/mps_video_cleaner/runs/run_qfail123/erase/step1.mp4",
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
                }
            raise ConnectionError("network reset during transcode poll")

        fake_mps = FakeMpsClient(
            {
                "ProcessMedia": [
                    {"TaskId": "task-erase-ok"},
                    {"TaskId": "task-trans-netfail"},
                ],
                "DescribeTaskDetail": query_handler,
            }
        )
        fake_cos = FakeCosClient()
        client = TencentMpsClient(_make_config())
        client._mps_client = fake_mps
        client._cos_clients["ap-guangzhou"] = fake_cos

        with tempfile.TemporaryDirectory() as tmp, patch("mps_video_cleaner.pipeline.uuid.uuid4") as mock_uuid:
            mock_uuid.return_value.hex = "run_qfail123"
            src = Path(tmp) / "clip.mp4"
            src.write_bytes(b"video")
            report = process_single_video(
                client,
                str(src),
                Path(tmp) / "out.mp4",
                cleanup_remote=True,
            )

        erased_uri = "cos://demo-bucket-1250000000/mps_video_cleaner/runs/run_qfail123/erase/step1.mp4"
        self.assertEqual(report.status, "failed")
        self.assertEqual(report.erase_task_id, "task-erase-ok")
        self.assertEqual(report.transcode_task_id, "task-trans-netfail")
        self.assertEqual(report.task_id, "task-erase-ok+task-trans-netfail")
        deleted_uris = [f"cos://{b}/{k}" for b, k in fake_cos.deletes]
        self.assertNotIn(erased_uri, deleted_uris)
        self.assertIn(erased_uri, report.preserved_cos_objects)
        # Uploaded source from completed Step 1 was safely cleaned up
        self.assertEqual(deleted_uris, [report.source_cos_uri])
        self.assertFalse(report.cleaned_remote)

    def test_mixed_storage_schedule_s3_then_cos_downloads_and_preserves_until_downloaded(self) -> None:
        """PR #2 Audit P2: [Transcode(S3), Transcode(COS)] selects final COS deliverable and never deletes it before download."""

        def build_detail(run_id: str) -> dict[str, Any]:
            return {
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
                                    "Output": {
                                        "Path": "/s3-copy/video.mp4",
                                        "OutputStorage": {
                                            "Type": "AWS-S3",
                                            "S3OutputStorage": {
                                                "S3Bucket": "my-s3-bucket",
                                                "S3Region": "us-east-1",
                                            },
                                        },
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
                                        "Path": f"/mps_video_cleaner/runs/{run_id}/schedule/final_cos.mp4",
                                        "OutputStorage": {
                                            "Type": "COS",
                                            "CosOutputStorage": {
                                                "Bucket": "demo-bucket-1250000000",
                                                "Region": "ap-guangzhou",
                                            },
                                        },
                                    },
                                }
                            },
                        },
                    ],
                },
            }

        # Case 1: Download succeeds -> final COS file is downloaded and then cleaned up
        fake_mps_ok = FakeMpsClient(
            {
                "ProcessMedia": [{"TaskId": "task-mixed-ok"}],
                "DescribeTaskDetail": [build_detail("mix_ok123456")],
            }
        )
        fake_cos_ok = FakeCosClient()
        client_ok = TencentMpsClient(_make_config(schedule_id=8888))
        client_ok._mps_client = fake_mps_ok
        client_ok._cos_clients["ap-guangzhou"] = fake_cos_ok

        with tempfile.TemporaryDirectory() as tmp, patch("mps_video_cleaner.pipeline.uuid.uuid4") as mock_uuid:
            mock_uuid.return_value.hex = "mix_ok123456"
            report_ok = process_single_video(
                client_ok,
                "https://example.com/a.mp4",
                Path(tmp) / "a_cleaned.mp4",
                cleanup_remote=True,
            )
            self.assertEqual(report_ok.status, "success")
            self.assertTrue(Path(report_ok.output_path or "").is_file())
            self.assertEqual(len(fake_cos_ok.downloads), 1)
            self.assertEqual(
                [k for _b, k in fake_cos_ok.deletes],
                ["mps_video_cleaner/runs/mix_ok123456/schedule/final_cos.mp4"],
            )

        # Case 2: Download fails -> final COS deliverable MUST NOT be deleted
        fake_mps_dlfail = FakeMpsClient(
            {
                "ProcessMedia": [{"TaskId": "task-mixed-dlfail"}],
                "DescribeTaskDetail": [build_detail("mix_dl123456")],
            }
        )
        fake_cos_dlfail = FakeCosClient(fail_download_error=OSError("disk full"))
        client_dlfail = TencentMpsClient(_make_config(schedule_id=8888))
        client_dlfail._mps_client = fake_mps_dlfail
        client_dlfail._cos_clients["ap-guangzhou"] = fake_cos_dlfail

        with tempfile.TemporaryDirectory() as tmp, patch("mps_video_cleaner.pipeline.uuid.uuid4") as mock_uuid:
            mock_uuid.return_value.hex = "mix_dl123456"
            report_fail = process_single_video(
                client_dlfail,
                "https://example.com/a.mp4",
                Path(tmp) / "a_cleaned.mp4",
                cleanup_remote=True,
            )
            self.assertEqual(report_fail.status, "failed")
            self.assertEqual(fake_cos_dlfail.deletes, [])
            self.assertIn(
                "cos://demo-bucket-1250000000/mps_video_cleaner/runs/mix_dl123456/schedule/final_cos.mp4",
                report_fail.preserved_cos_objects,
            )

    def test_mixed_storage_schedule_cos_then_s3_preserves_cos_candidate(self) -> None:
        """PR #2 Audit P2: [SmartErase(COS), Transcode(COS), Transcode(S3)] preserves COS transcode candidate while cleaning upstream erase."""
        rid = "mix_amb12345"
        fake_mps = FakeMpsClient(
            {
                "ProcessMedia": [{"TaskId": "task-mixed-amb"}],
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
                                                "Path": f"/mps_video_cleaner/runs/{rid}/schedule/erased.mp4",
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
                                                "Path": f"/mps_video_cleaner/runs/{rid}/schedule/cand_cos.mp4",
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
                                                "Path": "/s3-dest/final.mp4",
                                                "OutputStorage": {
                                                    "Type": "AWS-S3",
                                                    "S3OutputStorage": {
                                                        "S3Bucket": "my-s3",
                                                        "S3Region": "us-east-1",
                                                    },
                                                },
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
        fake_cos = FakeCosClient()
        client = TencentMpsClient(_make_config(schedule_id=8888))
        client._mps_client = fake_mps
        client._cos_clients["ap-guangzhou"] = fake_cos

        with tempfile.TemporaryDirectory() as tmp, patch("mps_video_cleaner.pipeline.uuid.uuid4") as mock_uuid:
            mock_uuid.return_value.hex = rid
            report = process_single_video(
                client,
                "https://example.com/a.mp4",
                Path(tmp) / "a_cleaned.mp4",
                cleanup_remote=True,
            )

        cand_uri = f"cos://demo-bucket-1250000000/mps_video_cleaner/runs/{rid}/schedule/cand_cos.mp4"
        erased_key = f"mps_video_cleaner/runs/{rid}/schedule/erased.mp4"
        self.assertEqual(report.status, "failed")
        self.assertIn("AWS-S3", report.error or "")
        self.assertIn(cand_uri, report.preserved_cos_objects)
        # Candidate COS deliverable must NOT be deleted; upstream SmartErase intermediate IS cleaned up
        self.assertEqual([k for _b, k in fake_cos.deletes], [erased_key])

    def test_schedule_top_level_errcode_still_cleans_upstream_artifacts(self) -> None:
        """PR #2 Audit P2: non-zero ScheduleTask.ErrCode still tracks completed upstream COS outputs for cleanup."""
        rid = "sched_err123"
        fake_mps = FakeMpsClient(
            {
                "ProcessMedia": [{"TaskId": "task-sched-top-err"}],
                "DescribeTaskDetail": [
                    {
                        "Status": "FINISH",
                        "TaskType": "ScheduleTask",
                        "ScheduleTask": {
                            "ErrCode": 40001,
                            "Message": "schedule execution aborted at downstream node",
                            "ActivityResultSet": [
                                {
                                    "ActivityType": "action-SmartErase",
                                    "ActivityResItem": {
                                        "SmartEraseTask": {
                                            "Status": "SUCCESS",
                                            "ErrCodeExt": "",
                                            "Output": {
                                                "Path": f"/mps_video_cleaner/runs/{rid}/schedule/upstream_erased.mp4",
                                                "OutputStorage": {
                                                    "Type": "COS",
                                                    "CosOutputStorage": {
                                                        "Bucket": "demo-bucket-1250000000",
                                                        "Region": "ap-guangzhou",
                                                    },
                                                },
                                            },
                                        }
                                    },
                                }
                            ],
                        },
                    }
                ],
            }
        )
        fake_cos = FakeCosClient()
        client = TencentMpsClient(_make_config(schedule_id=8888))
        client._mps_client = fake_mps
        client._cos_clients["ap-guangzhou"] = fake_cos

        with tempfile.TemporaryDirectory() as tmp, patch("mps_video_cleaner.pipeline.uuid.uuid4") as mock_uuid:
            mock_uuid.return_value.hex = rid
            report = process_single_video(
                client,
                "https://example.com/a.mp4",
                Path(tmp) / "a_cleaned.mp4",
                cleanup_remote=True,
            )

        erased_key = f"mps_video_cleaner/runs/{rid}/schedule/upstream_erased.mp4"
        self.assertEqual(report.status, "failed")
        self.assertIn("40001", report.error or "")
        self.assertIn("schedule execution aborted at downstream node", report.error or "")
        self.assertTrue(report.cleaned_remote)
        self.assertEqual([k for _b, k in fake_cos.deletes], [erased_key])
        self.assertEqual(
            report.cleaned_cos_objects,
            [f"cos://demo-bucket-1250000000/{erased_key}"],
        )

    def test_signed_url_redacted_in_report_and_error(self) -> None:
        """Audit P2: signed URL query params are stripped in report JSON, errors, and CLI output."""
        signed_url = (
            "https://cdn.example.com/private/clip.mp4"
            "?q-sign-algorithm=sha1&q-signature=SUPERSECRET999"
        )
        client = TencentMpsClient(_make_config())

        def fail_with_url(_src_ref, **_kwargs):
            raise MpsClientError(f"download source failed: {signed_url}")

        with tempfile.TemporaryDirectory() as tmp:
            report_file = Path(tmp) / "report.json"
            with patch.object(client, "run_cleaning_pipeline", side_effect=fail_with_url):
                reports = run_batch(
                    client,
                    signed_url,
                    Path(tmp) / "out",
                    cleanup_remote=True,
                    report_path=report_file,
                )

            self.assertEqual(len(reports), 1)
            self.assertEqual(reports[0].source, "https://cdn.example.com/private/clip.mp4")
            self.assertNotIn("SUPERSECRET999", reports[0].error or "")
            raw_json = report_file.read_text(encoding="utf-8")
            self.assertNotIn("SUPERSECRET999", raw_json)
            self.assertNotIn("q-signature", raw_json)

    def test_existing_cos_source_is_never_deleted_on_cleanup(self) -> None:
        fake_cos = FakeCosClient()
        client = TencentMpsClient(_make_config())
        client._cos_clients["ap-guangzhou"] = fake_cos

        existing_src = CosObjectRef(
            "demo-bucket-1250000000", "ap-guangzhou", "user_originals/raw.mp4"
        )

        def fake_pipeline(_src_ref, *, run_id=None, on_intermediate_object=None, **_kwargs):
            rid = run_id or "r"
            inter = CosObjectRef(
                "demo-bucket-1250000000",
                "ap-guangzhou",
                f"mps_video_cleaner/runs/{rid}/erase/raw.mp4",
            )
            final = CosObjectRef(
                "demo-bucket-1250000000",
                "ap-guangzhou",
                f"mps_video_cleaner/runs/{rid}/transcode/raw.mp4",
            )
            if on_intermediate_object is not None:
                on_intermediate_object(inter)
            return ExecutionResult(
                task_id="e1+t1",
                status="FINISH",
                output_object=final,
                erase_task_id="e1",
                transcode_task_id="t1",
                intermediate_objects=[inter],
            )

        with tempfile.TemporaryDirectory() as tmp:
            out_path = Path(tmp) / "raw_cleaned.mp4"
            with patch.object(client, "run_cleaning_pipeline", side_effect=fake_pipeline):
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
            self.assertEqual(len(deleted_keys), 2)

    def test_cleanup_runs_when_step2_fails_after_upload_and_step1(self) -> None:
        fake_cos = FakeCosClient()
        client = TencentMpsClient(_make_config())
        client._cos_clients["ap-guangzhou"] = fake_cos

        captured_erased_key: list[str] = []

        def fail_on_step2(_src_ref, *, run_id=None, on_intermediate_object=None, **_kwargs):
            rid = run_id or "r"
            erased_obj = CosObjectRef(
                "demo-bucket-1250000000",
                "ap-guangzhou",
                f"mps_video_cleaner/runs/{rid}/erase/leaked.mp4",
            )
            captured_erased_key.append(erased_obj.key)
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
            self.assertEqual(deleted_keys, [uploaded_key, captured_erased_key[0]])

    def test_partial_cos_cleanup_failure_marks_cleaned_remote_false(self) -> None:
        fake_cos = FakeCosClient()
        client = TencentMpsClient(_make_config())
        client._cos_clients["ap-guangzhou"] = fake_cos

        captured: dict[str, CosObjectRef] = {}

        def fake_pipeline(_src_ref, *, run_id=None, on_intermediate_object=None, **_kwargs):
            rid = run_id or "r"
            inter = CosObjectRef(
                "demo-bucket-1250000000",
                "ap-guangzhou",
                f"mps_video_cleaner/runs/{rid}/erase/a.mp4",
            )
            final = CosObjectRef(
                "demo-bucket-1250000000",
                "ap-guangzhou",
                f"mps_video_cleaner/runs/{rid}/transcode/a.mp4",
            )
            fake_cos.fail_delete_keys.add(inter.key)
            captured["inter"] = inter
            captured["final"] = final
            if on_intermediate_object is not None:
                on_intermediate_object(inter)
            return ExecutionResult(
                task_id="e1+t1",
                status="FINISH",
                output_object=final,
                intermediate_objects=[inter],
            )

        with tempfile.TemporaryDirectory() as tmp:
            out_path = Path(tmp) / "a_cleaned.mp4"
            with patch.object(client, "run_cleaning_pipeline", side_effect=fake_pipeline):
                report = process_single_video(
                    client,
                    "https://example.com/a.mp4",
                    out_path,
                    cleanup_remote=True,
                )

            self.assertEqual(report.status, "success")
            self.assertFalse(report.cleaned_remote)
            self.assertEqual(report.cleaned_cos_objects, [captured["final"].uri])
            self.assertEqual(report.failed_cleanup_cos_objects, [captured["inter"].uri])

    def test_reserve_output_path_is_exclusive(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            base = Path(tmp) / "clip_cleaned.mp4"
            base.write_bytes(b"already-there")
            used: set[Path] = set()
            r1 = reserve_output_path(base, used_paths=used, output_suffix=".mp4")
            r2 = reserve_output_path(base, used_paths=used, output_suffix=".mp4")
            self.assertEqual(r1, Path(tmp) / "clip_cleaned_2.mp4")
            self.assertEqual(r2, Path(tmp) / "clip_cleaned_3.mp4")
            self.assertEqual(base.read_bytes(), b"already-there")

    def test_collect_inputs_supports_cos_uri(self) -> None:
        self.assertEqual(
            collect_inputs("cos://my-bucket/dir/demo.mp4"),
            ["cos://my-bucket/dir/demo.mp4"],
        )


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
            buf = io.StringIO()
            with redirect_stdout(buf):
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
            buf = io.StringIO()
            with redirect_stdout(buf):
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
