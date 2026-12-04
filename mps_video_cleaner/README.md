# Tencent Cloud MPS 视频智能擦除 + 人声分离 CLI

基于腾讯云媒体处理（MPS，API `2019-06-12`）与对象存储（COS）云端能力，无需本地 GPU，一条命令完成：

1. **输入准备**：
   - 本地单个视频或目录递归批量：自动上传至 COS 临时前缀（`{COS_WORK_PREFIX}/tmp/{run_id}/`）
   - 公网 HTTP(S) 视频 URL：直接作为 `InputInfo.Type = "URL"` 提交给 MPS，无需中转上传
   - 已有 COS 对象（`cos://bucket/key` 或 `cos://bucket@region/key`）：直接作为 `InputInfo.Type = "COS"` 提交给 MPS，且**绝不删除**原有源文件
2. **云端处理管线**：
   - **默认两步串联（无需在控制台提前建模板）**：
     1. **智能擦除**（参考 [智能擦除接入（新）](https://cloud.tencent.com/document/product/862/119629)）：调用 `ProcessMedia`（`SmartEraseTask`）
        - 默认：`Definition=0` + `RawParameter`（`EraseType="subtitle"`，`SubtitleEraseMethod="auto"`，`SubtitleModel="standard"`）自动检测并无痕擦除字幕
        - 可选切换 `--erase-mode supreme` 使用 **303 号预设模板（智能擦除大模型至尊版）** 全屏去除字幕/Logo/台标/贴图，或 `--subtitle-model area` 强力擦除特殊样式字幕，或 `--erase-template-id <ID>` 使用自定义模板
     2. **音视频转码 + 音频人声分离**（参考 [音视频转码接入](https://cloud.tencent.com/document/product/862/118702)）：调用 `ProcessMedia`（`MediaProcessTask.TranscodeTaskSet`）
        - 默认：`Definition=0` + `RawParameter`（H.264 / MP4 随源分辨率、帧率与码率），开启 `EnhanceConfig.AudioEnhance.Separate`（`Switch="ON"`, `Type="normal"`, `Track="vocal"`），直接输出「无字幕 + 纯人声」成品视频
        - 可选 `--denoise` 叠加 `AudioEnhance.Denoise` 降噪，或 `--transcode-template-id <ID>` 使用控制台自定义转码模板
   - **控制台编排模式**：配置 `MPS_SCHEDULE_ID` 或 `--schedule-id <ID>` 后，直接通过 `ProcessMedia(ScheduleId=...)` 触发你的自定义 MPS 离线编排
3. **轮询下载与安全清理**：
   - 轮询 `DescribeTaskDetail` 获取处理结果并从 COS 下载成品到本地（批量目录处理保留相对子目录结构并对同名冲突自动去重，绝不覆盖）
   - 无论成功还是中途失败，默认在 `finally` 中自动清理本次上传的临时源文件与所有云端中间/输出 COS 对象（传 `--keep-remote` 可保留云端产物）

## 安装依赖

```bash
pip install -r requirements.txt
```

## 环境变量配置

复制 `.env.example` 为 `.env` 并填写腾讯云密钥与 COS 存储桶信息：

```bash
cp .env.example .env
```

必填项：
- `TENCENTCLOUD_SECRET_ID`：腾讯云 API SecretId
- `TENCENTCLOUD_SECRET_KEY`：腾讯云 API SecretKey
- `COS_BUCKET`：COS 存储桶名称（如 `my-bucket-1250000000`）
- `COS_REGION`：COS 存储桶地域（如 `ap-guangzhou`）

常用可选项：
- `MPS_SCHEDULE_ID`：已在 MPS 控制台配置好的编排 ID（设置后优先走编排）
- `MPS_ERASE_MODE`：`subtitle`（默认，自动去字幕）或 `supreme`（303 大模型至尊版）
- `MPS_SUBTITLE_MODEL`：`standard`（默认）或 `area`（强力擦除）
- `MPS_ERASE_TEMPLATE_ID` / `MPS_TRANSCODE_TEMPLATE_ID`：自定义智能擦除/转码模板 ID
- `MPS_AUDIO_SEPARATE_ENABLED`（默认 `true`）、`MPS_AUDIO_DENOISE_ENABLED`（默认 `false`）

## 使用方法

### 1. 环境预检（`--dry-run`，不上传不扣费）

```bash
python3 -m mps_video_cleaner --dry-run
```

### 2. 处理单个本地视频、URL 或已有 COS 对象

```bash
# 本地视频（默认：自动去字幕 + 人声分离）
python3 -m mps_video_cleaner ./demo.mp4 -o ./output --report ./output/report.json

# 使用 303 大模型至尊版全屏擦除 + 人声分离 + 音频降噪
python3 -m mps_video_cleaner ./demo.mp4 -o ./output --erase-mode supreme --denoise

# 公网 URL（免本地上传，直连 MPS）
python3 -m mps_video_cleaner https://example.com/demo.mp4 -o ./output

# 已有 COS 对象（不删原始 COS 文件，仅清理新生成的中间/输出对象）
python3 -m mps_video_cleaner cos://my-bucket-1250000000/videos/demo.mp4 -o ./output
```

### 3. 批量处理整个目录（保留子目录结构，防止同名覆盖）

```bash
python3 -m mps_video_cleaner ./videos_dir -o ./output --report ./output/batch_report.json
```

### 4. 使用控制台编排或保留云端 COS 产物

```bash
python3 -m mps_video_cleaner ./demo.mp4 -o ./output --schedule-id 12345
python3 -m mps_video_cleaner ./demo.mp4 -o ./output --keep-remote
```
