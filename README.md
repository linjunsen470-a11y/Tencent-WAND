# Tencent-WAND — 腾讯云 MPS 视频智能擦除与人声分离工具

参照 [huoshan-yinqing](https://github.com/linjunsen470-a11y/huoshan-yinqing) 的 `vod_video_cleaner` 设计，面向**腾讯云媒体处理（MPS）**与**对象存储（COS）**实现的云端视频清洗 CLI 工具：

- **第 1 步 · 智能擦除**（参考 [腾讯云 MPS 智能擦除接入（新）](https://cloud.tencent.com/document/product/862/119629)）：默认自动无痕去字幕（`standard` 标准模型），支持切换 `area` 强力模型、`303` 智能擦除大模型至尊版（全屏去字幕/Logo/台标/贴图）或自定义模板 ID。
- **第 2 步 · 转码与音频人声分离**（参考 [腾讯云 MPS 音视频转码接入](https://cloud.tencent.com/document/product/862/118702)）：通过 `EnhanceConfig.AudioEnhance.Separate`（默认 `normal` + `vocal`）直接输出「无字幕 + 纯人声」成品视频，支持叠加 `AudioEnhance.Denoise` 降噪、随源画质 H.264/MP4 或自定义转码模板 ID。
- **编排扩展**：支持通过 `MPS_SCHEDULE_ID` / `--schedule-id` 直接调用腾讯云 MPS 控制台预建的离线编排。
- **多源输入与全链路清理**：支持本地单文件、目录递归批量（保留子目录与同名防冲突）、公网 HTTP(S) URL 与已有 COS 对象（`cos://bucket/key`）；默认在 `finally` 自动清理临时上传源文件及云端中间/输出对象（绝不误删用户已有 COS 源文件），传 `--keep-remote` 可保留。

## 目录结构

```text
Tencent-WAND/
├── .env.example                 # 腾讯云密钥、COS 与 MPS 参数配置模板
├── .gitignore
├── README.md
├── requirements.txt             # 官方 tencentcloud-sdk-python-mps & cos-python-sdk-v5
├── mps_video_cleaner/
│   ├── __init__.py
│   ├── __main__.py              # 支持 python3 -m mps_video_cleaner
│   ├── cli.py                   # CLI 参数解析与报告打印
│   ├── config.py                # .env 加载与配置校验
│   ├── mps_client.py            # 腾讯云 MPS & COS 封装（智能擦除、转码人声分离、编排、轮询、清理）
│   ├── pipeline.py              # 单视频 / 批量处理编排与 COS 生命周期清理
│   └── README.md                # 详细使用说明
└── tests/
    ├── __init__.py
    └── test_mps_video_cleaner.py
```

## 快速开始

```bash
# 1. 安装依赖
pip install -r requirements.txt

# 2. 配置环境变量
cp .env.example .env
# 编辑 .env，填写 TENCENTCLOUD_SECRET_ID、TENCENTCLOUD_SECRET_KEY、COS_BUCKET、COS_REGION

# 3. 环境与连通性预检（不上传、不扣费）
python3 -m mps_video_cleaner --dry-run

# 4. 清洗单个视频或整个目录
python3 -m mps_video_cleaner ./demo.mp4 -o ./output --report ./output/report.json
python3 -m mps_video_cleaner ./videos_dir -o ./output --report ./output/batch_report.json
```

更多参数与用法见 [mps_video_cleaner/README.md](mps_video_cleaner/README.md)。

## 运行单元测试

```bash
python3 -m unittest discover -s tests -v
```
