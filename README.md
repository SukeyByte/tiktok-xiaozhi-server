# TikTok 直播弹幕自动回复 & TTS 播报（Python）

基于 TikTokLive + LLM（DeepSeek/OpenAI）+ edge-tts，实现弹幕回复、礼物感谢、欢迎新观众，并通过 WS 下发音频/状态。

## 新手快速部署
1) 环境准备  
   - Python 3.10+  
   - ffmpeg（用于转码 mp3→Opus，需在 PATH 中）  
   - 依赖：`pip install -r requirements.txt`

2) 配置  
   - 复制：`cp config.example.json config.json`  
   - 填写 `tiktok.unique_id`（主播用户名，无 @）  
   - LLM：默认 DeepSeek，从环境变量 `DEEP_SEEK_KEY` 读取；如用 OpenAI，设置 `provider`/`api_key`。  
   - WS：`websocket.url` 填你的 IP/域名（默认 8000 端口）。  
   - TTS：`tts.voice` 默认印尼语女声，可按需修改。

3) 启动  
   ```bash
   # PowerShell 示例
   $env:DEEP_SEEK_KEY="your_key"
   python main.py
   ```
   - 内嵌 FastAPI/WS，端口默认 8000，可用 `PORT` 环境变量修改。

4) 访问  
   - OTA: `http://<IP>:8000/api/ota/`（GET/POST 均可）  
   - WS : `ws://<IP>:8000/ws`（协议版本默认 2）

## 功能概览
- 弹幕：LLM 流式回复 → 分段 → TTS → WS 下发音频/状态  
- 欢迎新观众：检测 JoinEvent，冷却欢迎语  
- 礼物感谢：检测 GiftEvent，生成感谢回复  
- 长时间无弹幕：自动吆喝  
- 串行播报：播报时丢弃新弹幕，播完再处理下一条  
- 日志滚动：`tiktok_live.log`（5MB*5）+ 控制台

## 配置要点（config.json）
- `tiktok.unique_id`：主播用户名  
- `llm.provider`：`deepseek` / `openai`（DeepSeek 走 `DEEP_SEEK_KEY`）  
- `websocket.version`：1=纯帧，2=带包头（推荐），3=短包头  
- `prompt.*`：系统、弹幕、吆喝、欢迎、礼物感谢模板  
- `settings.join_shout_cooldown_seconds`：欢迎语冷却  
- `tts.voice/rate/volume/fmt`：edge-tts 参数

## 客户端协议（WS 下行）
- JSON: `{"type":"tts","state":"start|sentence_start|stop","text":...}`  
- 音频: Opus 24k/单声道/60ms/VoIP，逐帧发送；version=2 时带包头。

## 常见问题
- TikTok 连接失败：可能签名服务超时/风控，需重试、换网络或使用自建 sign server（见 TikTokLive 文档）。  
- TTS 没声音：确认 ffmpeg 可用；客户端使用正确协议版本；网络可达 WS。  
- 昵称异常：已回退通用称呼 `teman`，可在 `_extract_user_name` 中自定义。

## 参考
- TikTokLive 库说明：[isaackogan/TikTokLive](https://github.com/isaackogan/TikTokLive)

