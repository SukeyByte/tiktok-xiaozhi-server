"""
LLM → 分段 → TTS 流水线（Python 实现）

要点：
- 复用 main.py 的 LLMClient（流式），每段文本按标点切分。
- 语言检测使用 langdetect，失败则回退 "id"（印尼语）。
- TTS 使用 edge-tts，默认配置在 config.json -> tts。
- 仅返回文本段和临时音频文件路径（mp3），调用方可自行推送/播放。
"""

import asyncio
import os
import re
import tempfile
from typing import Any, AsyncGenerator, Dict, Iterable, List, Optional, Tuple

from langdetect import DetectorFactory, detect

from ws_broadcast import broadcast_tts_sequence

try:
    from edge_tts import Communicate
except ImportError as e:  # pragma: no cover
    raise ImportError("请先安装 edge-tts: pip install edge-tts") from e


DetectorFactory.seed = 0  # 确保可重复的语言检测结果


PUNCT_BY_LANG = {
    "id": r"[。．？！!?…]|[.!?]",  # 印尼语常用英文标点
    "zh": r"[。．？！!?…]",
    "en": r"[.!?]",
    "default": r"[。．？！!?….!?]",
}


def detect_language(text: str) -> str:
    try:
        return detect(text)
    except Exception:
        return "id"  # 失败时回退印尼语


def split_at_last_punct(text: str, lang: str) -> Tuple[str, int]:
    """在最后一个标点处分段，返回 (segment, chars_used)。如果没有标点，返回 ("", 0)。"""
    if not text:
        return "", 0
    pattern = PUNCT_BY_LANG.get(lang, PUNCT_BY_LANG["default"])
    matches = list(re.finditer(pattern, text))
    if not matches:
        return "", 0
    last = matches[-1]
    end = last.end()
    return text[:end].strip(), end


async def stream_llm(llm: Any, messages: List[Dict], system_prompt: str) -> AsyncGenerator[str, None]:
    """流式拉取 LLM 内容，逐 delta 输出纯文本。"""
    async for delta in llm.stream_reply(messages, system_prompt):
        if delta:
            yield delta


async def speak_edge_tts(text: str, tts_cfg: Dict) -> str:
    """调用 edge-tts 生成临时 mp3，返回文件路径。"""
    voice = tts_cfg.get("voice", "id-ID-ArdiNeural")
    rate = tts_cfg.get("rate", "+0%")
    volume = tts_cfg.get("volume", "+0%")

    communicator = Communicate(text, voice=voice, rate=rate, volume=volume)
    fd, path = tempfile.mkstemp(suffix=".mp3")
    os.close(fd)
    with open(path, "wb") as f:
        async for chunk in communicator.stream():
            if chunk["type"] == "audio":
                f.write(chunk["data"])
    return path


async def llm_to_tts_segments(
    llm: Any,
    messages: List[Dict],
    system_prompt: str,
    tts_cfg: Dict,
    tool_call_prefix: str = "<tool_call>",
    ws_version: int = 2,
    enable_ws_push: bool = True,
) -> AsyncGenerator[Dict, None]:
    """
    核心流水线：
    - LLM 流式输出
    - 识别函数调用标记，跳过播报
    - 按标点分段
    - TTS 生成音频文件
    - 每段 yield: {"text": segment, "lang": lang, "audio_path": path, "index": idx}
    """
    response_parts: List[str] = []
    processed_chars = 0
    text_index = 0
    tool_call_flag = False

    async for delta in stream_llm(llm, messages, system_prompt):
        if not delta:
            continue
        # 简单检测是否工具调用
        if delta.startswith(tool_call_prefix):
            tool_call_flag = True
        if tool_call_flag:
            continue

        response_parts.append(delta)
        full_text = "".join(response_parts)
        current_text = full_text[processed_chars:]
        detected_lang = detect_language(current_text)
        segment, chars_cnt = split_at_last_punct(current_text, detected_lang)
        if chars_cnt > 0:
            text_index += 1
            processed_chars += chars_cnt
            audio_path = await speak_edge_tts(segment, tts_cfg)
            if enable_ws_push:
                await broadcast_tts_sequence(segment, audio_path, ws_version=ws_version, with_text=True)
            yield {
                "text": segment,
                "lang": detected_lang,
                "audio_path": audio_path,
                "index": text_index,
            }

    # 收尾剩余文本
    full_response = "".join(response_parts)
    if not tool_call_flag and len(full_response) > processed_chars:
        remaining = full_response[processed_chars:].strip()
        if remaining:
            detected_lang = detect_language(remaining)
            text_index += 1
            audio_path = await speak_edge_tts(remaining, tts_cfg)
            if enable_ws_push:
                await broadcast_tts_sequence(remaining, audio_path, ws_version=ws_version, with_text=True)
            yield {
                "text": remaining,
                "lang": detected_lang,
                "audio_path": audio_path,
                "index": text_index,
            }

