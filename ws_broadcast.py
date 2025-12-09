"""
封装 WS 推送：
- broadcast_tts_sequence: 发送 TTS start/sentence_start/stop + 二进制音频
- Opus 打包：提供 BinaryProtocol2/3，以及直发纯音频
"""
import asyncio
import logging
import math
import struct
import subprocess
import tempfile
from pathlib import Path
from typing import Literal, Optional

import opuslib

from api_server import manager

logger = logging.getLogger(__name__)

TARGET_SR = 24000
CHANNELS = 1
FRAME_MS = 60
BYTES_PER_SAMPLE = 2  # int16 LE


def decode_to_pcm(path: str) -> bytes:
    """用 ffmpeg 转 24k/1ch/16bit LE PCM"""
    cmd = [
        "ffmpeg",
        "-i",
        path,
        "-ac",
        str(CHANNELS),
        "-ar",
        str(TARGET_SR),
        "-f",
        "s16le",
        "-acodec",
        "pcm_s16le",
        "-",
    ]
    return subprocess.check_output(cmd, stderr=subprocess.DEVNULL)


def pcm_to_opus_packets(pcm_bytes: bytes) -> list[bytes]:
    """按照 60ms/VoIP 编码为 Opus 帧列表"""
    samples_per_frame = TARGET_SR * FRAME_MS // 1000
    bytes_per_frame = samples_per_frame * BYTES_PER_SAMPLE * CHANNELS
    if len(pcm_bytes) % bytes_per_frame != 0:
        pad = bytes_per_frame - (len(pcm_bytes) % bytes_per_frame)
        pcm_bytes += b"\x00" * pad

    enc = opuslib.Encoder(TARGET_SR, CHANNELS, opuslib.APPLICATION_VOIP)
    packets: list[bytes] = []
    for i in range(0, len(pcm_bytes), bytes_per_frame):
        frame = pcm_bytes[i : i + bytes_per_frame]
        pkt = enc.encode(frame, samples_per_frame)
        packets.append(pkt)
    return packets


def audio_file_to_opus(path: str) -> tuple[list[bytes], float]:
    """返回 Opus 帧列表和时长（秒）"""
    pcm = decode_to_pcm(path)
    pkts = pcm_to_opus_packets(pcm)
    duration_sec = len(pkts) * FRAME_MS / 1000
    return pkts, duration_sec


def wrap_binary(data: bytes, version: int) -> bytes:
    """
    根据协议版本封装音频二进制。
    version:
      1 -> 直接返回 opus 数据
      2 -> BinaryProtocol2
      3 -> BinaryProtocol3
    """
    if version == 1:
        return data
    timestamp_ms = int(asyncio.get_event_loop().time() * 1000) & 0xFFFFFFFF
    if version == 2:
        header = struct.pack(">HHI I I", 2, 0, 0, timestamp_ms, len(data))
        return header + data
    if version == 3:
        header = struct.pack(">BBH", 0, 0, len(data))
        return header + data
    # 默认直接返回
    return data


async def broadcast_tts_sequence(
    text: str,
    audio_path: str,
    ws_version: int = 2,
    with_text: bool = True,
):
    """
    发送一次 TTS 播报序列（按 Go 端对齐的 24k/1ch/60ms/VoIP Opus 帧）：
    - {"type": "tts", "state": "start"}
    - [binary audio]（可按版本封装：1纯帧拼接，2/3带包头）
    - {"type": "tts", "state": "sentence_start", "text": "..."} (可选)
    - {"type": "tts", "state": "stop"}
    """
    try:
        await manager.broadcast_json({"type": "tts", "state": "start"})

        # 先发送文本（sentence_start），便于前端先展示
        if with_text and text:
            await manager.broadcast_json(
                {"type": "tts", "state": "sentence_start", "text": text}
            )

        # 再发送音频（逐帧发送，避免收端将多帧拼包解码失败）
        try:
            pkts, duration = audio_file_to_opus(audio_path)
            for idx, pkt in enumerate(pkts, 1):
                payload = wrap_binary(pkt, ws_version)
                await manager.broadcast_bytes(payload)
                # 按 60ms 节奏发送，避免客户端解码和播放超前
                await asyncio.sleep(FRAME_MS / 1000)
        except Exception as e:
            logger.error(f"TTS audio push failed: {e}")

        # 结束前稍作延迟，确保客户端收到音频帧
        await asyncio.sleep(0.2)
        await manager.broadcast_json({"type": "tts", "state": "stop"})
    except Exception as e:
        logger.error(f"TTS broadcast sequence error: {e}")

