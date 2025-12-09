import json
import logging
import os
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, List, Optional

from fastapi import FastAPI, WebSocket, WebSocketDisconnect
from pydantic import BaseModel


# 请求模型
class ChipInfo(BaseModel):
    model: int
    cores: int
    revision: int
    features: int


class ApplicationInfo(BaseModel):
    name: str
    version: str
    compile_time: str
    idf_version: str
    elf_sha256: str


class Partition(BaseModel):
    label: str
    type: int
    subtype: int
    address: int
    size: int


class OTAInfo(BaseModel):
    label: Optional[str] = None


class DisplayInfo(BaseModel):
    monochrome: Optional[bool] = None
    width: Optional[int] = None
    height: Optional[int] = None


class OTARequest(BaseModel):
    version: int
    language: str
    flash_size: int
    minimum_free_heap_size: int
    mac_address: str
    uuid: str
    chip_model_name: str
    chip_info: ChipInfo
    application: ApplicationInfo
    partition_table: List[Partition]
    ota: Optional[OTAInfo] = None
    display: Optional[DisplayInfo] = None
    board: Optional[dict[str, Any]] = None


# 响应模型
class WebSocketInfo(BaseModel):
    url: str
    token: str
    version: int


class ServerTime(BaseModel):
    timestamp: float  # 毫秒
    timezone_offset: int  # 分钟


class FirmwareInfo(BaseModel):
    version: str
    url: str
    force: int


class ActivationInfo(BaseModel):
    message: str
    code: str
    challenge: str
    timeout_ms: int


class MQTTInfo(BaseModel):
    endpoint: str


class OTAResponse(BaseModel):
    websocket: WebSocketInfo
    server_time: Optional[ServerTime] = None
    firmware: Optional[FirmwareInfo] = None
    activation: Optional[ActivationInfo] = None
    mqtt: Optional[MQTTInfo] = None


app = FastAPI(title="OTA API")
logger = logging.getLogger(__name__)


class ConnectionManager:
    """管理 WebSocket 连接，支持广播"""

    def __init__(self):
        self.active: List[WebSocket] = []

    async def connect(self, websocket: WebSocket):
        await websocket.accept()
        self.active.append(websocket)

    def disconnect(self, websocket: WebSocket):
        if websocket in self.active:
            self.active.remove(websocket)

    async def broadcast_json(self, data: Dict[str, Any]):
        for ws in list(self.active):
            try:
                await ws.send_json(data)
            except Exception:
                self.disconnect(ws)

    async def broadcast_bytes(self, data: bytes):
        for ws in list(self.active):
            try:
                await ws.send_bytes(data)
            except Exception:
                self.disconnect(ws)


manager = ConnectionManager()


def load_config(config_path: str = "config.json") -> Dict[str, Any]:
    path = Path(config_path)
    if not path.exists():
        logger.warning("config.json not found, using defaults for websocket")
        return {}
    try:
        with path.open("r", encoding="utf-8") as f:
            return json.load(f)
    except Exception as e:
        logger.warning(f"failed to load config.json, using defaults: {e}")
        return {}


CONFIG = load_config()


@app.api_route("/api/ota", methods=["GET", "POST"], response_model=OTAResponse)
@app.api_route("/api/ota/", methods=["GET", "POST"], response_model=OTAResponse)
async def ota_handler(_: dict = None) -> OTAResponse:
    """OTA 信息获取接口（兼容 GET/POST、带/不带尾斜杠），忽略请求体，直接返回配置"""
    # 计算当前时间与时区偏移
    now = time.time()
    tz_offset_minutes = int(datetime.now(timezone.utc).astimezone().utcoffset().total_seconds() // 60)

    websocket_cfg = CONFIG.get("websocket", {}) if isinstance(CONFIG, dict) else {}
    ws_url = websocket_cfg.get("url", "wss://example.com/ws")
    ws_token = websocket_cfg.get("token", "your-token-here")
    ws_version = websocket_cfg.get("version", 2)

    return OTAResponse(
        websocket=WebSocketInfo(
            url=ws_url,
            token=ws_token,
            version=ws_version,
        ),
        server_time=ServerTime(
            timestamp=now * 1000,
            timezone_offset=tz_offset_minutes,
        ),
        firmware=None,
        activation=None,
        mqtt=None,
    )


if __name__ == "__main__":
    import uvicorn

    port = int(os.getenv("PORT", "8000"))
    uvicorn.run("api_server:app", host="0.0.0.0", port=port, reload=False)


@app.websocket("/ws")
async def websocket_endpoint(websocket: WebSocket):
    """
    WS 端点：仅保持连接用于下行推送。
    不回显、不解析上行，避免干扰设备端。
    """
    await manager.connect(websocket)
    try:
        while True:
            message = await websocket.receive()
            if message.get("type") == "websocket.disconnect":
                break
            # 忽略上行内容，保持长连
    except WebSocketDisconnect:
        pass
    finally:
        manager.disconnect(websocket)

