"""
TikTok直播弹幕自动回复系统
每秒处理一条弹幕，通过LLM生成回复
"""
import json
import os
import asyncio
import logging
from logging.handlers import RotatingFileHandler
import threading
from datetime import datetime
from time import monotonic
from typing import AsyncGenerator, Optional, Tuple

from TikTokLive import TikTokLiveClient
from TikTokLive.events import CommentEvent, ConnectEvent, DisconnectEvent, JoinEvent, GiftEvent
from llm_tts_pipeline import llm_to_tts_segments
import uvicorn
from api_server import app as fastapi_app

# 配置日志（分片滚动）
LOG_FORMAT = '%(asctime)s - %(name)s - %(levelname)s - %(message)s'
formatter = logging.Formatter(LOG_FORMAT)

file_handler = RotatingFileHandler(
    'tiktok_live.log',
    maxBytes=5 * 1024 * 1024,  # 5MB
    backupCount=5,
    encoding='utf-8'
)
file_handler.setFormatter(formatter)

stream_handler = logging.StreamHandler()
stream_handler.setFormatter(formatter)

root_logger = logging.getLogger()
root_logger.setLevel(logging.INFO)
root_logger.handlers.clear()
root_logger.addHandler(file_handler)
root_logger.addHandler(stream_handler)
logger = logging.getLogger(__name__)


class LLMClient:
    """LLM客户端封装类"""
    
    def __init__(self, config: dict):
        self.provider = config.get("provider", "deepseek")
        
        # 根据提供商设置默认值
        if self.provider == "deepseek":
            self.api_key = os.getenv("DEEP_SEEK_KEY")
            if not self.api_key:
                raise ValueError("未找到环境变量 DEEP_SEEK_KEY，请设置该环境变量")
            self.api_base = config.get("api_base", "https://api.deepseek.com")
            self.model = config.get("model", "deepseek-chat")
        elif self.provider == "openai":
            self.api_key = config.get("api_key") or os.getenv("OPENAI_API_KEY")
            if not self.api_key:
                raise ValueError("未找到API密钥，请在配置文件中设置 api_key 或设置环境变量 OPENAI_API_KEY")
            self.api_base = config.get("api_base", "https://api.openai.com/v1")
            self.model = config.get("model", "gpt-3.5-turbo")
        else:
            raise ValueError(f"不支持的LLM提供商: {self.provider}")
        
        self.temperature = config.get("temperature", 0.7)
        self.max_tokens = config.get("max_tokens", 150)
        
        self._init_client()
    
    def _init_client(self):
        """初始化LLM客户端"""
        try:
            import openai
            self.client = openai.OpenAI(
                api_key=self.api_key,
                base_url=self.api_base
            )
        except ImportError:
            raise ImportError("请安装openai库: pip install openai")
    
    async def stream_reply(self, messages: list, system_prompt: str) -> AsyncGenerator[str, None]:
        """
        返回流式 delta 文本
        """
        loop = asyncio.get_running_loop()
        queue: asyncio.Queue = asyncio.Queue()

        def producer():
            try:
                stream = self.client.chat.completions.create(
                    model=self.model,
                    messages=messages,
                    temperature=self.temperature,
                    max_tokens=self.max_tokens,
                    stream=True
                )
                for chunk in stream:
                    delta = chunk.choices[0].delta.content or ""
                    if delta:
                        asyncio.run_coroutine_threadsafe(queue.put(delta), loop)
            except Exception as e:
                asyncio.run_coroutine_threadsafe(queue.put(f"<error>{e}"), loop)
            finally:
                asyncio.run_coroutine_threadsafe(queue.put(None), loop)

        import threading

        threading.Thread(target=producer, daemon=True).start()

        while True:
            item = await queue.get()
            if item is None:
                break
            yield item

    async def generate_reply(self, comment: dict, system_prompt: str, user_prompt_template: str) -> Optional[str]:
        """生成回复（流式获取）

        comment: {"text": 弹幕内容, "user": 用户名}
        """
        try:
            user_prompt = user_prompt_template.format(
                comment=comment.get("text", ""),
                user=comment.get("user", "")
            )

            # 使用asyncio.to_thread包装同步调用，避免阻塞事件循环
            def _call_api_stream():
                return self.client.chat.completions.create(
                    model=self.model,
                    messages=[
                        {"role": "system", "content": system_prompt},
                        {"role": "user", "content": user_prompt}
                    ],
                    temperature=self.temperature,
                    max_tokens=self.max_tokens,
                    stream=True
                )

            stream = await asyncio.to_thread(_call_api_stream)

            parts = []
            for chunk in stream:
                delta = chunk.choices[0].delta.content or ""
                if delta:
                    parts.append(delta)
            return "".join(parts).strip() if parts else None
        except Exception as e:
            logger.error(f"生成回复时出错: {e}")
            return None


class CommentProcessor:
    """弹幕处理器"""
    
    def __init__(self, config: dict, llm_client: LLMClient, ws_version: int):
        self.comment_queue = asyncio.Queue()
        settings = config.get("settings", {})
        prompt_cfg = config.get("prompt", {})

        self.interval = settings.get("comment_interval_seconds", 1)
        self.enable_reply = settings.get("enable_reply", False)
        self.dedupe_window = settings.get("dedupe_seconds", 30)
        self.idle_shout_seconds = settings.get("idle_shout_seconds", 60)
        self.join_shout_cooldown = settings.get("join_shout_cooldown_seconds", 30)
        self.llm_client = llm_client
        self.system_prompt = prompt_cfg.get("system_prompt", "")
        self.user_prompt_template = prompt_cfg.get("user_prompt_template", "观众[{user}]评论：{comment}")
        self.shout_prompt = prompt_cfg.get("shout_prompt", "直播间有点冷清，请主动吆喝并邀请观众互动，语气友好。")
        self.join_prompt = prompt_cfg.get("join_prompt", "有新观众 {user} 进来了，请友好欢迎并邀请他留下来互动。")
        self.gift_prompt = prompt_cfg.get("gift_prompt", "观众 {user} 刚刚送出了 {gift}，请友好表达感谢。")
        self.is_processing = False
        self.recent_messages: dict[Tuple[str, str], float] = {}
        self.last_activity = monotonic()
        self.last_join_shout = 0.0
        self.tts_cfg = config.get("tts", {})
        self.ws_version = ws_version
        self.is_speaking = False
    
    async def add_comment(self, comment_event: CommentEvent):
        """添加评论到队列"""
        if self.is_speaking:
            logger.info("正在播报，丢弃弹幕")
            return
        user = self._extract_user_name(comment_event)
        text = comment_event.comment
        key = (user, text)
        now = monotonic()

        # 去重：在窗口期内重复内容丢弃
        if self.dedupe_window > 0:
            # 清理过期记录
            expired = [k for k, ts in self.recent_messages.items() if now - ts > self.dedupe_window]
            for k in expired:
                self.recent_messages.pop(k, None)
            if key in self.recent_messages:
                logger.info(f"跳过重复弹幕 [{user}]: {text}")
                return
            self.recent_messages[key] = now

        self.last_activity = now
        await self.comment_queue.put(comment_event)
        logger.info(f"收到弹幕 [{user}]: {text}")
    
    async def process_comments(self):
        """处理评论队列"""
        self.is_processing = True
        logger.info("开始处理弹幕队列...")
        
        while self.is_processing:
            try:
                # 如果长时间未收到弹幕，主动吆喝
                if self.idle_shout_seconds > 0 and monotonic() - self.last_activity > self.idle_shout_seconds and self.comment_queue.empty():
                    await self._shout()
                    self.last_activity = monotonic()

                # 从队列中获取评论，设置超时避免阻塞
                try:
                    comment_event = await asyncio.wait_for(
                        self.comment_queue.get(), 
                        timeout=self.interval
                    )
                except asyncio.TimeoutError:
                    continue
                
                # 处理评论
                comment_text = comment_event.comment
                user_name = self._extract_user_name(comment_event)
                
                logger.info(f"正在处理弹幕: [{user_name}] {comment_text}")
                self.is_speaking = True
                
                # 构造 LLM messages（system + user）
                messages = [
                    {"role": "system", "content": self.system_prompt},
                    {"role": "user", "content": self.user_prompt_template.format(comment=comment_text, user=user_name)},
                ]

                # LLM → 分段 → TTS → WS 推送（串行，播完再处理下一条）
                has_segment = False
                async for seg in llm_to_tts_segments(
                    self.llm_client,
                    messages,
                    self.system_prompt,
                    self.tts_cfg,
                    ws_version=self.ws_version,
                    enable_ws_push=True,
                ):
                    has_segment = True
                    logger.info(f"TTS分段[{seg['index']}] lang={seg['lang']} text={seg['text']}")
                    print(f"\n[{datetime.now().strftime('%H:%M:%S')}] 弹幕: [{user_name}] {comment_text}")
                    print(f"[{datetime.now().strftime('%H:%M:%S')}] 回复分段[{seg['index']}]: {seg['text']}\n")

                if not has_segment:
                    logger.warning("未能生成可播报分段")
                # 播报结束，清空队列，避免播报期间积压的弹幕
                self._flush_queue()
                self.is_speaking = False
                
                # 等待指定间隔
                await asyncio.sleep(self.interval)
                
            except Exception as e:
                logger.error(f"处理评论时出错: {e}")
                await asyncio.sleep(self.interval)

    async def handle_join(self, join_event: JoinEvent):
        """有观众进入且当前未播报时，主动欢迎"""
        now = monotonic()
        if self.is_speaking:
            return
        if now - self.last_join_shout < self.join_shout_cooldown:
            return

        user_name = self._extract_user_name(join_event)

        self.last_activity = now
        self.last_join_shout = now
        self.is_speaking = True

        messages = [
            {"role": "system", "content": self.system_prompt},
            {"role": "user", "content": self.join_prompt.format(user=user_name)},
        ]

        try:
            has_segment = False
            async for seg in llm_to_tts_segments(
                self.llm_client,
                messages,
                self.system_prompt,
                self.tts_cfg,
                ws_version=self.ws_version,
                enable_ws_push=True,
            ):
                has_segment = True
                logger.info(f"欢迎分段[{seg['index']}] lang={seg['lang']} text={seg['text']}")

            if not has_segment:
                logger.warning("欢迎语未生成可播报分段")
        except Exception as e:
            logger.error(f"欢迎观众时出错: {e}")
        finally:
            self.is_speaking = False

    async def handle_gift(self, gift_event: GiftEvent):
        """收到礼物时感谢"""
        if self.is_speaking:
            return

        user_name = self._extract_user_name(gift_event)

        # 提取礼物名
        gift_name = "gift"
        try:
            gift_obj = getattr(gift_event, "gift", None)
            if gift_obj:
                gift_name = (
                    getattr(gift_obj, "name", None)
                    or getattr(getattr(gift_obj, "info", None), "name", None)
                    or getattr(gift_obj, "gift_name", None)
                    or gift_name
                )
        except Exception:
            gift_name = "gift"

        self.is_speaking = True
        self.last_activity = monotonic()

        messages = [
            {"role": "system", "content": self.system_prompt},
            {"role": "user", "content": self.gift_prompt.format(user=user_name, gift=gift_name)},
        ]

        try:
            has_segment = False
            async for seg in llm_to_tts_segments(
                self.llm_client,
                messages,
                self.system_prompt,
                self.tts_cfg,
                ws_version=self.ws_version,
                enable_ws_push=True,
            ):
                has_segment = True
            if not has_segment:
                logger.warning("礼物感谢未生成可播报分段")
        except Exception as e:
            logger.error(f"感谢礼物时出错: {e}")
        finally:
            self.is_speaking = False
    
    def stop(self):
        """停止处理"""
        self.is_processing = False

    async def _shout(self):
        """长时间无弹幕时主动吆喝"""
        if self.is_speaking:
            return

        logger.info("检测到长时间无弹幕，准备吆喝")
        self.is_speaking = True
        try:
            messages = [
                {"role": "system", "content": self.system_prompt},
                {"role": "user", "content": self.shout_prompt},
            ]
            has_segment = False
            async for seg in llm_to_tts_segments(
                self.llm_client,
                messages,
                self.system_prompt,
                self.tts_cfg,
                ws_version=self.ws_version,
                enable_ws_push=True,
            ):
                has_segment = True
                logger.info(f"吆喝分段[{seg['index']}] lang={seg['lang']} text={seg['text']}")
                print(f"[{datetime.now().strftime('%H:%M:%S')}] 吆喝: {seg['text']}\n")

            if not has_segment:
                logger.warning("吆喝未生成可播报分段")
        except Exception as e:
            logger.error(f"吆喝时出错: {e}")
        finally:
            self.is_speaking = False

    def _flush_queue(self):
        """清空队列中积压的弹幕"""
        try:
            while True:
                self.comment_queue.get_nowait()
        except Exception:
            pass

    def _extract_user_name(self, event_obj):
        """从事件中提取用户名，兼容多种字段，避免 ExtendedUser 触发；失败时用通用称呼"""
        user_name = "teman"  # 回退称呼，避免出现 unknown_user
        try:
            user_info = getattr(event_obj, "user_info", None)
            if user_info:
                for key in ["nickname", "nick_name", "nickName", "unique_id", "user_id", "id", "uid"]:
                    if isinstance(user_info, dict):
                        candidate = user_info.get(key)
                    else:
                        candidate = getattr(user_info, key, None)
                    if candidate:
                        user_name = candidate
                        break
            else:
                user_name = (
                    getattr(event_obj, "user_id", None)
                    or getattr(event_obj, "nickname", None)
                    or user_name
                )
        except Exception:
            user_name = "teman"
        return user_name


class TikTokLiveBot:
    """TikTok直播机器人主类"""
    
    def __init__(self, config_path: str = "config.json"):
        # 加载配置
        with open(config_path, 'r', encoding='utf-8') as f:
            self.config = json.load(f)
        
        # 初始化LLM客户端
        self.llm_client = LLMClient(self.config["llm"])
        
        ws_cfg = self.config.get("websocket", {})
        self.ws_version = ws_cfg.get("version", 2)
        self.ws_url = ws_cfg.get("url", "")

        # 初始化弹幕处理器
        self.processor = CommentProcessor(self.config, self.llm_client, self.ws_version)
        
        # 初始化TikTok客户端
        tiktok_config = self.config["tiktok"]
        self.client = TikTokLiveClient(unique_id=tiktok_config["unique_id"])
        
        # 注册事件处理器
        self._register_handlers()
    
    def _register_handlers(self):
        """注册事件处理器"""
        @self.client.on(CommentEvent)
        async def on_comment(event: CommentEvent):
            await self.processor.add_comment(event)
        
        @self.client.on(ConnectEvent)
        async def on_connect(event):
            logger.info("已连接到TikTok直播间")
        
        @self.client.on(DisconnectEvent)
        async def on_disconnect(event):
            logger.warning("与TikTok直播间断开连接")

        @self.client.on(JoinEvent)
        async def on_join(event: JoinEvent):
            await self.processor.handle_join(event)

        @self.client.on(GiftEvent)
        async def on_gift(event: GiftEvent):
            await self.processor.handle_gift(event)
    
    async def start(self):
        """启动机器人"""
        try:
            # 启动评论处理任务
            processing_task = asyncio.create_task(self.processor.process_comments())
            
            # 连接到直播间
            await self.client.start()
            
            # 等待处理任务
            await processing_task
            
        except KeyboardInterrupt:
            logger.info("收到停止信号，正在关闭...")
            self.processor.stop()
        except Exception as e:
            logger.exception(f"运行时出错: {e}")
            self.processor.stop()
            raise


async def main():
    """主函数"""
    try:
        # 启动内嵌 API/WS（与主流程同进程，避免跨进程 manager 不共享）
        port = int(os.getenv("PORT", "8000"))
        api_config = uvicorn.Config(fastapi_app, host="0.0.0.0", port=port, log_level="info")
        api_server = uvicorn.Server(api_config)
        threading.Thread(target=api_server.run, daemon=True).start()

        bot = TikTokLiveBot("config.json")
        await bot.start()
    except FileNotFoundError:
        logger.error("配置文件 config.json 不存在，请先创建配置文件")
    except Exception as e:
        logger.exception(f"启动失败: {e}")


if __name__ == "__main__":
    asyncio.run(main())

