from __future__ import annotations

import asyncio
import json
import math
import os
import statistics
import time
from collections import deque
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any
from urllib.parse import quote

import aiohttp
from zoneinfo import ZoneInfo


APP_NAME = "Ahmed Bollinger Futures LIVE v2.0"
INTERVALS = ("15m", "1h", "4h", "1d", "1w")
BB_LENGTH = 20
BB_MULT = 2.0

REST_BASE = os.getenv("BINANCE_FUTURES_REST", "https://fapi.binance.com").rstrip("/")
WS_BASE = os.getenv(
    "BINANCE_FUTURES_WS",
    "wss://fstream.binance.com/market/stream",
).rstrip("/")

TELEGRAM_BOT_TOKEN = os.getenv("TELEGRAM_BOT_TOKEN", "").strip()
TELEGRAM_CHAT_ID = os.getenv("TELEGRAM_CHAT_ID", "").strip()

BOOTSTRAP_CONCURRENCY = int(os.getenv("BOOTSTRAP_CONCURRENCY", "20"))
BOOTSTRAP_RPS = float(os.getenv("BOOTSTRAP_RPS", "12"))
WS_STREAMS_PER_CONNECTION = int(os.getenv("WS_STREAMS_PER_CONNECTION", "200"))
TELEGRAM_MIN_INTERVAL = float(os.getenv("TELEGRAM_MIN_INTERVAL", "1.10"))
HEARTBEAT_SECONDS = int(os.getenv("HEARTBEAT_SECONDS", "300"))

RIYADH = ZoneInfo("Asia/Riyadh")


def require_env() -> None:
    if not TELEGRAM_BOT_TOKEN:
        raise RuntimeError("TELEGRAM_BOT_TOKEN غير موجود في Variables")
    if not TELEGRAM_CHAT_ID:
        raise RuntimeError("TELEGRAM_CHAT_ID غير موجود في Variables")


def fmt_price(value: float) -> str:
    if value >= 1000:
        return f"{value:,.2f}"
    if value >= 1:
        return f"{value:.6f}".rstrip("0").rstrip(".")
    return f"{value:.10f}".rstrip("0").rstrip(".")


def riyadh_time(ms: int | None = None) -> str:
    if ms is None:
        dt = datetime.now(timezone.utc)
    else:
        dt = datetime.fromtimestamp(ms / 1000, tz=timezone.utc)
    return dt.astimezone(RIYADH).strftime("%d-%m-%Y %H:%M:%S")


def bollinger(closes: list[float]) -> tuple[float, float, float]:
    if len(closes) != BB_LENGTH:
        raise ValueError(f"يلزم {BB_LENGTH} إغلاقًا، الموجود {len(closes)}")
    basis = statistics.fmean(closes)
    dev = statistics.pstdev(closes)
    return basis, basis + BB_MULT * dev, basis - BB_MULT * dev


@dataclass
class CandleState:
    closed: deque[float] = field(default_factory=lambda: deque(maxlen=BB_LENGTH - 1))
    open_time: int = 0
    close: float = 0.0
    high: float = 0.0
    low: float = 0.0
    upper_sent: bool = False
    lower_sent: bool = False

    def ready(self) -> bool:
        return len(self.closed) == BB_LENGTH - 1 and self.close > 0

    def bands(self) -> tuple[float, float, float]:
        return bollinger([*self.closed, self.close])

    def seed(
        self,
        closed_closes: list[float],
        open_time: int,
        close: float,
        high: float,
        low: float,
    ) -> None:
        self.closed.clear()
        self.closed.extend(closed_closes[-(BB_LENGTH - 1):])
        self.open_time = open_time
        self.close = close
        self.high = high
        self.low = low

        # لا نرسل لمسًا قديمًا حدث قبل تشغيل البوت.
        if self.ready():
            _, upper, lower = self.bands()
            self.upper_sent = self.high >= upper
            self.lower_sent = self.low <= lower

    def update(
        self,
        open_time: int,
        close: float,
        high: float,
        low: float,
    ) -> tuple[bool, bool, float, float]:
        if self.open_time and open_time != self.open_time:
            # بدأت شمعة جديدة: نحفظ إغلاق الشمعة السابقة ونسمح بتنبيه جديد.
            self.closed.append(self.close)
            self.open_time = open_time
            self.upper_sent = False
            self.lower_sent = False
        elif not self.open_time:
            self.open_time = open_time

        self.close = close
        self.high = high
        self.low = low

        if not self.ready():
            return False, False, math.nan, math.nan

        _, upper, lower = self.bands()
        upper_touch = self.high >= upper and not self.upper_sent
        lower_touch = self.low <= lower and not self.lower_sent

        if upper_touch:
            self.upper_sent = True
        if lower_touch:
            self.lower_sent = True

        return upper_touch, lower_touch, upper, lower


class RateLimiter:
    def __init__(self, rate_per_second: float):
        self.interval = 1.0 / max(rate_per_second, 0.1)
        self.lock = asyncio.Lock()
        self.last = 0.0

    async def wait(self) -> None:
        async with self.lock:
            now = time.monotonic()
            sleep_for = self.interval - (now - self.last)
            if sleep_for > 0:
                await asyncio.sleep(sleep_for)
            self.last = time.monotonic()


class TelegramSender:
    def __init__(self, session: aiohttp.ClientSession):
        self.session = session
        self.queue: asyncio.Queue[str] = asyncio.Queue()
        self.last_send = 0.0
        self.sent = 0

    async def enqueue(self, text: str) -> None:
        await self.queue.put(text)

    async def run(self) -> None:
        while True:
            text = await self.queue.get()
            try:
                await self._send_with_retry(text)
            finally:
                self.queue.task_done()

    async def _send_with_retry(self, text: str) -> None:
        url = f"https://api.telegram.org/bot{TELEGRAM_BOT_TOKEN}/sendMessage"
        payload = {
            "chat_id": TELEGRAM_CHAT_ID,
            "text": text,
            "parse_mode": "HTML",
            "disable_web_page_preview": True,
        }

        attempt = 0
        while True:
            attempt += 1
            gap = TELEGRAM_MIN_INTERVAL - (time.monotonic() - self.last_send)
            if gap > 0:
                await asyncio.sleep(gap)

            try:
                async with self.session.post(url, json=payload, timeout=25) as resp:
                    data = await resp.json(content_type=None)
                    self.last_send = time.monotonic()

                    if resp.status == 200 and data.get("ok") is True:
                        self.sent += 1
                        message_id = data.get("result", {}).get("message_id")
                        print(f"[Telegram] delivered message_id={message_id} queue={self.queue.qsize()}", flush=True)
                        return

                    retry_after = int(
                        data.get("parameters", {}).get("retry_after", 0) or 0
                    )
                    if resp.status == 429 or retry_after:
                        wait_for = max(retry_after, 2)
                        print(f"[Telegram 429] retry after {wait_for}s", flush=True)
                        await asyncio.sleep(wait_for + 1)
                        continue

                    print(
                        f"[Telegram error] status={resp.status} body={data} attempt={attempt}",
                        flush=True,
                    )
            except (aiohttp.ClientError, asyncio.TimeoutError) as exc:
                print(f"[Telegram network] {exc!r} attempt={attempt}", flush=True)

            await asyncio.sleep(min(2 ** min(attempt, 6), 60))


class BollingerBot:
    def __init__(self, session: aiohttp.ClientSession):
        self.session = session
        self.telegram = TelegramSender(session)
        self.states: dict[tuple[str, str], CandleState] = {}
        self.symbols: list[str] = []
        self.rest_limiter = RateLimiter(BOOTSTRAP_RPS)
        self.bootstrap_sem = asyncio.Semaphore(BOOTSTRAP_CONCURRENCY)
        self.ws_messages = 0
        self.alerts_detected = 0
        self.started_at = time.monotonic()

    async def rest_json(
        self,
        path: str,
        params: dict[str, Any] | None = None,
        attempts: int = 8,
    ) -> Any:
        url = f"{REST_BASE}{path}"
        for attempt in range(1, attempts + 1):
            await self.rest_limiter.wait()
            try:
                async with self.session.get(url, params=params, timeout=30) as resp:
                    body = await resp.text()
                    if resp.status == 200:
                        return json.loads(body)

                    if resp.status in (418, 429):
                        retry_after = int(resp.headers.get("Retry-After", "0") or 0)
                        wait_for = max(retry_after, min(5 * attempt, 60))
                        print(
                            f"[REST {resp.status}] {path} wait={wait_for}s",
                            flush=True,
                        )
                        await asyncio.sleep(wait_for)
                        continue

                    if resp.status == 451:
                        raise RuntimeError(
                            "Binance Futures أعاد HTTP 451. غيّر منطقة Railway إلى Singapore/Europe؛ "
                            "هذا البوت لا ينتقل إلى Spot."
                        )

                    print(
                        f"[REST error] status={resp.status} path={path} body={body[:200]}",
                        flush=True,
                    )
            except (aiohttp.ClientError, asyncio.TimeoutError) as exc:
                print(f"[REST network] {path} {exc!r} attempt={attempt}", flush=True)

            await asyncio.sleep(min(2 ** attempt, 30))

        raise RuntimeError(f"فشل طلب Binance Futures: {path}")

    async def load_symbols(self) -> list[str]:
        info = await self.rest_json("/fapi/v1/exchangeInfo")
        symbols = []
        for item in info.get("symbols", []):
            if (
                item.get("status") == "TRADING"
                and item.get("contractType") == "PERPETUAL"
                and item.get("quoteAsset") == "USDT"
                and item.get("symbol", "").endswith("USDT")
            ):
                symbols.append(item["symbol"])
        symbols.sort()
        if not symbols:
            raise RuntimeError("لم يتم العثور على عقود USDT Futures نشطة")
        return symbols

    async def bootstrap_one(self, symbol: str, interval: str) -> None:
        async with self.bootstrap_sem:
            rows = await self.rest_json(
                "/fapi/v1/klines",
                {"symbol": symbol, "interval": interval, "limit": BB_LENGTH + 1},
            )

        if not isinstance(rows, list) or len(rows) < BB_LENGTH:
            raise RuntimeError(f"بيانات غير كافية: {symbol} {interval}")

        current = rows[-1]
        previous = rows[:-1]
        closed_closes = [float(row[4]) for row in previous[-(BB_LENGTH - 1):]]

        state = CandleState()
        state.seed(
            closed_closes=closed_closes,
            open_time=int(current[0]),
            close=float(current[4]),
            high=float(current[2]),
            low=float(current[3]),
        )
        self.states[(symbol, interval)] = state

    async def bootstrap_all(self) -> None:
        total = len(self.symbols) * len(INTERVALS)
        completed = 0
        failures: list[str] = []

        async def wrapped(symbol: str, interval: str) -> None:
            nonlocal completed
            try:
                await self.bootstrap_one(symbol, interval)
            except Exception as exc:
                failures.append(f"{symbol}:{interval}:{exc}")
                print(f"[Bootstrap failed] {symbol} {interval}: {exc}", flush=True)
            finally:
                completed += 1
                if completed % 100 == 0 or completed == total:
                    print(f"[Bootstrap] {completed}/{total}", flush=True)

        await asyncio.gather(
            *(wrapped(symbol, interval) for symbol in self.symbols for interval in INTERVALS)
        )

        if len(self.states) < total * 0.90:
            raise RuntimeError(
                f"فشل تحميل عدد كبير من الأسواق: loaded={len(self.states)} total={total}"
            )

        if failures:
            print(f"[Bootstrap] partial failures={len(failures)}", flush=True)

    def message(
        self,
        symbol: str,
        interval: str,
        side: str,
        price: float,
        event_ms: int,
    ) -> str:
        tag = f"#{symbol}.P"
        encoded = quote(symbol)
        binance = f"https://www.binance.com/en/futures/{encoded}"
        tradingview = f"https://www.tradingview.com/chart/?symbol=BINANCE%3A{encoded}.P"

        if side == "upper":
            title = "🔔 Bollinger Upper Touch 🔴"
        else:
            title = "🔔 Bollinger Lower Touch 🟢"

        return (
            f"{title}\n\n"
            f"💰 <b>{tag}</b>\n"
            f"⏰ الفريم: <b>{interval}</b>\n\n"
            f"💵 السعر: <b>{fmt_price(price)}</b>\n"
            f"⚡ <b>LIVE — أثناء تكوّن الشمعة</b>\n\n"
            f"🕒 {riyadh_time(event_ms)} (السعودية)\n\n"
            f'🔗 <a href="{binance}">Binance Futures</a> | '
            f'<a href="{tradingview}">TradingView</a>'
        )

    async def process_kline(self, payload: dict[str, Any]) -> None:
        data = payload.get("data", payload)
        if data.get("e") != "kline":
            return

        symbol = data.get("s")
        kline = data.get("k", {})
        interval = kline.get("i")
        key = (symbol, interval)
        state = self.states.get(key)
        if state is None:
            return

        try:
            open_time = int(kline["t"])
            close = float(kline["c"])
            high = float(kline["h"])
            low = float(kline["l"])
            event_ms = int(data.get("E") or time.time() * 1000)
        except (KeyError, TypeError, ValueError):
            return

        upper_touch, lower_touch, upper, lower = state.update(
            open_time=open_time,
            close=close,
            high=high,
            low=low,
        )

        if upper_touch:
            self.alerts_detected += 1
            print(
                f"[LIVE DETECTED] upper {symbol} {interval} price={close} band={upper}",
                flush=True,
            )
            await self.telegram.enqueue(
                self.message(symbol, interval, "upper", close, event_ms)
            )

        if lower_touch:
            self.alerts_detected += 1
            print(
                f"[LIVE DETECTED] lower {symbol} {interval} price={close} band={lower}",
                flush=True,
            )
            await self.telegram.enqueue(
                self.message(symbol, interval, "lower", close, event_ms)
            )

    async def websocket_worker(self, worker_id: int, streams: list[str]) -> None:
        backoff = 2
        while True:
            try:
                async with self.session.ws_connect(
                    WS_BASE,
                    heartbeat=20,
                    receive_timeout=90,
                    autoclose=True,
                ) as ws:
                    request_id = worker_id + 1
                    await ws.send_json(
                        {
                            "method": "SUBSCRIBE",
                            "params": streams,
                            "id": request_id,
                        }
                    )
                    print(
                        f"[WebSocket {worker_id}] connected streams={len(streams)}",
                        flush=True,
                    )
                    backoff = 2

                    async for msg in ws:
                        if msg.type == aiohttp.WSMsgType.TEXT:
                            try:
                                payload = json.loads(msg.data)
                            except json.JSONDecodeError:
                                continue

                            if payload.get("id") == request_id:
                                if payload.get("result") is None:
                                    print(
                                        f"[WebSocket {worker_id}] subscribed",
                                        flush=True,
                                    )
                                else:
                                    print(
                                        f"[WebSocket {worker_id}] subscribe response={payload}",
                                        flush=True,
                                    )
                                continue

                            self.ws_messages += 1
                            try:
                                await self.process_kline(payload)
                            except Exception as exc:
                                # خطأ سوق واحد لا يوقف اتصال WebSocket.
                                print(
                                    f"[Process error] worker={worker_id} {exc!r}",
                                    flush=True,
                                )

                        elif msg.type in (
                            aiohttp.WSMsgType.CLOSED,
                            aiohttp.WSMsgType.ERROR,
                        ):
                            break

            except Exception as exc:
                print(
                    f"[WebSocket {worker_id}] disconnected {exc!r}; retry={backoff}s",
                    flush=True,
                )

            await asyncio.sleep(backoff)
            backoff = min(backoff * 2, 60)

    async def heartbeat(self) -> None:
        previous = 0
        while True:
            await asyncio.sleep(HEARTBEAT_SECONDS)
            delta = self.ws_messages - previous
            previous = self.ws_messages
            print(
                "[HEARTBEAT] "
                f"ws_total={self.ws_messages} ws_last={delta} "
                f"alerts={self.alerts_detected} sent={self.telegram.sent} "
                f"queue={self.telegram.queue.qsize()} states={len(self.states)}",
                flush=True,
            )

    async def run(self) -> None:
        print(APP_NAME, flush=True)
        print(f"REST={REST_BASE}", flush=True)
        print(f"WS={WS_BASE}", flush=True)
        print(f"Intervals={','.join(INTERVALS)}", flush=True)

        telegram_task = asyncio.create_task(self.telegram.run())
        await self.telegram.enqueue(
            "✅ <b>Ahmed Bollinger Futures LIVE بدأ التشغيل</b>\n\n"
            "الفريمات: 15m, 1h, 4h, 1d, 1w\n"
            "المصدر: Binance USDⓈ-M Futures\n"
            "التنبيه: لحظي أثناء تكوّن الشمعة"
        )
        await self.telegram.queue.join()

        self.symbols = await self.load_symbols()
        print(f"[Symbols] futures perpetual USDT={len(self.symbols)}", flush=True)

        await self.bootstrap_all()

        await self.telegram.enqueue(
            "✅ <b>اكتمل تحميل البيانات وبدأت المراقبة اللحظية</b>\n\n"
            f"العقود: {len(self.symbols)}\n"
            f"الحالات: {len(self.states)}\n"
            "لن تُرسل تنبيهات تاريخية قديمة."
        )

        streams = [
            f"{symbol.lower()}@kline_{interval}"
            for symbol in self.symbols
            for interval in INTERVALS
        ]
        chunks = [
            streams[i : i + WS_STREAMS_PER_CONNECTION]
            for i in range(0, len(streams), WS_STREAMS_PER_CONNECTION)
        ]
        print(f"[WebSocket] connections={len(chunks)} streams={len(streams)}", flush=True)

        tasks = [
            asyncio.create_task(self.websocket_worker(index, chunk))
            for index, chunk in enumerate(chunks, start=1)
        ]
        tasks.append(asyncio.create_task(self.heartbeat()))

        try:
            await asyncio.gather(*tasks)
        finally:
            for task in tasks:
                task.cancel()
            telegram_task.cancel()


async def main() -> None:
    require_env()
    timeout = aiohttp.ClientTimeout(total=None, connect=30, sock_read=120)
    connector = aiohttp.TCPConnector(
        limit=100,
        ttl_dns_cache=300,
        enable_cleanup_closed=True,
    )
    async with aiohttp.ClientSession(timeout=timeout, connector=connector) as session:
        bot = BollingerBot(session)
        await bot.run()


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        print("Stopped", flush=True)
