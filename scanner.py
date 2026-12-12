
#!/usr/bin/env python3
"""BingX MACD 15m Telegram scanner — 30-minute signals."""

from __future__ import annotations

import concurrent.futures
import datetime as dt
import io
import json
import logging
import math
import os
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
import uuid

from dataclasses import dataclass
from pathlib import Path

from matplotlib.backends.backend_agg import FigureCanvasAgg
from matplotlib.figure import Figure
from matplotlib.patches import Rectangle
from matplotlib.ticker import FuncFormatter


# ==========================================
# НАСТРОЙКИ
# ==========================================

API_URL = "https://open-api.bingx.com"

INTERVAL = "15m"
PERIOD_MS = 15 * 60_000

MIN_TURNOVER_24H_USDT = 1_000_000.0

MACD_FAST = 12
MACD_SLOW = 26
MACD_SIGNAL = 9

EXTREMA_MIN_RATIO = 1.5

# Сигнал действителен 30 минут
MAX_SIGNAL_AGE_MINUTES = 30

KLINE_LIMIT = 1000
MIN_CANDLES = 100
WARMUP_INDEX = 75
CLOSE_GRACE_MS = 2500

CHART_BARS = 90
STOP_LOOKBACK_BARS = 12
REWARD_RISK_RATIO = 1.0

RPS = float(
    os.getenv("BINGX_REQUESTS_PER_SECOND", "1")
)

WORKERS = int(
    os.getenv("MAX_WORKERS", "6")
)

STATE_PATH = Path(
    os.getenv(
        "STATE_PATH",
        str(
            Path.home()
            / "bingx-macd-state"
            / "state.json"
        )
    )
)

HTTP_TIMEOUT = 20

LOG = logging.getLogger("bingx-macd")


# ==========================================
# СТРУКТУРЫ ДАННЫХ
# ==========================================

@dataclass(frozen=True)
class Candle:
    start: int
    open: float
    high: float
    low: float
    close: float


@dataclass(frozen=True)
class Extremes:
    macd_abs: float
    hist_abs: float
    ratio: float
    previous_cross: int


@dataclass(frozen=True)
class Levels:
    entry: float
    take: float
    stop: float


@dataclass(frozen=True)
class Alert:

    symbol: str
    direction: str
    close_ms: int

    old_macd: float
    new_macd: float

    extremes: Extremes
    levels: Levels

    candles: tuple[Candle, ...]

    @property
    def key(self):
        return f"{self.symbol}|15m|{self.close_ms}"

    def caption(self):

        icon = (
            "🟢" if self.direction == "LONG"
            else "🔴"
        )

        chart_symbol = (
            "BINGX:"
            + self.symbol.replace("-", "")
            + ".P"
        )

        link = (
            "https://www.tradingview.com/chart/?"
            + urllib.parse.urlencode({
                "symbol": chart_symbol,
                "interval": 15
            })
        )

        return (
            f"{icon} {self.direction} | "
            f"{self.symbol} | 15m\n"
            f"Свеча закрылась: "
            f"{format_time(self.close_ms)}\n"
            f"MACD: {self.old_macd:.8g} "
            f"→ {self.new_macd:.8g}\n"
            f"Экстремум |MACD|: "
            f"{self.extremes.macd_abs:.8g}\n"
            f"Экстремум |Histogram|: "
            f"{self.extremes.hist_abs:.8g}\n"
            f"Соотношение экстремумов: "
            f"{self.extremes.ratio:.2f}×\n"
            f"ВХОД: {price_str(self.levels.entry)}\n"
            f"ТЕЙК: {price_str(self.levels.take)}\n"
            f"СТОП: {price_str(self.levels.stop)}\n"
            "Уровни справочные, ордера не выставляются.\n"
            f"График: {link}"
        )


# ==========================================
# ОГРАНИЧЕНИЕ ЗАПРОСОВ
# ==========================================

class RateLimiter:

    def __init__(self, rps):

        if not (0 < rps <= 10):
            raise ValueError(
                "Invalid BingX request rate"
            )

        self.step = 1 / rps
        self.lock = threading.Lock()

        self.next_at = 0.0
        self.blocked_until = 0.0

    def wait(self):

        with self.lock:

            now = time.monotonic()

            deadline = max(
                now,
                self.next_at,
                self.blocked_until
            )

            self.next_at = (
                deadline + self.step
            )

        if deadline > now:
            time.sleep(deadline - now)

    def cooldown(self, seconds):

        with self.lock:

            self.blocked_until = max(
                self.blocked_until,
                time.monotonic() + seconds
            )

            self.next_at = max(
                self.next_at,
                self.blocked_until
            )


LIMITER = RateLimiter(RPS)


class ExpiredSignal(Exception):
    """Сигнал устарел до отправки."""


# ==========================================
# HTTP ЗАПРОСЫ
# ==========================================

def request_json(
    url,
    *,
    bingx=False,
    body=None,
    headers=None,
    deadline_ms=None
):

    hdr = {
        "Accept": "application/json",
        "User-Agent": "bingx-macd-15m-30min/1.0"
    }

    hdr.update(headers or {})

    safe_url = (
        "Telegram API"
        if "api.telegram.org/bot" in url
        else url.split("?", 1)[0]
    )

    for attempt in range(4):

        if (
            deadline_ms is not None
            and time.time() * 1000 > deadline_ms
        ):
            raise ExpiredSignal(
                "Signal expired before Telegram request"
            )

        if bingx:
            LIMITER.wait()

        request = urllib.request.Request(
            url,
            data=body,
            headers=hdr,
            method=(
                "POST"
                if body is not None
                else "GET"
            )
        )

        try:

            with urllib.request.urlopen(
                request,
                timeout=HTTP_TIMEOUT
            ) as response:

                result = json.load(response)

            if (
                bingx
                and str(
                    result.get("code", "missing")
                ) != "0"
            ):

                code = str(result.get("code"))

                if (
                    code in {
                        "100410",
                        "100500",
                        "109500"
                    }
                    and attempt < 3
                ):

                    delay = min(
                        45,
                        5 * 2 ** attempt
                    )

                    LIMITER.cooldown(delay)

                    LOG.warning(
                        "BingX code %s: cooldown %ss",
                        code,
                        delay
                    )

                    continue

                raise RuntimeError(
                    f"BingX API {code}: "
                    f"{result.get('msg', '')}"
                )

            return result

        except urllib.error.HTTPError as error:

            status = error.code

            if (
                status in {
                    429, 500, 502, 503, 504
                }
                and attempt < 3
            ):

                retry_after = error.headers.get(
                    "Retry-After"
                )

                try:
                    delay = min(
                        60,
                        max(1, float(retry_after))
                    )

                except (
                    TypeError,
                    ValueError
                ):
                    delay = min(
                        45,
                        2 ** (attempt + 1)
                    )

                if bingx:
                    LIMITER.cooldown(delay)
                else:
                    time.sleep(delay)

                LOG.warning(
                    "HTTP %s at %s: retry in %.1fs",
                    status,
                    safe_url,
                    delay
                )

                continue

            message = error.read(200).decode(
                "utf-8",
                "replace"
            )

            raise RuntimeError(
                f"HTTP {status} at "
                f"{safe_url}: {message}"
            ) from error

        except (
            urllib.error.URLError,
            TimeoutError,
            json.JSONDecodeError
        ) as error:

            if attempt == 3:
                raise RuntimeError(
                    f"Network error at "
                    f"{safe_url}: {error}"
                ) from error

            time.sleep(
                min(
                    8,
                    2 ** (attempt + 1)
                )
            )

    raise RuntimeError(
        "Request attempts exhausted"
    )


def bingx_get(
    path,
    params=None
):

    url = API_URL + path

    if params:
        url += "?" + urllib.parse.urlencode(params)

    return request_json(
        url,
        bingx=True
    ).get("data")


# ==========================================
# ВРЕМЯ СЕРВЕРА BINGX
# ==========================================

def get_server_ms():

    value = bingx_get(
        "/openApi/swap/v2/server/time"
    )

    if (
        isinstance(value, dict)
        and value.get("serverTime") is not None
    ):
        return int(value["serverTime"])

    if isinstance(value, (str, int)):
        return int(value)

    raise RuntimeError(
        "Unexpected BingX server time"
    )


# ==========================================
# ФИЛЬТР ОБОРОТА ОТ 1 МЛН USDT
# ==========================================

def get_liquid_symbols():

    contracts = bingx_get(
        "/openApi/swap/v2/quote/contracts"
    )

    if (
        not isinstance(contracts, list)
        or not contracts
    ):
        raise RuntimeError(
            "Invalid BingX contracts list"
        )

    active = {
        item["symbol"]
        for item in contracts
        if (
            isinstance(item, dict)
            and str(item.get("status")) == "1"
            and item.get("currency") == "USDT"
            and str(
                item.get("symbol", "")
            ).endswith("-USDT")
            and not str(
                item.get("symbol", "")
            ).startswith("NCS")
        )
    }

    if not active:
        raise RuntimeError(
            "No active BingX USDT perpetuals"
        )

    tickers = bingx_get(
        "/openApi/swap/v2/quote/ticker"
    )

    if isinstance(tickers, dict):
        tickers = [tickers]

    if (
        not isinstance(tickers, list)
        or not tickers
    ):
        raise RuntimeError(
            "Invalid BingX 24-hour tickers"
        )

    eligible = set()

    for item in tickers:

        if not isinstance(item, dict):
            continue

        if item.get("symbol") not in active:
            continue

        try:
            turnover = float(
                item["quoteVolume"]
            )

        except (
            TypeError,
            KeyError,
            ValueError
        ):
            continue

        if (
            math.isfinite(turnover)
            and turnover >= MIN_TURNOVER_24H_USDT
        ):
            eligible.add(item["symbol"])

    if not eligible:
        raise RuntimeError(
            "No instruments satisfy minimum turnover"
        )

    LOG.info(
        "BingX turnover >= 1M USDT: %d / %d",
        len(eligible),
        len(active)
    )

    return sorted(eligible), len(active)


# ==========================================
# MACD (12, 26, 9)
# ==========================================

def ema(
    values,
    period
):

    if not values:
        return []

    alpha = 2 / (period + 1)

    result = [values[0]]

    for value in values[1:]:

        result.append(
            alpha * value
            + (1 - alpha) * result[-1]
        )

    return result


def calculate_macd(closes):

    fast = ema(closes, MACD_FAST)
    slow = ema(closes, MACD_SLOW)

    line = [
        a - b
        for a, b in zip(fast, slow)
    ]

    signal = ema(
        line,
        MACD_SIGNAL
    )

    return line, signal


def cross_direction(
    before,
    after
):

    if before <= 0 < after:
        return "LONG"

    if before >= 0 > after:
        return "SHORT"

    return None


# ==========================================
# ФИЛЬТР ЭКСТРЕМУМОВ MACD
# ==========================================

def find_extrema(
    line,
    signal,
    index,
    candles
):

    previous = None

    # Предыдущее пересечение нуля
    for j in range(
        index - 1,
        WARMUP_INDEX,
        -1
    ):

        if cross_direction(
            line[j - 1],
            line[j]
        ):
            previous = j
            break

    if previous is None:
        return None

    # Проверяем пропуски свечей
    for j in range(
        previous,
        index + 1
    ):

        if (
            candles[j].start
            - candles[j - 1].start
            != PERIOD_MS
        ):
            return None

    # Участок между пересечениями
    # Предыдущая свеча включается,
    # текущая исключается

    leg = range(
        previous,
        index
    )

    macd_j = max(
        leg,
        key=lambda j: abs(line[j])
    )

    hist_j = max(
        leg,
        key=lambda j: abs(
            line[j] - signal[j]
        )
    )

    macd_extreme = abs(
        line[macd_j]
    )

    histogram_extreme = abs(
        line[hist_j] - signal[hist_j]
    )

    if not all(
        map(
            math.isfinite,
            (
                macd_extreme,
                histogram_extreme
            )
        )
    ):
        return None

    if histogram_extreme <= 0:
        return None

    ratio = (
        macd_extreme / histogram_extreme
    )

    if ratio < EXTREMA_MIN_RATIO:
        return None

    return Extremes(
        macd_extreme,
        histogram_extreme,
        ratio,
        previous
    )


# ==========================================
# ОБРАБОТКА СВЕЧЕЙ BINGX
# ==========================================

def parse_candles(
    raw,
    server_ms
):

    if not isinstance(raw, list):
        raise ValueError(
            "Invalid BingX kline response"
        )

    parsed = {}

    for row in raw:

        try:

            if isinstance(row, dict):

                stamp = next(
                    (
                        row[k]
                        for k in (
                            "time",
                            "openTime",
                            "startTime"
                        )
                        if row.get(k) is not None
                    ),
                    None
                )

                candle = Candle(
                    int(stamp),
                    float(row["open"]),
                    float(row["high"]),
                    float(row["low"]),
                    float(row["close"])
                )

            elif (
                isinstance(row, (list, tuple))
                and len(row) >= 5
            ):

                candle = Candle(
                    int(row[0]),
                    float(row[1]),
                    float(row[2]),
                    float(row[3]),
                    float(row[4])
                )

            else:
                raise ValueError(
                    "Unsupported candle format"
                )

        except (
            KeyError,
            TypeError,
            ValueError
        ) as error:

            shape = (
                sorted(row)
                if isinstance(row, dict)
                else type(row).__name__
            )

            raise ValueError(
                f"Malformed BingX candle: {shape}"
            ) from error

        if candle.start % PERIOD_MS:
            raise ValueError(
                "Misaligned 15m candle"
            )

        values = (
            candle.open,
            candle.high,
            candle.low,
            candle.close
        )

        if not all(
            math.isfinite(v) and v > 0
            for v in values
        ):
            raise ValueError(
                "Invalid OHLC"
            )

        if (
            candle.low > min(
                candle.open,
                candle.close
            )
            or candle.high < max(
                candle.open,
                candle.close
            )
        ):
            raise ValueError(
                "Inconsistent candle high/low"
            )

        # Только закрытые свечи
        if (
            candle.start + PERIOD_MS
            <= server_ms - CLOSE_GRACE_MS
        ):
            parsed[candle.start] = candle

    return sorted(
        parsed.values(),
        key=lambda c: c.start
    )


# ==========================================
# ВСПОМОГАТЕЛЬНЫЕ ФУНКЦИИ
# ==========================================

def format_time(ms):

    return dt.datetime.fromtimestamp(
        ms / 1000,
        tz=dt.timezone.utc
    ).strftime("%d.%m %H:%M UTC")


def price_str(value):

    if value >= 100:
        return f"{value:,.2f}"

    if value >= 1:
        return f"{value:.4f}"

    if value >= 0.01:
        return f"{value:.5f}"

    if value >= 0.001:
        return f"{value:.6f}"

    return f"{value:.8g}"


def closed_boundary(server_ms):

    return (
        (server_ms - CLOSE_GRACE_MS)
        // PERIOD_MS
        * PERIOD_MS
    )


# ==========================================
# ПРОВЕРКА АКТУАЛЬНОСТИ
# ==========================================

def signal_age_minutes(close_ms):

    return (
        time.time() * 1000 - close_ms
    ) / 60_000


def is_stale(close_ms):

    age = signal_age_minutes(close_ms)

    return (
        age < -1
        or age > MAX_SIGNAL_AGE_MINUTES
    )


# ==========================================
# ENTRY, TAKE, STOP
# ==========================================

def make_levels(
    candles,
    direction
):

    entry = candles[-1].close

    recent = candles[
        -min(
            len(candles),
            STOP_LOOKBACK_BARS
        ):
    ]

    if direction == "LONG":

        stop = min(
            c.low for c in recent
        )

        risk = entry - stop

        if risk <= 0:

            risk = max(
                entry * 0.005,
                max(
                    c.high - c.low
                    for c in recent
                )
            )

            stop = entry - risk

        take = (
            entry + risk * REWARD_RISK_RATIO
        )

    elif direction == "SHORT":

        stop = max(
            c.high for c in recent
        )

        risk = stop - entry

        if risk <= 0:

            risk = max(
                entry * 0.005,
                max(
                    c.high - c.low
                    for c in recent
                )
            )

            stop = entry + risk

        if risk * REWARD_RISK_RATIO >= entry:

            risk = (
                entry * 0.90
                / REWARD_RISK_RATIO
            )

            stop = entry + risk

        take = (
            entry - risk * REWARD_RISK_RATIO
        )

    else:
        raise ValueError(
            "Invalid direction"
        )

    if not all(
        math.isfinite(v) and v > 0
        for v in (
            entry,
            stop,
            take
        )
    ):
        raise ValueError(
            "Invalid entry/TP/SL"
        )

    return Levels(
        entry,
        take,
        stop
    )


# ==========================================
# СКАНИРОВАНИЕ МОНЕТЫ
# ==========================================

def scan_symbol(
    symbol,
    server_ms,
    last_ms
):

    raw = bingx_get(
        "/openApi/swap/v3/quote/klines",
        {
            "symbol": symbol,
            "interval": INTERVAL,
            "limit": KLINE_LIMIT
        }
    )

    candles = parse_candles(
        raw,
        server_ms
    )

    if len(candles) < MIN_CANDLES:
        return [], None, "young"

    newest = (
        candles[-1].start + PERIOD_MS
    )

    # Первый запуск новой монеты —
    # синхронизация без старых сигналов
    if last_ms is None:
        return [], newest, "bootstrapped"

    if newest <= last_ms:
        return [], newest, "unchanged"

    # Ключевое изменение:
    # проверяем все новые закрытые свечи,
    # которым не более 30 минут

    now_ms = int(time.time() * 1000)

    earliest_close = (
        now_ms - MAX_SIGNAL_AGE_MINUTES * 60_000
    )

    eligible_indices = [
        i
        for i in range(
            WARMUP_INDEX + 1,
            len(candles)
        )
        if (
            candles[i].start + PERIOD_MS > last_ms
            and candles[i].start + PERIOD_MS
            >= earliest_close
            and candles[i].start + PERIOD_MS
            <= now_ms + 60_000
        )
    ]

    if not eligible_indices:
        return [], newest, "stale"

    closes = [
        c.close for c in candles
    ]

    line, signal = calculate_macd(closes)

    alerts = []
    filtered = 0

    for i in eligible_indices:

        bar_close = (
            candles[i].start + PERIOD_MS
        )

        if (
            candles[i].start
            - candles[i - 1].start
            != PERIOD_MS
        ):
            continue

        direction = cross_direction(
            line[i - 1],
            line[i]
        )

        if direction is None:
            continue

        # Сохраняем проверку экстремумов
        extremes = find_extrema(
            line,
            signal,
            i,
            candles
        )

        if extremes is None:
            filtered += 1
            continue

        chart_candles = tuple(
            candles[
                max(
                    0,
                    i + 1 - CHART_BARS
                ):
                i + 1
            ]
        )

        levels = make_levels(
            chart_candles,
            direction
        )

        alerts.append(
            Alert(
                symbol=symbol,
                direction=direction,
                close_ms=bar_close,
                old_macd=line[i - 1],
                new_macd=line[i],
                extremes=extremes,
                levels=levels,
                candles=chart_candles
            )
        )

    LOG.debug(
        "%s: checked=%d alerts=%d filtered=%d",
        symbol,
        len(eligible_indices),
        len(alerts),
        filtered
    )

    return (
        alerts,
        newest,
        "signal"
        if alerts
        else (
            "filtered"
            if filtered
            else "no-cross"
        )
    )


# ==========================================
# СОЗДАНИЕ PNG-ГРАФИКА
# ==========================================

def render_chart(alert):

    bars = alert.candles
    levels = alert.levels

    fig = Figure(
        figsize=(14, 8),
        dpi=110,
        facecolor="#000000"
    )

    FigureCanvasAgg(fig)

    ax = fig.add_axes(
        [0.06, 0.13, 0.79, 0.75],
        facecolor="#000000"
    )

    for i, c in enumerate(bars):

        color = (
            "#00a82e"
            if c.close >= c.open
            else "#f52222"
        )

        ax.vlines(
            i,
            c.low,
            c.high,
            color=color,
            lw=1.0,
            zorder=2
        )

        height = max(
            abs(c.close - c.open),
            c.close * 0.00003
        )

        ax.add_patch(
            Rectangle(
                (
                    i - 0.35,
                    min(c.open, c.close)
                ),
                0.70,
                height,
                facecolor=color,
                edgecolor=color,
                zorder=3
            )
        )

    # Три горизонтальные линии
    for price, label, color in (

        (
            levels.take,
            "ТЕЙК",
            "#16c75e"
        ),

        (
            levels.entry,
            "ВХОД",
            "#21baff"
        ),

        (
            levels.stop,
            "СТОП",
            "#ff3636"
        )

    ):

        ax.axhline(
            price,
            color=color,
            linewidth=2.8,
            zorder=1
        )

        ax.text(
            len(bars) + 1,
            price,
            f"{label} {price_str(price)}",
            color=color,
            va="center",
            ha="left",
            fontsize=10,
            fontweight="bold",
            bbox={
                "facecolor": "black",
                "edgecolor": "none",
                "alpha": 0.85
            }
        )

    ax.scatter(
        len(bars) - 1,
        bars[-1].close,
        s=22,
        color="white",
        zorder=5
    )

    prices = [
        v
        for c in bars
        for v in (c.low, c.high)
    ] + [
        levels.entry,
        levels.take,
        levels.stop
    ]

    margin = max(
        (
            max(prices) - min(prices)
        ) * 0.10,
        levels.entry * 0.002
    )

    ax.set_ylim(
        min(prices) - margin,
        max(prices) + margin
    )

    ax.set_xlim(
        -2,
        len(bars) + 18
    )

    ax.yaxis.tick_right()

    ax.yaxis.set_major_formatter(
        FuncFormatter(
            lambda value, _:
            price_str(value)
        )
    )

    ax.tick_params(
        axis="y",
        colors="#dddddd",
        labelsize=10,
        length=0
    )

    ax.tick_params(
        axis="x",
        bottom=False,
        labelbottom=False
    )

    for spine in ax.spines.values():
        spine.set_visible(False)

    ax.set_title(
        f"{alert.symbol.replace('-', '')} "
        f"15m · {alert.direction} "
        f"(вход ${price_str(levels.entry)})",
        color="white",
        fontsize=19,
        pad=20
    )

    fig.text(
        0.48,
        0.045,
        f"{format_time(alert.close_ms)} "
        f"· SL: {STOP_LOOKBACK_BARS} свечей "
        f"· R:R 1:{REWARD_RISK_RATIO:g} "
        f"· Без EMA",
        color="#cccccc",
        ha="center",
        fontsize=10
    )

    output = io.BytesIO()

    fig.savefig(
        output,
        format="png",
        dpi=110,
        facecolor="#000000"
    )

    return output.getvalue()


# ==========================================
# ОТПРАВКА ФОТО В TELEGRAM
# ==========================================

def telegram_send_photo(
    token,
    chat_id,
    alert
):

    if is_stale(alert.close_ms):
        return False

    png = render_chart(alert)
    caption = alert.caption()

    if (
        len(
            caption.encode("utf-16-le")
        ) // 2 > 1024
    ):
        raise RuntimeError(
            "Telegram caption too long"
        )

    if len(png) > 9_000_000:
        raise RuntimeError(
            "Generated PNG too large"
        )

    # Проверяем актуальность ещё раз
    if is_stale(alert.close_ms):
        return False

    boundary = (
        "----BingxChart"
        + uuid.uuid4().hex
    )

    parts = []

    for key, value in (
        ("chat_id", chat_id),
        ("caption", caption)
    ):

        parts.append(
            (
                f"--{boundary}\r\n"
                "Content-Disposition: form-data; "
                f'name="{key}"\r\n\r\n'
                f"{value}\r\n"
            ).encode("utf-8")
        )

    parts.append(
        (
            f"--{boundary}\r\n"
            "Content-Disposition: form-data; "
            'name="photo"; filename="macd.png"\r\n'
            "Content-Type: image/png\r\n\r\n"
        ).encode("utf-8")
    )

    parts.extend([
        png,
        (
            f"\r\n--{boundary}--\r\n"
        ).encode("ascii")
    ])

    try:

        result = request_json(
            f"https://api.telegram.org/bot"
            f"{token}/sendPhoto",
            body=b"".join(parts),
            headers={
                "Content-Type":
                f"multipart/form-data; "
                f"boundary={boundary}"
            },
            deadline_ms=(
                alert.close_ms
                + MAX_SIGNAL_AGE_MINUTES * 60_000
            )
        )

    except ExpiredSignal:

        LOG.info(
            "Skipped expired signal: %s",
            alert.key
        )

        return False

    if not result.get("ok"):
        raise RuntimeError(
            "Telegram sendPhoto failed: "
            + result.get(
                "description", ""
            )
        )

    return True


# ==========================================
# СОХРАНЕНИЕ СОСТОЯНИЯ
# ==========================================

def load_state():

    if not STATE_PATH.exists():

        return {
            "version": 3,
            "exchange": "bingx",
            "last": {},
            "sent": {}
        }

    state = json.loads(
        STATE_PATH.read_text(
            encoding="utf-8-sig"
        )
    )

    if (
        state.get("version") != 3
        or state.get("exchange") != "bingx"
        or not isinstance(
            state.get("last"),
            dict
        )
    ):
        raise RuntimeError(
            "Invalid BingX state.json"
        )

    state.setdefault(
        "sent",
        {}
    )

    if not isinstance(
        state["sent"],
        dict
    ):
        raise RuntimeError(
            "Invalid sent signals checkpoint"
        )

    return state


def save_state(state):

    STATE_PATH.parent.mkdir(
        parents=True,
        exist_ok=True
    )

    temp = STATE_PATH.with_suffix(".tmp")

    temp.write_text(
        json.dumps(
            state,
            ensure_ascii=False,
            sort_keys=True
        ),
        encoding="utf-8"
    )

    temp.replace(STATE_PATH)


# ==========================================
# ОСНОВНОЙ ПРОЦЕСС
# ==========================================

def main():

    logging.basicConfig(
        level=logging.INFO,
        format=(
            "%(asctime)s "
            "%(levelname)s "
            "%(message)s"
        )
    )

    token = os.getenv(
        "TELEGRAM_BOT_TOKEN",
        ""
    ).strip()

    chat_id = os.getenv(
        "TELEGRAM_CHAT_ID",
        ""
    ).strip()

    if not token or not chat_id:
        raise RuntimeError(
            "Missing Telegram secrets"
        )

    if not 1 <= WORKERS <= 12:
        raise ValueError(
            "MAX_WORKERS must be 1..12"
        )

    state = load_state()
    old_last = dict(state["last"])

    server_ms = get_server_ms()

    symbols, total = get_liquid_symbols()

    eligible = set(symbols)

    state["last"] = {
        key: value
        for key, value in old_last.items()
        if (
            key.endswith("|15m")
            and key.partition("|")[0] in eligible
        )
    }

    # История отправленных сигналов
    # за последние 30 дней
    cutoff = (
        server_ms
        - 30 * 24 * 3600 * 1000
    )

    state["sent"] = {
        key: value
        for key, value in state["sent"].items()
        if value >= cutoff
    }

    sent = state["sent"]

    save_state(state)

    skipped = 0
    bootstrapped = 0
    stale = 0
    filtered = 0
    found = 0
    delivered = 0

    api_errors = 0
    telegram_errors = 0

    jobs = {}

    with concurrent.futures.ThreadPoolExecutor(
        max_workers=WORKERS
    ) as pool:

        # Параллельное сканирование
        for symbol in symbols:

            key = f"{symbol}|15m"
            previous = old_last.get(key)

            if (
                previous is not None
                and previous >= closed_boundary(
                    server_ms
                )
            ):
                skipped += 1
                continue

            future = pool.submit(
                scan_symbol,
                symbol,
                server_ms,
                previous
            )

            jobs[future] = key

        # Результаты обрабатываются
        # по мере готовности каждой монеты
        for index, future in enumerate(
            concurrent.futures.as_completed(
                jobs
            ),
            start=1
        ):

            key = jobs[future]

            try:

                batch, newest, status = (
                    future.result()
                )

            except Exception as error:

                api_errors += 1

                LOG.error(
                    "BingX scan failed %s: %s",
                    key,
                    error
                )

                continue

            bootstrapped += (
                status == "bootstrapped"
            )

            stale += (
                status == "stale"
            )

            filtered += (
                status == "filtered"
            )

            found += len(batch)

            failed = False

            # Сразу отправляем найденные сигналы
            for alert in batch:

                if alert.key in sent:
                    continue

                if is_stale(alert.close_ms):

                    stale += 1

                    LOG.info(
                        "Skipped stale %s: %.1f min",
                        alert.key,
                        signal_age_minutes(
                            alert.close_ms
                        )
                    )

                    continue

                try:

                    actually_sent = telegram_send_photo(
                        token,
                        chat_id,
                        alert
                    )

                except Exception as error:

                    telegram_errors += 1
                    failed = True

                    LOG.error(
                        "Telegram delivery failed %s: %s",
                        alert.key,
                        error
                    )

                    break

                if not actually_sent:

                    stale += 1

                    LOG.info(
                        "Skipped expired signal: %s",
                        alert.key
                    )

                    continue

                # Записываем успешную отправку
                sent[alert.key] = alert.close_ms

                save_state(state)

                delivered += 1

                LOG.info(
                    "Telegram photo sent: %s",
                    alert.key
                )

            # Обновляем точку обработки
            # только при успешной отправке
            if (
                not failed
                and newest is not None
            ):

                state["last"][key] = newest

                save_state(state)

            if index % 50 == 0:

                LOG.info(
                    "Processed %d/%d; photos=%d",
                    index,
                    len(jobs),
                    delivered
                )

    state["updated_utc"] = (
        dt.datetime.now(
            dt.timezone.utc
        ).isoformat()
    )

    save_state(state)

    LOG.info(
        "BingX 15m: eligible=%d/%d "
        "checked=%d skipped=%d "
        "bootstrap=%d filtered=%d "
        "stale=%d found=%d delivered=%d "
        "api_errors=%d telegram_errors=%d",
        len(symbols),
        total,
        len(jobs),
        skipped,
        bootstrapped,
        filtered,
        stale,
        found,
        delivered,
        api_errors,
        telegram_errors
    )

    if (
        telegram_errors
        or (
            jobs
            and api_errors > max(
                10,
                len(jobs) // 5
            )
        )
    ):

        raise RuntimeError(
            f"Scanner incomplete: "
            f"{api_errors} API errors, "
            f"{telegram_errors} Telegram errors"
        )


if __name__ == "__main__":
    main()
