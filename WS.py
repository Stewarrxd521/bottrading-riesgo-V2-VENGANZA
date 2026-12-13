"""
WS.py — Caché de precios por WebSocket para Binance USDⓈ-M Futures.

El ticker USDⓈ-M aporta precio negociado y cambio 24h. Libro opcional.


API pública (compatible con la versión anterior):
  start() / stop()
  update_symbols(symbols)            — reemplaza la lista seguida
  ensure_symbols(symbols)            — AÑADE sin quitar (no destructivo)
  get_price(symbol, max_age_s=None)
  wait_for_price(symbol, timeout)    — bloqueante, con Condition
  get_book_ticker(symbol)            — NUEVO: (bid, ask, ts) en crudo
  get_all_prices() / get_ticker() / get_change_24h() / get_all_tickers()
  get_all_changes_24h() / get_stale_symbols() / get_stats()
"""

import asyncio
import websockets
import threading
import time
import math
from datetime import datetime
from typing import NamedTuple, Iterable, Optional
import os

# orjson es ~3-5x más rápido que el json de stdlib para parsear los
# mensajes del WS (relevante con cientos de streams entrando a la vez).
# Si no está instalado, se cae a json sin romper nada.
try:
    import orjson as _json
    _JSON_LOADS = _json.loads
except ImportError:
    import json as _json
    _JSON_LOADS = _json.loads
import json as _json_std  # para json.dumps de los comandos SUBSCRIBE (siempre disponible)


# ── Helpers de módulo ──────────────────────────────────────────────────────

def _safe_float(d: dict, key: str, default: float = 0.0) -> float:
    try:
        return float(d.get(key, default))
    except (ValueError, TypeError):
        return default


class TickerData(NamedTuple):
    change_pct: float   # % cambio 24h  (campo 'P')
    change_abs: float   # cambio abs 24h (campo 'p')
    last_price: float   # último precio  (campo 'c')
    high_24h:   float   # máximo 24h     (campo 'h')
    low_24h:    float   # mínimo 24h     (campo 'l')
    volume_24h: float   # volumen base   (campo 'v')
    quote_vol:  float   # volumen cotizado(campo 'q')
    ts:         float   # timestamp UNIX
    open_24h:   float = 0.0   # precio de apertura 24h (campo 'o') -> cambio % en vivo con el mid


# Límite de Binance: 1024 streams por conexión combinada.
_BINANCE_MAX_STREAMS = 1024

# Exploración del mercado por ticker de futuros.


_ALL_MARKET_ENABLED  = os.environ.get("WS_ALL_MARKET", "true").lower() == "true"


# Stream de ticker 24h de TODOS los símbolos en un único slot, en vez de
# pedir <symbol>@ticker uno por uno (eso costaba 1 stream extra POR
# símbolo). Mismo flag que el de arriba: son las dos redes "globales".
_ALL_TICKER_STREAM   = "!ticker@arr"

# Solo el modo explícito de alta frecuencia añade el libro.
_RADAR_STREAM = "bookTicker" if os.getenv("WS_RADAR_STREAM", "").strip() == "bookTicker" else "ticker"


_SCAN_SECS     = float(os.environ.get("WS_TICKER_SCAN_SECS", "300"))
_SCAN_WINDOW_S = float(os.environ.get("WS_TICKER_SCAN_WINDOW_S", "10"))
_PERIODIC_SCAN = _ALL_MARKET_ENABLED and _SCAN_SECS > 0

# Binance separó los WebSockets de USDⓈ-M Futures por tipo de dato (las URLs
# viejas /ws y /stream dejaron de existir el 2026-04-23):
#   • /public → datos de alta frecuencia: <symbol>@bookTicker y depth.
#   • /market → el resto: markPrice, ticker, kline, aggTrade…
# Un SUBSCRIBE a bookTicker en /market NO devuelve nada. Antes todo iba a
# /market, así que el bookTicker nunca llegaba y el precio "en vivo" era el
# MARK PRICE (calculado a partir del índice de precios SPOT), no el precio
# al que realmente se negocia el contrato de futuros.
_WS_ROUTE_URLS = {
    "market": os.environ.get("WS_FSTREAM_URL", "wss://fstream.binance.com/market/stream"),
    "public": os.environ.get("WS_FSTREAM_PUBLIC_URL", "wss://fstream.binance.com/public/stream"),
}
_WS_BASE_URL = _WS_ROUTE_URLS["market"]   # compatibilidad


def _route_of(stream: str) -> str:
    """Conexión (/public o /market) a la que pertenece un stream."""
    s = stream.lower()
    return "public" if ("@bookticker" in s or "@depth" in s or s == "!bookticker") else "market"

_BOOK_FRESH_S = float(os.environ.get("WS_BOOK_FRESH_S", "15"))
_LAST_FRESH_S = float(os.environ.get("WS_LAST_FRESH_S", "5"))


# Binance desconecta una conexión que manda más de 10 mensajes/s. Los
# SUBSCRIBE/UNSUBSCRIBE se agrupan (debounce) y se espacian entre sí.
_SUB_DEBOUNCE_S  = float(os.environ.get("WS_SUB_DEBOUNCE_S", "0.05"))
_SUB_CHUNK_GAP_S = float(os.environ.get("WS_SUB_CHUNK_GAP_S", "0.15"))   # ~6.6 msg/s máx.
_SUB_CHUNK_SIZE  = int(os.environ.get("WS_SUB_CHUNK_SIZE", "100"))


class SymbolWebSocketPriceCache:
    """Caché de contratos de futuros y ticker 24 h por WebSocket, con suscripción
    dinámica en caliente (sin reconectar).

    Arreglo central respecto a la versión anterior
    ----------------------------------------------
    `update_symbols()` ya NO cierra las conexiones. Binance acepta
    comandos SUBSCRIBE / UNSUBSCRIBE por el mismo socket ya abierto, que
    se resuelven en milisegundos. Antes, cada símbolo nuevo disparaba:

        update_symbols → _force_reconnect → ws.close()
                       → _reconnect_loop lo veía como EXCEPCIÓN
                       → consecutive_errors += 1 → backoff

    y como `consecutive_errors` sólo se reseteaba si `_connect()`
    terminaba SIN excepción (algo que en operación normal no pasa nunca,
    porque el bucle interno sólo sale lanzando ConnectionClosed), a
    partir de la quinta posición abierta en la vida del proceso CADA
    resuscripción esperaba 60 segundos antes de reconectar. De ahí el
    "sin precio WS tras esperar" con los 10 s de margen del executor.
    """

    _WS_MAX_SIZE  = 8 * 1024 * 1024   # 8 MB: !markPrice@arr con ~500 símbolos ronda los 90 KB
    _WS_MAX_QUEUE = 256

    def __init__(self, symbols: list[str], symbols_per_connection: int | None = None):
        if symbols_per_connection is not None:
            print(
                f"[WS] ⚠️  symbols_per_connection={symbols_per_connection} ignorado — "
                f"todos los símbolos van en una sola conexión (límite Binance: 1024)."
            )

        self.symbols = sorted({s.upper() for s in symbols})
        self._check_limit(self.symbols)

        # Precio del contrato y hora de su fuente.
        self.price_cache:  dict[str, tuple[float, float]] = {}
        # book_cache:   symbol -> (bid, ask, timestamp), crudo, por si se
        # necesita el spread real (p.ej. para estimar slippage) en vez
        # del mid ya mezclado en price_cache.
        self.book_cache:   dict[str, tuple[float, float, float]] = {}
        # ticker_cache: symbol -> TickerData (incluye ts)
        self.ticker_cache: dict[str, TickerData] = {}

        self.tasks: list = []
        # RLock en vez de Lock: get_stats() y otros helpers se llaman
        # entre sí y un Lock simple se autobloquearía al anidarse.
        self.lock = threading.RLock()
        # Condition sobre el mismo lock: permite que wait_for_price()
        # despierte en cuanto ENTRA el tick, en vez de sondear cada
        # 200 ms como hacía el executor (que en el peor caso añadía
        # 200 ms de retraso a cada apertura).
        self._price_cv = threading.Condition(self.lock)

        # El mark se conserva únicamente como referencia.
        self.mark_cache:   dict[str, tuple[float, float]] = {}
        self.book_ticks = 0          # contador de mensajes bookTicker (métrica)
        self.mark_ticks = 0
        self.ticker_ticks = 0

        # Callback por evento: cb(symbol, kind) con kind en
        # {"book", "mark", "ticker"}. Se llama DESDE EL HILO DEL WS, fuera
        # de cualquier lock: debe ser barato y no bloquear.
        self._update_cb = None

        self.running = False
        self._loop: Optional[asyncio.AbstractEventLoop] = None

        # Serialización de SUBSCRIBE/UNSUBSCRIBE
        self._sub_lock: Optional[dict] = None   # route -> asyncio.Lock, se crea perezoso DENTRO del loop del WS
        self._sync_flag_lock = threading.Lock()
        self._sync_scheduled = False

        # Un socket por ruta de Binance (/market y /public) y su estado de
        # suscripción. _ws/_ws_ready/_subscribed siguen apuntando a /market
        # por compatibilidad.
        self._routes = ("market", "public") if _RADAR_STREAM == "bookTicker" else ("market",)
        self._ws_by: dict[str, object] = {r: None for r in self._routes}
        self._ready_by: dict[str, threading.Event] = {r: threading.Event() for r in self._routes}
        self._subscribed_by: dict[str, set[str]] = {r: set() for r in self._routes}
        self._scan_active = False                # ventana de búsqueda (streams de todo el mercado)
        self.scans = 0
        self.last_scan_at = 0.0
        self._req_id = 0

        self.connection_stats: dict[str, dict] = {
            r: {"reconnects": 0, "last_error": None, "connected_since": None}
            for r in self._routes
        }
        self.connection_stats["stream"] = self.connection_stats["market"]   # compatibilidad

    # Compatibilidad: la conexión "principal" es /market.
    @property
    def _ws(self):
        return self._ws_by["market"]

    @property
    def _ws_ready(self) -> threading.Event:
        return self._ready_by["market"]

    @property
    def _subscribed(self) -> set[str]:
        return set().union(*self._subscribed_by.values())

    # ──────────────────────────────────────────────────────────────────────
    # Utilidades internas
    # ──────────────────────────────────────────────────────────────────────

    @staticmethod
    def _check_limit(symbols: list[str]):
        needed = len(symbols) + int(_ALL_MARKET_ENABLED)


        if needed > _BINANCE_MAX_STREAMS:
            raise ValueError(
                f"Binance permite máximo {_BINANCE_MAX_STREAMS} streams por conexión. "
                f"{len(symbols)} símbolos necesitan {needed}. Divide en dos instancias "
                f"(dos SymbolWebSocketPriceCache, cada una con su propia conexión)."
            )

    @staticmethod
    def _streams_for(symbol: str) -> list[str]:
        sym = symbol.lower()
        streams = [f"{sym}@ticker"]
        if _RADAR_STREAM == "bookTicker":
            streams.append(f"{sym}@bookTicker")
        return streams


    def _desired_streams(self) -> set[str]:
        with self.lock:
            symbols_snapshot = list(self.symbols)
        wanted: set[str] = set()
        if _ALL_MARKET_ENABLED and (not _PERIODIC_SCAN or self._scan_active):

            wanted.add(_ALL_TICKER_STREAM)
        for sym in symbols_snapshot:
            wanted.update(self._streams_for(sym))
        return wanted

    async def _send_chunk(self, ws, method: str, params: list[str]) -> None:
        self._req_id += 1
        await ws.send(_json_std.dumps({"method": method, "params": params, "id": self._req_id}))

    async def _sync_subscriptions(self, route: str | None = None):
        """Alinea las suscripciones de los sockets con la lista de símbolos
        actual, mandando solo las diferencias. Sin `route`, sincroniza las
        dos conexiones (/market y /public); cada stream va a la suya.

        - SERIALIZADO con un asyncio.Lock por conexión: dos sincronizaciones
          nunca corren a la vez sobre el mismo socket.
        - LIMITADO: los comandos se trocean y se espacian _SUB_CHUNK_GAP_S para
          no pasar nunca de 10 mensajes/s (Binance cierra la conexión).
        - _subscribed_by solo se actualiza para lo que realmente se envió.
        """
        routes = (route,) if route else self._routes
        wanted_all = self._desired_streams()
        for r in routes:
            await self._sync_route(r, {st for st in wanted_all if _route_of(st) == r})

    async def _sync_route(self, route: str, wanted: set[str]):
        if self._sub_lock is None:
            self._sub_lock = {r: asyncio.Lock() for r in self._routes}
        async with self._sub_lock[route]:
            ws = self._ws_by[route]
            if ws is None:
                return
            subscribed = self._subscribed_by[route]
            to_add = sorted(wanted - subscribed)
            to_del = sorted(subscribed - wanted)

            sent = False
            for method, items in (("SUBSCRIBE", to_add), ("UNSUBSCRIBE", to_del)):
                for i in range(0, len(items), _SUB_CHUNK_SIZE):
                    if self._ws_by[route] is not ws:   # se reconectó mientras tanto: el alta completa la hace _stream_loop
                        return
                    if sent:
                        await asyncio.sleep(_SUB_CHUNK_GAP_S)
                    part = items[i:i + _SUB_CHUNK_SIZE]
                    await self._send_chunk(ws, method, part)
                    sent = True
                    if method == "SUBSCRIBE":
                        subscribed.update(part)
                    else:
                        subscribed.difference_update(part)

            if to_add:
                print(f"➕ [WS/{route}] SUBSCRIBE {len(to_add)} stream(s): {to_add[:4]}{'…' if len(to_add) > 4 else ''}")
            if to_del:
                print(f"➖ [WS/{route}] UNSUBSCRIBE {len(to_del)} stream(s)")

    async def _debounced_sync(self):
        await asyncio.sleep(_SUB_DEBOUNCE_S)          # agrupa ráfagas de ensure_symbols()
        with self._sync_flag_lock:
            self._sync_scheduled = False              # lo que llegue desde ahora programa otra pasada
        try:
            await self._sync_subscriptions()
        except Exception as e:
            print(f"⚠️ [WS] sync de suscripciones falló: {e}")

    # ──────────────────────────────────────────────────────────────────────
    # Procesamiento de mensajes
    # ──────────────────────────────────────────────────────────────────────

    def set_update_callback(self, cb) -> None:
        """Registra cb(symbol, kind) que se invoca en CADA evento recibido
        (kind: "book" | "mark" | "ticker"). Corre en el hilo del WS y fuera de
        los locks: debe ser instantáneo (p. ej. encolar y despertar otro loop)."""
        self._update_cb = cb

    def _notify(self, symbol: str, kind: str) -> None:
        cb = self._update_cb
        if cb is None:
            return
        try:
            cb(symbol, kind)
        except Exception:
            pass

    def _refresh_ticker_price(self, symbol: str, now: float):
        with self._price_cv:
            book = self.book_cache.get(symbol)
            if book and now - book[2] <= min(_BOOK_FRESH_S, _LAST_FRESH_S):
                return
            t = self.ticker_cache[symbol]
            if t.last_price > 0 and math.isfinite(t.last_price):
                self.price_cache[symbol] = (t.last_price, t.ts)
                self._price_cv.notify_all()


    def _store_price(self, symbol: str, price: float, now: float):
        """Mark de referencia únicamente. Nunca actualiza el precio operativo."""

        if not symbol or not math.isfinite(price) or price <= 0:
            return
        with self._price_cv:
            self.mark_cache[symbol] = (price, now)
        self.mark_ticks += 1


    def _store_book_ticker(self, symbol: str, bid: float, ask: float, now: float):
        """bookTicker: mejor bid/ask en tiempo real. Se guarda el par crudo y
        el mid (bid+ask)/2 como precio fresco en price_cache."""
        if not symbol or bid <= 0 or ask <= 0 or not math.isfinite(bid) or not math.isfinite(ask):
            return
        mid = (bid + ask) / 2.0
        with self._price_cv:
            self.book_cache[symbol] = (bid, ask, now)
            self.price_cache[symbol] = (mid, now)
            self._price_cv.notify_all()
        self.book_ticks += 1
        self._notify(symbol, "book")

    def _handle_payload(self, data: dict):
        now = time.time()

        # Respuesta a SUBSCRIBE/UNSUBSCRIBE: {"result": null, "id": N}
        if "result" in data and "stream" not in data:
            if data.get("result") not in (None, []):
                print(f"🔶 [WS] Respuesta inesperada a comando: {data}")
            return

        payload = data.get("data", data)

        # !markPrice@arr / !ticker@arr llegan como LISTA de objetos, uno
        # por símbolo. Cada elemento trae su propio "e" (event type):
        # NUNCA asumir qué stream es sólo por la forma del objeto, porque
        # markPriceUpdate y 24hrTicker comparten nombres de campo (p.ej.
        # ambos tienen "p" — en uno es el precio, en el otro el cambio
        # absoluto de 24h) y mezclarlos guardaría basura como "precio".
        if isinstance(payload, list):
            for item in payload:
                if isinstance(item, dict):
                    self._dispatch_event(item, now)
            return

        if isinstance(payload, dict):
            self._dispatch_event(payload, now)

    def _dispatch_event(self, payload: dict, now: float):
        event = payload.get("e")
        symbol = str(payload.get("s", "")).upper()
        if not symbol:
            return

        # El stream RAW <symbol>@bookTicker (a diferencia de otros) no
        # siempre trae "e" en todas las variantes de endpoint de Binance
        # — el propio ejemplo oficial es {"u","s","b","B","a","A"} sin
        # "e". Por eso, si no hay "e" pero SÍ están los campos de
        # bid/ask ("b" y "a") y NO los de ticker/markPrice ("c" o "P"),
        # se trata igualmente como bookTicker en vez de descartarlo.
        is_book_ticker = event == "bookTicker" or (
            event is None and "b" in payload and "a" in payload
            and "c" not in payload and "P" not in payload
        )

        if is_book_ticker and _RADAR_STREAM == "bookTicker":
            self._store_book_ticker(
                symbol, _safe_float(payload, "b"), _safe_float(payload, "a"), now
            )
        elif event == "markPriceUpdate":
            self._store_price(symbol, _safe_float(payload, "p"), now)
        elif event == "24hrTicker":
            with self.lock:
                self.ticker_cache[symbol] = TickerData(
                    change_pct=_safe_float(payload, "P"),
                    change_abs=_safe_float(payload, "p"),
                    last_price=_safe_float(payload, "c"),
                    high_24h=_safe_float(payload, "h"),
                    low_24h=_safe_float(payload, "l"),
                    volume_24h=_safe_float(payload, "v"),
                    quote_vol=_safe_float(payload, "q"),
                    ts=now,
                    open_24h=_safe_float(payload, "o"),
                )
            self.ticker_ticks += 1
            self._refresh_ticker_price(symbol, now)


            self._notify(symbol, "ticker")

    # ──────────────────────────────────────────────────────────────────────
    # Conexiones (/market y /public) con reconexión
    # ──────────────────────────────────────────────────────────────────────

    def _ws_connect(self, route: str = "market"):
        return websockets.connect(
            _WS_ROUTE_URLS[route],
            ping_interval=20,
            ping_timeout=20,
            close_timeout=5,
            max_size=self._WS_MAX_SIZE,
            max_queue=self._WS_MAX_QUEUE,
            compression="deflate",   # recorta mucho el tráfico de !markPrice@arr
        )

    async def _stream_loop(self, route: str = "market"):
        """Mantiene viva la conexión de UNA ruta (/market o /public). El
        backoff sólo crece ante fallos reales y se resetea en cuanto la
        conexión se sostiene."""
        reconnect_delay = 1.0
        consecutive_errors = 0
        stats = self.connection_stats[route]
        ready = self._ready_by[route]

        while self.running:
            connected_at = 0.0
            try:
                async with self._ws_connect(route) as ws:
                    self._ws_by[route] = ws
                    self._subscribed_by[route] = set()
                    connected_at = time.time()
                    stats["connected_since"] = connected_at

                    await self._sync_subscriptions(route)
                    ready.set()
                    print(
                        f"✅ [WS/{route}] Conectado — {len(self._subscribed_by[route])} stream(s)"
                        f"{' (incluye mercado completo)' if route == 'market' and _ALL_MARKET_ENABLED else ''}"
                    )

                    # Reset inmediato: la conexión se estableció y las
                    # suscripciones se aceptaron, así que lo anterior ya
                    # no cuenta como racha de errores.
                    reconnect_delay = 1.0
                    consecutive_errors = 0

                    while self.running:
                        msg = await ws.recv()
                        try:
                            self._handle_payload(_JSON_LOADS(msg))
                        except Exception:
                            continue

            except asyncio.CancelledError:
                raise
            except Exception as e:
                ready.clear()
                self._ws_by[route] = None
                stats["last_error"] = str(e)
                stats["reconnects"] += 1

                if not self.running:
                    break

                # Si la conexión había aguantado un rato, se trata como
                # un corte aislado (reconexión inmediata) y no como parte
                # de una racha: reabrir rápido es justo lo que hace falta.
                if connected_at and (time.time() - connected_at) > 30:
                    consecutive_errors = 0
                    reconnect_delay = 1.0
                else:
                    consecutive_errors += 1
                    reconnect_delay = min(reconnect_delay * 1.5, 15.0)

                print(f"🔴 [WS/{route}] Error: {e} — reconectando en {reconnect_delay:.1f}s (racha #{consecutive_errors})")
                await asyncio.sleep(reconnect_delay)
            finally:
                ready.clear()
                self._ws_by[route] = None

    async def _scan_loop(self):
        """Abre los streams de todo el mercado durante _SCAN_WINDOW_S cada
        _SCAN_SECS (la primera vez, en cuanto conecta)."""
        while self.running:
            await asyncio.to_thread(self._ws_ready.wait, 30)
            if not self.running:
                break
            if self._ws is None:
                continue
            self._scan_active = True
            self.scans += 1
            self.last_scan_at = time.time()
            await self._sync_subscriptions("market")
            await asyncio.sleep(_SCAN_WINDOW_S)
            self._scan_active = False
            await self._sync_subscriptions("market")
            await asyncio.sleep(max(1.0, _SCAN_SECS - _SCAN_WINDOW_S))

    # ──────────────────────────────────────────────────────────────────────
    # Monitor de salud
    # ──────────────────────────────────────────────────────────────────────

    async def _monitor_health(self):
        while self.running:
            await asyncio.sleep(60)
            now = time.time()
            stale_price, stale_ticker = [], []

            with self.lock:
                symbols_snapshot = list(self.symbols)
                for symbol in symbols_snapshot:
                    entry = self.price_cache.get(symbol)
                    if entry is None or now - entry[1] > 120:
                        stale_price.append(symbol)
                    ticker = self.ticker_cache.get(symbol)
                    if ticker is None or now - ticker.ts > 120:
                        stale_ticker.append(symbol)

            if stale_price:
                print(f"⚠️ [precio] Sin actualización ({len(stale_price)}): "
                      f"{stale_price[:5]}{'…' if len(stale_price) > 5 else ''}")
            if stale_ticker:
                print(f"⚠️ [ticker24h] Sin actualización ({len(stale_ticker)}): "
                      f"{stale_ticker[:5]}{'…' if len(stale_ticker) > 5 else ''}")

            # Red de seguridad: si algún símbolo seguido quedó sin
            # suscribir (p.ej. un SUBSCRIBE perdido), se re-sincroniza
            # sin tocar la conexión.
            if stale_price and any(self._ws_by.values()) and self._loop is not None:
                try:
                    await self._sync_subscriptions()
                except Exception as e:
                    print(f"⚠️ [WS] re-sync de suscripciones falló: {e}")

    # ──────────────────────────────────────────────────────────────────────
    # Actualización dinámica de símbolos (sin reconectar)
    # ──────────────────────────────────────────────────────────────────────

    def _apply_symbols(self, new_symbols: list[str], purge_removed: bool):
        with self.lock:
            if new_symbols == self.symbols:
                return False
            removed = set(self.symbols) - set(new_symbols)
            self.symbols = new_symbols
            for sym in removed:
                self.book_cache.pop(sym, None)     # dato congelado: ya no hay stream que lo refresque
            if purge_removed and not _ALL_MARKET_ENABLED:
                # Sólo hace falta purgar si NO hay stream de mercado
                # completo. Con él, el símbolo sigue recibiendo precio
                # aunque deje de seguirse, así que el dato nunca se queda
                # congelado y purgarlo sería perder información útil.
                for sym in removed:
                    self.price_cache.pop(sym, None)
                    self.ticker_cache.pop(sym, None)
        return True

    def _schedule_sync(self):
        """Programa (con debounce) la re-sincronización de suscripciones en el
        loop del WS. Seguro desde cualquier hilo. NO cierra la conexión."""
        if not self.running or self._loop is None:
            return
        with self._sync_flag_lock:
            if self._sync_scheduled:
                return
            self._sync_scheduled = True
        try:
            asyncio.run_coroutine_threadsafe(self._debounced_sync(), self._loop)
        except Exception as e:
            with self._sync_flag_lock:
                self._sync_scheduled = False
            print(f"⚠️ [WS] no se pudo programar la suscripción: {e}")

    def update_symbols(self, symbols: list[str]):
        """Reemplaza la lista de símbolos seguidos y sincroniza las
        suscripciones EN CALIENTE (SUBSCRIBE/UNSUBSCRIBE), sin cerrar la
        conexión ni afectar a los precios de los demás símbolos."""
        new_symbols = sorted({s.upper() for s in symbols})
        self._check_limit(new_symbols)
        if not self._apply_symbols(new_symbols, purge_removed=True):
            return
        preview = new_symbols[:5]
        print(f"🔄 [WS] Símbolos seguidos → {len(new_symbols)} "
              f"({preview}{'…' if len(new_symbols) > 5 else ''})")
        self._schedule_sync()

    def ensure_symbols(self, symbols: Iterable[str]):
        """Añade símbolos a la lista seguida SIN quitar ninguno.

        Es lo que debe usar el executor al resolver el precio de entrada:
        `update_symbols` con una lista incompleta daría de baja los
        símbolos de las posiciones abiertas que no estuvieran en ella.
        """
        extra = {s.upper() for s in symbols}
        with self.lock:
            merged = sorted(set(self.symbols) | extra)
        self._check_limit(merged)
        if not self._apply_symbols(merged, purge_removed=False):
            return
        self._schedule_sync()

    # ──────────────────────────────────────────────────────────────────────
    # Getters – markPrice
    # ──────────────────────────────────────────────────────────────────────

    def get_price(self, symbol: str, max_age_s: float | None = None) -> float | None:
        """Último precio del contrato cacheado. Si se pasa `max_age_s`, un precio
        más viejo que ese umbral se considera no confiable y devuelve
        None, para que el llamador no opere con un dato obsoleto."""
        with self.lock:
            entry = self.price_cache.get(symbol.upper())
            if not entry:
                return None
            price, ts = entry
            if max_age_s is not None and (time.time() - ts) > max_age_s:
                return None
            return price

    def wait_for_price(self, symbol: str, timeout: float = 5.0,
                       max_age_s: float | None = None) -> float | None:
        """Espera BLOQUEANTE hasta que haya un precio fresco del símbolo.

        Despierta en cuanto entra el tick (Condition), no por sondeo.
        Pensado para llamarse desde el executor con `asyncio.to_thread`,
        para no bloquear su event loop.
        """
        symbol = symbol.upper()
        deadline = time.time() + timeout
        self.ensure_symbols([symbol])
        with self._price_cv:
            while True:
                entry = self.price_cache.get(symbol)
                if entry:
                    price, ts = entry
                    if max_age_s is None or (time.time() - ts) <= max_age_s:
                        return price
                remaining = deadline - time.time()
                if remaining <= 0:
                    return None
                self._price_cv.wait(timeout=min(remaining, 0.5))

    def get_mark_price(self, symbol: str, max_age_s: float | None = None) -> float | None:
        """Último mark price (respaldo cuando no hay bookTicker)."""
        entry = self.mark_cache.get(symbol.upper())
        if not entry:
            return None
        if max_age_s is not None and (time.time() - entry[1]) > max_age_s:
            return None
        return entry[0]

    def get_ticker_raw(self, symbol: str) -> Optional[TickerData]:
        """TickerData crudo (lectura atómica, sin lock: pensado para rutas calientes)."""
        return self.ticker_cache.get(symbol)

    def get_book_ticker(self, symbol: str, max_age_s: float | None = None) -> Optional[tuple[float, float]]:
        """(bid, ask) crudos del bookTicker en tiempo real, o None si no
        hay dato (o está más viejo que max_age_s)."""
        with self.lock:
            entry = self.book_cache.get(symbol.upper())
            if not entry:
                return None
            bid, ask, ts = entry
            if max_age_s is not None and (time.time() - ts) > max_age_s:
                return None
            return bid, ask

    def get_price_age(self, symbol: str) -> float | None:
        """Antigüedad en segundos del precio cacheado, o None si no hay."""
        with self.lock:
            entry = self.price_cache.get(symbol.upper())
            return (time.time() - entry[1]) if entry else None

    def get_all_prices(self) -> dict[str, float]:
        with self.lock:
            return {sym: v[0] for sym, v in self.price_cache.items()}

    # ──────────────────────────────────────────────────────────────────────
    # Getters – Ticker 24h
    # ──────────────────────────────────────────────────────────────────────

    def get_change_24h(self, symbol: str) -> float | None:
        with self.lock:
            t = self.ticker_cache.get(symbol.upper())
            return t.change_pct if t else None

    def get_ticker(self, symbol: str) -> dict | None:
        with self.lock:
            t = self.ticker_cache.get(symbol.upper())
            if t is None:
                return None
            return {
                "change_pct": t.change_pct,
                "change_abs": t.change_abs,
                "last_price": t.last_price,
                "high_24h":   t.high_24h,
                "low_24h":    t.low_24h,
                "volume_24h": t.volume_24h,
                "quote_vol":  t.quote_vol,
            }

    def get_all_changes_24h(self) -> dict[str, float]:
        with self.lock:
            result = {sym: t.change_pct for sym, t in self.ticker_cache.items()}
        return dict(sorted(result.items(), key=lambda x: x[1], reverse=True))

    def get_all_tickers(self) -> dict[str, dict]:
        with self.lock:
            return {
                sym: {
                    "change_pct": t.change_pct,
                    "change_abs": t.change_abs,
                    "last_price": t.last_price,
                    "high_24h":   t.high_24h,
                    "low_24h":    t.low_24h,
                    "volume_24h": t.volume_24h,
                    "quote_vol":  t.quote_vol,
                }
                for sym, t in self.ticker_cache.items()
            }

    # ──────────────────────────────────────────────────────────────────────
    # Utilidades
    # ──────────────────────────────────────────────────────────────────────

    def get_stale_symbols(self, max_age_seconds: int = 60) -> list[str]:
        now = time.time()
        with self.lock:
            return [
                s for s in self.symbols
                if now - self.price_cache.get(s, (0, 0))[1] > max_age_seconds
            ]

    def is_connected(self) -> bool:
        return self._ws_ready.is_set()

    def wait_until_connected(self, timeout: float = 10.0) -> bool:
        """Bloquea hasta que el socket esté listo y suscrito. Útil al
        arrancar, para no mandar la primera señal a ciegas."""
        return self._ws_ready.wait(timeout=timeout)

    def get_stats(self) -> dict:
        with self.lock:
            active_prices = len(self.price_cache)
            active_tickers = len(self.ticker_cache)
            total_symbols = len(self.symbols)
            subscribed = len(self._subscribed)

        return {
            "total_symbols":     total_symbols,
            "active_prices":     active_prices,
            "active_tickers":    active_tickers,
            "subscribed_streams": subscribed,
            "all_market_stream": _ALL_TICKER_STREAM if _ALL_MARKET_ENABLED else None,
            "connected":         self.is_connected(),
            "stale_symbols":     len(self.get_stale_symbols()),
            "book_ticks":        self.book_ticks,
            "mark_ticks":        self.mark_ticks,
            "ticker_ticks":      self.ticker_ticks,
            "connection_stats":  {r: self.connection_stats[r] for r in self._routes},
            "routes":            {r: {"url": _WS_ROUTE_URLS[r], "connected": self._ready_by[r].is_set(),
                                      "streams": len(self._subscribed_by[r])} for r in self._routes},
        }

    # ──────────────────────────────────────────────────────────────────────
    # Ciclo de vida
    # ──────────────────────────────────────────────────────────────────────

    def start(self):
        """Inicia la conexión WebSocket en un hilo propio."""
        if self.running:
            return
        self.running = True

        loop = asyncio.new_event_loop()
        self._loop = loop
        threading.Thread(target=loop.run_forever, daemon=True,
                         name="ws-price-cache").start()

        def submit(coro):
            self.tasks.append(asyncio.run_coroutine_threadsafe(coro, loop))

        for route in self._routes:
            submit(self._stream_loop(route))
        submit(self._monitor_health())
        if _PERIODIC_SCAN:
            submit(self._scan_loop())

        print(
            f"✅ WebSocket cache iniciado — {len(self.symbols)} símbolo(s) seguidos vía "
            f"{_RADAR_STREAM} (futuros: {' + '.join(_WS_ROUTE_URLS[r] for r in self._routes)})"
            f"{', + ' + _ALL_TICKER_STREAM if _ALL_MARKET_ENABLED else ''}"

            f"{f' (búsqueda de {_SCAN_WINDOW_S:g}s cada {_SCAN_SECS:g}s)' if _PERIODIC_SCAN else ''}"
        )

    def stop(self):
        print("🛑 Deteniendo WebSocket cache…")
        self.running = False

        for ws_obj in list(self._ws_by.values()):
            if ws_obj is not None and self._loop is not None:
                try:
                    asyncio.run_coroutine_threadsafe(ws_obj.close(), self._loop).result(timeout=5)
                except Exception:
                    pass

        for task in self.tasks:
            try:
                task.cancel()
            except Exception:
                pass

        if self._loop:
            self._loop.call_soon_threadsafe(self._loop.stop)

        with self._price_cv:
            self._price_cv.notify_all()

        print("✅ WebSocket cache detenido")


# ══════════════════════════════════════════════════════════════════════════
# Ejemplo / prueba rápida
# ══════════════════════════════════════════════════════════════════════════

if __name__ == "__main__":
    cache = SymbolWebSocketPriceCache([])
    cache.start()

    print("⏳ Esperando conexión…")
    cache.wait_until_connected(timeout=15)

    # Prueba del caso que fallaba: pedir un símbolo que NO estaba seguido
    # y medir cuánto tarda en haber precio.
    for sym in ("BMTUSDT", "BTCUSDT", "DOGEUSDT"):
        t0 = time.time()
        price = cache.wait_for_price(sym, timeout=10, max_age_s=5)
        dt = (time.time() - t0) * 1000
        print(f"  {sym:<12} → {price}   ({dt:.0f} ms)")

    try:
        while True:
            time.sleep(5)
            s = cache.get_stats()
            now = datetime.now().strftime("%H:%M:%S")
            print(f"[{now}] conectado={s['connected']} precios={s['active_prices']} "
                  f"streams={s['subscribed_streams']} obsoletos={s['stale_symbols']} "
                  f"reconexiones={sum(v['reconnects'] for v in s['connection_stats'].values())}")
    except KeyboardInterrupt:
        cache.stop()
