import asyncio
import os
import tempfile

import pytest

_TMP = tempfile.mkdtemp(prefix="bot_test_")
os.environ.update({
    "BOT_AUTOSTART": "false",
    "EXECUTOR_URL": "",
    "PAPER_MODE": "true",
    "SETTINGS_FILE": os.path.join(_TMP, "settings.json"),
    "STATS_FILE": os.path.join(_TMP, "stats.jsonl"),
    "RECOVERY_FILE": os.path.join(_TMP, "recovery.json"),
    "STATE_FILE": os.path.join(_TMP, "state.json"),
    "UPSTASH_REDIS_REST_URL": "",
    "UPSTASH_REDIS_REST_TOKEN": "",
})

import app  # noqa: E402

SYM = "FOOUSDT"


@pytest.fixture(autouse=True)
def _settings(monkeypatch):
    monkeypatch.setattr(app, "DEFAULT_STOP_LOSS_USD", -8.0)
    monkeypatch.setattr(app, "TAKE_PROFIT_FRACTION", 0.14284)
    monkeypatch.setattr(app, "TP_OVERRIDES", {})
    monkeypatch.setattr(app, "REVENGE_ENABLED", True)
    monkeypatch.setattr(app, "REVENGE_MULT", 2.0)
    monkeypatch.setattr(app, "REVENGE_RECOVER_PCT", 50.0)
    monkeypatch.setattr(app, "REVENGE_SL_PCT", 100.0)
    monkeypatch.setattr(app, "REVENGE_DIRECTION", "opposite")
    monkeypatch.setattr(app, "REVENGE_SL_USD", -4.0)
    monkeypatch.setattr(app, "REVENGE_SL_MODE", "pct")
    monkeypatch.setattr(app, "UI_SETTINGS", {})


def _bot():
    b = app.TradingBot()
    b.store.writes_enabled = True
    return b


def _short(bot, entry=1.0, qty=5.0, notional=5.0, sl=-1.0, trade_id=7):
    pos = app.BotPosition(symbol=SYM, trade_id=trade_id, sl_usd=sl, sl_manual=True,
                          fills=[app.Fill(level=50, notional=notional, entry_price=entry, qty=qty)])
    bot.positions[SYM] = pos
    return pos


async def _close(bot, price, reason):
    ok = await bot._close_position(SYM, price, reason)
    while bot._bg_tasks:
        await asyncio.gather(*list(bot._bg_tasks))
    return ok


def test_sl_opens_revenge_long():
    bot = _bot()
    _short(bot)
    assert asyncio.run(_close(bot, 1.3, "SL"))          # pnl = -1.5
    rev = bot.positions[SYM]
    assert rev.side == "LONG" and rev.revenge and rev.revenge_of == 7
    assert rev.notional == pytest.approx(10.0)            # 5 × 2
    assert rev.target_usd() == pytest.approx(0.75)        # 50% de 1.5
    assert rev.sl_usd == pytest.approx(-3.0)              # 100% de (1.5 × 2)
    assert rev.sl_mode == "venganza" and rev.tp_mode == "venganza"
    assert bot.closed_trades[0]["revenge"] is False


def test_revenge_tp_closes_and_is_marked_in_history():
    bot = _bot()
    _short(bot)
    asyncio.run(_close(bot, 1.3, "SL"))
    rev = bot.positions[SYM]
    assert rev.unrealized_pnl(1.4) > 0                    # un long gana si sube
    assert rev.price_for_pnl(rev.sl_usd) < rev.avg_entry  # su SL está por debajo
    win_px = rev.avg_entry + 0.8 / rev.qty
    assert asyncio.run(_close(bot, win_px, "TP"))
    assert SYM not in bot.positions
    row = bot.closed_trades[0]
    assert row["revenge"] is True and row["side"] == "LONG" and row["reason"] == "TP"
    assert row["pnl"] == pytest.approx(0.8, rel=1e-6)
    assert bot.trade_stats[-1]["direction"] == "LONG" and bot.trade_stats[-1]["revenge"]


def test_revenge_sl_is_editable_and_applies_to_open_revenge():
    bot = _bot()
    _short(bot)
    asyncio.run(_close(bot, 1.3, "SL"))
    bot.set_default_stop_loss(-20.0)
    assert bot.positions[SYM].sl_usd == pytest.approx(-3.0)   # el SL global no la toca
    bot.set_revenge_settings(sl_pct=150)
    assert bot.positions[SYM].sl_usd == pytest.approx(-4.5)   # 150% de (1.5 × 2)
    bot.set_revenge_settings(sl_mode="usd", sl_usd=-2.5)        # SL fijo en USD
    assert bot.positions[SYM].sl_usd == -2.5
    bot.set_revenge_settings(sl_mode="pct")
    assert bot.positions[SYM].sl_usd == pytest.approx(-4.5)


def test_fixed_usd_sl_mode_on_open(monkeypatch):
    monkeypatch.setattr(app, "REVENGE_SL_MODE", "usd")
    bot = _bot()
    _short(bot)
    asyncio.run(_close(bot, 1.3, "SL"))
    assert bot.positions[SYM].sl_usd == -4.0


def test_losing_revenge_does_not_chain():
    bot = _bot()
    _short(bot)
    asyncio.run(_close(bot, 1.3, "SL"))
    rev = bot.positions[SYM]
    lose_px = rev.avg_entry + (rev.sl_usd - 0.1) / rev.qty
    assert asyncio.run(_close(bot, lose_px, "SL"))
    assert SYM not in bot.positions


def test_winning_close_does_not_trigger_revenge():
    bot = _bot()
    _short(bot)
    asyncio.run(_close(bot, 0.8, "TP"))
    assert SYM not in bot.positions


def test_manual_losing_close_triggers_revenge():
    bot = _bot()
    _short(bot)
    asyncio.run(_close(bot, 1.3, "MANUAL"))
    assert bot.positions[SYM].revenge and bot.positions[SYM].side == "LONG"


def test_bulk_close_does_not_trigger_revenge():
    bot = _bot()
    _short(bot)
    asyncio.run(bot._close_position(SYM, 1.3, "MANUAL", allow_revenge=False))
    assert SYM not in bot.positions


def test_same_direction_and_custom_mult(monkeypatch):
    monkeypatch.setattr(app, "REVENGE_DIRECTION", "same")
    monkeypatch.setattr(app, "REVENGE_MULT", 11.0)
    monkeypatch.setattr(app, "REVENGE_RECOVER_PCT", 64.0)
    monkeypatch.setattr(app, "REVENGE_SL_PCT", 150.0)
    bot = _bot()
    _short(bot, qty=0.24 / 0.3, sl=-0.2)                  # pnl = -0.24 al subir a 1.3
    asyncio.run(_close(bot, 1.3, "SL"))
    rev = bot.positions[SYM]
    assert rev.side == "SHORT" and rev.revenge
    assert rev.notional == pytest.approx(55.0)
    assert rev.target_usd() == pytest.approx(0.24 * 0.64)
    assert rev.sl_usd == pytest.approx(-0.24 * 11 * 1.5)  # −3.96
    assert rev.unrealized_pnl(rev.avg_entry * 0.9) > 0    # un short gana si baja
    row_px = rev.avg_entry - 0.2 / rev.qty
    assert asyncio.run(_close(bot, row_px, "TP"))
    assert bot.closed_trades[0]["revenge"] and bot.closed_trades[0]["side"] == "SHORT"


def test_revenge_side_helper(monkeypatch):
    monkeypatch.setattr(app, "REVENGE_DIRECTION", "opposite")
    assert app.revenge_side("SHORT") == "LONG" and app.revenge_side("LONG") == "SHORT"
    monkeypatch.setattr(app, "REVENGE_DIRECTION", "same")
    assert app.revenge_side("SHORT") == "SHORT"


def test_disabled_revenge(monkeypatch):
    monkeypatch.setattr(app, "REVENGE_ENABLED", False)
    bot = _bot()
    _short(bot)
    asyncio.run(_close(bot, 1.3, "SL"))
    assert SYM not in bot.positions


def test_recover_pct_and_mult_are_used(monkeypatch):
    monkeypatch.setattr(app, "REVENGE_MULT", 1.0)
    monkeypatch.setattr(app, "REVENGE_RECOVER_PCT", 120.0)
    bot = _bot()
    _short(bot)
    asyncio.run(_close(bot, 1.3, "SL"))
    rev = bot.positions[SYM]
    assert rev.notional == pytest.approx(5.0)
    assert rev.target_usd() == pytest.approx(1.8)


def test_no_tranches_added_to_revenge():
    bot = _bot()
    _short(bot)
    asyncio.run(_close(bot, 1.3, "SL"))
    assert not asyncio.run(bot._ensure_short(SYM, 75, 5, 1.3, 80))


def test_tp_per_tranche_and_manual(monkeypatch):
    pos = app.BotPosition(symbol=SYM, fills=[
        app.Fill(level=50, notional=5, entry_price=1, qty=5),
        app.Fill(level=75, notional=5, entry_price=1, qty=5)])
    assert pos.target_usd() == pytest.approx(10 * 0.14284)
    monkeypatch.setattr(app, "TP_OVERRIDES", {2: 3.0})
    assert pos.target_usd() == 3.0 and pos.tp_mode == "tramo fijo"
    pos.tp_manual, pos.tp_manual_usd = True, 1.1
    assert pos.target_usd() == 1.1 and pos.tp_mode == "manual"


def test_tp_config_rows():
    bot = _bot()
    bot.set_tp_settings(fraction=0.2, tranche=3, tranche_tp=4.0)
    rows = bot.tp_config()["tranches"]
    assert rows[0]["tp"] == pytest.approx(5 * 0.2)
    assert rows[2]["tp"] == 4.0 and rows[2]["auto"] == pytest.approx(20 * 0.2)
    bot.set_tp_settings(tranche=3, clear_tranche=True)
    assert bot.tp_config()["tranches"][2]["override"] is None


def test_settings_survive_recovery_doc():
    bot = _bot()
    bot.set_revenge_settings(enabled=True, mult=11, recover_pct=100, sl_pct=150, direction="same",
                             sl_mode="usd", sl_usd=-6)
    bot.set_tp_settings(tranche=2, tranche_tp=1.5)
    doc, _ = bot._recovery_doc()
    app.REVENGE_RECOVER_PCT, app.TP_OVERRIDES = 50.0, {}
    app.REVENGE_MULT, app.REVENGE_SL_PCT, app.REVENGE_DIRECTION = 1.0, 100.0, "opposite"
    import json
    bot._apply_recovery(json.loads(json.dumps(doc)), [], "test")
    assert app.REVENGE_RECOVER_PCT == 100.0 and app.TP_OVERRIDES == {2: 1.5}
    assert app.REVENGE_MULT == 11.0 and app.REVENGE_SL_PCT == 150.0 and app.REVENGE_DIRECTION == "same"
    assert app.REVENGE_SL_MODE == "usd" and app.REVENGE_SL_USD == -6.0


def test_revenge_position_survives_recovery():
    bot = _bot()
    _short(bot)
    asyncio.run(_close(bot, 1.3, "SL"))
    doc, _ = bot._recovery_doc()
    import json
    pos = bot._position_from_dict(json.loads(json.dumps(doc))["positions"][SYM])
    assert pos.revenge and pos.revenge_base == pytest.approx(3.0)
    pos.refresh_auto_sl()
    assert pos.sl_usd == pytest.approx(-3.0)


def test_api_routes():
    app.bot.store.writes_enabled = True
    c = app.app.test_client()
    r = c.post("/api/set-revenge", json={"enabled": True, "mult": 11, "recover_pct": 120,
                                         "sl_pct": 150, "direction": "same"})
    assert r.get_json() == {"ok": True, "enabled": True, "mult": 11.0, "recover_pct": 120.0,
                            "sl_pct": 150.0, "sl_usd": -4.0, "sl_mode": "pct", "direction": "same"}
    r = c.post("/api/set-revenge", json={"sl_mode": "usd", "sl_usd": -3}).get_json()
    assert r["sl_mode"] == "usd" and r["sl_usd"] == -3.0
    assert c.post("/api/set-revenge", json={"sl_usd": 2}).status_code == 400
    assert c.post("/api/set-revenge", json={"sl_mode": "x"}).status_code == 400
    assert c.post("/api/set-revenge", json={"recover_pct": -5}).status_code == 400
    assert c.post("/api/set-revenge", json={"sl_pct": 0}).status_code == 400
    assert c.post("/api/set-revenge", json={"mult": 500}).status_code == 400
    assert c.post("/api/set-revenge", json={"direction": "arriba"}).status_code == 400
    assert c.post("/api/set-revenge", json={"direction": "opposite"}).get_json()["direction"] == "opposite"
    assert c.post("/api/set-tp-config", json={"tranche": 1, "tp_usd": 0.9}).get_json()["ok"]
    assert c.post("/api/set-tp-config", json={"tranche": 99, "tp_usd": 1}).status_code == 400
    app.bot.positions[SYM] = app.BotPosition(symbol=SYM, fills=[
        app.Fill(level=50, notional=5, entry_price=1, qty=5)])
    assert c.post(f"/api/set-tp/{SYM}", json={"tp_usd": 2.2}).get_json()["ok"]
    assert app.bot.positions[SYM].target_usd() == 2.2
    assert c.post(f"/api/set-tp/{SYM}", json={"auto": True}).get_json()["ok"]
    assert app.bot.positions[SYM].target_usd() == 0.9
    assert c.post(f"/api/set-tp/{SYM}", json={"tp_usd": -1}).status_code == 400
    snap = c.get("/api/status").get_json()
    assert snap["revenge"]["recover_pct"] == 120.0
    assert snap["positions"][0]["tp_mode"] == "tramo fijo"
    app.bot.positions.clear()


def test_status_is_gzipped_for_browsers():
    import gzip, json
    c = app.app.test_client()
    r = c.get("/api/status", headers={"Accept-Encoding": "gzip, deflate, br"})
    assert r.headers.get("Content-Encoding") == "gzip"
    body = gzip.decompress(r.get_data())
    assert "positions" in json.loads(body)
    assert c.get("/api/status").headers.get("Content-Encoding") is None


def test_prune_drops_kline_streams_of_symbols_leaving_radar():
    class _T:
        def __init__(self, pct): self.change_pct = pct

    class _PC:
        ticker_cache = {"HOTUSDT": _T(40.0), "COLDUSDT": _T(1.0), SYM: _T(1.0)}
        def update_symbols(self, syms): self.syms = syms

    class _KC:
        dropped = []
        def drop_symbols(self, syms): self.dropped.extend(syms)

    bot = _bot()
    _short(bot)                                            # SYM tiene posición: no se da de baja
    bot.price_cache, bot.kline_cache = _PC(), _KC()
    bot.watch = frozenset({"HOTUSDT", "COLDUSDT", SYM})
    bot._prune_watch()
    assert bot.kline_cache.dropped == ["COLDUSDT"]
    assert bot.watch == {"HOTUSDT", SYM}


def test_gzip_respects_q0():
    c = app.app.test_client()
    r = c.get("/api/status", headers={"Accept-Encoding": "gzip;q=0, br"})
    assert r.headers.get("Content-Encoding") is None


def test_executor_url_hot_swap(monkeypatch):
    app.bot.store.writes_enabled = True
    monkeypatch.setattr(app, "EXECUTOR_URL", "")
    c = app.app.test_client()
    r = c.post("/api/set-executor", json={"url": " https://nuevo-executor.onrender.com/ "})
    assert r.get_json() == {"ok": True, "executor_url": "https://nuevo-executor.onrender.com"}
    assert app.bot.executor.config.executor_url == "https://nuevo-executor.onrender.com"
    assert app.UI_SETTINGS["executor_url"] == "https://nuevo-executor.onrender.com"
    assert c.get("/api/status").get_json()["executor_url"] == "https://nuevo-executor.onrender.com"
    assert c.post("/api/set-executor", json={"url": "ftp://x"}).status_code == 400
    assert c.post("/api/set-executor", json={"url": ""}).get_json()["executor_url"] == ""
    assert app.bot.executor.config.executor_url == ""
    assert c.post("/api/test-executor").get_json()["ok"] is False


def test_futures_price_expires_even_with_fresh_mark(monkeypatch):
    import WS
    bot = _bot()
    pc = bot.price_cache = WS.SymbolWebSocketPriceCache([SYM])
    now = WS.time.time()
    pc._dispatch_event({"e": "24hrTicker", "s": SYM, "c": "105"}, now)
    assert bot._price_for(SYM) == 105
    monkeypatch.setattr(WS.time, "time", lambda: now + 30)
    pc._dispatch_event({"e": "markPriceUpdate", "s": SYM, "p": "100"}, now + 30)
    assert bot._price_for(SYM) is None
    assert bot._display_price(SYM) == 105
    with pytest.raises(RuntimeError, match="Todavía no hay precio"):
        asyncio.run(bot.close_position_manual(SYM))
