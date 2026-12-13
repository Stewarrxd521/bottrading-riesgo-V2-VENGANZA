import WS


def test_global_streams_only_during_scan_window():
    assert WS._PERIODIC_SCAN and WS._RADAR_STREAM == "ticker"
    c = WS.SymbolWebSocketPriceCache(["AAAUSDT"])
    assert c._routes == ("market",)
    radar = {"aaausdt@ticker"}
    assert c._desired_streams() == radar
    c._scan_active = True
    assert c._desired_streams() == radar | {WS._ALL_TICKER_STREAM}


def test_bookticker_goes_to_public_route_and_rest_to_market():
    assert WS._route_of("btcusdt@bookTicker") == "public"
    assert WS._route_of("btcusdt@depth@100ms") == "public"
    for st in ("btcusdt@ticker", "btcusdt@markPrice@1s", "!markPrice@arr", "!ticker@arr", "btcusdt@kline_1m"):
        assert WS._route_of(st) == "market"
    assert WS._WS_ROUTE_URLS["public"].endswith("/public/stream")
    assert WS._WS_ROUTE_URLS["market"].endswith("/market/stream")


def test_futures_last_price_beats_mark_when_book_is_silent(monkeypatch):
    monkeypatch.setattr(WS, "_RADAR_STREAM", "bookTicker")
    c = WS.SymbolWebSocketPriceCache(["AAAUSDT"])
    now = WS.time.time()
    # El mark nunca es una cotización operativa.
    c._dispatch_event({"e": "markPriceUpdate", "s": "AAAUSDT", "p": "100"}, now)
    assert c.get_price("AAAUSDT") is None
    # Llega el último precio negociado del contrato: manda sobre el mark.
    c._dispatch_event({"e": "24hrTicker", "s": "AAAUSDT", "c": "105", "P": "1", "p": "1", "o": "104"}, now)
    assert c.get_price("AAAUSDT") == 105.0
    c._dispatch_event({"e": "markPriceUpdate", "s": "AAAUSDT", "p": "99"}, now + 0.5)
    assert c.get_price("AAAUSDT") == 105.0
    # bookTicker fresco: manda el mid.
    c._dispatch_event({"s": "AAAUSDT", "b": "106", "a": "108"}, now + 1)
    assert c.get_price("AAAUSDT") == 107.0
    c._dispatch_event({"e": "markPriceUpdate", "s": "AAAUSDT", "p": "98"}, now + 1.5)
    c._dispatch_event({"e": "24hrTicker", "s": "AAAUSDT", "c": "103", "P": "1", "p": "1", "o": "104"}, now + 1.6)
    assert c.get_price("AAAUSDT") == 107.0
