import asyncio
import json

import pytest
import requests

from harbor_haze.common import load_config
from harbor_haze.streaming import producers
from harbor_haze.streaming.producers import (
    TOPIC_AIS,
    TOPIC_AIS_STATIC,
    Seen,
    airnow_bbox,
    aqs_site_id,
    handle_ais_frame,
    normalise_airnow,
    normalise_ais,
    normalise_nws,
    send_airnow_rows,
    send_nws_observation,
)

POSITION = {
    "MessageType": "PositionReport",
    "MetaData": {
        "MMSI": 367000001,
        "ShipName": "TEST",
        "latitude": 33.74,
        "longitude": -118.24,
        "time_utc": "2026-11-23 19:51:23.402591632 +0000 UTC",
    },
    "Message": {
        "PositionReport": {
            "UserID": 367000001,
            "Latitude": 33.74,
            "Longitude": -118.24,
            "Sog": 0.1,
            "Cog": 12.0,
            "TrueHeading": 511,
            "NavigationalStatus": 5,
        }
    },
}
STATIC = {
    "MessageType": "ShipStaticData",
    "MetaData": {"MMSI": 367000001, "time_utc": "2026-11-23 19:51:23.4 +0000 UTC"},
    "Message": {
        "ShipStaticData": {
            "Type": 71,
            "Name": "TEST SHIP   ",
            "Dimension": {"A": 200, "B": 50},
            "MaximumStaticDraught": 11.2,
            "ImoNumber": 9000001,
        }
    },
}


def test_position_report_is_flattened():
    topic, rec = normalise_ais(POSITION)
    assert topic == TOPIC_AIS
    assert rec["mmsi"] == 367000001 and rec["ts"] == "2026-11-23T19:51:23Z"
    assert (rec["lat"], rec["lon"], rec["status"]) == (33.74, -118.24, 5)


def test_static_data_goes_to_its_own_topic():
    topic, rec = normalise_ais(STATIC)
    assert topic == TOPIC_AIS_STATIC
    assert rec["vessel_type"] == 71 and rec["length"] == 250 and rec["vessel_name"] == "TEST SHIP"


def test_subscription_confirmation_is_skipped():
    assert normalise_ais({"MessageType": "SubscriptionConfirmation"}) is None


def test_airnow_site_ids_match_epa_format():
    assert aqs_site_id("840060374004") == "06-037-4004"
    assert aqs_site_id("060371302") == "06-037-1302"
    assert aqs_site_id(None) is None


def test_unknown_message_types_are_dropped():
    assert normalise_ais({"MessageType": "Interrogation", "MetaData": {"MMSI": 1}, "Message": {}}) is None


def test_airnow_prefers_raw_concentration():
    row = {
        "Latitude": 33.8,
        "Longitude": -118.2,
        "UTC": "2026-11-23T19:00",
        "Parameter": "PM2.5",
        "Unit": "UG/M3",
        "Value": 10.0,
        "RawConcentration": 12.5,
        "AQI": 52,
        "Category": 2,
        "SiteName": "Long Beach",
        "FullAQSCode": "840060374004",
    }
    rec = normalise_airnow(row)
    assert rec["value"] == 12.5 and rec["ts"] == "2026-11-23T19:00:00Z" and rec["site_id"] == "06-037-4004"
    row["RawConcentration"] = -999  # missing raw value: never fall back to the NowCast "Value"
    assert normalise_airnow(row)["value"] is None


def test_nws_reads_nested_values():
    props = {
        "timestamp": "2026-11-23T19:53:00+00:00",
        "temperature": {"value": 18.3},
        "windSpeed": {"value": 11.2},
        "windDirection": {"value": 270},
        "dewpoint": {"value": None},
    }
    rec = normalise_nws("KLGB", props)
    assert rec["temperature_c"] == 18.3 and rec["wind_direction_deg"] == 270 and rec["dew_point_c"] is None


def test_airnow_bbox_covers_the_monitor_radius():
    from harbor_haze.common import haversine_km

    cfg = load_config()
    c, km = cfg["study_area"]["center"], cfg["study_area"]["monitor_radius_km"]
    min_lon, min_lat, max_lon, max_lat = map(float, airnow_bbox(cfg).split(","))
    assert min_lon < c["lon"] < max_lon and min_lat < c["lat"] < max_lat
    # east-west half-width must reach the full radius (km -> degrees needs cos(lat))
    assert haversine_km(c["lat"], c["lon"], c["lat"], max_lon) >= km - 0.5


def test_seen_is_bounded():
    s = Seen(size=2)
    assert s.add("a") and s.add("b") and not s.add("a")
    s.add("c")  # evicts "a"
    assert s.add("a")


# --- failure handling (recorded-style messages, no network) ------------------------------------------------


class FakeSink:
    def __init__(self):
        self.msgs = []
        self.sent = 0

    def send(self, topic, key, value):
        self.sent += 1
        self.msgs.append((topic, key, value))

    def flush(self):
        pass


def airnow_row(utc="2026-11-24T07:00", raw=-999, aqi=-999, category=0):
    return {
        "Latitude": 33.7937,
        "Longitude": -118.171,
        "UTC": utc,
        "Parameter": "PM2.5",
        "Unit": "UG/M3",
        "Value": 9.1,
        "RawConcentration": raw,
        "AQI": aqi,
        "Category": category,
        "SiteName": "Long Beach Signal Hill",
        "FullAQSCode": "840060374009",
    }


def test_airnow_value_that_arrives_later_is_sent_again():
    seen, sink = Seen(), FakeSink()
    # first poll: the hour is there, its raw concentration is not yet
    assert send_airnow_rows([airnow_row()], seen, sink) == 1
    assert sink.msgs[-1][2]["value"] is None
    # next poll, same hour still missing: nothing new
    assert send_airnow_rows([airnow_row()], seen, sink) == 0
    # an hour or two later the value is filled in: sent again under the same (site, parameter, ts)
    assert send_airnow_rows([airnow_row(raw=11.4, aqi=47, category=1)], seen, sink) == 1
    assert sink.msgs[-1][2]["value"] == 11.4
    assert send_airnow_rows([airnow_row(raw=11.4, aqi=47, category=1)], seen, sink) == 0
    assert len(sink.msgs) == 2


@pytest.mark.parametrize("revised", [{"aqi": 48}, {"category": 2}])
def test_airnow_revised_aqi_or_category_is_sent_again(revised):
    seen, sink = Seen(), FakeSink()
    first = {"raw": 11.4, "aqi": 47, "category": 1}
    send_airnow_rows([airnow_row(**first)], seen, sink)
    assert send_airnow_rows([airnow_row(**{**first, **revised})], seen, sink) == 1


def test_seen_resends_a_value_that_changes_back():
    s = Seen()
    assert s.add("k", 1) and s.add("k", 2) and s.add("k", 1) and not s.add("k", 1)


def test_airnow_rows_that_are_not_objects_are_skipped():
    sink = FakeSink()
    rows = [None, "x", {"Parameter": "PM2.5"}, airnow_row(raw=8.0)]
    assert send_airnow_rows(rows, Seen(), sink) == 1


def test_airnow_body_that_is_not_a_list_raises_for_the_poll_loop():
    with pytest.raises(ValueError):
        send_airnow_rows({"WebServiceError": [{"Message": "maintenance"}]}, Seen(), FakeSink())


class FakeResponse:
    def __init__(self, body, status=200):
        self.body, self.status_code = body, status

    def raise_for_status(self):
        if self.status_code >= 400:
            raise requests.HTTPError(f"{self.status_code}")

    def json(self):
        if isinstance(self.body, Exception):
            raise self.body
        return self.body


@pytest.mark.parametrize(
    "response",
    [
        FakeResponse({"error": "down for maintenance"}),  # an object where a list is expected
        FakeResponse(None),
        FakeResponse(requests.exceptions.JSONDecodeError("bad", "<html>", 0)),
        FakeResponse([], status=503),
        requests.ConnectionError("no route"),
    ],
)
def test_airnow_failed_poll_does_not_end_the_process(monkeypatch, response):
    monkeypatch.setenv("AIRNOW_API_KEY", "test")

    def fake_get(*args, **kwargs):
        if isinstance(response, Exception):
            raise response
        return response

    monkeypatch.setattr(producers.requests, "get", fake_get)
    sink = FakeSink()
    producers.run_airnow(load_config(), sink, once=True)  # must return, not raise
    assert sink.msgs == []


@pytest.mark.parametrize("body", [{"error": "x"}, [], None, {"properties": None}, {"properties": []}])
def test_nws_failed_poll_does_not_end_the_process(monkeypatch, body):
    monkeypatch.setattr(producers.requests, "get", lambda *a, **k: FakeResponse(body))
    sink = FakeSink()
    producers.run_nws(load_config(), sink, once=True)
    assert sink.msgs == []


def test_nws_sends_each_observation_once():
    seen, sink = Seen(), FakeSink()
    body = {"properties": {"timestamp": "2026-11-24T07:53:00+00:00", "temperature": {"value": 14.0}}}
    assert send_nws_observation("KLGB", body, seen, sink)
    assert not send_nws_observation("KLGB", body, seen, sink)


BAD_FRAMES = [
    b"not json",
    b"[1, 2]",
    json.dumps({"MessageType": "PositionReport", "MetaData": {"MMSI": 1}, "Message": {}}),  # no time_utc
    json.dumps({**POSITION, "MetaData": {**POSITION["MetaData"], "MMSI": "abc"}}),  # MMSI not a number
    json.dumps({"MessageType": "PositionReport", "MetaData": None}),
    json.dumps({"error": "Api Key Is Not Valid"}),
]


@pytest.mark.parametrize("frame", BAD_FRAMES)
def test_bad_ais_frame_is_skipped(frame):
    sink = FakeSink()
    assert handle_ais_frame(frame, sink) is False
    assert sink.msgs == []


def test_good_ais_frame_is_sent():
    sink = FakeSink()
    assert handle_ais_frame(json.dumps(POSITION).encode(), sink)
    assert sink.msgs[0][0] == TOPIC_AIS and sink.msgs[0][1] == "367000001"


class Stop(BaseException):
    """Ends a producer loop from a test; not an Exception, so the producer lets it through."""


def run_with_timeout(coro, seconds=5):
    # a broken watchdog or retry loop then fails the test instead of hanging it
    return asyncio.run(asyncio.wait_for(coro, seconds))


CONFIRMATION = json.dumps({"MessageType": "SubscriptionConfirmation"})


class FakeSocket:
    """Sends its frames, then goes quiet without closing (the case that used to hang forever), or closes."""

    def __init__(self, frames, close=False):
        self.frames, self.close = list(frames), close

    async def __aenter__(self):
        return self

    async def __aexit__(self, *exc):
        return False

    async def send(self, data):
        pass

    async def recv(self):
        if self.frames:
            return self.frames.pop(0)
        if self.close:
            import websockets

            raise websockets.ConnectionClosedOK(None, None)
        await asyncio.sleep(3600)


def test_ais_silence_reconnects_and_bad_frames_do_not_stop_it(monkeypatch):
    import websockets

    monkeypatch.setenv("AISSTREAM_API_KEY", "test")
    cfg = load_config()
    cfg["live"]["aisstream"]["silence_seconds"] = 0.05
    connects = []

    def fake_connect(*args, **kwargs):
        connects.append(1)
        if len(connects) == 3:
            raise Stop
        if len(connects) == 2:
            raise OSError("connection refused")  # a failed reconnect is retried too
        return FakeSocket([CONFIRMATION, b"not json", *BAD_FRAMES, json.dumps(POSITION)])

    real_sleep = asyncio.sleep
    monkeypatch.setattr(websockets, "connect", fake_connect)
    monkeypatch.setattr(producers.asyncio, "sleep", lambda s: real_sleep(0 if s < 3600 else s))
    sink = FakeSink()
    with pytest.raises(Stop):
        run_with_timeout(producers.run_aisstream(cfg, sink))
    assert len(connects) == 3
    assert [m[0] for m in sink.msgs] == [TOPIC_AIS]


def test_ais_backoff_grows_until_data_flows(monkeypatch):
    """Every reconnect waits; the wait doubles while no data comes and drops back to 1 s once it does."""
    import websockets

    monkeypatch.setenv("AISSTREAM_API_KEY", "test")
    cfg = load_config()
    cfg["live"]["aisstream"]["silence_seconds"] = 0.05
    plan = [
        OSError("connection refused"),
        RuntimeError("unexpected handshake reply"),  # any error is retried, not only network ones
        FakeSocket([CONFIRMATION, json.dumps(POSITION)]),  # data flows, then silence
        FakeSocket([CONFIRMATION]),  # accepted but nothing sent: does not reset the wait
        FakeSocket([CONFIRMATION], close=True),  # the server closes the socket
        Stop(),
    ]

    def fake_connect(*args, **kwargs):
        step = plan.pop(0)
        if isinstance(step, BaseException):
            raise step
        return step

    waits = []
    real_sleep = asyncio.sleep

    def fake_sleep(s):
        if s < 3600:
            waits.append(s)
            return real_sleep(0)
        return real_sleep(s)

    monkeypatch.setattr(websockets, "connect", fake_connect)
    monkeypatch.setattr(producers.asyncio, "sleep", fake_sleep)
    with pytest.raises(Stop):
        run_with_timeout(producers.run_aisstream(cfg, FakeSink()))
    assert waits == [1, 2, 1, 2, 4]


def test_ais_without_key_exits_at_once(monkeypatch):
    import websockets

    def fake_connect(*args, **kwargs):
        raise Stop  # it tried to connect instead of exiting

    monkeypatch.delenv("AISSTREAM_API_KEY", raising=False)
    monkeypatch.setattr(websockets, "connect", fake_connect)
    with pytest.raises(SystemExit):
        asyncio.run(producers.run_aisstream(load_config(), FakeSink()))


class FullQueueProducer:
    def __init__(self, fail_times):
        self.fail_times, self.produced, self.polls = fail_times, [], []

    def produce(self, topic, **kwargs):
        if self.fail_times:
            self.fail_times -= 1
            raise BufferError("Local: Queue full")
        self.produced.append(topic)

    def poll(self, timeout):
        self.polls.append(timeout)


@pytest.mark.parametrize("fail_times, produced", [(1, [TOPIC_AIS]), (2, [])])
def test_full_producer_queue_waits_once_then_drops_without_raising(fail_times, produced):
    sink = producers.Sink(dry_run=True)
    sink.dry_run, sink.p = False, FullQueueProducer(fail_times)
    sink.send(TOPIC_AIS, "1", {"mmsi": 1})
    assert sink.p.produced == produced
    assert sink.p.polls[0] == 1
