"""Pure scheduling tests for the one-session adaptive warmer."""

from __future__ import annotations

import importlib.util
from pathlib import Path


ROOT = Path(__file__).resolve().parents[1]
SPEC = importlib.util.spec_from_file_location("eufy_warm", ROOT / "bridge/eufy_warm.py")
warmer = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(warmer)


def test_own_warmer_is_not_counted_as_external_viewer():
    streams = {
        "eufy_front": {"consumers": [{"format_name": "mpegts"}]},
        "eufy_shed": {"consumers": []},
        "other": {"consumers": [{}]},
    }
    assert warmer.external_consumer_counts(streams, "eufy_front", True) == {
        "eufy_front": 0,
        "eufy_shed": 0,
    }


def test_real_viewer_is_preserved_after_subtracting_warmer():
    streams = {"eufy_front": {"consumers": [{}, {}]}}
    assert warmer.external_consumer_counts(streams, "eufy_front", True) == {
        "eufy_front": 1
    }


def test_snapshot_keyframe_is_not_treated_as_a_live_viewer():
    streams = {
        "eufy_front": {
            "consumers": [
                {"format_name": "keyframe", "protocol": "http"},
                {"format_name": "jpeg", "protocol": "http"},
                {"format_name": "mjpeg", "protocol": "http"},
            ]
        }
    }
    assert warmer.external_consumer_counts(streams, None, False) == {
        "eufy_front": 0
    }


def test_current_stream_wins_a_tie_to_avoid_thrashing():
    counts = {"eufy_front": 1, "eufy_shed": 1}
    assert warmer.choose_stream(counts, "eufy_shed") == "eufy_shed"


def test_largest_demand_then_stable_name_wins():
    assert warmer.choose_stream(
        {"eufy_shed": 1, "eufy_gate": 2, "eufy_front": 2}, None
    ) == "eufy_front"
    assert warmer.choose_stream({"eufy_front": 0}, None) is None


def test_cross_process_preemption_hint_is_consumed(tmp_path, monkeypatch):
    monkeypatch.setenv("GO2RTC_USERNAME", "eufy")
    monkeypatch.setenv("GO2RTC_PASSWORD", "0123456789abcdef")
    marker = tmp_path / "preempt"
    monkeypatch.setenv("EUFY_SESSION_PREEMPT", str(marker))
    controller = warmer.AdaptiveWarmer(30)

    marker.touch()
    assert controller.consume_preempt_request() is True
    assert not marker.exists()
    assert controller.consume_preempt_request() is False


def _run_script(tmp_path, monkeypatch, frames):
    """Drive AdaptiveWarmer.run() through a scripted list of (time, streams)."""
    import asyncio

    monkeypatch.setenv("GO2RTC_USERNAME", "eufy")
    monkeypatch.setenv("GO2RTC_PASSWORD", "0123456789abcdef")
    monkeypatch.setenv("EUFY_SESSION_PREEMPT", str(tmp_path / "preempt"))
    controller = warmer.AdaptiveWarmer(300)
    clock = {"now": 0.0}
    monkeypatch.setattr(warmer.time, "monotonic", lambda: clock["now"])
    script = list(frames)
    started: list[tuple[float, str]] = []

    async def fake_fetch(session):
        if not script:
            controller.request_stop()
            return {}
        clock["now"], streams = script.pop(0)
        return streams

    async def fake_consume(session, stream):
        await asyncio.Event().wait()

    async def fake_wait(seconds):
        await asyncio.sleep(0)

    controller.fetch_streams = fake_fetch
    controller._consume = fake_consume
    controller.wait = fake_wait
    real_start = controller.start_warmer

    async def tracking_start(session, stream):
        started.append((clock["now"], stream))
        await real_start(session, stream)

    controller.start_warmer = tracking_start
    asyncio.run(controller.run())
    return started


def _viewer(fmt="rtsp"):
    return {"consumers": [{"format_name": fmt}]}


def test_short_preview_read_does_not_arm_a_lease(tmp_path, monkeypatch):
    frames = [(t, {"eufy_front": _viewer()}) for t in (0.0, 4.0, 8.0, 12.0)]
    frames += [(t, {"eufy_front": {"consumers": []}}) for t in (13.0, 60.0, 400.0)]
    assert _run_script(tmp_path, monkeypatch, frames) == []


def test_real_viewer_arms_a_lease_after_min_view(tmp_path, monkeypatch):
    frames = [(t, {"eufy_front": _viewer()}) for t in (0.0, 10.0, 19.0, 20.0, 30.0)]
    started = _run_script(tmp_path, monkeypatch, frames)
    assert started == [(20.0, "eufy_front")]
