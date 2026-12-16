import unittest
from unittest.mock import patch

from gateway import Situation
from live_flow import FlowMonitor


class FastLatencyTest(unittest.TestCase):
    cfg = dict(scenarioId="demo", runId="run1", workTopic="work.run1", livePace=2)
    published = 1_800_000_000_000
    # At 2x the recording clock can already be ahead of the gateway clock.
    event_us = (published + 12_000) * 1000
    image = "a" * 64 + ".jpg"

    def raw(self, **fields):
        data = dict(runId="run1", clipId="c1", index=9, time=self.event_us, media=self.image)
        data.update(fields)
        return dict(topic="nav.image.v1", journal="raw_frame", ts=self.published, data=data)

    def receive_tracks(self, state):
        data = dict(scenarioId="demo", runId="run1", clipId="c1", frameIndex=9,
                    eventTimeUs=self.event_us, frameRef="/frames/" + self.image,
                    detectionStatus="ok", inferenceUs=115_000, tracks=[])
        with patch("gateway.time.time_ns", return_value=(self.published + 337) * 1_000_000):
            state.accept(dict(topic="sink.slow.v1", journal="tracks", ts=self.published + 270, data=data))

    def test_double_speed_uses_publish_and_gateway_receive_times(self):
        state = Situation(self.cfg)
        state.accept_raw(self.raw())
        self.receive_tracks(state)
        self.assertEqual(state.events[-1][1]["frame"]["fastLatencyMs"], 337)
        self.assertEqual(state.snapshot()["frames"][0]["fastLatencyMs"], 337)

    def test_late_raw_patches_original_frame_with_original_receipt_time(self):
        state = Situation(self.cfg)
        self.receive_tracks(state)
        self.assertIsNone(state.snapshot()["frames"][0].get("fastLatencyMs"))
        with patch("gateway.time.time_ns", return_value=(self.published + 900) * 1_000_000):
            state.accept_raw(self.raw())
        patches = [p for _, event in state.events for p in event.get("framePatches", [])]
        self.assertEqual(len(patches), 1)
        p = patches[0]
        self.assertEqual((p["clipId"], p["frame"], p["eventTimeUs"]), ("c1", 9, self.event_us))
        self.assertEqual(p["changes"]["fastLatencyMs"], 337)
        self.assertEqual(state.snapshot()["frames"][0]["fastLatencyMs"], 337)

    def test_different_input_cannot_supply_latency(self):
        for mismatch in (dict(runId="old"), dict(clipId="c2"), dict(index=10),
                         dict(time=self.event_us + 1), dict(media="b" * 64 + ".jpg")):
            with self.subTest(mismatch=mismatch):
                state = Situation(self.cfg)
                state.accept_raw(self.raw(**mismatch))
                self.receive_tracks(state)
                self.assertIsNone(state.snapshot()["frames"][0].get("fastLatencyMs"))

    def test_invalid_or_future_publish_time_is_unavailable(self):
        for ts in (None, 0, -1, True, "bad", self.published + 500):
            with self.subTest(ts=ts):
                state = Situation(self.cfg)
                state.accept_raw(dict(self.raw(), ts=ts))
                self.receive_tracks(state)
                self.assertIsNone(state.snapshot()["frames"][0].get("fastLatencyMs"))

    def test_historical_frame_keeps_its_sample(self):
        state = Situation(self.cfg)
        state.update_flow(dict(baseStride=5))
        self.receive_tracks(state)
        state.update_flow(dict(baseStride=8))
        snap = state.snapshot()
        self.assertEqual(snap["flow"]["baseStride"], 8)
        self.assertEqual(snap["frames"][0]["flow"]["baseStride"], 5)


class FlowMonitorTest(unittest.TestCase):
    def setUp(self):
        self.observer = FlowMonitor(dict(runId="demo", liveAdaptiveSampling=True,
                                         liveCoordinator=True, liveCatchupStride=4))
        self.job = "a" * 32
        self.h = dict(session=dict(jobId=self.job, runId="demo"), jobId=self.job, fresh=True,
                      observedAt=1000, groups={})
        self.values = dict(liveBaseStride=6, liveFramesCatchupDropped=100, liveFramesExpired=33)

        def read(url):
            if url.endswith("/api/hardware"):
                return self.h
            if url.endswith("/jobs/" + self.job):
                return dict(vertices=[dict(id="gate", name="Live sampling and pairing")])
            if "/vertices/gate/subtasks/0/metrics" in url:
                return [dict(id="op." + k, value=str(v)) for k, v in self.values.items()]
            self.fail(url)
        self.observer.read = read

    def move(self, lane, old, new):
        task = dict(status="RUNNING", subtask=0, attempt=0)
        main = dict(id=old, state="running", tasks=[task])
        self.h["groups"][lane] = [main]
        self.observer.sample()
        self.h["observedAt"] += 1000
        main.update(state="offline", tasks=[])
        self.assertEqual(self.observer.sample()["switching"], [lane])
        self.h["observedAt"] += 4200
        self.h["groups"][lane] = [dict(id=new, state="running", tasks=[dict(task, attempt=1)])]
        return self.observer.sample()

    def test_measure_migration_and_ignore_previous_job(self):
        for lane in ("detector", "decoder"):
            latest = self.move(lane, lane+"-1", lane+"-2")
            self.assertEqual(latest["lastTakeover"]["durationMs"], 4200)
            self.assertEqual(latest["lastTakeover"]["lane"], lane)
            self.assertFalse(latest["switching"])
            self.h["observedAt"] += 1500
        self.h["session"]["runId"] = "previous"
        self.assertEqual(self.observer.sample(), {})

    def test_same_node_is_not_a_takeover(self):
        self.assertIsNone(self.move("decoder", "decoder-2", "decoder-2")["lastTakeover"])

    def test_bridge_samples(self):
        self.values.update(liveBridgeIntervalUs=240000, liveFramesBridged=1)
        self.observer.sample()
        self.values["liveFramesBridged"] += 3
        result = self.observer.sample()
        self.assertEqual((result["bridged"], result["bridgeIntervalUs"]), (3, 240000))
        self.assertEqual(self.observer.sample()["bridged"], 0)

    def test_use_delta_and_dynamic_stride_not_historical_drop_total(self):
        self.assertNotIn("catchupDropped", self.observer.sample())
        self.assertEqual(self.observer.sample()["catchupDropped"], 0)
        self.values["liveFramesCatchupDropped"] += 7
        sample = self.observer.sample()
        self.assertEqual((sample["catchupDropped"], sample["catchupStride"]), (7, 6))
        self.values.update(liveBaseStride=2, liveFramesCatchupDropped=1)
        self.assertNotIn("catchupDropped", self.observer.sample())
        self.values["liveFramesCatchupDropped"] += 2
        self.assertEqual(self.observer.sample()["catchupStride"], 4)


if __name__ == "__main__":
    unittest.main()
