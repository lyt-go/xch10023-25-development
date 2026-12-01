"""额度候补契约：候补建立条件、放行机会单次兑现、逾期/交回后的接手人。

所有用例通过真实 ASGI 路由调用，只在临时目录里落盘，并冻结时间以便在
放行期限的边界上核对两个值班节点分别看到什么。
"""

import json
import os
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

from app.main import app
from app.store import store


class Caller:
    def __init__(self, test: unittest.TestCase):
        self.test = test
        self.clock = 1_000_000.0
        self.patch = test.enterContext(
            patch("app.dispatch_waitlist.time.time", side_effect=self.now)
        )

    def now(self):
        return self.clock

    async def _call(self, method, path, payload=None, query=""):
        from urllib.parse import quote

        body = b"" if payload is None else json.dumps(payload).encode()
        encoded = quote(query, safe="=&")
        raw = f"{path}?{query}".encode()
        scope = {
            "type": "http",
            "asgi": {"version": "3.0"},
            "http_version": "1.1",
            "method": method,
            "scheme": "http",
            "root_path": "",
            "path": path,
            "raw_path": raw.split(b"?")[0],
            "query_string": encoded.encode(),
            "headers": [
                (b"content-type", b"application/json"),
                (b"content-length", str(len(body)).encode()),
            ],
            "client": ("test", 1),
            "server": ("test", 80),
        }
        messages = []
        delivered = False

        async def receive():
            nonlocal delivered
            if delivered:
                return {"type": "http.disconnect"}
            delivered = True
            return {"type": "http.request", "body": body, "more_body": False}

        async def send(message):
            messages.append(message)

        await app(scope, receive, send)
        status = next(
            m["status"] for m in messages if m["type"] == "http.response.start"
        )
        data = b"".join(
            m.get("body", b"")
            for m in messages
            if m["type"] == "http.response.body"
        )
        return status, json.loads(data) if data else None

    def call(self, method, path, payload=None, query=""):
        import asyncio

        return asyncio.run(self._call(method, path, payload, query))

    def ok(self, method, path, payload=None, query=""):
        status, data = self.call(method, path, payload, query)
        self.test.assertLess(status, 300, data)
        return data

    def rejected(self, method, path, payload=None):
        status, data = self.call(method, path, payload)
        self.test.assertGreaterEqual(status, 400, data)
        return status, data

    def enqueue(self, reference, message="内容"):
        return self.ok("POST", "/api/dispatch/jobs",
                       {"reference": reference, "message": message})

    def quota(self, window, quota, active=True):
        return self.ok("PUT", f"/api/dispatch/windows/{window}/quota",
                       {"quota": quota, "active": active})

    def wait(self, window, node):
        return self.ok("POST", "/api/dispatch/waitlist",
                       {"window": window, "node": node})

    def window(self, window):
        return self.ok("GET", f"/api/dispatch/windows/{window}")

    def waitlist(self, waitlist_id):
        return self.ok("GET", f"/api/dispatch/waitlist/{waitlist_id}")

    def redeem(self, token, node=None):
        return self.call("POST", f"/api/dispatch/opportunities/{token}/redeem",
                         {"node": node})

    def return_offer(self, token, node, reason="临时无法办理"):
        return self.call("POST", f"/api/dispatch/opportunities/{token}/return",
                         {"node": node, "reason": reason})


class WaitlistTestCase(unittest.TestCase):
    def setUp(self):
        temp = self.enterContext(tempfile.TemporaryDirectory())
        self.enterContext(patch.dict(
            os.environ, {"DISPATCH_DB": str(Path(temp) / "queue.db")}
        ))
        self.enterContext(
            patch.object(store, "path", Path(temp) / "workbench.db")
        )
        store.initialize()
        self.client = Caller(self)


class WaitlistFormationTests(WaitlistTestCase):
    def test_empty_queue_does_not_create_waitlist(self):
        self.client.quota("W25", 0)
        status, body = self.client.rejected(
            "POST", "/api/dispatch/waitlist", {"window": "W25", "node": "N25-A"}
        )
        self.assertEqual(status, 409)
        self.assertIn("没有待领投递", body["detail"])
        self.assertEqual(self.client.window("W25")["waiting"], [])
        self.assertEqual(self.client.ok("GET", "/api/dispatch/waitlist"), [])

    def test_waitlist_requires_exhausted_quota(self):
        self.client.quota("W25", 1)
        self.client.enqueue("J25")
        status, body = self.client.rejected(
            "POST", "/api/dispatch/waitlist", {"window": "W25", "node": "N25-A"}
        )
        self.assertEqual(status, 409)
        self.assertIn("仍有可用额度", body["detail"])
        self.assertEqual(self.client.window("W25")["waiting"], [])

    def test_delivery_held_by_duty_node_is_not_waitlist_work(self):
        # 已被值班节点领走的投递不再算“待领来件”：既不建立候补，也提示区别。
        self.client.quota("W25", 0)
        self.client.enqueue("J25")
        self.client.ok("POST", "/api/dispatch/claim", {"worker": "duty-1"})
        status, body = self.client.rejected(
            "POST", "/api/dispatch/waitlist", {"window": "W25", "node": "N25-A"}
        )
        self.assertEqual(status, 409)
        self.assertIn("没有待领投递", body["detail"])
        state = self.client.window("W25")
        # 值班节点仍能区分：有来件（pending=1），但当前被租约占住、不可领。
        self.assertEqual(state["queue"], {"pending": 1, "available": 0, "leased": 1})

    def test_two_nodes_queue_in_arrival_order(self):
        self.client.enqueue("J25")
        self.client.quota("W25", 0)
        first = self.client.wait("W25", "N25-A")
        second = self.client.wait("W25", "N25-B")
        self.assertEqual((first["seq"], second["seq"]), (1, 2))
        waiting = self.client.window("W25")["waiting"]
        self.assertEqual([row["node"] for row in waiting], ["N25-A", "N25-B"])

    def test_same_node_cannot_queue_twice(self):
        self.client.enqueue("J25")
        self.client.quota("W25", 0)
        self.client.wait("W25", "N25-A")
        status, body = self.client.rejected(
            "POST", "/api/dispatch/waitlist", {"window": "W25", "node": "N25-A"}
        )
        self.assertEqual(status, 409)
        self.assertIn("已在该时段候补", body["detail"])

    def test_stopped_window_rejects_new_entries_but_keeps_history(self):
        self.client.enqueue("J25")
        self.client.quota("W25", 0)
        entry = self.client.wait("W25", "N25-A")
        self.client.ok("POST", "/api/dispatch/windows/W25/stop")
        status, _ = self.client.rejected(
            "POST", "/api/dispatch/waitlist", {"window": "W25", "node": "N25-B"}
        )
        self.assertEqual(status, 409)
        history = self.client.waitlist(entry["id"])
        self.assertEqual(history["entry"]["node"], "N25-A")
        self.assertEqual(self.client.window("W25")["active"], False)


class OfferBoundaryTests(WaitlistTestCase):
    """W25 已有两个候补，主管新增一份额度时的期限边界。"""

    def setUp(self):
        super().setUp()
        self.client.enqueue("J25")
        self.client.quota("W25", 0)
        self.first = self.client.wait("W25", "N25-A")
        self.second = self.client.wait("W25", "N25-B")
        # 只放出一份新额度：最早的候补拿到唯一机会。
        state = self.client.quota("W25", 1)
        self.assertEqual(len(state["opportunities"]), 1)
        self.offer = state["opportunities"][0]
        self.assertEqual(self.offer["node"], "N25-A")
        self.assertEqual(self.offer["status"], "待领取")

    def test_only_one_node_can_hold_the_released_quota(self):
        state = self.client.window("W25")
        self.assertEqual(state["available"], 0)
        self.assertEqual(state["held"], 1)
        self.assertEqual(
            [row["status"] for row in state["waiting"]],
            ["已放行", "候补中"],
        )

    def test_both_nodes_can_see_who_may_still_act(self):
        first_view = self.client.waitlist(self.first["id"])
        second_view = self.client.waitlist(self.second["id"])
        self.assertEqual(first_view["entry"]["status"], "已放行")
        self.assertEqual([o["token"] for o in first_view["opportunities"]],
                         [self.offer["token"]])
        self.assertEqual(second_view["entry"]["status"], "候补中")
        self.assertEqual(second_view["opportunities"], [])
        roster = self.client.ok("GET", "/api/dispatch/waitlist",
                                query="window=W25")
        self.assertEqual(
            {(row["id"], row["status"]) for row in roster},
            {(self.first["id"], "已放行"), (self.second["id"], "候补中")},
        )

    def test_boundary_retry_and_second_arrival_share_one_opportunity(self):
        # 第一位在放行期限附近重试；第二位同时来领；上一时段的释放记录迟到。
        self.client.clock = self.offer["deadline"]
        late_release = self.client.ok(
            "POST", "/api/dispatch/windows/W24/release",
            {"event": "W24-closed-07", "amount": 3},
        )
        self.assertEqual(late_release["window"], "W24")
        self.assertEqual(len(late_release["opportunities"]), 0)
        self.assertEqual(self.client.quota("W25", 1)["available"], 0)

        # 期限边界上重试：机会已到截止时刻，第一位不能再用。
        status, body = self.client.redeem(self.offer["token"], "N25-A")
        self.assertEqual(status, 409)
        self.assertIn("逾期", body["detail"])

        # 额度顺延给第二位，但只能兑现一次。
        state = self.client.window("W25")
        handed = state["opportunities"][1]
        self.assertEqual(handed["node"], "N25-B")
        first_view = self.client.waitlist(self.first["id"])
        self.assertEqual(first_view["entry"]["status"], "已逾期")
        self.assertEqual(first_view["successor"]["node"], "N25-B")

        # 第一位重放拿不到投递；第二位的同一份机会只能成功一次。
        status, _ = self.client.redeem(self.offer["token"], "N25-A")
        self.assertEqual(status, 409)
        payload = self.client.ok(
            "POST", f"/api/dispatch/opportunities/{handed['token']}/redeem",
            {"node": "N25-B"},
        )
        self.assertEqual(payload["opportunity"]["status"], "已兑现")
        status, _ = self.client.redeem(handed["token"], "N25-B")
        self.assertEqual(status, 409)

        # 两个节点都能查到最终状态与投递去向。
        final_first = self.client.waitlist(self.first["id"])
        final_second = self.client.waitlist(self.second["id"])
        self.assertEqual(final_first["entry"]["status"], "已逾期")
        self.assertEqual(final_first["successor"]["node"], "N25-B")
        self.assertEqual(final_second["entry"]["status"], "已领取")
        self.assertEqual(final_second["entry"]["delivery_id"],
                         payload["lease"]["id"])
        state = self.client.window("W25")
        self.assertEqual(state["consumed"], 1)
        self.assertEqual(state["available"], 0)

    def test_only_the_offered_node_can_redeem(self):
        status, body = self.client.redeem(self.offer["token"], "N25-B")
        self.assertEqual(status, 409)
        self.assertIn("不属于此节点", body["detail"])
        # 第二位不能借第一位的 token 抢先领取，机会仍在第一位手里。
        state = self.client.window("W25")
        self.assertEqual(state["opportunities"][0]["status"], "待领取")
        self.assertEqual(state["consumed"], 0)

    def test_same_opportunity_cannot_take_two_deliveries(self):
        # 第二份投递在机会仍然有效时到来；同一份机会也只能兑现一次。
        self.client.enqueue("J25b", "第二条")
        first = self.client.ok(
            "POST", f"/api/dispatch/opportunities/{self.offer['token']}/redeem",
            {"node": "N25-A"},
        )
        self.assertEqual(first["opportunity"]["delivery_id"], first["lease"]["id"])
        self.assertEqual(first["opportunity"]["delivery_id"], 1)
        status, body = self.client.redeem(self.offer["token"], "N25-A")
        self.assertEqual(status, 409)
        self.assertIn("已兑现", body["detail"])

    def test_redeemed_delivery_cannot_be_released_to_the_same_waitlist_twice(self):
        # 第一位兑现领走 J25 后，即使干部再次追加额度获得新机会，
        # 已领走的投递也不会被同一候补重复放行。
        self.client.ok(
            "POST", f"/api/dispatch/opportunities/{self.offer['token']}/redeem",
            {"node": "N25-A"},
        )
        self.client.ok("POST", "/api/dispatch/windows/W25/release",
                       {"event": "REL-late", "amount": 1})
        state = self.client.window("W25")
        self.assertEqual(state["queue"]["available"], 0)
        self.assertEqual(state["available"], 0)
        self.assertEqual(
            [o["delivery_id"] for o in state["opportunities"]],
            [1, None],
        )


class LateReleaseTests(WaitlistTestCase):
    def test_duplicate_release_does_not_release_quota_twice(self):
        self.client.enqueue("J25")
        self.client.quota("W25", 0)
        self.client.wait("W25", "N25-A")
        first = self.client.ok("POST", "/api/dispatch/windows/W25/release",
                               {"event": "REL-1", "amount": 1})
        self.assertEqual(first["duplicate"], False)
        self.assertEqual(len(first["opportunities"]), 1)
        again = self.client.ok("POST", "/api/dispatch/windows/W25/release",
                               {"event": "REL-1", "amount": 1})
        self.assertEqual(again["duplicate"], True)
        self.assertEqual(len(again["opportunities"]), 1)
        self.assertEqual(again["available"], 0)
        self.assertEqual(again["quota"], 1)

    def test_set_quota_with_event_is_idempotent(self):
        self.client.enqueue("J25")
        self.client.quota("W25", 0)
        self.client.wait("W25", "N25-A")
        payload = {"quota": 1, "event": "QUOTA-1"}
        first = self.client.ok("PUT", "/api/dispatch/windows/W25/quota", payload)
        self.assertEqual(len(first["opportunities"]), 1)
        again = self.client.ok("PUT", "/api/dispatch/windows/W25/quota", payload)
        self.assertEqual(again["quota"], 1)
        self.assertEqual(len(again["releases"]), 1)
        self.assertEqual(again["releases"][0]["event"], "QUOTA-1")
        self.assertEqual(len(again["opportunities"]), 1)

    def test_late_release_for_previous_window_is_recorded_on_that_window(self):
        self.client.enqueue("J25")
        self.client.quota("W25", 0)
        self.client.wait("W25", "N25-A")
        late = self.client.ok(
            "POST", "/api/dispatch/windows/W24/release",
            {"event": "W24-close", "amount": 1, "origin": "W23"},
        )
        self.assertEqual(late["late"], True)
        self.assertEqual(late["quota"], 1)
        state = self.client.window("W25")
        self.assertEqual(state["quota"], 0)
        self.assertEqual(state["available"], 0)
        self.assertEqual(state["waiting"][0]["status"], "候补中")
        self.assertEqual(state["releases"], [])

    def test_rejected_waitlist_leaves_no_window_record(self):
        # 空队列登记被拒时，既不留候补，也不凭空建出一条时段额度。
        self.client.rejected(
            "POST", "/api/dispatch/waitlist", {"window": "W99", "node": "N25-A"}
        )
        state = self.client.window("W99")
        self.assertEqual(state["quota"], 0)
        self.assertEqual(state["releases"], [])
        self.assertEqual(self.client.ok("GET", "/api/dispatch/waitlist"), [])

    def test_unknown_window_has_zero_quota_so_waiting_is_allowed(self):
        self.client.enqueue("J25")
        entry = self.client.wait("W25", "N25-A")
        self.assertEqual(entry["status"], "候补中")
        self.assertEqual(self.client.window("W25")["quota"], 0)


class HandbackTests(WaitlistTestCase):
    def test_returning_an_offer_hands_it_to_the_next_waiting_node(self):
        self.client.enqueue("J25")
        self.client.quota("W25", 0)
        first = self.client.wait("W25", "N25-A")
        second = self.client.wait("W25", "N25-B")
        self.client.quota("W25", 1)
        offer = self.client.window("W25")["opportunities"][0]

        status, body = self.client.return_offer(offer["token"], "N25-B")
        self.assertEqual(status, 409)
        self.assertIn("只有获得放行", body["detail"])

        result = self.client.ok(
            "POST", f"/api/dispatch/opportunities/{offer['token']}/return",
            {"node": "N25-A", "reason": "岗位离线"},
        )
        self.assertEqual(result["opportunity"]["status"], "已交回")
        self.assertEqual(result["successor"]["id"], second["id"])
        self.assertEqual(result["successor_opportunity"]["node"], "N25-B")

        claim = self.client.ok(
            "POST",
            f"/api/dispatch/opportunities/{result['successor_opportunity']['token']}/redeem",
            {"node": "N25-B"},
        )
        self.assertEqual(claim["lease"]["id"], 1)
        history = self.client.waitlist(first["id"])
        self.assertEqual(history["entry"]["status"], "已交回")
        self.assertEqual(history["successor"]["node"], "N25-B")

    def test_returning_with_nobody_left_keeps_quota_for_later(self):
        self.client.enqueue("J25")
        self.client.quota("W25", 0)
        self.client.wait("W25", "N25-A")
        self.client.quota("W25", 1)
        offer = self.client.window("W25")["opportunities"][0]
        result = self.client.ok(
            "POST", f"/api/dispatch/opportunities/{offer['token']}/return",
            {"node": "N25-A"},
        )
        self.assertIsNone(result["successor"])
        self.assertEqual(self.client.window("W25")["available"], 1)


class NoticeTests(WaitlistTestCase):
    def test_release_notice_is_recorded_for_each_actual_offer(self):
        self.client.enqueue("J25")
        self.client.quota("W25", 0)
        entry = self.client.wait("W25", "N25-A")
        self.client.quota("W25", 1)
        offer = self.client.window("W25")["opportunities"][0]
        page = self.client.ok("GET", "/api/notice", query="keyword=额度候补")
        self.assertEqual(page["total"], 1)
        notice = page["items"][0]
        self.assertEqual(notice["异常类别"], "额度候补放行")
        self.assertEqual(notice["接收岗位"], "N25-A")
        self.assertEqual(notice["window"], "W25")
        self.assertEqual(notice["waitlist_id"], entry["id"])
        self.assertEqual(notice["token"], offer["token"])
        self.assertEqual(offer["notice_id"], notice["id"])

    def test_no_notice_without_an_actual_offer(self):
        self.client.quota("W25", 0)
        page = self.client.ok("GET", "/api/notice", query="keyword=额度候补")
        self.assertEqual(page["total"], 0)


class RollbackTests(WaitlistTestCase):
    def test_rejected_request_rolls_back_promotions_and_notices(self):
        import sqlite3

        self.client.enqueue("J25")
        self.client.quota("W25", 0)
        self.client.wait("W25", "N25-A")
        self.client.wait("W25", "N25-B")
        offer = self.client.quota("W25", 1)["opportunities"][0]
        # 越过期限后，下一个写入请求会先把额度顺延给 N25-B；让该请求以 409 失败。
        self.client.clock = offer["deadline"] + 1
        status, _ = self.client.rejected(
            "POST", "/api/dispatch/waitlist", {"window": "W25", "node": "N25-B"}
        )
        self.assertEqual(status, 409)
        # 直接读库确认失败的请求没有留下顺延机会或对应提醒。
        with sqlite3.connect(os.environ["DISPATCH_DB"]) as db:
            self.assertEqual(
                db.execute("SELECT COUNT(*) FROM quota_opportunities").fetchone()[0], 1
            )
            self.assertEqual(
                db.execute(
                    "SELECT COUNT(*) FROM quota_waitlist WHERE status='已放行'"
                ).fetchone()[0], 1
            )
        page = self.client.ok("GET", "/api/notice", query="keyword=额度候补")
        self.assertEqual(page["total"], 1)
        self.assertEqual(page["items"][0]["token"], offer["token"])


class StopTests(WaitlistTestCase):
    def test_stopped_window_voids_open_offers_but_keeps_history_visible(self):
        self.client.enqueue("J25")
        self.client.quota("W25", 0)
        entry = self.client.wait("W25", "N25-A")
        self.client.quota("W25", 1)
        offer = self.client.window("W25")["opportunities"][0]
        state = self.client.ok("POST", "/api/dispatch/windows/W25/stop")
        self.assertEqual(state["active"], False)
        self.assertEqual(state["opportunities"][0]["status"], "已停止")
        status, body = self.client.redeem(offer["token"], "N25-A")
        self.assertEqual(status, 409)
        self.assertIn("已停止", body["detail"])
        history = self.client.waitlist(entry["id"])
        self.assertEqual(history["entry"]["status"], "已停止")
        roster = self.client.ok("GET", "/api/dispatch/waitlist", query="window=W25")
        self.assertEqual(len(roster), 1)


if __name__ == "__main__":
    unittest.main()
