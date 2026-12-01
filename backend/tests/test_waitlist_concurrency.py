"""两个值班节点同时抢同一份放行机会：只允许一个实际领取。

此用例直接驱动领域函数，用两条独立连接在同一个数据库上并发兑现，验证
“一份放行机会最多兑现一次”在事务层面成立，而不只是顺序调用时成立。
"""

import os
from pathlib import Path
import tempfile
import threading
import unittest
from unittest.mock import patch

from fastapi import HTTPException

from app import dispatch_waitlist as waitlist
from app.store import store


class ConcurrentRedeemTests(unittest.TestCase):
    def setUp(self):
        temp = self.enterContext(tempfile.TemporaryDirectory())
        self.enterContext(patch.dict(
            os.environ, {"DISPATCH_DB": str(Path(temp) / "queue.db")}
        ))
        self.enterContext(patch.object(store, "path", Path(temp) / "workbench.db"))
        store.initialize()

    def test_one_offer_redeemed_by_exactly_one_node(self):
        from app import dispatch_feature as dispatch

        dispatch.enqueue(dispatch.Delivery(reference="J25", message="并发领取"))
        waitlist.set_quota("W25", waitlist.WindowQuota(quota=0))
        waitlist.register(waitlist.WaitlistEntry(window="W25", node="N25-A"))
        waitlist.register(waitlist.WaitlistEntry(window="W25", node="N25-B"))
        state = waitlist.set_quota(
            "W25", waitlist.WindowQuota(quota=1)
        )
        token = state["opportunities"][0]["token"]

        results = []
        barrier = threading.Barrier(2)

        def attempt(node):
            barrier.wait()
            try:
                results.append(("ok", waitlist.redeem(
                    token, waitlist.RedeemPayload(node=node))))
            except HTTPException as error:
                results.append(("rejected", error.status_code))

        threads = [
            threading.Thread(target=attempt, args=("N25-A",)),
            threading.Thread(target=attempt, args=("N25-B",)),
        ]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join()

        winners = [item for item in results if item[0] == "ok"]
        self.assertEqual(len(winners), 1, results)
        self.assertEqual(len(results), 2)
        final = waitlist.get_window("W25")
        self.assertEqual(final["consumed"], 1)
        self.assertEqual(
            sum(1 for row in final["opportunities"] if row["status"] == "已兑现"),
            1,
        )
        self.assertEqual(len(dispatch.jobs()), 1)


if __name__ == "__main__":
    unittest.main()
