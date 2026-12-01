# 流转 · 投递中心

接收投递请求，分配可过期的执行租约并核对完成回执。

运行 `make setup` 安装依赖，`make run` 启动服务。OpenAPI 规范位于 `/openapi.json`，交互式接口文档位于 `/docs`。运行 `make test` 检查服务契约。

```sh
curl http://127.0.0.1:8000/api/health
curl -X POST http://127.0.0.1:8000/api/dispatch/jobs -H 'Content-Type: application/json' -d '{"reference":"RADIO-017","message":"发送排期"}'
curl -X POST http://127.0.0.1:8000/api/dispatch/claim -H 'Content-Type: application/json' -d '{"worker":"node-01"}'
curl http://127.0.0.1:8000/api/dispatch/jobs
```

用领取响应中的 `id` 与 `token` 向 `POST /api/dispatch/jobs/{id}/ack` 发送完成回执。租约有效期为 60 秒。重复投递相同编号及内容会返回原记录，编号冲突或租约失效返回 HTTP 409。数据保存在 `backend/runtime/`。`POST /api/intake/{模块}` 按各模块的字段契约登记资料。

## 额度候补

调度时段可以设置额度；额度用尽后，值班节点可以登记候补，而不是反复轮询空手而归。

```sh
# 设置 / 追加时段额度；event 相同则只入账一次
curl -X PUT http://127.0.0.1:8000/api/dispatch/windows/W25/quota \
  -H 'Content-Type: application/json' -d '{"quota":1,"event":"W25-ADD-1"}'
# 登记候补（空队列或仍有余量会被拒绝，不建立候补）
curl -X POST http://127.0.0.1:8000/api/dispatch/waitlist \
  -H 'Content-Type: application/json' -d '{"window":"W25","node":"N25-A"}'
curl 'http://127.0.0.1:8000/api/dispatch/waitlist?window=W25'
curl http://127.0.0.1:8000/api/dispatch/waitlist/1
# 用放行机会领取投递；一份机会最多兑现一次
curl -X POST http://127.0.0.1:8000/api/dispatch/opportunities/{token}/redeem \
  -H 'Content-Type: application/json' -d '{"node":"N25-A"}'
# 交回未兑现的机会，额度顺延给下一位
curl -X POST http://127.0.0.1:8000/api/dispatch/opportunities/{token}/return \
  -H 'Content-Type: application/json' -d '{"node":"N25-A","reason":"岗位离线"}'
# 上一时段的释放记录迟到：只记在原时段，不会当作当前额度
curl -X POST http://127.0.0.1:8000/api/dispatch/windows/W24/release \
  -H 'Content-Type: application/json' \
  -d '{"event":"W24-close-7","amount":1,"origin":"W23"}'
# 停用时段：关闭未兑现机会，历史候补仍可查询
curl -X POST http://127.0.0.1:8000/api/dispatch/windows/W25/stop
```

候补的建立条件是“队列里确实有待领投递”且“该时段额度已用尽”。每次放行生成一份带截止时间的
机会，值班节点只能用有效机会领取；机会逾期或交回后额度自动顺延给下一位候补，并在原候补记录
的 `successor` 和机会的 `successor_id` 里留下实际接手人。每次实际放行都会在投递提醒
（`/api/notice`，异常类别为「额度候补放行」）里登一条记录。候补、额度和机会数据与投递队列
共用 `DISPATCH_DB`，所有判定与写入都在同一个 `BEGIN IMMEDIATE` 事务里完成。
