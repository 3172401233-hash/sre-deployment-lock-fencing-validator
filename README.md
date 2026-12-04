# sre-deployment-lock-fencing-validator
验证部署锁、旧流水线和接管 fencing

## 概述

`deploy_lock` 是一个部署锁 fencing 状态机（Python 3.8.2+），用于离线判定
部署事件流中每个发布动作是否合法。它处理的典型问题：新流水线拿到锁后暂停
等待审批，旧流水线恢复并继续发布——新流水线接管（takeover）后，旧任务的
迟到写入必须被 fencing 拦截。

**本项目只做状态机判定，不调用任何真实发布系统、不执行部署、不访问网络。**

## 输入事件

- `AcquireLock(pipeline, token, epoch, at)`：获取锁；epoch 是 fencing 计数
- `PauseForApproval(pipeline, token, at)`：持锁后暂停等待审批
- `Approve(pipeline, token, approver, at, expires_at)`：审批通过，带过期时间
- `DeployStage(pipeline, token, stage, at)`：执行一个部署阶段（发布动作）
- `RollbackStage(pipeline, token, stage, at)`：回滚，必须按部署逆序
- `Cancel(pipeline, token, at)`：取消当前锁
- `Takeover(pipeline, token, epoch, at, reason=None)`：更高 epoch 强制接管

## 判定规则

- 任意时刻至多一个活跃锁；`epoch` 严格更大的 Acquire/Takeover 让旧锁
  `SUPERSEDED`，旧 token 之后的任何动作一律判定 `STALE_TOKEN`（越权）。
- 只有 `APPROVED` 且未过期的锁允许 `DeployStage`；审批超时后置为
  `APPROVAL_EXPIRED`（仍持有锁），需重新审批才能继续部署。
- 无有效审批的部署判定 `UNAUTHORIZED_DEPLOY`；epoch 不足的抢锁/接管判定
  `LOCK_CONFLICT`。
- 回滚必须按部署逆序，否则判定 `INVALID_ROLLBACK_ORDER`。
- 接管、取消、回滚的 `Decision.recovery_order` 输出恢复顺序
  （已部署阶段的逆序）。

## 用法

```python
from deploy_lock import (
    AcquireLock, Approve, DeploymentLockMachine, DeployStage,
    PauseForApproval, Takeover,
)

machine = DeploymentLockMachine()
machine.handle(AcquireLock("pipeline-a", "tok-a1", epoch=1, at=0))
machine.handle(PauseForApproval("pipeline-a", "tok-a1", at=1))
machine.handle(Approve("pipeline-a", "tok-a1", "ops", at=2, expires_at=100))
machine.handle(Takeover("pipeline-b", "tok-b1", epoch=2, at=3))

# 旧流水线迟到的写动作 -> accepted=False, code=STALE_TOKEN（越权部署）
decision = machine.handle(DeployStage("pipeline-a", "tok-a1", "s1", at=4))

for violation in machine.violations():
    print(violation)
```

## 测试

```bash
python -m unittest
```

测试覆盖：双 pipeline 锁冲突与接管、旧任务晚写（stale token 越权）、
审批超时与重新审批、恢复顺序与回滚逆序。
