"""部署锁状态机的输入事件定义。

所有事件都是不可变数据类，时间统一用单调递增的逻辑时钟（int/float），
便于在测试中重放乱序与迟到事件。
"""

from dataclasses import dataclass
from typing import Optional


@dataclass(frozen=True)
class AcquireLock:
    """pipeline 尝试获取部署锁。epoch 是 fencing 计数，越大越新。"""

    pipeline: str
    token: str
    epoch: int
    at: float


@dataclass(frozen=True)
class PauseForApproval:
    """pipeline 拿到锁后暂停，等待人工审批。"""

    pipeline: str
    token: str
    at: float


@dataclass(frozen=True)
class Approve:
    """审批通过，附带过期时间 expires_at（逻辑时钟）。"""

    pipeline: str
    token: str
    approver: str
    at: float
    expires_at: float


@dataclass(frozen=True)
class DeployStage:
    """执行一个部署阶段（发布动作），需要校验锁、token 与审批。"""

    pipeline: str
    token: str
    stage: str
    at: float


@dataclass(frozen=True)
class RollbackStage:
    """回滚一个已部署阶段，必须按部署的逆序进行。"""

    pipeline: str
    token: str
    stage: str
    at: float


@dataclass(frozen=True)
class Cancel:
    """取消当前流水线持有的锁。"""

    pipeline: str
    token: str
    at: float


@dataclass(frozen=True)
class Takeover:
    """新流水线以更高 epoch 强制接管锁，旧 token 立即失效（fencing）。"""

    pipeline: str
    token: str
    epoch: int
    at: float
    reason: Optional[str] = None
