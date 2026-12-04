"""部署锁 fencing 状态机（纯离线判定，不调用发布系统）。"""

from .events import (
    AcquireLock,
    Approve,
    Cancel,
    DeployStage,
    PauseForApproval,
    RollbackStage,
    Takeover,
)
from .state_machine import (
    Decision,
    DecisionCode,
    DeploymentLockMachine,
    LockStatus,
)

__all__ = [
    "AcquireLock",
    "Approve",
    "Cancel",
    "DeployStage",
    "PauseForApproval",
    "RollbackStage",
    "Takeover",
    "Decision",
    "DecisionCode",
    "DeploymentLockMachine",
    "LockStatus",
]
