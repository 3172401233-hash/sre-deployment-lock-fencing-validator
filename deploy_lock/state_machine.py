"""部署锁 fencing 状态机。

只根据输入事件流做合法性判定，不调用任何真实发布系统。
对每个事件输出一条 Decision，标识是否接受以及冲突/越权原因。
"""

from dataclasses import dataclass, field
from enum import Enum
from typing import List, Optional

from .events import (
    AcquireLock,
    Approve,
    Cancel,
    DeployStage,
    PauseForApproval,
    RollbackStage,
    Takeover,
)


class LockStatus(Enum):
    HELD = "HELD"  # 已持有锁，尚未进入审批
    AWAITING_APPROVAL = "AWAITING_APPROVAL"  # 已暂停，等待审批
    APPROVED = "APPROVED"  # 审批通过，允许部署
    APPROVAL_EXPIRED = "APPROVAL_EXPIRED"  # 审批超时，需要重新审批
    CANCELLED = "CANCELLED"  # 持有方主动取消
    SUPERSEDED = "SUPERSEDED"  # 被更高 epoch 接管（fenced）


class DecisionCode(Enum):
    OK = "OK"
    LOCK_CONFLICT = "LOCK_CONFLICT"  # 锁冲突：他人持锁或 epoch 不够新
    STALE_TOKEN = "STALE_TOKEN"  # 旧 token 晚到，属于越权部署
    UNAUTHORIZED_DEPLOY = "UNAUTHORIZED_DEPLOY"  # 无有效审批的越权部署
    APPROVAL_EXPIRED = "APPROVAL_EXPIRED"  # 审批超时
    INVALID_TRANSITION = "INVALID_TRANSITION"  # 状态机不允许的跳转
    INVALID_ROLLBACK_ORDER = "INVALID_ROLLBACK_ORDER"  # 回滚未按逆序


# 仍然占用锁的状态（审批超时仍持有锁，需重新审批，不允许他人无 fencing 抢占）
_ACTIVE = (
    LockStatus.HELD,
    LockStatus.AWAITING_APPROVAL,
    LockStatus.APPROVED,
    LockStatus.APPROVAL_EXPIRED,
)


@dataclass
class Approval:
    approver: str
    granted_at: float
    expires_at: float


@dataclass
class LockRecord:
    pipeline: str
    token: str
    epoch: int
    status: LockStatus = LockStatus.HELD
    approval: Optional[Approval] = None
    deployed_stages: List[str] = field(default_factory=list)

    @property
    def active(self) -> bool:
        return self.status in _ACTIVE


@dataclass(frozen=True)
class Decision:
    """状态机对单个事件的判定结果。"""

    seq: int
    event: str
    pipeline: str
    accepted: bool
    code: DecisionCode
    detail: str
    # 接管/取消/回滚时给出的恢复顺序（已部署阶段的逆序）
    recovery_order: tuple = ()


class DeploymentLockMachine:
    """单环境部署锁状态机。

    不变式：
    - 任意时刻至多一个 active 锁；
    - fencing：epoch 严格更大的 Acquire/Takeover 会让旧锁 SUPERSEDED，
      旧 token 之后的任何写动作一律判定为 STALE_TOKEN（越权）；
    - 只有 APPROVED 且未过期的锁允许 DeployStage；
    - 回滚必须按部署逆序。
    """

    def __init__(self) -> None:
        self._lock = None  # type: Optional[LockRecord]
        self._highest_epoch = -1
        self._seq = 0
        self.decisions = []  # type: List[Decision]

    # ---- 内部工具 -------------------------------------------------

    def _record(self, event, pipeline, accepted, code, detail, recovery_order=()):
        decision = Decision(
            seq=self._seq,
            event=event,
            pipeline=pipeline,
            accepted=accepted,
            code=code,
            detail=detail,
            recovery_order=tuple(recovery_order),
        )
        self._seq += 1
        self.decisions.append(decision)
        return decision

    def _check_token(self, event, pipeline, token):
        """校验事件携带的 token 是否仍是当前持锁 token。"""
        lock = self._lock
        if lock is None or not lock.active:
            return self._record(
                event, pipeline, False, DecisionCode.INVALID_TRANSITION,
                "当前没有活跃的部署锁",
            )
        if lock.token != token or lock.pipeline != pipeline:
            return self._record(
                event, pipeline, False, DecisionCode.STALE_TOKEN,
                "token 不属于当前持锁者（当前持锁者为 %s，epoch=%d），"
                "判定为越权操作" % (lock.pipeline, lock.epoch),
            )
        return None

    # ---- 事件处理 -------------------------------------------------

    def handle(self, event):
        if isinstance(event, AcquireLock):
            return self._on_acquire(event)
        if isinstance(event, Takeover):
            return self._on_takeover(event)
        if isinstance(event, PauseForApproval):
            return self._on_pause(event)
        if isinstance(event, Approve):
            return self._on_approve(event)
        if isinstance(event, DeployStage):
            return self._on_deploy(event)
        if isinstance(event, RollbackStage):
            return self._on_rollback(event)
        if isinstance(event, Cancel):
            return self._on_cancel(event)
        raise TypeError("未知事件类型: %r" % (event,))

    def _on_acquire(self, event):
        lock = self._lock
        if lock is not None and lock.active:
            if event.epoch <= lock.epoch:
                return self._record(
                    "AcquireLock", event.pipeline, False,
                    DecisionCode.LOCK_CONFLICT,
                    "锁由 %s 持有（epoch=%d），epoch=%d 不足以抢占"
                    % (lock.pipeline, lock.epoch, event.epoch),
                )
            # epoch 更大，等价于接管
            return self._supersede(
                lock, event.pipeline, event.token, event.epoch, "AcquireLock",
            )
        self._install_lock(event.pipeline, event.token, event.epoch)
        return self._record(
            "AcquireLock", event.pipeline, True, DecisionCode.OK,
            "获取锁成功（epoch=%d）" % event.epoch,
        )

    def _on_takeover(self, event):
        lock = self._lock
        if lock is not None and lock.active and event.epoch <= lock.epoch:
            return self._record(
                "Takeover", event.pipeline, False, DecisionCode.LOCK_CONFLICT,
                "epoch=%d 不高于当前锁 epoch=%d，接管被拒绝"
                % (event.epoch, lock.epoch),
            )
        if lock is not None and lock.active:
            return self._supersede(
                lock, event.pipeline, event.token, event.epoch, "Takeover",
                reason=event.reason,
            )
        self._install_lock(event.pipeline, event.token, event.epoch)
        return self._record(
            "Takeover", event.pipeline, True, DecisionCode.OK,
            "空锁上直接接管（epoch=%d）" % event.epoch,
        )

    def _on_pause(self, event):
        stale = self._check_token("PauseForApproval", event.pipeline, event.token)
        if stale is not None:
            return stale
        lock = self._lock
        if lock.status != LockStatus.HELD:
            return self._record(
                "PauseForApproval", event.pipeline, False,
                DecisionCode.INVALID_TRANSITION,
                "仅 HELD 状态可进入等待审批，当前为 %s" % lock.status.value,
            )
        lock.status = LockStatus.AWAITING_APPROVAL
        return self._record(
            "PauseForApproval", event.pipeline, True, DecisionCode.OK,
            "流水线暂停，等待审批",
        )

    def _on_approve(self, event):
        stale = self._check_token("Approve", event.pipeline, event.token)
        if stale is not None:
            return stale
        lock = self._lock
        if lock.status not in (
            LockStatus.AWAITING_APPROVAL,
            LockStatus.APPROVAL_EXPIRED,
        ):
            return self._record(
                "Approve", event.pipeline, False, DecisionCode.INVALID_TRANSITION,
                "当前状态 %s 不接受审批" % lock.status.value,
            )
        if event.expires_at <= event.at:
            return self._record(
                "Approve", event.pipeline, False, DecisionCode.APPROVAL_EXPIRED,
                "审批下发时已过期（expires_at=%s <= at=%s）"
                % (event.expires_at, event.at),
            )
        lock.approval = Approval(event.approver, event.at, event.expires_at)
        lock.status = LockStatus.APPROVED
        return self._record(
            "Approve", event.pipeline, True, DecisionCode.OK,
            "审批通过，有效期至 %s" % event.expires_at,
        )

    def _on_deploy(self, event):
        stale = self._check_token("DeployStage", event.pipeline, event.token)
        if stale is not None:
            # 旧 token 的迟到写入：_check_token 已记录 STALE_TOKEN（越权部署）
            return stale
        lock = self._lock
        if lock.status == LockStatus.APPROVAL_EXPIRED or (
            lock.status == LockStatus.APPROVED
            and lock.approval is not None
            and event.at > lock.approval.expires_at
        ):
            lock.status = LockStatus.APPROVAL_EXPIRED
            return self._record(
                "DeployStage", event.pipeline, False,
                DecisionCode.APPROVAL_EXPIRED,
                "审批已于 %s 过期，部署动作越权，需重新审批"
                % lock.approval.expires_at,
            )
        if lock.status != LockStatus.APPROVED:
            return self._record(
                "DeployStage", event.pipeline, False,
                DecisionCode.UNAUTHORIZED_DEPLOY,
                "锁状态为 %s，无有效审批，部署动作越权" % lock.status.value,
            )
        lock.deployed_stages.append(event.stage)
        return self._record(
            "DeployStage", event.pipeline, True, DecisionCode.OK,
            "阶段 %s 部署合法（第 %d 个已部署阶段）"
            % (event.stage, len(lock.deployed_stages)),
        )

    def _on_rollback(self, event):
        stale = self._check_token("RollbackStage", event.pipeline, event.token)
        if stale is not None:
            return stale
        lock = self._lock
        if not lock.deployed_stages:
            return self._record(
                "RollbackStage", event.pipeline, False,
                DecisionCode.INVALID_TRANSITION, "没有可回滚的已部署阶段",
            )
        if lock.deployed_stages[-1] != event.stage:
            return self._record(
                "RollbackStage", event.pipeline, False,
                DecisionCode.INVALID_ROLLBACK_ORDER,
                "回滚必须按逆序：应先回滚 %s，而非 %s"
                % (lock.deployed_stages[-1], event.stage),
                recovery_order=tuple(reversed(lock.deployed_stages)),
            )
        lock.deployed_stages.pop()
        return self._record(
            "RollbackStage", event.pipeline, True, DecisionCode.OK,
            "阶段 %s 已回滚，剩余恢复顺序：%s"
            % (event.stage, list(reversed(lock.deployed_stages)) or "无"),
            recovery_order=tuple(reversed(lock.deployed_stages)),
        )

    def _on_cancel(self, event):
        stale = self._check_token("Cancel", event.pipeline, event.token)
        if stale is not None:
            return stale
        lock = self._lock
        recovery = tuple(reversed(lock.deployed_stages))
        lock.status = LockStatus.CANCELLED
        return self._record(
            "Cancel", event.pipeline, True, DecisionCode.OK,
            "锁已取消，恢复顺序：%s" % (list(recovery) or "无"),
            recovery_order=recovery,
        )

    # ---- 接管辅助 -------------------------------------------------

    def _install_lock(self, pipeline, token, epoch):
        self._lock = LockRecord(pipeline=pipeline, token=token, epoch=epoch)
        self._highest_epoch = max(self._highest_epoch, epoch)

    def _supersede(self, old, pipeline, token, epoch, event_name, reason=None):
        old.status = LockStatus.SUPERSEDED
        recovery = tuple(reversed(old.deployed_stages))
        self._install_lock(pipeline, token, epoch)
        detail = (
            "旧锁（pipeline=%s, epoch=%d）被 fencing，旧 token 立即失效；"
            "恢复顺序：%s" % (old.pipeline, old.epoch, list(recovery) or "无")
        )
        if reason:
            detail += "；原因：%s" % reason
        return self._record(
            event_name, pipeline, True, DecisionCode.OK, detail,
            recovery_order=recovery,
        )

    # ---- 查询 -----------------------------------------------------

    @property
    def current_lock(self):
        return self._lock

    def violations(self):
        """所有被拒绝（越权/冲突/超时等）的判定。"""
        return [d for d in self.decisions if not d.accepted]
