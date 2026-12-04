import unittest

from deploy_lock import (
    AcquireLock,
    Approve,
    Cancel,
    DecisionCode,
    DeploymentLockMachine,
    DeployStage,
    LockStatus,
    PauseForApproval,
    RollbackStage,
    Takeover,
)


def approved_machine():
    """构造一个 pipeline-a 已持锁并获批的状态机。"""
    machine = DeploymentLockMachine()
    machine.handle(AcquireLock("pipeline-a", "tok-a1", epoch=1, at=0))
    machine.handle(PauseForApproval("pipeline-a", "tok-a1", at=1))
    machine.handle(Approve("pipeline-a", "tok-a1", "ops", at=2, expires_at=100))
    return machine


class TestDualPipelineConflict(unittest.TestCase):
    """双 pipeline 场景：锁冲突与 fencing 接管。"""

    def test_second_pipeline_same_epoch_conflict(self):
        machine = approved_machine()
        decision = machine.handle(
            AcquireLock("pipeline-b", "tok-b1", epoch=1, at=3)
        )
        self.assertFalse(decision.accepted)
        self.assertEqual(decision.code, DecisionCode.LOCK_CONFLICT)
        self.assertEqual(machine.current_lock.pipeline, "pipeline-a")

    def test_second_pipeline_lower_epoch_conflict(self):
        machine = approved_machine()
        decision = machine.handle(
            AcquireLock("pipeline-b", "tok-b1", epoch=0, at=3)
        )
        self.assertFalse(decision.accepted)
        self.assertEqual(decision.code, DecisionCode.LOCK_CONFLICT)

    def test_takeover_with_higher_epoch_fences_old_token(self):
        machine = approved_machine()
        decision = machine.handle(
            Takeover("pipeline-b", "tok-b1", epoch=2, at=3, reason="hotfix")
        )
        self.assertTrue(decision.accepted)
        self.assertEqual(machine.current_lock.pipeline, "pipeline-b")
        self.assertEqual(machine.current_lock.epoch, 2)

    def test_takeover_with_stale_epoch_rejected(self):
        machine = approved_machine()
        decision = machine.handle(
            Takeover("pipeline-b", "tok-b1", epoch=1, at=3)
        )
        self.assertFalse(decision.accepted)
        self.assertEqual(decision.code, DecisionCode.LOCK_CONFLICT)

    def test_higher_epoch_acquire_acts_as_takeover(self):
        machine = approved_machine()
        decision = machine.handle(
            AcquireLock("pipeline-b", "tok-b1", epoch=5, at=3)
        )
        self.assertTrue(decision.accepted)
        self.assertEqual(machine.current_lock.pipeline, "pipeline-b")


class TestStaleTokenLateWrite(unittest.TestCase):
    """旧任务晚写：接管后旧 token 的任何动作都是越权。"""

    def test_late_deploy_from_old_pipeline_rejected(self):
        machine = approved_machine()
        machine.handle(Takeover("pipeline-b", "tok-b1", epoch=2, at=3))
        late = machine.handle(
            DeployStage("pipeline-a", "tok-a1", "migrate-db", at=4)
        )
        self.assertFalse(late.accepted)
        self.assertEqual(late.code, DecisionCode.STALE_TOKEN)
        self.assertIn("越权", late.detail)

    def test_late_pause_and_cancel_from_old_token_rejected(self):
        machine = approved_machine()
        machine.handle(Takeover("pipeline-b", "tok-b1", epoch=2, at=3))
        for event in (
            PauseForApproval("pipeline-a", "tok-a1", at=4),
            Cancel("pipeline-a", "tok-a1", at=5),
            Approve("pipeline-a", "tok-a1", "ops", at=6, expires_at=100),
        ):
            decision = machine.handle(event)
            self.assertFalse(decision.accepted)
            self.assertEqual(decision.code, DecisionCode.STALE_TOKEN)

    def test_new_pipeline_can_deploy_after_own_approval(self):
        machine = approved_machine()
        machine.handle(Takeover("pipeline-b", "tok-b1", epoch=2, at=3))
        machine.handle(PauseForApproval("pipeline-b", "tok-b1", at=4))
        machine.handle(Approve("pipeline-b", "tok-b1", "ops", at=5, expires_at=100))
        decision = machine.handle(
            DeployStage("pipeline-b", "tok-b1", "restart-app", at=6)
        )
        self.assertTrue(decision.accepted)

    def test_old_pipeline_cannot_reacquire_without_higher_epoch(self):
        machine = approved_machine()
        machine.handle(Takeover("pipeline-b", "tok-b1", epoch=2, at=3))
        decision = machine.handle(
            AcquireLock("pipeline-a", "tok-a2", epoch=2, at=4)
        )
        self.assertFalse(decision.accepted)
        self.assertEqual(decision.code, DecisionCode.LOCK_CONFLICT)


class TestApprovalExpiry(unittest.TestCase):
    """审批超时：过期后部署越权，需重新审批。"""

    def test_deploy_after_expiry_rejected(self):
        machine = DeploymentLockMachine()
        machine.handle(AcquireLock("pipeline-a", "tok-a1", epoch=1, at=0))
        machine.handle(PauseForApproval("pipeline-a", "tok-a1", at=1))
        machine.handle(Approve("pipeline-a", "tok-a1", "ops", at=2, expires_at=10))
        ok = machine.handle(DeployStage("pipeline-a", "tok-a1", "s1", at=5))
        self.assertTrue(ok.accepted)
        expired = machine.handle(DeployStage("pipeline-a", "tok-a1", "s2", at=11))
        self.assertFalse(expired.accepted)
        self.assertEqual(expired.code, DecisionCode.APPROVAL_EXPIRED)
        self.assertEqual(machine.current_lock.status, LockStatus.APPROVAL_EXPIRED)

    def test_reapproval_after_expiry_allows_deploy(self):
        machine = DeploymentLockMachine()
        machine.handle(AcquireLock("pipeline-a", "tok-a1", epoch=1, at=0))
        machine.handle(PauseForApproval("pipeline-a", "tok-a1", at=1))
        machine.handle(Approve("pipeline-a", "tok-a1", "ops", at=2, expires_at=10))
        machine.handle(DeployStage("pipeline-a", "tok-a1", "s1", at=11))
        renewed = machine.handle(
            Approve("pipeline-a", "tok-a1", "ops", at=12, expires_at=50)
        )
        self.assertTrue(renewed.accepted)
        decision = machine.handle(DeployStage("pipeline-a", "tok-a1", "s2", at=13))
        self.assertTrue(decision.accepted)

    def test_approval_born_expired_rejected(self):
        machine = DeploymentLockMachine()
        machine.handle(AcquireLock("pipeline-a", "tok-a1", epoch=1, at=0))
        machine.handle(PauseForApproval("pipeline-a", "tok-a1", at=1))
        decision = machine.handle(
            Approve("pipeline-a", "tok-a1", "ops", at=5, expires_at=5)
        )
        self.assertFalse(decision.accepted)
        self.assertEqual(decision.code, DecisionCode.APPROVAL_EXPIRED)

    def test_deploy_without_approval_unauthorized(self):
        machine = DeploymentLockMachine()
        machine.handle(AcquireLock("pipeline-a", "tok-a1", epoch=1, at=0))
        decision = machine.handle(DeployStage("pipeline-a", "tok-a1", "s1", at=1))
        self.assertFalse(decision.accepted)
        self.assertEqual(decision.code, DecisionCode.UNAUTHORIZED_DEPLOY)


class TestRecoveryOrderAndRollback(unittest.TestCase):
    """恢复顺序：接管/取消输出逆序；回滚必须按逆序。"""

    def _machine_with_stages(self):
        machine = approved_machine()
        for index, stage in enumerate(("s1", "s2", "s3")):
            machine.handle(
                DeployStage("pipeline-a", "tok-a1", stage, at=10 + index)
            )
        return machine

    def test_takeover_outputs_reverse_recovery_order(self):
        machine = self._machine_with_stages()
        decision = machine.handle(
            Takeover("pipeline-b", "tok-b1", epoch=2, at=20)
        )
        self.assertTrue(decision.accepted)
        self.assertEqual(decision.recovery_order, ("s3", "s2", "s1"))

    def test_cancel_outputs_reverse_recovery_order(self):
        machine = self._machine_with_stages()
        decision = machine.handle(Cancel("pipeline-a", "tok-a1", at=20))
        self.assertTrue(decision.accepted)
        self.assertEqual(decision.recovery_order, ("s3", "s2", "s1"))

    def test_rollback_must_be_reverse_order(self):
        machine = self._machine_with_stages()
        bad = machine.handle(RollbackStage("pipeline-a", "tok-a1", "s1", at=20))
        self.assertFalse(bad.accepted)
        self.assertEqual(bad.code, DecisionCode.INVALID_ROLLBACK_ORDER)
        self.assertEqual(bad.recovery_order, ("s3", "s2", "s1"))
        good = machine.handle(RollbackStage("pipeline-a", "tok-a1", "s3", at=21))
        self.assertTrue(good.accepted)
        self.assertEqual(good.recovery_order, ("s2", "s1"))

    def test_rollback_without_deploys_invalid(self):
        machine = approved_machine()
        decision = machine.handle(
            RollbackStage("pipeline-a", "tok-a1", "s1", at=20)
        )
        self.assertFalse(decision.accepted)
        self.assertEqual(decision.code, DecisionCode.INVALID_TRANSITION)


class TestDecisionLog(unittest.TestCase):
    def test_violations_collects_all_rejections(self):
        machine = approved_machine()
        machine.handle(Takeover("pipeline-b", "tok-b1", epoch=2, at=3))
        machine.handle(DeployStage("pipeline-a", "tok-a1", "s1", at=4))
        machine.handle(AcquireLock("pipeline-c", "tok-c1", epoch=2, at=5))
        violations = machine.violations()
        self.assertEqual(
            [v.code for v in violations],
            [DecisionCode.STALE_TOKEN, DecisionCode.LOCK_CONFLICT],
        )
        self.assertEqual([d.seq for d in machine.decisions], list(range(6)))

    def test_unknown_event_type_raises(self):
        machine = DeploymentLockMachine()
        with self.assertRaises(TypeError):
            machine.handle(object())


if __name__ == "__main__":
    unittest.main()
