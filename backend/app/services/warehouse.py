"""仓储管理领域服务：校验检测报告已确认后才允许入库。"""
from __future__ import annotations

from typing import Any

from app.services.base import BaseModuleService
from app.store import store


class WarehouseService(BaseModuleService):
    MODULE = "warehouse"
    ENTITY = "入库记录"
    OPERATION_TERM = "登记入库"
    LIST_FIELDS = ["批次编号", "入库数量", "仓储条件", "入库日期", "登记编号", "负责人", "生效版本", "备注说明"]
    REQUIRED_FIELDS = ["批次编号", "入库数量", "仓储条件"]
    STATUS_ORDER = ["草稿", "待确认", "已确认", "已撤回"]
    ACTION_RULES = {"登记入库": "已确认", "提交确认": "待确认", "撤回记录": "已撤回"}
    NEGATIVE_ACTIONS = ["撤回记录"]
    ACTION_HOLD = None
    # 仓管为批次单独签出的可核对箱号，随单保存但不进清单列
    EXTRA_FIELDS = ["签出箱号"]

    def _validate_entry(self, values: dict[str, Any]) -> list[str]:
        errors = []
        qual_id = values.get("关联检测报告")
        if qual_id:
            qual = store.find_by_field("quality_test", "登记编号", qual_id)
            if qual is None:
                errors.append(f"检测报告 {qual_id} 不存在")
            elif qual.get("status") != "已确认":
                errors.append(f"检测报告 {qual_id} 状态为 {qual.get('status')}，需先确认检测结果")
        return errors

    def _validate_action(self, entry: dict[str, Any], action: str) -> str | None:
        if action in ("登记入库", "提交确认"):
            qual_id = entry.get("关联检测报告")
            if qual_id:
                qual = store.find_by_field("quality_test", "登记编号", qual_id)
                if qual and qual.get("status") != "已确认":
                    return f"检测报告 {qual_id} 未确认，无法{action}"
        return None