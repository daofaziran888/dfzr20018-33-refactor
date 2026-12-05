"""采购订单领域服务：校验仓储批次存在才允许下达订单，退货影响订单状态。

选货依据标注：登记订单时可携带仓储批次清单的交付标识与原选编号，
系统核对交付快照并记录本次确有的交付证据（完整回执或分段送达进度、
箱号独立核准结果）；已有采购通过条件不变。
"""
from __future__ import annotations

from typing import Any

from app.delivery import delivery_evidence
from app.services.base import BaseModuleService
from app.store import store


class PurchaseService(BaseModuleService):
    MODULE = "purchase"
    ENTITY = "订单"
    OPERATION_TERM = "下达订单"
    LIST_FIELDS = ["采购商", "药材品种", "订购数量", "交货日期", "登记编号", "负责人", "生效版本", "备注说明"]
    REQUIRED_FIELDS = ["采购商", "药材品种", "订购数量"]
    STATUS_ORDER = ["草稿", "待确认", "已确认", "已撤回"]
    ACTION_RULES = {"下达订单": "已确认", "提交确认": "待确认", "撤回记录": "已撤回"}
    NEGATIVE_ACTIONS = ["撤回记录"]
    ACTION_HOLD = None
    # 选货依据：仓储批次清单的交付标识、原选编号与随单箱号，随单保存但不进清单列
    EXTRA_FIELDS = ["清单交付标识", "原选编号", "签出箱号"]

    def _validate_entry(self, values: dict[str, Any]) -> list[str]:
        errors = []
        warehouse_id = values.get("关联仓储批次")
        if warehouse_id:
            wh = store.find_by_field("warehouse", "登记编号", warehouse_id)
            if wh is None:
                errors.append(f"仓储批次 {warehouse_id} 不存在")
            elif wh.get("status") != "已确认":
                errors.append(f"仓储批次 {warehouse_id} 状态为 {wh.get('status')}，需先确认入库")
        delivery_id = str(values.get("清单交付标识") or "").strip()
        original = str(values.get("原选编号") or "").strip()
        if delivery_id or original:
            if not delivery_id:
                errors.append("标注选货依据需同时提供清单交付标识")
            if not original:
                errors.append("标注选货依据需同时提供原选编号")
            if delivery_id and original:
                _, delivery_errors = delivery_evidence(
                    delivery_id, original, values.get("签出箱号"))
                errors.extend(delivery_errors)
        return errors

    def _enrich_entry(self, entry: dict[str, Any], values: dict[str, Any]) -> None:
        delivery_id = str(values.get("清单交付标识") or "").strip()
        original = str(values.get("原选编号") or "").strip()
        if delivery_id and original:
            evidence, errors = delivery_evidence(
                delivery_id, original, values.get("签出箱号"))
            if not errors:
                entry["交付证据"] = evidence

    def _validate_action(self, entry: dict[str, Any], action: str) -> str | None:
        if action in ("下达订单", "提交确认"):
            warehouse_id = entry.get("关联仓储批次")
            if warehouse_id:
                wh = store.find_by_field("warehouse", "登记编号", warehouse_id)
                if wh and wh.get("status") != "已确认":
                    return f"仓储批次 {warehouse_id} 未确认，无法{action}"
        return None
