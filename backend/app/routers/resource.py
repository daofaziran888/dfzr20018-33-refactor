"""统一资源接口：查询、导出、登记和动作按模块 key 分派到领域服务。

清单导出的序列化与交付由 app.delivery 承担：一次导出登记为一次交付，
支持分段回传、交付回执与交接时段查询。

支持跨模块关联查询 /api/cross/{source}/{source_id}/{target}。
"""
from __future__ import annotations

from typing import Any

from fastapi import APIRouter, HTTPException, Query, Request
from fastapi.responses import StreamingResponse

from app.delivery import (
    begin_delivery,
    delivery_status,
    get_delivery_meta,
    segment_stream,
)
from app.schemas import ActionPayload, ActionResult, EntryPayload, PageResult
from app.services import service_for
from app.store import store
from app.chain import trace_full_chain, check_all_chains

router = APIRouter(prefix="/api", tags=["业务资源"])


def require_service(module: str):
    service = service_for(module)
    if service is None:
        raise HTTPException(status_code=404, detail=f"未知业务模块：{module}")
    return service


def _list_filters(service, request: Request) -> dict[str, str]:
    return {
        key: value.strip()
        for key, value in request.query_params.items()
        if key in service.LIST_FIELDS and value.strip()
    }


def _delivery_headers(meta: dict, index: int, filename: str) -> dict[str, str]:
    return {
        "Content-Disposition": f'attachment; filename="{filename}"',
        "X-Delivery-Id": meta["delivery_id"],
        "X-Segment-Index": str(index),
        "X-Segment-Count": str(meta["segment_count"]),
    }


@router.get("/{module}", response_model=PageResult[dict])
def list_entries(
    module: str,
    request: Request,
    keyword: str | None = Query(default=None),
    status: str | None = Query(default=None),
    page: int = Query(default=1, ge=1),
    size: int = Query(default=20, ge=1, le=200),
) -> PageResult[dict]:
    service = require_service(module)
    filters = _list_filters(service, request)
    items, total = service.list_entries(
        filters=filters, keyword=keyword, status=status, page=page, size=size)
    return PageResult(items=items, total=total, page=page, size=size)


@router.get("/{module}/export")
def export_entries(
    module: str,
    request: Request,
    keyword: str | None = Query(default=None),
    status: str | None = Query(default=None),
) -> StreamingResponse:
    """整份清单导出：登记为一次交付并逐行流式回传，取回完整内容后授予回执。"""
    service = require_service(module)
    filters = _list_filters(service, request)
    meta = begin_delivery(service, filters=filters, keyword=keyword, status=status)
    return StreamingResponse(
        segment_stream(meta, 0),
        media_type="text/csv; charset=utf-8",
        headers=_delivery_headers(meta, 0, f"{module}.csv"),
    )


@router.get("/{module}/export/segments")
def export_entries_segmented(
    module: str,
    request: Request,
    keyword: str | None = Query(default=None),
    status: str | None = Query(default=None),
    segment_size: int = Query(ge=1),
    vehicle_trip: str | None = Query(default=None),
    reserve_slot: bool = Query(default=False),
) -> StreamingResponse:
    """分段交付首段：按同一依据快照清单，后续分段凭交付标识取回。"""
    service = require_service(module)
    filters = _list_filters(service, request)
    meta = begin_delivery(
        service, filters=filters, keyword=keyword, status=status,
        segment_size=segment_size, vehicle_trip=vehicle_trip,
        reserve_slot=reserve_slot)
    return StreamingResponse(
        segment_stream(meta, 0),
        media_type="text/csv; charset=utf-8",
        headers=_delivery_headers(meta, 0, f"{module}.part0.csv"),
    )


@router.get("/deliveries/{delivery_id}")
def delivery_state(delivery_id: str) -> dict[str, Any]:
    """交付状态查询：分段送达进度、交付回执与交接时段（已保留待补/可给其他车调度）。"""
    status_view = delivery_status(delivery_id)
    if status_view is None:
        raise HTTPException(status_code=404, detail=f"清单交付 {delivery_id} 不存在")
    return status_view


@router.get("/deliveries/{delivery_id}/segments/{index}")
def delivery_segment(delivery_id: str, index: int) -> StreamingResponse:
    """取回已登记交付的指定分段：内容与首段共用同一快照依据。"""
    meta = get_delivery_meta(delivery_id)
    if meta is None:
        raise HTTPException(status_code=404, detail=f"清单交付 {delivery_id} 不存在")
    if not 0 <= index < meta["segment_count"]:
        raise HTTPException(
            status_code=404,
            detail=f"清单交付 {delivery_id} 分段 {index} 不存在（共 {meta['segment_count']} 段）")
    return StreamingResponse(
        segment_stream(meta, index),
        media_type="text/csv; charset=utf-8",
        headers=_delivery_headers(meta, index, f"{meta['module']}.part{index}.csv"),
    )


@router.get("/{module}/{entry_id}", response_model=dict)
def get_entry(module: str, entry_id: int) -> dict[str, Any]:
    service = require_service(module)
    entry = service.get_entry(entry_id)
    if entry is None:
        raise HTTPException(status_code=404, detail=f"{service.ENTITY} {entry_id} 不存在或已归档")
    return entry


@router.get("/cross/{source_module}/{source_id}/{target_module}")
def cross_module_query(
    source_module: str,
    source_id: int,
    target_module: str,
    link_field: str = Query(default="关联地块"),
) -> dict[str, Any]:
    """跨模块关联查询：查询 target_module 中引用 source_module 中 source_id 的记录。

    例如: GET /api/cross/plot/1/harvest?link_field=关联地块
    返回地块 1 关联的所有采收记录。
    """
    target_service = service_for(target_module)
    if target_service is None:
        raise HTTPException(status_code=404, detail=f"未知目标模块：{target_module}")
    items = store.query_cross_module(source_module, source_id, target_module, link_field)
    source_entry = store.find(source_module, source_id)
    return {
        "source": {"module": source_module, "id": source_id, "entry": source_entry},
        "target_module": target_module,
        "link_field": link_field,
        "items": items,
        "count": len(items),
    }


@router.get("/refs/{module}")
def module_references(module: str) -> dict[str, Any]:
    """查看指定模块的跨模块引用关系。

    返回：该模块引用了哪些模块，以及哪些模块引用了该模块。
    """
    service = require_service(module)
    refs_out = store.get_cross_ref_targets(module)
    refs_in = store.get_referencing_modules(module)
    return {
        "module": module,
        "entity": service.ENTITY,
        "references_out": {field: target for field, target in refs_out.items()},
        "referenced_by": [{"module": m, "via_field": f} for m, f in refs_in],
    }


@router.get("/trace/{module}/{entry_id}")
def trace_entry_chain(module: str, entry_id: int) -> dict[str, Any]:
    """全程链路追踪：从任意模块的记录出发，向上追溯所有上游依赖，向下查找所有下游引用。

    例如: GET /api/trace/harvest/1 可看到采收批次1的完整上下游链路。
    """
    require_service(module)
    result = trace_full_chain(module, entry_id)
    if "error" in result:
        raise HTTPException(status_code=404, detail=result["error"])
    return result


@router.get("/chains/check")
def check_chains() -> dict[str, Any]:
    """全链路完整性校验：检查所有三条业务链路的跨模块引用是否都有效。

    返回每个品种的链路状态、缺失项和汇总信息。
    """
    return check_all_chains()


@router.post("/{module}", response_model=ActionResult)
def create_entry(module: str, payload: EntryPayload) -> ActionResult:
    service = require_service(module)
    entry, missing = service.create_entry(payload.values)
    if missing:
        return ActionResult(ok=False, message=f"缺少必填字段：{'、'.join(missing)}")
    return ActionResult(ok=True, message=f"{service.ENTITY}已登记", entry=entry)


@router.post("/{module}/{entry_id}/actions", response_model=ActionResult)
def run_action(module: str, entry_id: int, payload: ActionPayload) -> ActionResult:
    service = require_service(module)
    entry, message = service.run_action(entry_id, payload.action.strip())
    return ActionResult(ok=entry is not None, message=message, entry=entry)
