"""清单交付层：导出序列化共用规则、分段交付、交付回执与交接时段。

序列化规则（中文表头、字段顺序、公式形态文本、零行内容）从业务路由收拢到本模块，
各模块清单导出共用同一套成形逻辑，输出字节与既有行为一致。

交付层把一次清单导出登记为一次交付：
- 交付开始时对清单内容做快照，同一次交付的各分段共用同一依据，
  之后登记或撤回的记录不会拼进已经开始回传的内容；
- 分段内容逐行流式产出，接收方不必把整份大清单放进内存；
- 一份输出对应一个完整交付回执，回执只在能取回完整内容（全部分段送达）时授予；
- 未送全的交付可按车次保留最后交接时段，供调度查询是已保留待补还是可给其他车调度；
- 采购订单凭交付标识与原选编号标注选货依据，记录本次确有的交付证据；
  箱号独立核准只证明选货批次，不构成完整交付材料。
"""
from __future__ import annotations

import csv
import hashlib
import io
import json
import re
from contextlib import closing, contextmanager
from datetime import datetime
from typing import Any, Iterable, Iterator

from app.store import store

# ---------------------------------------------------------------------------
# 序列化共用规则：保持既有清单格式（中文表头、字段顺序、公式形态文本、零行内容）
# ---------------------------------------------------------------------------

FORMULA_PREFIXES = ("=", "+", "-", "@")


def export_columns(service) -> list[str]:
    """清单列：id + 模块列表字段（中文表头）+ status，顺序与此前一致。"""
    return ["id", *service.LIST_FIELDS, "status"]


def shape_row(item: dict[str, Any], columns: list[str]) -> list[Any]:
    """按列顺序取一行的原始值：id、各列表字段、status。"""
    values = []
    for column in columns:
        if column == "id":
            values.append(item.get("id"))
        elif column == "status":
            values.append(item.get("status", ""))
        else:
            values.append(item.get(column, ""))
    return values


def format_cell(value: Any) -> Any:
    """公式形态文本（以 = + - @ 开头）按既有规则加 ' 前缀，其余原样。"""
    if str(value or "").startswith(FORMULA_PREFIXES):
        return "'" + str(value)
    return value


def _csv_line(values: list[Any]) -> str:
    buffer = io.StringIO()
    writer = csv.writer(buffer, lineterminator="\n")
    writer.writerow(values)
    return buffer.getvalue()


def _header_chunk(columns: list[Any]) -> str:
    """清单首块：BOM + 中文表头行，与既有格式一致。"""
    return "\ufeff" + _csv_line(columns)


def iter_row_lines(columns: list[str], rows: Iterable[dict[str, Any]]) -> Iterator[str]:
    """逐行产出清单数据行文本，调用方不必把整份清单放进内存。"""
    for item in rows:
        yield _csv_line([format_cell(value) for value in shape_row(item, columns)])


def iter_csv_chunks(columns: list[str], rows: Iterable[dict[str, Any]]) -> Iterator[str]:
    """逐块产出完整清单 CSV：首块含 BOM 与中文表头，之后每行一块。

    零行时仍只产出 BOM + 表头，与既有格式一致。
    """
    yield _header_chunk(columns)
    yield from iter_row_lines(columns, rows)


# ---------------------------------------------------------------------------
# 交付存储：交付元数据 + 快照行（按段取用，不必整份读入内存）
# ---------------------------------------------------------------------------

class DeliveryStore:
    """清单交付的持久化：元数据一条一行，快照内容一行一条，按序号分段读取。"""

    def __init__(self, connect):
        self._connect = connect
        with closing(self._connect()) as db, db:
            db.execute(
                "CREATE TABLE IF NOT EXISTS deliveries ("
                "delivery_id TEXT PRIMARY KEY, payload TEXT NOT NULL)"
            )
            db.execute(
                "CREATE TABLE IF NOT EXISTS delivery_rows ("
                "delivery_id TEXT NOT NULL, seq INTEGER NOT NULL, "
                "ref_no TEXT, row TEXT NOT NULL, "
                "PRIMARY KEY (delivery_id, seq))"
            )

    @contextmanager
    def _edit(self):
        db = self._connect()
        try:
            db.execute("BEGIN IMMEDIATE")
            yield db
            db.commit()
        finally:
            db.close()

    def create(self, meta: dict[str, Any],
               packed_rows: list[tuple[int, str, str]]) -> dict[str, Any]:
        """登记一次交付：在写事务内分配交付标识并写入元数据与快照行。"""
        with self._edit() as db:
            prefix = "DLV-" + datetime.now().strftime("%Y%m%d")
            (count,) = db.execute(
                "SELECT COUNT(*) FROM deliveries WHERE delivery_id LIKE ?",
                (prefix + "-%",),
            ).fetchone()
            meta["delivery_id"] = f"{prefix}-{count + 1:04d}"
            db.execute(
                "INSERT INTO deliveries VALUES (?,?)",
                (meta["delivery_id"], json.dumps(meta, ensure_ascii=False)),
            )
            db.executemany(
                "INSERT INTO delivery_rows VALUES (?,?,?,?)",
                [
                    (meta["delivery_id"], seq, ref_no, payload)
                    for seq, ref_no, payload in packed_rows
                ],
            )
        return meta

    def get(self, delivery_id: str) -> dict[str, Any] | None:
        with closing(self._connect()) as db:
            row = db.execute(
                "SELECT payload FROM deliveries WHERE delivery_id=?", (delivery_id,)
            ).fetchone()
        return json.loads(row[0]) if row else None

    def update(self, delivery_id: str, mutate) -> dict[str, Any] | None:
        """在写事务内读改写交付元数据（登记分段送达、授予回执）。"""
        with self._edit() as db:
            row = db.execute(
                "SELECT payload FROM deliveries WHERE delivery_id=?", (delivery_id,)
            ).fetchone()
            if row is None:
                return None
            meta = json.loads(row[0])
            mutate(meta)
            db.execute(
                "UPDATE deliveries SET payload=? WHERE delivery_id=?",
                (json.dumps(meta, ensure_ascii=False), delivery_id),
            )
            return meta

    def iter_rows(self, delivery_id: str, start: int, stop: int) -> Iterator[dict[str, Any]]:
        """按序号区间逐行读出快照内容，只容纳当前分段。"""
        with closing(self._connect()) as db:
            cursor = db.execute(
                "SELECT row FROM delivery_rows "
                "WHERE delivery_id=? AND seq>=? AND seq<? ORDER BY seq",
                (delivery_id, start, stop),
            )
            for (payload,) in cursor:
                yield json.loads(payload)

    def has_ref(self, delivery_id: str, ref_no: str) -> bool:
        """核对某登记编号是否在交付快照内（追溯原选货批次）。"""
        with closing(self._connect()) as db:
            return db.execute(
                "SELECT 1 FROM delivery_rows WHERE delivery_id=? AND ref_no=? LIMIT 1",
                (delivery_id, str(ref_no)),
            ).fetchone() is not None


delivery_store = DeliveryStore(store.connect)


# ---------------------------------------------------------------------------
# 交付编排：开始交付、分段回传、送达登记、回执授予、交接时段
# ---------------------------------------------------------------------------

def _now() -> str:
    return datetime.now().isoformat(timespec="seconds")


def begin_delivery(
    service,
    *,
    filters: dict[str, str] | None = None,
    keyword: str | None = None,
    status: str | None = None,
    segment_size: int | None = None,
    vehicle_trip: str | None = None,
    reserve_slot: bool = False,
) -> dict[str, Any]:
    """开始一次清单交付：按既有来源取数并快照，同一次交付各分段共用该依据。

    行序、过滤与数据来源与既有导出一致；快照之后登记或撤回的记录
    不会拼进本次交付已经开始回传的内容。
    """
    items, _ = service.list_entries(
        filters=filters, keyword=keyword, status=status, page=1, size=1_000_000)
    columns = export_columns(service)
    digest = hashlib.sha256()
    digest.update(_header_chunk(columns).encode("utf-8"))
    packed_rows: list[tuple[int, str, str]] = []
    for seq, item in enumerate(items):
        line = _csv_line([format_cell(value) for value in shape_row(item, columns)])
        digest.update(line.encode("utf-8"))
        packed_rows.append(
            (seq, str(item.get("登记编号", "")), json.dumps(item, ensure_ascii=False)))
    row_count = len(packed_rows)
    size = segment_size if segment_size and segment_size > 0 else max(row_count, 1)
    meta = {
        "delivery_id": None,
        "module": service.MODULE,
        "created_at": _now(),
        "basis": {"filters": filters or {}, "keyword": keyword, "status": status},
        "columns": columns,
        "row_count": row_count,
        "segment_size": size,
        "segment_count": max(1, (row_count + size - 1) // size),
        "segments_delivered": [],
        "vehicle_trip": (vehicle_trip or "").strip() or None,
        "reserve_slot": bool(reserve_slot),
        "content_digest": "sha256:" + digest.hexdigest(),
        "receipt": None,
    }
    return delivery_store.create(meta, packed_rows)


def get_delivery_meta(delivery_id: str) -> dict[str, Any] | None:
    return delivery_store.get(delivery_id)


def segment_stream(meta: dict[str, Any], index: int) -> Iterator[str]:
    """产出指定分段的 CSV 文本；完整取回后登记送达，送全即授予回执。

    首段含 BOM 与中文表头，后续分段只含数据行；各段按序拼接即为整份清单。
    逐行从快照读取并产出，接收方不必把整份大清单放进内存。
    """
    start = index * meta["segment_size"]
    stop = start + meta["segment_size"]
    columns = meta["columns"]
    rows = delivery_store.iter_rows(meta["delivery_id"], start, stop)
    delivered = False
    try:
        if index == 0:
            yield _header_chunk(columns)
        yield from iter_row_lines(columns, rows)
        delivered = True
    finally:
        if delivered:
            _mark_segment_delivered(meta["delivery_id"], index)


def _mark_segment_delivered(delivery_id: str, index: int) -> None:
    """登记一个分段已送达；全部分段送达时授予本次交付唯一回执。"""
    def mutate(meta: dict[str, Any]) -> None:
        delivered = meta.setdefault("segments_delivered", [])
        if index not in delivered:
            delivered.append(index)
        if meta.get("receipt") is None and sorted(delivered) == list(range(meta["segment_count"])):
            meta["receipt"] = {
                "回执编号": "RCPT-" + delivery_id.removeprefix("DLV-"),
                "交付标识": delivery_id,
                "授予时间": _now(),
                "行数": meta["row_count"],
                "内容摘要": meta["content_digest"],
            }

    delivery_store.update(delivery_id, mutate)


def slot_state(meta: dict[str, Any]) -> dict[str, Any] | None:
    """交接时段状态：未送全时按车次保留待补，送全后释放可给其他车调度。"""
    trip = meta.get("vehicle_trip")
    if not trip:
        return None
    if meta.get("receipt"):
        return {
            "车次": trip,
            "交接时段": "最后交接时段",
            "状态": "可给其他车调度",
            "说明": "清单已送全，保留的交接时段已释放",
        }
    if meta.get("reserve_slot"):
        return {
            "车次": trip,
            "交接时段": "最后交接时段",
            "状态": "已保留待补",
            "说明": "清单未送全，最后交接时段为同一车次保留，待补送余下分段",
        }
    return {
        "车次": trip,
        "交接时段": "最后交接时段",
        "状态": "可给其他车调度",
        "说明": "本次交付未保留交接时段，可调度其他车辆",
    }


def delivery_status(delivery_id: str) -> dict[str, Any] | None:
    """交付状态查询：分段送达进度、回执与交接时段。"""
    meta = delivery_store.get(delivery_id)
    if meta is None:
        return None
    delivered = sorted(meta.get("segments_delivered", []))
    pending = [i for i in range(meta["segment_count"]) if i not in delivered]
    receipt = meta.get("receipt")
    return {
        "交付标识": meta["delivery_id"],
        "模块": meta["module"],
        "登记时间": meta["created_at"],
        "选货依据": meta["basis"],
        "行数": meta["row_count"],
        "分段大小": meta["segment_size"],
        "总分段数": meta["segment_count"],
        "已送达分段": delivered,
        "待送达分段": pending,
        "是否送全": not pending,
        "完整材料": bool(receipt),
        "回执": receipt,
        "交接时段": slot_state(meta),
        "内容摘要": meta["content_digest"],
    }


# ---------------------------------------------------------------------------
# 选货依据核对：采购订单凭交付标识与原选编号记录本次确有的交付证据
# ---------------------------------------------------------------------------

_BOX_SPLIT = re.compile(r"[,，、;；\s]+")


def _split_boxes(raw: Any) -> set[str]:
    return {part for part in _BOX_SPLIT.split(str(raw or "")) if part}


def delivery_evidence(
    delivery_id: Any,
    original_selection: Any,
    presented_boxes: Any = None,
) -> tuple[dict[str, Any] | None, list[str]]:
    """核对选货依据并生成交付证据。

    交付标识必须存在且属于仓储批次清单；原选编号必须能追到交付快照内的
    原选货批次。箱号独立核准只证明选货批次，不构成完整交付材料；
    只有已授予回执的交付才记为完整材料。
    """
    meta = delivery_store.get(str(delivery_id or "").strip())
    if meta is None:
        return None, [f"清单交付 {delivery_id} 不存在"]
    if meta["module"] != "warehouse":
        return None, [f"清单交付 {delivery_id} 不属于仓储批次清单（模块 {meta['module']}）"]
    original = str(original_selection or "").strip()
    if not original:
        return None, ["标注选货依据需同时提供原选编号"]
    if not delivery_store.has_ref(meta["delivery_id"], original):
        return None, [
            f"原选编号 {original} 不在交付 {meta['delivery_id']} 的清单快照内，"
            f"无法追到原选货批次"
        ]

    box_check: dict[str, Any] = {"结果": "未提供", "说明": "未随单提供箱号"}
    presented_raw = str(presented_boxes or "").strip()
    if presented_raw:
        wh = store.find_by_field("warehouse", "登记编号", original)
        signed = _split_boxes(wh.get("签出箱号")) if wh else set()
        presented = _split_boxes(presented_raw)
        if not signed:
            box_check = {
                "结果": "未核准",
                "说明": f"仓储批次 {original} 无仓管独立签出的箱号记录，随单箱号未获核准",
            }
        elif not presented.issubset(signed):
            return None, [f"随单箱号与仓管为 {original} 独立签出的记录不符"]
        else:
            box_check = {
                "结果": "通过",
                "说明": f"箱号独立核准仅证明选货批次为 {original}，不构成完整交付材料",
                "箱号": sorted(presented),
            }

    receipt = meta.get("receipt")
    delivered = sorted(meta.get("segments_delivered", []))
    evidence = {
        "交付标识": meta["delivery_id"],
        "原选编号": original,
        "清单模块": meta["module"],
        "内容摘要": meta["content_digest"],
        "交付状态": "已完成" if receipt else "分段交付中",
        "已送达段": len(delivered),
        "总段数": meta["segment_count"],
        "完整材料": bool(receipt),
        "回执编号": receipt["回执编号"] if receipt else None,
        "箱号核对": box_check,
        "登记时间": _now(),
    }
    return evidence, []
