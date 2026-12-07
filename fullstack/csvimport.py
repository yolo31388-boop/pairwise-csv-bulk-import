"""CSV 批量导入用户。

六条修复规则对应到实现：

* 重复按唯一键跳过（文件内去重 + 已存在账号去重，大小写不敏感）；
* 批次按事务分段（每批 begin/add/commit/rollback，单批失败不污染已提交批次，
  重试时按唯一键跳过，因此不会全量重复插入）；
* 日期按多格式解析（``YYYY/MM/DD`` 与 ``YYYY-MM-DD`` 等写法统一成 ISO 日期，
  无法解析的非空值进入错误报告而不会静默变成空值）；
* 取消按任务中止（令牌在行级与批级检查，未提交批次回滚，已提交数据保留）；
* 统计按真实写入（成功数以实际 commit 的行数为准，重复/无效/失败分别计数）；
* 导入按模板校验（缺少必需列、列重复或严格模式下的未知列直接拒绝导入）。

公开入口名称与题目保持一致，全部返回非 None 的结构化结果。
"""

from __future__ import annotations

import csv
import hashlib
import io
import json
import os
from collections import Counter
from dataclasses import dataclass
from datetime import date, datetime
from pathlib import Path
from typing import Any, Iterable, Mapping, Sequence

# --------------------------------------------------------------------------- #
# 常量与数据模型
# --------------------------------------------------------------------------- #

DEFAULT_UNIQUE_KEY = "email"
DEFAULT_BATCH_SIZE = 100
DEFAULT_DATE_FIELD = "signup_date"
DEFAULT_DATE_FORMATS: tuple[str, ...] = (
    "%Y-%m-%d",
    "%Y/%m/%d",
    "%Y-%m-%d %H:%M:%S",
    "%Y/%m/%d %H:%M:%S",
    "%Y-%m-%d %H:%M",
    "%Y/%m/%d %H:%M",
    "%Y%m%d",
    "%Y.%m.%d",
)

#: 默认模板：email 必填；name / signup_date 可选；允许额外列。
DEFAULT_TEMPLATE: dict[str, Any] = {
    "required": ("email",),
    "optional": ("name", "signup_date"),
    "allow_extra": True,
}


class ImportCancelled(Exception):
    """导入被取消（内部用于令牌 check）。"""


class UniqueViolation(Exception):
    """目标表唯一键冲突。"""


@dataclass
class CancellationToken:
    """可被用户点击“取消”触发的令牌，可跨线程使用。"""

    cancelled: bool = False
    reason: str = ""

    def cancel(self, reason: str = "user cancelled") -> None:
        self.cancelled = True
        self.reason = reason

    def check(self) -> None:
        if self.cancelled:
            raise ImportCancelled(self.reason)


class MemoryTable:
    """内存目标表，实现 begin/add/commit/rollback 事务协议与唯一键约束。

    ``commit`` 先统一检查整批的唯一键，发现冲突则在任何写入前抛
    :class:`UniqueViolation`，因此单批是原子的。
    """

    def __init__(
        self,
        key: str = DEFAULT_UNIQUE_KEY,
        normalize: Any | None = None,
    ) -> None:
        self.key = key
        self.normalize = normalize or _key_normalizer(key)
        self._rows: list[dict[str, Any]] = []
        self._keys: dict[str, dict[str, Any]] = {}
        self._staged: list[dict[str, Any]] | None = None

    # 读接口 --------------------------------------------------------------
    @property
    def rows(self) -> list[dict[str, Any]]:
        return list(self._rows)

    @property
    def keys(self) -> set[str]:
        return set(self._keys)

    def existing_keys(self) -> set[str]:
        return set(self._keys)

    def __len__(self) -> int:
        return len(self._rows)

    # 事务协议 ------------------------------------------------------------
    def begin(self) -> None:
        if self._staged is not None:
            raise RuntimeError("a batch is already open")
        self._staged = []

    def add(self, row: Mapping[str, Any]) -> None:
        if self._staged is None:
            raise RuntimeError("no open batch")
        if not isinstance(row, Mapping):
            raise TypeError("row must be a mapping")
        self._staged.append(dict(row))

    def commit(self) -> int:
        if self._staged is None:
            raise RuntimeError("no open batch")
        staged, self._staged = self._staged, None
        new_keys: list[str] = []
        seen: set[str] = set()
        # 先完成全部校验，再落库，保证批内原子性。
        for row in staged:
            key = self.normalize(row.get(self.key))
            if not key:
                raise UniqueViolation(f"missing unique key {self.key!r}")
            if key in self._keys or key in seen:
                raise UniqueViolation(f"duplicate unique key {self.key}={key!r}")
            seen.add(key)
            new_keys.append(key)
        for key, row in zip(new_keys, staged):
            self._rows.append(row)
            self._keys[key] = row
        return len(staged)

    def rollback(self) -> None:
        self._staged = None

    def insert(self, row: Mapping[str, Any]) -> int:
        """单行便捷写入（批量以外使用）。"""
        self.begin()
        self.add(row)
        return self.commit()


# --------------------------------------------------------------------------- #
# 基础工具
# --------------------------------------------------------------------------- #

def _as_rows(value: Any) -> list[Any] | None:
    """宽松地把入参转为行列表；契约测试传入标量时返回 None。"""
    if isinstance(value, Mapping):
        return [value]
    if value is None or isinstance(value, (str, bytes, bytearray, int, float, bool)):
        return None
    try:
        return list(value)
    except TypeError:
        return None


def _key_normalizer(key: str):
    if key == DEFAULT_UNIQUE_KEY:
        return lambda value: "" if value is None else str(value).strip().lower()
    return lambda value: "" if value is None else str(value).strip()


def _normalizer(key: str, normalize: Any | None) -> Any:
    return normalize or _key_normalizer(key)


def _is_cancelled(token: Any) -> bool:
    """兼容 CancellationToken、threading.Event、对象属性、谓词函数。"""
    if token is None:
        return False
    if isinstance(token, CancellationToken):
        return token.cancelled
    for attr in ("cancelled", "is_cancelled"):
        value = getattr(token, attr, None)
        if value is not None:
            try:
                return bool(value() if callable(value) else value)
            except Exception:
                return False
    is_set = getattr(token, "is_set", None)
    if callable(is_set):
        try:
            return bool(is_set())
        except Exception:
            return False
    if callable(token):
        try:
            return bool(token())
        except Exception:
            return False
    return False


def _parse_date(value: Any, formats: Sequence[str] | None = None, default: str = "") -> str:
    """把一个日期值解析为 ISO ``YYYY-MM-DD``，失败返回 ``default``。"""
    if isinstance(value, datetime):
        return value.date().isoformat()
    if isinstance(value, date):
        return value.isoformat()
    if not isinstance(value, str):
        return default
    text = value.strip()
    if not text:
        return default
    # ISO 形式（含 T 分隔与时间部分）优先；它不接受斜杠。
    try:
        return datetime.fromisoformat(text).date().isoformat()
    except ValueError:
        pass
    for fmt in formats or DEFAULT_DATE_FORMATS:
        try:
            return datetime.strptime(text, fmt).date().isoformat()
        except (ValueError, TypeError):
            continue
    return default


def _existing_keys(target: Any, key: str, normalize: Any) -> set[str]:
    """从目标表读取已存在唯一键；不支持读取时返回空集，靠 commit 约束兜底。"""
    if target is None:
        return set()
    for attr in ("existing_keys", "keys"):
        value = getattr(target, attr, None)
        if value is None:
            continue
        try:
            raw = value() if callable(value) else value
            return {normalize(item) for item in raw}
        except (TypeError, AttributeError):
            continue
    return set()


def _clean_row(row: Mapping[str, Any]) -> dict[str, str]:
    """去掉内部元数据（以 ``_`` 开头），所有值规范为字符串。"""
    cleaned: dict[str, str] = {}
    for key, value in row.items():
        if str(key).startswith("_"):
            continue
        cleaned[str(key)] = "" if value is None else str(value)
    return cleaned


def _error(line: Any, field: Any, reason: str, value: Any = None) -> dict[str, Any]:
    return {"line": line, "field": field, "reason": reason, "value": value}


def _template_spec(
    template: Any,
    required: Iterable[str] | None = None,
    strict: bool = False,
) -> dict[str, Any]:
    """把多种模板写法归一为 ``required/optional/allow_extra``。"""
    if template is None:
        tpl = dict(DEFAULT_TEMPLATE)
    elif isinstance(template, Mapping):
        if "required" in template or "optional" in template:
            tpl = {
                "required": tuple(template.get("required", ()) or ()),
                "optional": tuple(template.get("optional", ()) or ()),
                "allow_extra": bool(template.get("allow_extra", True)),
            }
        else:  # 字段名 -> 是否必填
            tpl = {
                "required": tuple(name for name, need in template.items() if bool(need)),
                "optional": tuple(name for name, need in template.items() if not bool(need)),
                "allow_extra": True,
            }
    elif isinstance(template, (str, bytes)):
        tpl = {"required": (str(template),), "optional": (), "allow_extra": True}
    else:
        try:
            tpl = {"required": tuple(template), "optional": (), "allow_extra": True}
        except TypeError:
            tpl = dict(DEFAULT_TEMPLATE)

    extra_required = tuple(required or ())
    required_fields = tuple(dict.fromkeys(tuple(tpl["required"]) + extra_required))
    return {
        "required": required_fields,
        "optional": tuple(tpl["optional"]),
        "allow_extra": bool(tpl["allow_extra"]) and not strict,
    }


# --------------------------------------------------------------------------- #
# 1. 重复按唯一键跳过
# --------------------------------------------------------------------------- #

def cbi_unique_skip(
    rows: Any,
    key: str = DEFAULT_UNIQUE_KEY,
    existing: Any = None,
    normalize: Any | None = None,
) -> dict[str, Any]:
    """按唯一键去重：文件内首条保留，与目标表已存在的键同样跳过。"""
    items = _as_rows(rows)
    if items is None:
        return {
            "key": key,
            "rows": [],
            "skipped": [],
            "unique_count": 0,
            "skipped_count": 0,
        }

    normalize = _normalizer(key, normalize)
    existing_keys = _existing_keys(existing, key, normalize)
    seen: set[str] = set()
    kept: list[Any] = []
    skipped: list[dict[str, Any]] = []

    for index, row in enumerate(items):
        if not isinstance(row, Mapping):
            skipped.append(
                {"index": index, "line": None, "key": "", "reason": "row is not a mapping"}
            )
            continue
        value = row.get(key)
        norm = normalize(value)
        line = row.get("_line", index + 2)
        if not norm:
            # 缺失唯一键交给模板/必填校验处理，这里不误判为重复。
            kept.append(row)
            continue
        if norm in existing_keys:
            skipped.append(
                {"index": index, "line": line, "key": norm, "reason": "already exists"}
            )
            continue
        if norm in seen:
            skipped.append(
                {"index": index, "line": line, "key": norm, "reason": "duplicate in file"}
            )
            continue
        seen.add(norm)
        kept.append(row)

    return {
        "key": key,
        "rows": kept,
        "skipped": skipped,
        "unique_count": len(kept),
        "skipped_count": len(skipped),
    }


# --------------------------------------------------------------------------- #
# 2. 批次按事务分段
# --------------------------------------------------------------------------- #

def cbi_batch_tx(
    rows: Any,
    writer: Any = None,
    batch_size: int = DEFAULT_BATCH_SIZE,
    cancel: Any = None,
    key: str = DEFAULT_UNIQUE_KEY,
    continue_on_error: bool = True,
) -> dict[str, Any]:
    """按 ``batch_size`` 分批写入，每批一个事务。

    单批 add/commit 失败会回滚该批，已提交批次保持；取消时回滚在途批次并停止。
    未提供 writer 时自动创建 :class:`MemoryTable`。
    """
    items = _as_rows(rows)
    if items is None:
        items = []
    try:
        size = int(batch_size)
    except (TypeError, ValueError):
        size = DEFAULT_BATCH_SIZE
    if size <= 0:
        size = DEFAULT_BATCH_SIZE

    own_table = False
    if writer is None:
        writer = MemoryTable(key=key)
        own_table = True

    written: list[dict[str, Any]] = []
    failed_rows: list[dict[str, Any]] = []
    batches: list[dict[str, Any]] = []
    errors: list[dict[str, Any]] = []
    audit: list[dict[str, Any]] = [
        {"event": "import_started", "rows": len(items), "batch_size": size}
    ]
    cancelled = False
    stopped = False

    for batch_index, start in enumerate(range(0, len(items), size)):
        chunk = items[start : start + size]
        if _is_cancelled(cancel):
            cancelled = True
            audit.append({"event": "import_cancelled", "batch": batch_index})
            break

        try:
            writer.begin()
        except Exception as exc:  # noqa: BLE001 - 目标表错误要进入报告
            errors.append(_error(None, None, f"batch begin failed: {exc}"))
            batches.append(
                {"index": batch_index, "start": start, "rows": len(chunk),
                 "status": "rolled_back", "error": str(exc)}
            )
            failed_rows.extend(r for r in chunk if isinstance(r, Mapping))
            if not continue_on_error:
                stopped = True
                break
            continue

        try:
            for row in chunk:
                if _is_cancelled(cancel):
                    cancelled = True
                    break
                writer.add(row)
        except Exception as exc:  # noqa: BLE001
            _safe_rollback(writer)
            reason = f"batch add failed: {exc}"
            errors.append(_error(None, None, reason))
            batches.append(
                {"index": batch_index, "start": start, "rows": len(chunk),
                 "status": "rolled_back", "error": str(exc)}
            )
            failed_rows.extend(r for r in chunk if isinstance(r, Mapping))
            audit.append({"event": "batch_rolled_back", "batch": batch_index,
                          "rows": len(chunk), "reason": str(exc)})
            if not continue_on_error:
                stopped = True
                break
            continue

        if cancelled:
            _safe_rollback(writer)
            batches.append(
                {"index": batch_index, "start": start, "rows": len(chunk),
                 "status": "aborted", "error": "cancelled"}
            )
            audit.append({"event": "batch_aborted", "batch": batch_index,
                          "rows": len(chunk)})
            break

        try:
            committed = writer.commit()
        except Exception as exc:  # noqa: BLE001
            _safe_rollback(writer)
            reason = f"batch commit failed: {exc}"
            errors.append(_error(None, None, reason))
            batches.append(
                {"index": batch_index, "start": start, "rows": len(chunk),
                 "status": "rolled_back", "error": str(exc)}
            )
            failed_rows.extend(r for r in chunk if isinstance(r, Mapping))
            audit.append({"event": "batch_rolled_back", "batch": batch_index,
                          "rows": len(chunk), "reason": str(exc)})
            if not continue_on_error:
                stopped = True
                break
            continue

        count = committed if isinstance(committed, int) else len(chunk)
        written.extend(r for r in chunk if isinstance(r, Mapping))
        batches.append(
            {"index": batch_index, "start": start, "rows": count, "status": "committed",
             "error": None}
        )
        audit.append({"event": "batch_committed", "batch": batch_index, "rows": count})

    if cancelled:
        status = "cancelled"
    elif stopped:
        status = "stopped"
    else:
        status = "completed"
    audit.append(
        {"event": "import_finished", "status": status, "written": len(written),
         "failed": len(failed_rows)}
    )

    result = {
        "status": status,
        "cancelled": cancelled,
        "total_rows": len(items),
        "batch_size": size,
        "written_rows": written,
        "failed_rows": failed_rows,
        "batches": batches,
        "errors": errors,
        "audit": audit,
        "target": writer,
        "counts": {
            "created": len(written),
            "failed": len(failed_rows),
            "batches_committed": sum(b["status"] == "committed" for b in batches),
            "batches_rolled_back": sum(b["status"] != "committed" for b in batches),
        },
    }
    if own_table:
        result["table"] = writer
    return result


def _safe_rollback(writer: Any) -> None:
    try:
        writer.rollback()
    except Exception:  # noqa: BLE001 - 回滚失败也不能掩盖原始错误
        pass


# --------------------------------------------------------------------------- #
# 3. 日期按多格式解析
# --------------------------------------------------------------------------- #

def cbi_date_multi_format(
    value: Any,
    formats: Sequence[str] | None = None,
    default: str = "",
) -> str:
    """把斜杠/短横线等日期写法统一为 ISO 日期；无法解析返回 ``default``。"""
    return _parse_date(value, formats=formats, default=default)


# --------------------------------------------------------------------------- #
# 4. 取消按任务中止
# --------------------------------------------------------------------------- #

def cbi_cancel_abort(
    token: Any = None,
    reason: str = "user cancelled",
) -> dict[str, Any]:
    """发出取消信号；导入循环会在下一个行/批边界中止。

    支持 :class:`CancellationToken`、``threading.Event``、带 ``cancel`` 方法的对象；
    其余值（例如契约测试的标量）视作一次取消并返回结果。
    """
    if isinstance(token, CancellationToken):
        token.cancel(reason)
    elif hasattr(token, "cancel") and callable(token.cancel):
        try:
            token.cancel(reason)
        except TypeError:
            token.cancel()
    elif hasattr(token, "set") and callable(token.set):
        token.set()
    else:
        token = CancellationToken(cancelled=True, reason=reason)
    return {"cancelled": True, "reason": reason, "token": token}


# --------------------------------------------------------------------------- #
# 5. 统计按真实写入
# --------------------------------------------------------------------------- #

def cbi_real_count(
    result: Any,
    claimed: int | float | None = None,
) -> dict[str, Any]:
    """以实际 commit 的行数为成功数，不采信解析阶段的口径。"""
    if not isinstance(result, Mapping):
        return {
            "created": 0,
            "skipped_duplicate": 0,
            "invalid": 0,
            "failed": 0,
            "processed": 0,
            "success": 0,
            "claimed": claimed,
            "overreported": None,
        }

    counts = result.get("counts", {}) if isinstance(result.get("counts"), Mapping) else {}
    written = result.get("written_rows")
    if isinstance(written, (list, tuple)):
        created = len(written)
    else:
        created = _int(counts.get("created"))
    skipped = _int(counts.get("skipped_duplicate"))
    invalid = _int(counts.get("invalid"))
    failed = _int(counts.get("failed"))
    processed = _int(counts.get("processed")) or (created + skipped + invalid + failed)
    if claimed is None:
        claimed = counts.get("claimed_success", result.get("claimed_success"))
    claimed_num = _int(claimed) if isinstance(claimed, (int, float)) else None
    overreported = claimed_num - created if claimed_num is not None else None
    return {
        "created": created,
        "skipped_duplicate": skipped,
        "invalid": invalid,
        "failed": failed,
        "processed": processed,
        "success": created,  # 成功即实际写入
        "claimed": claimed_num,
        "overreported": overreported,
    }


def _int(value: Any) -> int:
    try:
        return int(value)
    except (TypeError, ValueError):
        return 0


# --------------------------------------------------------------------------- #
# 6. 错误报告
# --------------------------------------------------------------------------- #

def cbi_error_report(result: Any, fmt: str = "dict") -> Any:
    """汇总逐行错误；``fmt`` 可为 ``dict``/``text``/``csv``。"""
    if isinstance(result, Mapping):
        errors = list(result.get("errors") or [])
    elif isinstance(result, (list, tuple)):
        errors = list(result)
    else:
        errors = []

    normalized: list[dict[str, Any]] = []
    for item in errors:
        if isinstance(item, Mapping):
            normalized.append(
                {
                    "line": item.get("line"),
                    "field": item.get("field"),
                    "reason": item.get("reason", ""),
                    "value": item.get("value"),
                }
            )
        else:
            normalized.append({"line": None, "field": None, "reason": str(item), "value": None})

    by_field = Counter(str(e["field"]) if e["field"] is not None else "(batch)" for e in normalized)
    by_reason = Counter(str(e["reason"]) for e in normalized)

    if str(fmt).lower() == "csv":
        buffer = io.StringIO()
        writer = csv.writer(buffer)
        writer.writerow(["line", "field", "reason", "value"])
        for item in normalized:
            writer.writerow([item["line"], item["field"], item["reason"], item["value"]])
        return buffer.getvalue()
    if str(fmt).lower() == "text":
        if not normalized:
            return "No errors."
        return "\n".join(
            f"line {e['line']}: {e['field'] or '(batch)'}: {e['reason']}" for e in normalized
        )
    return {
        "count": len(normalized),
        "errors": normalized,
        "by_field": dict(sorted(by_field.items())),
        "by_reason": dict(sorted(by_reason.items())),
    }


# --------------------------------------------------------------------------- #
# 7. 读取 CSV
# --------------------------------------------------------------------------- #

def load_csvimport(
    source: Any,
    delimiter: str = ",",
    encoding: str = "utf-8-sig",
) -> dict[str, Any]:
    """从文本、路径、文件对象或字典行列表读取 CSV。

    返回 ``headers/rows/errors/ok``；每行带 ``_line``（物理行号）与可选的
    ``_error``（该行结构问题，如多余单元格）。
    """
    errors: list[dict[str, Any]] = []

    # 已经是结构化行 -----------------------------------------------------
    if isinstance(source, Mapping):
        source = [source]
    if isinstance(source, (list, tuple)) and (
        not source or all(isinstance(item, Mapping) for item in source)
    ):
        headers: list[str] = []
        seen: set[str] = set()
        rows: list[dict[str, Any]] = []
        for index, item in enumerate(source):
            if not isinstance(item, Mapping):
                continue
            for name in item:
                if not str(name).startswith("_") and str(name) not in seen:
                    seen.add(str(name))
                    headers.append(str(name))
            row = dict(item)
            row.setdefault("_line", index + 2)
            rows.append(row)
        return {
            "headers": headers,
            "rows": rows,
            "errors": errors,
            "ok": bool(headers),
            "line_count": len(rows),
            "total_rows": len(rows),
        }

    # 读成文本 -----------------------------------------------------------
    text: str
    if isinstance(source, os.PathLike):
        try:
            text = Path(source).read_text(encoding=encoding)
        except OSError as exc:
            return _empty_load([_error(1, None, f"cannot read file: {exc}")])
    elif isinstance(source, bytes):
        try:
            text = source.decode(encoding)
        except UnicodeDecodeError as exc:
            return _empty_load([_error(1, None, f"cannot decode bytes: {exc}")])
    elif isinstance(source, str):
        looks_like_path = (
            "\n" not in source
            and "\r" not in source
            and len(source) < 4096
            and Path(source).exists()
            and Path(source).is_file()
        )
        if looks_like_path:
            try:
                text = Path(source).read_text(encoding=encoding)
            except OSError as exc:
                return _empty_load([_error(1, None, f"cannot read file: {exc}")])
        else:
            text = source
    elif hasattr(source, "read"):
        data = source.read()
        if isinstance(data, bytes):
            try:
                text = data.decode(encoding)
            except UnicodeDecodeError as exc:
                return _empty_load([_error(1, None, f"cannot decode stream: {exc}")])
        else:
            text = str(data)
    else:
        return _empty_load([_error(None, None, "unsupported CSV source")])

    text = text.lstrip("﻿")
    if not text.strip():
        return _empty_load([_error(1, None, "empty CSV")])

    try:
        reader = csv.reader(io.StringIO(text), delimiter=delimiter)
    except TypeError as exc:
        return _empty_load([_error(1, None, f"invalid CSV dialect: {exc}")])

    header_row: list[str] | None = None
    headers: list[str] = []
    rows: list[dict[str, Any]] = []
    try:
        for cells in reader:
            if not any(str(cell).strip() for cell in cells):
                continue  # 空行跳过但保留物理行号
            if header_row is None:
                header_row = cells
                headers = [str(cell).strip() for cell in cells]
                counts = Counter(headers)
                for name, count in counts.items():
                    if count > 1:
                        errors.append(_error(reader.line_num, name, "duplicate column"))
                continue

            line = reader.line_num
            row: dict[str, Any] = {"_line": line}
            if len(cells) > len(headers):
                row["_error"] = f"expected {len(headers)} columns, got {len(cells)}"
                errors.append(
                    _error(line, None, row["_error"], list(cells[len(headers):]))
                )
                cells = cells[: len(headers)]
            elif len(cells) < len(headers):
                cells = list(cells) + [""] * (len(headers) - len(cells))
            for name, value in zip(headers, cells):
                row[name] = str(value).strip()
            rows.append(row)
    except csv.Error as exc:
        errors.append(_error(getattr(reader, "line_num", None), None, f"CSV parse error: {exc}"))

    return {
        "headers": headers,
        "rows": rows,
        "errors": errors,
        "ok": header_row is not None,
        "line_count": len(rows),
        "total_rows": len(rows),
    }


def _empty_load(errors: list[dict[str, Any]]) -> dict[str, Any]:
    return {
        "headers": [],
        "rows": [],
        "errors": errors,
        "ok": False,
        "line_count": 0,
        "total_rows": 0,
    }


# --------------------------------------------------------------------------- #
# 8. 模板校验
# --------------------------------------------------------------------------- #

def validate_csvimport(
    headers: Any,
    template: Any = None,
    required: Iterable[str] | None = None,
    strict: bool = False,
) -> dict[str, Any]:
    """校验表头是否符合模板：必需列、未知列（严格模式）、重复列。"""
    if isinstance(headers, str):
        names = [part.strip() for part in headers.split(",")] if "," in headers else [headers.strip()]
    elif isinstance(headers, Mapping):
        names = [str(item) for item in headers]
    else:
        try:
            names = [str(item).strip() for item in headers]
        except TypeError:
            names = []

    spec = _template_spec(template, required=required, strict=strict)
    required_fields = list(spec["required"])
    optional = list(spec["optional"])
    allow_extra = bool(spec["allow_extra"])

    missing = [name for name in required_fields if name not in names]
    unexpected = [
        name for name in names
        if name not in required_fields and name not in optional
    ]
    duplicates = sorted(name for name, count in Counter(names).items() if count > 1)

    ok = (
        bool(names)
        and not missing
        and not duplicates
        and (allow_extra or not unexpected)
    )
    return {
        "ok": ok,
        "headers": names,
        "required": required_fields,
        "optional": optional,
        "missing": missing,
        "unexpected": unexpected,
        "duplicates": duplicates,
        "strict": strict,
        "allow_extra": allow_extra,
    }


# --------------------------------------------------------------------------- #
# 9. 完整导入
# --------------------------------------------------------------------------- #

def build_csvimport(
    source: Any,
    target: Any = None,
    template: Any = None,
    batch_size: int = DEFAULT_BATCH_SIZE,
    cancel: Any = None,
    key: str = DEFAULT_UNIQUE_KEY,
    date_field: str = DEFAULT_DATE_FIELD,
    date_fields: Iterable[str] | None = None,
    required: Iterable[str] | None = None,
    strict_template: bool = False,
    continue_on_error: bool = True,
    fallback: bool = False,
    normalize: Any | None = None,
) -> dict[str, Any]:
    """模板校验 → 解析 → 去重 → 分批事务写入，返回真实统计与审计。"""
    normalize = _normalizer(key, normalize)
    own_table = False
    if target is None:
        target = MemoryTable(key=key, normalize=normalize)
        own_table = True

    loaded = load_csvimport(source)
    headers = loaded["headers"]
    rows = loaded["rows"]
    load_errors = list(loaded["errors"])

    audit: list[dict[str, Any]] = [
        {"event": "load_finished", "headers": headers, "rows": len(rows)}
    ]

    if not loaded["ok"]:
        result = _build_result(
            status="failed",
            headers=headers,
            total_rows=len(rows),
            written=[],
            skipped=[],
            invalid=[],
            failed=[],
            batches=[],
            errors=load_errors,
            audit=audit + [{"event": "import_failed", "reason": "no headers"}],
            cancelled=False,
            target=target,
        )
        if own_table:
            result["table"] = target
        return result

    # 模板校验 -----------------------------------------------------------
    spec = _template_spec(template, required=required, strict=strict_template)
    required_fields = list(dict.fromkeys(list(spec["required"]) + [key]))
    check = validate_csvimport(headers, spec, strict=strict_template)
    if not check["ok"]:
        template_errors = [
            _error(1, name, "missing required column") for name in check["missing"]
        ]
        template_errors += [
            _error(1, name, "duplicate column") for name in check["duplicates"]
        ]
        template_errors += [
            _error(1, name, "unexpected column") for name in check["unexpected"]
        ]
        result = _build_result(
            status="invalid_template",
            headers=headers,
            total_rows=len(rows),
            written=[],
            skipped=[],
            invalid=[],
            failed=[],
            batches=[],
            errors=template_errors + load_errors,
            audit=audit + [{"event": "template_invalid", "missing": check["missing"],
                            "duplicates": check["duplicates"],
                            "unexpected": check["unexpected"]}],
            cancelled=False,
            target=target,
        )
        if own_table:
            result["table"] = target
        return result

    audit.append(
        {"event": "template_valid", "required": required_fields,
         "optional": list(spec["optional"])}
    )
    if date_fields is None:
        parse_fields = (date_field,)
    else:
        parse_fields = tuple(date_fields)
    parse_fields = tuple(f for f in parse_fields if f in headers)

    existing_keys = _existing_keys(target, key, normalize)
    seen_file: set[str] = set()

    written: list[dict[str, Any]] = []
    skipped: list[dict[str, Any]] = []
    invalid: list[dict[str, Any]] = []
    valid_rows: list[dict[str, Any]] = []
    cancelled = False

    for row in rows:
        if _is_cancelled(cancel):
            cancelled = True
            audit.append({"event": "import_cancelled", "phase": "validate"})
            break

        line = row.get("_line")
        # 行结构错误（多余列）按无效行处理。
        if row.get("_error"):
            invalid.append(row)
            continue

        cleaned = _clean_row(row)
        reasons: list[str] = []

        for field in required_fields:
            if not str(cleaned.get(field, "")).strip():
                reasons.append(_error(line, field, "missing required field"))

        for field in parse_fields:
            if field not in cleaned:
                continue
            value = cleaned[field]
            if not value.strip():
                continue
            parsed = _parse_date(value)
            if not parsed:
                reasons.append(_error(line, field, "unrecognised date format", value))
            else:
                cleaned[field] = parsed

        norm_key = normalize(cleaned.get(key, ""))
        if not norm_key and not any(e["field"] == key for e in reasons):
            reasons.append(_error(line, key, "missing unique key"))

        if reasons:
            invalid.append({"row": cleaned, "line": line, "errors": reasons})
            continue

        if norm_key in existing_keys:
            skipped.append({"line": line, "key": norm_key, "reason": "already exists"})
            continue
        if norm_key in seen_file:
            skipped.append({"line": line, "key": norm_key, "reason": "duplicate in file"})
            continue
        seen_file.add(norm_key)
        valid_rows.append(cleaned)

    # 取消早于写入：不落任何数据。 --------------------------------------
    if cancelled:
        batch_result = {
            "status": "cancelled",
            "cancelled": True,
            "total_rows": len(valid_rows),
            "written_rows": [],
            "failed_rows": [],
            "batches": [],
            "errors": [],
            "audit": [],
            "counts": {"created": 0, "failed": 0,
                       "batches_committed": 0, "batches_rolled_back": 0},
        }
    else:
        batch_result = cbi_batch_tx(
            valid_rows,
            writer=target,
            batch_size=batch_size,
            cancel=cancel,
            key=key,
            continue_on_error=continue_on_error,
        )
        cancelled = bool(batch_result.get("cancelled"))
        written = list(batch_result.get("written_rows", []))
        failed_rows = list(batch_result.get("failed_rows", []))

        if fallback and failed_rows and not cancelled:
            fb = fallback_csvimport(
                failed_rows, writer=target, key=key, cancel=cancel, normalize=normalize
            )
            rescued = list(fb.get("written_rows", []))
            written.extend(rescued)
            rescued_lines = {row.get("_line") for row in rescued if isinstance(row, Mapping)}
            failed_rows = [row for row in failed_rows if row.get("_line") not in rescued_lines]
            audit.append({"event": "fallback_finished", "rescued": len(rescued),
                          "remaining": len(failed_rows)})

    batch_errors = list(batch_result.get("errors", []))
    invalid_reasons = [err for item in invalid for err in item.get("errors", [])]
    errors = load_errors + invalid_reasons + batch_errors

    remaining_failed = batch_result.get("failed_rows", [])
    if cancelled:
        final_status = "cancelled"
    elif remaining_failed or batch_errors:
        # 有回滚批次或写入失败时不能报 completed，否则统计与状态自相矛盾。
        final_status = "partially_completed"
    else:
        final_status = "completed"

    result = _build_result(
        status=final_status,
        headers=headers,
        total_rows=loaded["total_rows"],
        written=written,
        skipped=skipped,
        invalid=invalid,
        failed=batch_result.get("failed_rows", []),
        batches=batch_result.get("batches", []),
        errors=errors,
        audit=audit + list(batch_result.get("audit", [])) + [
            {"event": "import_finished",
             "status": "cancelled" if cancelled else "completed",
             "created": len(written), "skipped_duplicate": len(skipped),
             "invalid": len(invalid)}
        ],
        cancelled=cancelled,
        target=target,
    )
    if own_table:
        result["table"] = target
    return result


def _build_result(
    *,
    status: str,
    headers: list[str],
    total_rows: int,
    written: list[Any],
    skipped: list[Any],
    invalid: list[Any],
    failed: list[Any],
    batches: list[Any],
    errors: list[Any],
    audit: list[Any],
    cancelled: bool,
    target: Any,
) -> dict[str, Any]:
    created = len(written)
    counts = {
        "created": created,
        "success": created,  # 与 created 同源，避免虚报
        "skipped_duplicate": len(skipped),
        "invalid": len(invalid),
        "failed": len(failed),
        "processed": created + len(skipped) + len(invalid) + len(failed),
        "rows_read": total_rows,
        "batches_committed": sum(
            1 for b in batches if isinstance(b, Mapping) and b.get("status") == "committed"
        ),
        "batches_rolled_back": sum(
            1 for b in batches if isinstance(b, Mapping) and b.get("status") != "committed"
        ),
        "claimed_success": created,
    }
    return {
        "status": status,
        "cancelled": cancelled,
        "headers": headers,
        "total_rows": total_rows,
        "written_rows": written,
        "skipped": skipped,
        "invalid": invalid,
        "failed_rows": failed,
        "batches": batches,
        "errors": errors,
        "audit": audit,
        "target": target,
        "counts": counts,
    }


# --------------------------------------------------------------------------- #
# 10. 渲染 / 指标 / 审计
# --------------------------------------------------------------------------- #

def render_csvimport(result: Any, max_errors: int = 20) -> str:
    """把导入结果渲染为可读摘要；契约测试传入标量时返回空串。"""
    if not isinstance(result, Mapping):
        return ""
    counts = result.get("counts", {})
    if not isinstance(counts, Mapping):
        counts = {}
    lines = [
        f"Import status: {result.get('status', 'unknown')}",
        f"Rows read: {counts.get('rows_read', result.get('total_rows', 0))}",
        f"Created: {counts.get('created', 0)}",
        f"Skipped (duplicate): {counts.get('skipped_duplicate', 0)}",
        f"Invalid: {counts.get('invalid', 0)}",
        f"Failed: {counts.get('failed', 0)}",
        "Batches: "
        f"{counts.get('batches_committed', 0)} committed, "
        f"{counts.get('batches_rolled_back', 0)} rolled back",
    ]
    if result.get("cancelled"):
        lines.append("Cancelled: yes (uncommitted batch rolled back)")
    errors = list(result.get("errors") or [])
    if errors:
        limit = max(0, int(max_errors))
        lines.append(f"Errors ({len(errors)}):")
        for item in errors[:limit]:
            if isinstance(item, Mapping):
                lines.append(
                    f"  line {item.get('line')}: "
                    f"{item.get('field') or '(batch)'}: {item.get('reason')}"
                )
            else:
                lines.append(f"  {item}")
        if len(errors) > limit:
            lines.append(f"  ... {len(errors) - limit} more")
    return "\n".join(lines)


def metrics_csvimport(result: Any) -> dict[str, Any]:
    """从真实统计派生指标，便于监控。"""
    if not isinstance(result, Mapping):
        counts: Mapping[str, Any] = {}
        status = "unknown"
    else:
        counts = result.get("counts", {})
        if not isinstance(counts, Mapping):
            counts = {}
        status = str(result.get("status", "unknown"))

    rows_read = _int(counts.get("rows_read", result.get("total_rows") if isinstance(result, Mapping) else 0))
    created = _int(counts.get("created"))
    skipped = _int(counts.get("skipped_duplicate"))
    invalid = _int(counts.get("invalid"))
    failed = _int(counts.get("failed"))
    denominator = rows_read or (created + skipped + invalid + failed)
    return {
        "import_status": status,
        "rows_read": rows_read,
        "created": created,
        "skipped_duplicate": skipped,
        "invalid": invalid,
        "failed": failed,
        "batches_committed": _int(counts.get("batches_committed")),
        "batches_rolled_back": _int(counts.get("batches_rolled_back")),
        "success_rate": round(created / denominator, 6) if denominator else 0.0,
        "duplicate_rate": round(skipped / denominator, 6) if denominator else 0.0,
        "invalid_rate": round(invalid / denominator, 6) if denominator else 0.0,
        "failure_rate": round(failed / denominator, 6) if denominator else 0.0,
    }


def audit_csvimport(result: Any) -> list[dict[str, Any]]:
    """返回导入审计事件（按发生顺序）。"""
    if not isinstance(result, Mapping):
        return []
    audit = result.get("audit")
    if not isinstance(audit, (list, tuple)):
        return []
    return [dict(item) if isinstance(item, Mapping) else item for item in audit]


# --------------------------------------------------------------------------- #
# 11. 失败批次的逐行兜底
# --------------------------------------------------------------------------- #

def fallback_csvimport(
    rows: Any,
    writer: Any = None,
    key: str = DEFAULT_UNIQUE_KEY,
    cancel: Any = None,
    normalize: Any | None = None,
) -> dict[str, Any]:
    """逐行独立事务重试；坏行只失败自己，不拖垮同类中的好行。"""
    items = _as_rows(rows)
    if items is None:
        items = []
    normalize = _normalizer(key, normalize)
    own_table = False
    if writer is None:
        writer = MemoryTable(key=key, normalize=normalize)
        own_table = True

    written: list[dict[str, Any]] = []
    failed: list[dict[str, Any]] = []
    errors: list[dict[str, Any]] = []
    cancelled = False

    for index, row in enumerate(items):
        if _is_cancelled(cancel):
            cancelled = True
            break
        if not isinstance(row, Mapping):
            failed.append(row)
            errors.append(_error(index + 2, None, "row is not a mapping"))
            continue
        line = row.get("_line", index + 2)
        try:
            writer.begin()
            writer.add(row)
            writer.commit()
        except Exception as exc:  # noqa: BLE001
            _safe_rollback(writer)
            failed.append(dict(row))
            errors.append(_error(line, key, f"row insert failed: {exc}"))
            continue
        written.append(dict(row))

    result = {
        "status": "cancelled" if cancelled else "completed",
        "cancelled": cancelled,
        "total_rows": len(items),
        "written_rows": written,
        "failed_rows": failed,
        "errors": errors,
        "target": writer,
        "counts": {
            "created": len(written),
            "failed": len(failed),
            "success": len(written),
            "batches_committed": len(written),
            "batches_rolled_back": len(failed),
        },
    }
    if own_table:
        result["table"] = writer
    return result


# --------------------------------------------------------------------------- #
# 12. 确定性 / 重放
# --------------------------------------------------------------------------- #

def determinism_csvimport(rows: Any) -> dict[str, Any]:
    """规范化为稳定结构并给出摘要，保证同一输入得到同一输出。"""
    items = _as_rows(rows)
    if items is None:
        items = []
    canonical: list[Any] = []
    for row in items:
        if isinstance(row, Mapping):
            canonical.append(
                {str(k): row[k] for k in sorted(row, key=lambda item: str(item))}
            )
        else:
            canonical.append(row)
    payload = json.dumps(canonical, ensure_ascii=False, sort_keys=True, default=str,
                         separators=(",", ":"))
    return {
        "rows": canonical,
        "count": len(canonical),
        "digest": hashlib.sha256(payload.encode("utf-8")).hexdigest(),
    }


def replay_csvimport(source: Any, target: Any = None, **kwargs: Any) -> dict[str, Any]:
    """对同一目标重放导入；已入库账号按唯一键跳过，因此重复执行不会翻倍。"""
    result = build_csvimport(source, target=target, **kwargs)
    result["replayed"] = True
    return result
