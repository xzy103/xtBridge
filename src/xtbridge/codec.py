"""零第三方依赖的 ``XTB1`` 列式二进制帧编解码与 ``gzip`` 压缩辅助。

帧布局::

    [4 bytes]  magic: b"XTB1"
    [1 byte ]  flags: bit0 = body zlib 压缩, bit1 = header zlib 压缩
    [4 bytes]  header_len: uint32 big-endian（压缩后 header 字节数）
    [header ]  UTF-8 JSON 元数据树（描述 DataFrame/Series/ndarray/标量结构）
    [body   ]  拼接后的原始数值缓冲（C 级 ndarray.tobytes()，可选 zlib level=1 压缩）

设计约束：
- 模块顶层零第三方依赖，仅在实际编码/解码 ``numpy`` / ``pandas`` 对象时懒导入。
- 完整保真 ``float64``/``int64``/``NaN``/``Inf``、结构化 ``np.ndarray``、
  ``pandas 3.x`` ``StringDtype``、``tick`` 嵌套列表列及空 ``DataFrame``。
"""

from __future__ import annotations

import datetime
import gzip
import json
import math
import struct
import zlib
from typing import Any

FRAME_CONTENT_TYPE = "application/x-xtbridge-frame"
FRAME_MAGIC = b"XTB1"
_HEADER_STRUCT = struct.Struct(">4sBI")
_FLAG_BODY_ZLIB = 0x01
_FLAG_HEADER_ZLIB = 0x02

GZIP_MIN_BYTES = 4096
_ZLIB_MIN_BYTES = 512
_TAG_KEY = "__xtb__"


def maybe_gzip(
    data: bytes, *, accept_gzip: bool, min_bytes: int = GZIP_MIN_BYTES
) -> tuple[bytes, bool]:
    """当客户端接受 gzip 且数据超过阈值时进行快速压缩（compresslevel=1）。"""
    if not accept_gzip or len(data) < min_bytes:
        return data, False
    compressed = gzip.compress(data, compresslevel=1)
    if len(compressed) < len(data):
        return compressed, True
    return data, False


def _is_pandas_na(obj: Any) -> bool:
    cls = type(obj)
    return cls.__module__.startswith("pandas") and cls.__name__ in ("NAType", "NaTType")


class _BodyBuffer:
    __slots__ = ("_offset", "_parts")

    def __init__(self) -> None:
        self._parts: list[bytes] = []
        self._offset = 0

    def append(self, raw: bytes) -> int:
        offset = self._offset
        self._parts.append(raw)
        self._offset = offset + len(raw)
        return offset

    def to_bytes(self) -> bytes:
        return b"".join(self._parts)


def _sanitize_external_value(obj: Any) -> Any:
    if type(obj).__module__.startswith("numpy"):
        if hasattr(obj, "tolist"):
            return sanitize_json_value(obj.tolist())
        if hasattr(obj, "item"):
            return sanitize_json_value(obj.item())
    if _is_pandas_na(obj):
        return None
    if hasattr(obj, "isoformat") and callable(obj.isoformat):
        return str(obj.isoformat())
    return str(obj)


def sanitize_json_value(obj: Any) -> Any:
    """将任意 Python/numpy/datetime 对象清洗为严格 JSON 可序列化值（NaN/Inf 转 None）。"""
    if obj is None or isinstance(obj, (bool, int, str)):
        return obj
    if isinstance(obj, float):
        return obj if math.isfinite(obj) else None
    if isinstance(obj, (datetime.datetime, datetime.date)):
        return obj.isoformat()
    if isinstance(obj, bytes):
        return obj.decode("utf-8", errors="replace")
    if isinstance(obj, dict):
        return {str(k): sanitize_json_value(v) for k, v in obj.items()}
    if isinstance(obj, (list, tuple)):
        return [sanitize_json_value(v) for v in obj]
    return _sanitize_external_value(obj)


def _is_missing(val: Any) -> bool:
    if val is None:
        return True
    if isinstance(val, float):
        return math.isnan(val)
    if _is_pandas_na(val):
        return True
    if type(val).__module__.startswith("numpy") and hasattr(val, "item"):
        py_val = val.item()
        return isinstance(py_val, float) and math.isnan(py_val)
    return False


def _encode_dtype(dtype: Any) -> Any:
    if dtype.names is not None:
        return [list(item) for item in dtype.descr]
    return dtype.str


def _decode_dtype(np: Any, spec: Any) -> Any:
    if isinstance(spec, list):
        return np.dtype([tuple(item) for item in spec])
    return np.dtype(spec)


def _append_ndarray(arr: Any, buf: _BodyBuffer) -> dict[str, Any]:
    import numpy as np

    if arr.dtype.kind in ("i", "u", "f", "b") or (
        arr.dtype.kind == "V" and not arr.dtype.hasobject
    ):
        c_arr = np.ascontiguousarray(arr)
        raw = c_arr.tobytes()
        return {
            _TAG_KEY: "ndarray",
            "dtype": _encode_dtype(c_arr.dtype),
            "shape": list(c_arr.shape),
            "offset": buf.append(raw),
            "nbytes": len(raw),
        }

    # 字符串/对象数组走递归 JSON 树（保留 NaN/嵌套 list）
    return {
        _TAG_KEY: "ndarray_obj",
        "dtype": str(arr.dtype),
        "shape": list(arr.shape),
        "items": [_encode_node(v, buf) for v in arr.tolist()],
    }


def _import_numpy() -> Any:
    try:
        import numpy as np
    except ImportError as exc:
        raise ImportError("解码远程行情数据需要安装 numpy，请执行: pip install numpy") from exc
    return np


def _import_pandas(target: str) -> Any:
    try:
        import pandas as pd
    except ImportError as exc:
        raise ImportError(
            f"解码远程行情 {target} 需要安装 pandas，请执行: pip install pandas"
        ) from exc
    return pd


def _datetime_unit(dtype: Any) -> str:
    import numpy as np

    unit = getattr(dtype, "unit", None)
    if isinstance(unit, str):
        return unit
    return str(np.datetime_data(dtype)[0])


def _encode_datetime_spec(
    vals: Any, dtype: Any, tz: str | None, buf: _BodyBuffer
) -> dict[str, Any]:
    return {
        "kind": "datetime",
        "tz": tz,
        "unit": _datetime_unit(dtype),
        "data": _append_ndarray(vals, buf),
    }


def _decode_datetime_values(spec: dict[str, Any], body_mv: memoryview) -> Any:
    pd = _import_pandas("Datetime")

    vals = _decode_node(spec["data"], body_mv)
    dt = pd.to_datetime(vals, unit=spec["unit"])
    tz = spec.get("tz")
    if tz:
        dt = dt.tz_localize("UTC").tz_convert(tz)
    return dt


def _encode_index(index: Any, buf: _BodyBuffer) -> dict[str, Any]:
    import pandas as pd

    name = index.name
    if isinstance(index, pd.RangeIndex):
        return {
            "kind": "range",
            "start": int(index.start),
            "stop": int(index.stop),
            "step": int(index.step),
            "name": name,
        }
    if isinstance(index, pd.DatetimeIndex):
        tz = str(index.tz) if index.tz is not None else None
        spec = _encode_datetime_spec(index.asi8, index.dtype, tz, buf)
        spec["name"] = name
        return spec
    if index.dtype.kind in ("i", "u", "f", "b"):
        return {
            "kind": "ndarray",
            "name": name,
            "data": _append_ndarray(index.to_numpy(), buf),
        }
    return {
        "kind": "values",
        "dtype": str(index.dtype),
        "name": name,
        "values": [_encode_node(v, buf) for v in index.tolist()],
    }


def _decode_index(spec: dict[str, Any], body_mv: memoryview) -> Any:
    pd = _import_pandas("Index")

    name = spec.get("name")
    match spec["kind"]:
        case "range":
            return pd.RangeIndex(spec["start"], spec["stop"], spec["step"], name=name)
        case "datetime":
            return pd.DatetimeIndex(_decode_datetime_values(spec, body_mv), name=name)
        case "ndarray":
            return pd.Index(_decode_node(spec["data"], body_mv), name=name)
        case _:
            return pd.Index([_decode_node(v, body_mv) for v in spec["values"]], name=name)


def _encode_series_values(series: Any, buf: _BodyBuffer) -> dict[str, Any]:
    import pandas as pd

    dtype = series.dtype
    dtype_str = str(dtype)
    if isinstance(dtype, pd.DatetimeTZDtype) or dtype_str.startswith("datetime64"):
        tz = str(dtype.tz) if isinstance(dtype, pd.DatetimeTZDtype) else None
        return _encode_datetime_spec(series.astype("int64").to_numpy(), dtype, tz, buf)
    if hasattr(dtype, "kind") and dtype.kind in ("i", "u", "f", "b"):
        return {
            "kind": "ndarray",
            "data": _append_ndarray(series.to_numpy(), buf),
        }
    if isinstance(dtype, pd.StringDtype) or dtype_str in ("str", "string"):
        return {
            "kind": "str",
            "values": [None if _is_missing(v) else str(v) for v in series.tolist()],
        }
    return {
        "kind": "json",
        "values": [_encode_node(v, buf) for v in series.tolist()],
    }


def _decode_series_values(spec: dict[str, Any], body_mv: memoryview) -> Any:
    pd = _import_pandas("Series")

    match spec["kind"]:
        case "ndarray":
            return _decode_node(spec["data"], body_mv)
        case "datetime":
            return _decode_datetime_values(spec, body_mv)
        case "str":
            vals = spec["values"]
            return pd.Series(vals, dtype="object") if not vals else pd.Series(vals)
        case _:
            return [_decode_node(v, body_mv) for v in spec["values"]]


def _encode_special_scalar(obj: Any) -> Any:
    if isinstance(obj, float):
        if math.isfinite(obj):
            return obj
        if math.isnan(obj):
            return {_TAG_KEY: "float", "v": "nan"}
        return {_TAG_KEY: "float", "v": "inf" if obj > 0 else "-inf"}
    if isinstance(obj, datetime.datetime):
        return {_TAG_KEY: "datetime", "v": obj.isoformat()}
    if isinstance(obj, datetime.date):
        return {_TAG_KEY: "date", "v": obj.isoformat()}
    return {_TAG_KEY: "bytes", "v": obj.decode("latin-1")}


def _encode_array_or_frame(obj: Any, buf: _BodyBuffer) -> tuple[bool, Any]:
    cls = type(obj)
    mod = cls.__module__
    name = cls.__name__
    if mod.startswith("numpy"):
        if name == "ndarray":
            return True, _append_ndarray(obj, buf)
        if hasattr(obj, "item"):
            return True, _encode_node(obj.item(), buf)
    elif mod.startswith("pandas"):
        if name == "DataFrame":
            return True, {
                _TAG_KEY: "dataframe",
                "index": _encode_index(obj.index, buf),
                "columns": [
                    {
                        "name": _encode_node(col_name, buf),
                        "data": _encode_series_values(obj.iloc[:, i], buf),
                    }
                    for i, col_name in enumerate(obj.columns)
                ],
            }
        if name == "Series":
            return True, {
                _TAG_KEY: "series",
                "name": _encode_node(obj.name, buf),
                "index": _encode_index(obj.index, buf),
                "data": _encode_series_values(obj, buf),
            }
    return False, None


def _encode_node(obj: Any, buf: _BodyBuffer) -> Any:
    if obj is None or isinstance(obj, (bool, int, str)):
        return obj
    if isinstance(obj, (float, datetime.datetime, datetime.date, bytes)):
        return _encode_special_scalar(obj)

    handled, encoded = _encode_array_or_frame(obj, buf)
    if handled:
        return encoded

    if isinstance(obj, dict):
        # 含保留标记键或非 str key 时走 pairs，避免与 XTB1 元数据冲突并保留 key 类型
        if _TAG_KEY in obj or not all(isinstance(k, str) for k in obj):
            return {
                _TAG_KEY: "dict",
                "items": [[_encode_node(k, buf), _encode_node(v, buf)] for k, v in obj.items()],
            }
        return {k: _encode_node(v, buf) for k, v in obj.items()}
    if isinstance(obj, tuple):
        return {_TAG_KEY: "tuple", "items": [_encode_node(v, buf) for v in obj]}
    if isinstance(obj, list):
        return [_encode_node(v, buf) for v in obj]
    return None if _is_missing(obj) else sanitize_json_value(obj)


def _decode_dataframe(node: dict[str, Any], body_mv: memoryview) -> Any:
    pd = _import_pandas("DataFrame")
    index = _decode_index(node["index"], body_mv)
    col_specs = node["columns"]
    if not col_specs:
        return pd.DataFrame(index=index)

    col_names = [_decode_node(c["name"], body_mv) for c in col_specs]
    decoded_cols = [_decode_series_values(c["data"], body_mv) for c in col_specs]
    # 若列名唯一直接用字典构造，避免逐列拼接开销
    if len(set(col_names)) == len(col_names):
        data_map: dict[Any, Any] = {}
        for name, col_vals in zip(col_names, decoded_cols, strict=True):
            if isinstance(col_vals, pd.Series):
                col_vals.index = index
            data_map[name] = col_vals
        return pd.DataFrame(data_map, index=index)

    series_list = []
    for name, col_vals in zip(col_names, decoded_cols, strict=True):
        series = col_vals if isinstance(col_vals, pd.Series) else pd.Series(col_vals)
        series.index = index
        series.name = name
        series_list.append(series)
    return pd.concat(series_list, axis=1)


def _decode_series(node: dict[str, Any], body_mv: memoryview) -> Any:
    pd = _import_pandas("Series")
    index = _decode_index(node["index"], body_mv)
    vals = _decode_series_values(node["data"], body_mv)
    name = _decode_node(node.get("name"), body_mv)
    if isinstance(vals, pd.Series):
        vals.index = index
        vals.name = name
        return vals
    return pd.Series(vals, index=index, name=name)


def _decode_ndarray(node: dict[str, Any], body_mv: memoryview) -> Any:
    np = _import_numpy()
    dtype = _decode_dtype(np, node["dtype"])
    offset = int(node["offset"])
    nbytes = int(node["nbytes"])
    arr = np.frombuffer(body_mv[offset : offset + nbytes], dtype=dtype).copy()
    return arr.reshape(tuple(node["shape"]))


def _decode_ndarray_obj(node: dict[str, Any], body_mv: memoryview) -> Any:
    np = _import_numpy()
    items = [_decode_node(v, body_mv) for v in node["items"]]
    arr = np.array(items, dtype=object if node["dtype"] == "object" else node["dtype"])
    return arr.reshape(tuple(node["shape"]))


_TAG_DECODERS: dict[str, Any] = {
    "float": lambda node, _: float(node["v"]),
    "datetime": lambda node, _: datetime.datetime.fromisoformat(node["v"]),
    "date": lambda node, _: datetime.date.fromisoformat(node["v"]),
    "bytes": lambda node, _: node["v"].encode("latin-1"),
    "tuple": lambda node, mv: tuple(_decode_node(v, mv) for v in node["items"]),
    "dict": lambda node, mv: {_decode_node(k, mv): _decode_node(v, mv) for k, v in node["items"]},
    "ndarray": _decode_ndarray,
    "ndarray_obj": _decode_ndarray_obj,
    "dataframe": _decode_dataframe,
    "series": _decode_series,
}


def _decode_node(node: Any, body_mv: memoryview) -> Any:
    if isinstance(node, list):
        return [_decode_node(v, body_mv) for v in node]
    if not isinstance(node, dict):
        return node
    tag = node.get(_TAG_KEY)
    if tag is None:
        return {k: _decode_node(v, body_mv) for k, v in node.items()}
    decoder = _TAG_DECODERS.get(tag)
    if decoder is None:
        raise ValueError(f"unknown XTB1 tag: {tag!r}")
    return decoder(node, body_mv)


def _maybe_zlib(data: bytes, *, enabled: bool) -> tuple[bytes, bool]:
    if not enabled or len(data) < _ZLIB_MIN_BYTES:
        return data, False
    compressed = zlib.compress(data, level=1)
    if len(compressed) < len(data):
        return compressed, True
    return data, False


def encode_frame(obj: Any, *, compress: bool = True) -> bytes:
    """将任意行情对象（含 DataFrame / Series / ndarray）编码为 ``XTB1`` 二进制帧。"""
    buf = _BodyBuffer()
    root = _encode_node(obj, buf)

    header_bytes = json.dumps({"root": root}, ensure_ascii=False, allow_nan=False).encode("utf-8")
    body_bytes = buf.to_bytes()

    header_bytes, h_zlib = _maybe_zlib(header_bytes, enabled=compress)
    body_bytes, b_zlib = _maybe_zlib(body_bytes, enabled=compress)
    flags = (_FLAG_HEADER_ZLIB if h_zlib else 0) | (_FLAG_BODY_ZLIB if b_zlib else 0)

    prefix = _HEADER_STRUCT.pack(FRAME_MAGIC, flags, len(header_bytes))
    return prefix + header_bytes + body_bytes


def decode_frame(raw: bytes) -> Any:
    """将 ``XTB1`` 二进制帧反序列化为原始 Python / numpy / pandas 对象。"""
    if len(raw) < _HEADER_STRUCT.size:
        raise ValueError("invalid XTB1 frame: too short")
    magic, flags, header_len = _HEADER_STRUCT.unpack_from(raw, 0)
    if magic != FRAME_MAGIC:
        raise ValueError(f"invalid XTB1 frame magic: {magic!r}")
    header_end = _HEADER_STRUCT.size + header_len
    if len(raw) < header_end:
        raise ValueError("invalid XTB1 frame: truncated header")

    header_bytes = raw[_HEADER_STRUCT.size : header_end]
    body_bytes = raw[header_end:]

    if flags & _FLAG_HEADER_ZLIB:
        header_bytes = zlib.decompress(header_bytes)
    if flags & _FLAG_BODY_ZLIB:
        body_bytes = zlib.decompress(body_bytes)

    envelope = json.loads(header_bytes.decode("utf-8"))
    if not isinstance(envelope, dict) or "root" not in envelope:
        raise ValueError("invalid XTB1 frame: missing root")
    return _decode_node(envelope["root"], memoryview(body_bytes))
