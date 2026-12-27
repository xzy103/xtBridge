"""纯标准库 HTTP/1.1 Keep-Alive RPC 客户端（零第三方依赖）。

特性：
- 线程级 Keep-Alive 连接池，避免多线程共享连接串包
- 开启 ``TCP_NODELAY`` 降低局域网小包延迟
- 携带 ``X-Bridge-Token`` 与 ``X-Bridge-Version`` 强一致校验头
- ``place_order`` 支持 ``client_req_id`` 幂等去重与同 ``boot_id`` 超时自动重发一次
"""

from __future__ import annotations

import contextlib
import gzip
import http.client
import json
import logging
import socket
import ssl
import threading
import urllib.parse
import uuid
import weakref
from collections.abc import Callable, Iterable
from typing import Any, Self

from . import __version__
from ._state import warn_insecure_open

logger = logging.getLogger("xtbridge.client")

DEFAULT_QUERY_TIMEOUT = 3.0
DEFAULT_ORDER_TIMEOUT = 5.0


class BridgeError(RuntimeError):
    """HTTP/协议层或业务层通信异常。"""

    def __init__(self, code: str, message: str, *, status: int = 0, data: Any = None) -> None:
        super().__init__(f"[{code}] {message}")
        self.code = code
        self.message = message
        self.status = status
        self.data = data


def _enable_tcp_nodelay(sock: socket.socket | None) -> None:
    if sock is not None:
        with contextlib.suppress(OSError):
            sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)


def _check_response(status: int, payload: dict[str, Any], default_prefix: str) -> None:
    if status != 200 or not payload.get("ok"):
        code = str(payload.get("code", f"HTTP_{status}"))
        msg = str(payload.get("msg", f"{default_prefix} (status={status})"))
        raise BridgeError(code, msg, status=status, data=payload.get("data"))


def _require_dict_data(payload: dict[str, Any], message: str) -> dict[str, Any]:
    data = payload.get("data")
    if not isinstance(data, dict):
        raise BridgeError("BAD_RESPONSE", message)
    return data


def normalize_account_ids(account_ids: str | Iterable[str] | None) -> tuple[str, ...]:
    if account_ids is None:
        return ()
    if isinstance(account_ids, str):
        cleaned = account_ids.strip()
        return (cleaned,) if cleaned else ()
    return tuple(dict.fromkeys(s for item in account_ids if (s := str(item).strip())))


def _decode_json_bytes(raw: bytes, status: int) -> Any:
    try:
        return json.loads(raw.decode("utf-8"))
    except Exception as exc:
        raise BridgeError("BAD_RESPONSE", f"invalid JSON response: {exc}", status=status) from exc


class _TCPNoDelayHTTPConnection(http.client.HTTPConnection):
    def connect(self) -> None:
        super().connect()
        _enable_tcp_nodelay(self.sock)

    def __del__(self) -> None:
        with contextlib.suppress(Exception):
            self.close()


class _TCPNoDelayHTTPSConnection(http.client.HTTPSConnection):
    def connect(self) -> None:
        super().connect()
        _enable_tcp_nodelay(self.sock)

    def __del__(self) -> None:
        with contextlib.suppress(Exception):
            self.close()


def open_nodelay_connection(
    scheme: str,
    host: str,
    port: int,
    timeout: float,
) -> http.client.HTTPConnection:
    if scheme == "https":
        return _TCPNoDelayHTTPSConnection(
            host,
            port,
            timeout=timeout,
            context=ssl.create_default_context(),
        )
    return _TCPNoDelayHTTPConnection(host, port, timeout=timeout)


class BridgeHttpClient:
    """面向 xtbridge 内核的线程安全 HTTP/1.1 Keep-Alive 客户端。"""

    def __init__(
        self,
        base_url: str,
        *,
        token: str = "",
        query_timeout: float = DEFAULT_QUERY_TIMEOUT,
        order_timeout: float = DEFAULT_ORDER_TIMEOUT,
    ) -> None:
        parsed = urllib.parse.urlsplit(base_url.strip())
        if parsed.scheme not in ("http", "https") or not parsed.hostname:
            raise ValueError(f"无效的网关地址: {base_url!r}")
        self.scheme = parsed.scheme
        self.host = parsed.hostname
        default_port = 443 if self.scheme == "https" else 80
        self.port = parsed.port if parsed.port is not None else default_port
        self.base_path = parsed.path.rstrip("/")
        self.base_url = f"{self.scheme}://{self.host}:{self.port}{self.base_path}"
        self.token = token
        self.query_timeout = query_timeout
        self.order_timeout = order_timeout
        self.version = __version__

        self._local = threading.local()
        self._lock = threading.Lock()
        self._all_conns: weakref.WeakSet[http.client.HTTPConnection] = weakref.WeakSet()
        self._boot_id: str | None = None
        self._account_ids: tuple[str, ...] = ()

    @property
    def boot_id(self) -> str | None:
        with self._lock:
            return self._boot_id

    def set_boot_id(self, boot_id: str | None) -> None:
        with self._lock:
            self._boot_id = boot_id

    @property
    def account_ids(self) -> tuple[str, ...]:
        with self._lock:
            return self._account_ids

    def set_timeout(self, timeout: float) -> None:
        if timeout > 0:
            self.query_timeout = timeout
            self.order_timeout = timeout

    def _base_headers(
        self,
        *,
        include_version: bool = True,
        accept: str = "application/json",
    ) -> dict[str, str]:
        headers = {
            "Accept": accept,
            "Accept-Encoding": "gzip",
            "Connection": "keep-alive",
        }
        if self.token:
            headers["X-Bridge-Token"] = self.token
        if include_version:
            headers["X-Bridge-Version"] = self.version
        return headers

    def _get_conn(self, timeout: float) -> http.client.HTTPConnection:
        conn: http.client.HTTPConnection | None = getattr(self._local, "conn", None)
        if conn is not None:
            conn.timeout = timeout
            if conn.sock is None:
                return conn
            try:
                conn.sock.settimeout(timeout)
                return conn
            except OSError:
                self._discard_conn()
        conn = open_nodelay_connection(self.scheme, self.host, self.port, timeout)
        self._local.conn = conn
        with self._lock:
            self._all_conns.add(conn)
        return conn

    def _discard_conn(self) -> None:
        conn: http.client.HTTPConnection | None = getattr(self._local, "conn", None)
        if conn is None:
            return
        self._local.conn = None
        with self._lock:
            self._all_conns.discard(conn)
        with contextlib.suppress(OSError):
            conn.close()

    def close(self) -> None:
        with self._lock:
            conns = list(self._all_conns)
            self._all_conns.clear()
        self._local.conn = None
        for conn in conns:
            with contextlib.suppress(OSError):
                conn.close()

    def __enter__(self) -> Self:
        return self

    def __exit__(self, *_: object) -> None:
        self.close()

    def _full_path(self, path: str, params: dict[str, Any] | None = None) -> str:
        full = f"{self.base_path}{path}"
        if not params:
            return full
        filtered = {k: v for k, v in params.items() if v is not None}
        return f"{full}?{urllib.parse.urlencode(filtered)}" if filtered else full

    def _request_raw_once(
        self,
        method: str,
        path: str,
        *,
        params: dict[str, Any] | None = None,
        json_body: dict[str, Any] | None = None,
        timeout: float,
        include_version: bool = True,
        accept: str = "application/json",
        force_new_conn: bool = False,
    ) -> tuple[int, str, bytes]:
        if force_new_conn:
            self._discard_conn()
        conn = self._get_conn(timeout)
        headers = self._base_headers(include_version=include_version, accept=accept)
        body_bytes: bytes | None = None
        if json_body is not None:
            try:
                body_bytes = json.dumps(json_body, ensure_ascii=False, allow_nan=False).encode(
                    "utf-8"
                )
            except (TypeError, ValueError) as exc:
                raise BridgeError("INVALID_PARAM", f"invalid JSON body: {exc}") from exc
            headers["Content-Type"] = "application/json; charset=utf-8"

        target = self._full_path(path, params)
        try:
            conn.request(method, target, body=body_bytes, headers=headers)
            resp = conn.getresponse()
            raw = resp.read()
            status = resp.status
            content_type = (resp.getheader("Content-Type") or "").split(";", 1)[0].strip().lower()
            content_enc = (resp.getheader("Content-Encoding") or "").strip().lower()
            conn_hdr = (resp.getheader("Connection") or "").lower()
            if conn_hdr == "close":
                self._discard_conn()
        except Exception:
            self._discard_conn()
            raise

        if content_enc == "gzip" and raw:
            try:
                raw = gzip.decompress(raw)
            except Exception as exc:
                raise BridgeError(
                    "BAD_RESPONSE", f"invalid gzip response: {exc}", status=status
                ) from exc
        return status, content_type, raw

    def _request_once(
        self,
        method: str,
        path: str,
        *,
        params: dict[str, Any] | None = None,
        json_body: dict[str, Any] | None = None,
        timeout: float,
        include_version: bool = True,
        force_new_conn: bool = False,
    ) -> tuple[int, dict[str, Any]]:
        status, _, raw = self._request_raw_once(
            method,
            path,
            params=params,
            json_body=json_body,
            timeout=timeout,
            include_version=include_version,
            force_new_conn=force_new_conn,
        )
        payload = _decode_json_bytes(raw, status) if raw else {}
        if not isinstance(payload, dict):
            raise BridgeError(
                "BAD_RESPONSE", "response payload is not a JSON object", status=status
            )
        return status, payload

    def _run_with_retry[T](self, fn: Callable[[bool], T], *, can_retry: bool) -> T:
        try:
            return fn(False)
        except (http.client.HTTPException, OSError) as exc:
            if not can_retry or isinstance(exc, TimeoutError):
                raise BridgeError("NETWORK_ERROR", str(exc)) from exc
            # Keep-Alive 空闲连接可能已被内核关闭，幂等请求自动重建连接重试一次
            try:
                return fn(True)
            except (http.client.HTTPException, OSError) as retry_exc:
                raise BridgeError("NETWORK_ERROR", str(retry_exc)) from retry_exc

    def request_raw(
        self,
        method: str,
        path: str,
        *,
        params: dict[str, Any] | None = None,
        json_body: dict[str, Any] | None = None,
        timeout: float | None = None,
        include_version: bool = True,
        accept: str = "*/*",
        retry_on_disconnect: bool = False,
    ) -> tuple[str, bytes]:
        """发起 HTTP 请求并返回 ``(content_type, body_bytes)``，非 200 或错误包络抛异常。"""
        eff_timeout = self.query_timeout if timeout is None else timeout
        can_retry = retry_on_disconnect or method.upper() == "GET"
        status, content_type, raw = self._run_with_retry(
            lambda force_new: self._request_raw_once(
                method,
                path,
                params=params,
                json_body=json_body,
                timeout=eff_timeout,
                include_version=include_version,
                accept=accept,
                force_new_conn=force_new,
            ),
            can_retry=can_retry,
        )

        if content_type == "application/json" and raw:
            payload = _decode_json_bytes(raw, status)
            if isinstance(payload, dict):
                _check_response(status, payload, "request failed")
                return content_type, raw
            if status == 200:
                raise BridgeError(
                    "BAD_RESPONSE",
                    "response payload is not a JSON object",
                    status=status,
                )
        if status != 200:
            raise BridgeError(
                f"HTTP_{status}",
                raw.decode("utf-8", errors="replace")[:200] or f"HTTP {status}",
                status=status,
            )
        return content_type, raw

    def request_json(
        self,
        method: str,
        path: str,
        *,
        params: dict[str, Any] | None = None,
        json_body: dict[str, Any] | None = None,
        timeout: float | None = None,
        include_version: bool = True,
        retry_on_disconnect: bool = False,
    ) -> dict[str, Any]:
        eff_timeout = timeout if timeout is not None else self.query_timeout
        can_retry = retry_on_disconnect or method.upper() == "GET"
        status, payload = self._run_with_retry(
            lambda force_new: self._request_once(
                method,
                path,
                params=params,
                json_body=json_body,
                timeout=eff_timeout,
                include_version=include_version,
                force_new_conn=force_new,
            ),
            can_retry=can_retry,
        )
        _check_response(status, payload, "request failed")
        return payload

    def request_data(
        self,
        method: str,
        path: str,
        *,
        params: dict[str, Any] | None = None,
        json_body: dict[str, Any] | None = None,
        timeout: float | None = None,
        include_version: bool = True,
        retry_on_disconnect: bool = False,
        error_msg: str = "response data missing",
    ) -> dict[str, Any]:
        """发起 JSON 请求并校验顶层 ``data`` 字段为字典对象。"""
        payload = self.request_json(
            method,
            path,
            params=params,
            json_body=json_body,
            timeout=timeout,
            include_version=include_version,
            retry_on_disconnect=retry_on_disconnect,
        )
        return _require_dict_data(payload, error_msg)

    def ping(self, *, warn_insecure: bool = True) -> dict[str, Any]:
        data = self.request_data(
            "GET",
            "/v1/ping",
            timeout=self.query_timeout,
            include_version=False,
            error_msg="ping data missing",
        )

        kernel_ver = str(data.get("version", ""))
        if kernel_ver != self.version:
            raise BridgeError(
                "VERSION_MISMATCH",
                f"版本不一致: 客户端={self.version}, 内核={kernel_ver or '<missing>'}",
            )

        if "boot_id" not in data:
            raise BridgeError("UNAUTHORIZED", "Token 鉴权失败，内核未返回完整健康信息")

        boot_id = str(data["boot_id"])
        raw_accts = data.get("account_ids")
        acct_ids = normalize_account_ids(raw_accts) if isinstance(raw_accts, list) else ()
        with self._lock:
            self._boot_id = boot_id
            self._account_ids = acct_ids
        if warn_insecure and data.get("insecure_open"):
            warn_insecure_open(boot_id, self.base_url)
        return data

    def health(self) -> dict[str, Any]:
        """请求内核 ``GET /v1/health`` 诊断快照。"""
        return self.request_data(
            "GET",
            "/v1/health",
            timeout=self.query_timeout,
            error_msg="health data missing",
        )

    def pause_trading(self, paused: bool = True) -> dict[str, Any]:
        """调用内核 ``POST /v1/admin/pause`` 暂停或恢复新报单。"""
        return self.request_data(
            "POST",
            "/v1/admin/pause",
            json_body={"paused": bool(paused)},
            timeout=self.order_timeout,
            error_msg="pause response missing data",
        )

    def cancel_all_orders(self, account_id: str | None = None) -> dict[str, Any]:
        """调用内核 ``POST /v1/admin/cancel_all`` 撤销全部或指定账号的可撤委托。"""
        body: dict[str, Any] = {"account_id": account_id} if account_id else {}
        return self.request_data(
            "POST",
            "/v1/admin/cancel_all",
            json_body=body,
            timeout=self.order_timeout,
            error_msg="cancel_all response missing data",
        )

    def _retry_place_order(
        self,
        body: dict[str, Any],
        *,
        client_req_id: str,
        req_boot_id: str | None,
        timeout: float,
        first_exc: Exception,
    ) -> tuple[int, dict[str, Any]]:
        cur_boot_id = self.boot_id
        if req_boot_id is not None and cur_boot_id != req_boot_id:
            logger.warning(
                "order timeout/disconnect and boot_id changed (%s -> %s), abort retry "
                "client_req_id=%s",
                req_boot_id,
                cur_boot_id,
                client_req_id,
            )
            raise BridgeError("BOOT_ID_MISMATCH", str(first_exc)) from first_exc

        retry_body = {**body, "expected_boot_id": req_boot_id} if req_boot_id is not None else body
        logger.warning(
            "order timeout/disconnect, retrying once with same client_req_id=%s err=%s",
            client_req_id,
            first_exc,
        )
        try:
            return self._request_once(
                "POST",
                "/v1/orders",
                json_body=retry_body,
                timeout=timeout,
                force_new_conn=True,
            )
        except (http.client.HTTPException, OSError) as retry_exc:
            logger.warning("order retry failed client_req_id=%s err=%s", client_req_id, retry_exc)
            raise BridgeError("ORDER_TIMEOUT", str(retry_exc)) from retry_exc

    def place_order(self, order_payload: dict[str, Any], *, wait_ms: int = 0) -> dict[str, Any]:
        """发送报单请求，支持同 ``boot_id`` 超时/断连自动幂等重发一次。"""
        client_req_id = str(order_payload.get("client_req_id") or uuid.uuid4().hex)
        body = {**order_payload, "client_req_id": client_req_id, "wait_ms": max(0, int(wait_ms))}
        req_boot_id = self.boot_id
        timeout = self.order_timeout + body["wait_ms"] / 1000.0

        try:
            status, payload = self._request_once(
                "POST",
                "/v1/orders",
                json_body=body,
                timeout=timeout,
            )
        except (http.client.HTTPException, OSError) as first_exc:
            status, payload = self._retry_place_order(
                body,
                client_req_id=client_req_id,
                req_boot_id=req_boot_id,
                timeout=timeout,
                first_exc=first_exc,
            )

        try:
            _check_response(status, payload, "order failed")
        except BridgeError as exc:
            if exc.code == "BOOT_ID_MISMATCH":
                logger.warning(
                    "kernel restarted during order retry (BOOT_ID_MISMATCH), client_req_id=%s",
                    client_req_id,
                )
            raise

        return _require_dict_data(payload, "order response missing data")
