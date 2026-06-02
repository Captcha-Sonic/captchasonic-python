"""
CaptchaSonic — Official Python SDK for the CaptchaSonic API.

Public Endpoints
----------------
Transport    Endpoint                              Protocol
-----------  ------------------------------------  ----------------------
gRPC         api.captchasonic.com:443              gRPC binary (HTTP/2)
HTTP/REST    https://api.captchasonic.com          JSON REST

Transports
----------
  grpc (default) — native gRPC binary, zero base64 overhead, keep-alive pooled.
  http           — REST/JSON via httpx; images auto-encoded to base64.

Key features
------------
  - API key validation at construction (no wasted network calls)
  - gRPC channel keep-alive (10s ping) for long-lived connection reuse
  - HTTP connection pool via httpx limits (max_connections, max_keepalive)
  - Automatic retry with exponential backoff for transient gRPC errors
  - Error mapping (errorId → typed SonicError subclass)
  - Token task polling (getTaskResult loop)
  - Typed convenience methods (solve_popular_captcha, solve_ocr, solve_geetest, …)
  - Image auto-loading from Path / str / bytes / file-like objects
  - URL normalisation: bare domain, host:port, or full https:// all accepted
"""

from __future__ import annotations

import base64
import io
import os
import time
from pathlib import Path
from typing import Any, Union

import grpc

from .exceptions import SonicError, TaskNotReadyError, raise_for_error_id

from captchasonic.v1 import sonic_pb2 as _pb2
from captchasonic.v1 import sonic_pb2_grpc as _grpc



_DEFAULT_TIMEOUT = 30.0
_POLL_INTERVAL   = 2.0
_POLL_MAX_WAIT   = 120.0
_RETRY_ATTEMPTS  = 3
_MAX_IMG_BYTES   = 5 * 1024 * 1024  # 5 MB per image
_MAX_IMAGES      = 64
_RETRYABLE_CODES = {
    grpc.StatusCode.UNAVAILABLE,
    grpc.StatusCode.RESOURCE_EXHAUSTED,
    grpc.StatusCode.DEADLINE_EXCEEDED,
}

# HTTP connection pool defaults (httpx limits)
_HTTP_MAX_CONNECTIONS      = 100
_HTTP_MAX_KEEPALIVE        = 100
_HTTP_KEEPALIVE_EXPIRY_SEC = 90

# ── Image loading utilities ────────────────────────────────────────────────────

#: Type alias for any image input accepted by convenience methods.
ImageInput = Union[bytes, Path, str, "io.IOBase"]


def _load_image(src: ImageInput) -> bytes:
    """
    Load a single image from multiple input forms.

    Accepts:
      - ``bytes``      — returned as-is
      - ``Path``       — read in binary mode
      - ``str``        — treated as a file path, read in binary mode
      - ``io.IOBase``  — ``.read()`` called on the stream

    :raises TypeError: On unsupported input type.
    :raises FileNotFoundError: If a path does not exist.
    """
    if isinstance(src, bytes):
        return src
    if isinstance(src, (str, Path)):
        return Path(src).read_bytes()
    if isinstance(src, io.IOBase):
        return src.read()  # type: ignore[return-value]
    raise TypeError(
        f"Unsupported image input type: {type(src).__name__}. "
        "Expected bytes, Path, str (file path), or file-like object."
    )


def _load_images(sources: list[ImageInput]) -> list[bytes]:
    """Load a list of images, each accepted in any form supported by ``_load_image``."""
    return [_load_image(s) for s in sources]


def _encode_images_b64(raw: list[bytes]) -> list[str]:
    """Encode raw image bytes to base64 strings for HTTP transport.

    The CaptchaSonic REST server reads images via the ``queries`` key
    which expects plain base64 strings (no ``data:`` prefix).
    """
    return [base64.b64encode(b).decode("ascii") for b in raw]


def _parse_answers(answers: Any, question_type: str | None = None) -> dict[str, Any] | None:
    """
    Parse a raw ``answers`` value (any shape the server may return) into
    a ``typed_solution`` dict.  Mirrors ``parseAnswers()`` in the TS SDK.

    Handles:
    - Go fmt.Sprint string: ``"[true false true]"`` → ``{"grid": {"objects": [True, False, True]}}"
    - JSON string: ``"[true,false,true]"``
    - Already-parsed list / object
    - Slide dict: ``{"x": 87}`` → ``{"slide": {"x": 87}}"
    - OCR string list: ``["abc", "123"]`` → ``{"text": {"texts": [...]}}"
    - Click list:  ``[{"x": 1, "y": 2}, ...]`` → ``{"click": {"groups": [...]}}"
    - Drag list:   ``[[start, end], ...]`` → ``{"drag": {"pairs": [...]}}"
    """
    import json as _json

    if answers is None:
        return None

    parsed: Any = answers

    # Parse string — try JSON first, then Go fmt.Sprint format
    if isinstance(parsed, str):
        raw = parsed.strip()
        try:
            parsed = _json.loads(raw)
        except _json.JSONDecodeError:
            # Go fmt.Sprint: "[true false true]" → "[true,false,true]"
            fixed = " ".join(raw.split())  # normalise whitespace
            fixed = fixed.replace(" ", ",")
            try:
                parsed = _json.loads(fixed)
            except _json.JSONDecodeError:
                return None

    if not isinstance(parsed, list):
        # Slide: {"x": 87} or {"offset": 87}
        if isinstance(parsed, dict):
            if isinstance(parsed.get("x"), (int, float)):
                return {"slide": {"x": parsed["x"]}}
            if isinstance(parsed.get("offset"), (int, float)):
                return {"slide": {"x": parsed["offset"]}}
        return None

    if len(parsed) == 0:
        return None

    first = parsed[0]
    # bool list → grid (must check bool BEFORE int — bool is subclass of int)
    if isinstance(first, bool):
        return {"grid": {"objects": parsed}}
    # number list → tile indices (reCAPTCHA v2 style)
    if isinstance(first, (int, float)):
        return {"grid": {"objects": parsed}}
    # string list → OCR texts
    if isinstance(first, str):
        return {"text": {"texts": parsed}}
    # [{"x": ..., "y": ...}, ...] → click coords
    if isinstance(first, dict) and "x" in first:
        return {"click": {"groups": parsed}}
    # [[start, end], ...] → drag pairs
    if isinstance(first, list):
        return {"drag": {"pairs": parsed}}

    return None


def _normalize_response(
    data: dict[str, Any],
    question_type: str | None = None,
) -> dict[str, Any]:
    """
    Normalise a raw server response into a consistent shape::

        {"errorId": 0, "taskId": "...", "status": "ready",
         "solution": {...}, "typed_solution": {...}}

    Mirrors ``normalizeResponse()`` in the TS SDK.  Handles both:

    - **Shape A** (image solvers):  ``{"code": 200, "msg": "", "answers": [...]}``
    - **Shape B** (token/async):    ``{"errorId": 0, "taskId": "...", "status": "processing"}``
    - **gRPC** path: ``solution`` is a ``map<string,string>`` — answers field
      contains a Go fmt.Sprint string ``"[true false true]"``.
    """
    # Already normalised (has errorId field) — gRPC / connect path
    if "errorId" in data:
        sol = data.get("solution")
        if isinstance(sol, dict) and "answers" in sol and "typed_solution" not in data:
            data["typed_solution"] = _parse_answers(sol["answers"], question_type)
        return data

    # Shape A: HTTP {code, msg, answers}
    code = data.get("code", 0)
    msg  = data.get("msg", "")
    if code not in (0, 200):
        return {"errorId": 1, "errorCode": str(code), "errorDescription": msg}

    answers = data.get("answers")
    return {
        **data,
        "errorId": 0,
        "typed_solution": _parse_answers(answers, question_type),
    }


def _validate_api_key(key: str) -> None:
    """Validate API key format at construction time."""
    from .exceptions import SonicError
    if not key:
        raise SonicError("apiKey is required", error_id=-1)
    if not key.startswith("sonic_"):
        raise SonicError('apiKey must start with "sonic_"', error_id=-1)
    if len(key) < 12:
        raise SonicError("apiKey is too short", error_id=-1)


def _resolve_grpc_addr(raw: str, default: str = "api.captchasonic.com:443") -> str:
    """Normalise any URL format to a bare ``host:port`` for grpc.secure_channel / grpc.insecure_channel.

    Accepted inputs:
      ``"api.captchasonic.com"``          → ``"api.captchasonic.com:443"``
      ``"api.captchasonic.com:443"``      → ``"api.captchasonic.com:443"``
      ``"https://api.captchasonic.com"``  → ``"api.captchasonic.com:443"``
      ``"localhost:50052"``               → ``"localhost:50052"``
      ``"http://localhost:50052"``        → ``"localhost:50052"``
    """
    if not raw:
        return default
    addr = raw
    if "://" in addr:
        addr = addr.split("://", 1)[1]
    addr = addr.rstrip("/")
    # Add default port :443 if missing
    if ":" not in addr:
        addr = addr + ":443"
    return addr


def _resolve_http_url(raw: str, default: str = "https://api.captchasonic.com") -> str:
    """Normalise any URL format to a full ``https://`` (or ``http://`` for localhost) URL.

    Accepted inputs:
      ``"api.captchasonic.com"``          → ``"https://api.captchasonic.com"``
      ``"api.captchasonic.com:443"``      → ``"https://api.captchasonic.com:443"``
      ``"https://api.captchasonic.com"``  → ``"https://api.captchasonic.com"``
      ``"localhost:8080"``                → ``"http://localhost:8080"``
      ``"http://localhost:8080"``         → ``"http://localhost:8080"``
    """
    if not raw:
        return default
    addr = raw.rstrip("/")
    if addr.startswith("http://") or addr.startswith("https://"):
        return addr
    host = addr.split(":")[0]
    if host in ("localhost", "127.0.0.1", "::1"):
        return "http://" + addr
    return "https://" + addr


def _validate_images(images: list[bytes]) -> None:
    """Validate image list before sending."""
    from .exceptions import SonicError
    if not images:
        raise SonicError("at least one image is required", error_id=-1)
    if len(images) > _MAX_IMAGES:
        raise SonicError(f"too many images: {len(images)} (max {_MAX_IMAGES})", error_id=-1)
    for i, img in enumerate(images):
        if not img:
            raise SonicError(f"images[{i}] is empty", error_id=-1)
        if len(img) > _MAX_IMG_BYTES:
            raise SonicError(f"images[{i}] exceeds max size ({_MAX_IMG_BYTES} bytes)", error_id=-1)


class CaptchaSonic:
    """
    Official CaptchaSonic Python SDK.

    Default endpoint: ``api.captchasonic.com:443``

    Transports::

        # gRPC (default) — fastest, Node.js / server-side
        client = CaptchaSonic("sonic_xxxx")

        # HTTP REST — universal fallback
        client = CaptchaSonic("sonic_xxxx", transport="http")

        # Advanced config
        client = CaptchaSonic(
            "sonic_xxxx",
            transport="http",
            timeout=180.0,
            polling_interval=5.0,
            polling_timeout=180.0,
        )

    Example::

        from captchasonic import CaptchaSonic
        from pathlib import Path

        client = CaptchaSonic("sonic_xxxx")

        result = client.solve_popular_captcha(
            images=[Path("tile1.png"), Path("tile2.png")],
            question="Please click each image containing a cat",
            question_type="objectClassify",
        )
        print(result.typed_solution.grid.objects)  # [False, True, False, ...]

        balance = client.get_balance()
        print(f"Balance: ${balance:.4f}")
    """

    def __init__(
        self,
        api_key: str,
        *,
        url: str | None = None,
        base_url: str | None = None,
        transport: str = "grpc",
        timeout: float = _DEFAULT_TIMEOUT,
        polling_interval: float = _POLL_INTERVAL,
        polling_timeout: float = _POLL_MAX_WAIT,
        secure: bool = True,
        http_max_connections: int = _HTTP_MAX_CONNECTIONS,
        http_max_keepalive: int = _HTTP_MAX_KEEPALIVE,
    ) -> None:
        """
        :param api_key: Your CaptchaSonic API key (must start with ``sonic_``).
        :param url: Server URL override. All formats accepted — scheme and port optional.
                    Defaults: gRPC → ``"api.captchasonic.com:443"``,
                    HTTP → ``"https://api.captchasonic.com"``.
        :param base_url: Alias for ``url``.
        :param transport: ``"grpc"`` (default, fastest, Node.js/server only) or ``"http"`` (universal).
        :param timeout: Per-call timeout in seconds (default 30).
        :param polling_interval: Seconds between async task polls (default 2).
        :param polling_timeout: Max seconds to wait for async task (default 120).
        :param secure: gRPC TLS (default ``True``). Set ``False`` for local insecure dev.
        :param http_max_connections: HTTP pool max total connections (default 100).
        :param http_max_keepalive: HTTP pool max keep-alive connections (default 100).
        """
        api_key = api_key or os.environ.get("CAPTCHASONIC_API_KEY", "")
        _validate_api_key(api_key)
        self._api_key         = api_key
        self._timeout         = timeout
        self._polling_interval = polling_interval
        self._polling_timeout  = polling_timeout
        self._transport        = transport

        target_url = url or base_url

        if transport == "http":
            try:
                import httpx
            except ImportError as e:
                raise ImportError(
                    "httpx is required for HTTP transport. "
                    "Install it with: pip install captchasonic[http]"
                ) from e
            self._http_url = _resolve_http_url(target_url or "https://api.captchasonic.com")
            self._http = httpx.Client(
                timeout=timeout,
                limits=httpx.Limits(
                    max_connections=http_max_connections,
                    max_keepalive_connections=http_max_keepalive,
                    keepalive_expiry=_HTTP_KEEPALIVE_EXPIRY_SEC,
                ),
            )
        else:
            options = [
                ("grpc.keepalive_time_ms", 10_000),
                ("grpc.keepalive_timeout_ms", 5_000),
                ("grpc.keepalive_permit_without_calls", 1),
                ("grpc.max_receive_message_length", 50 * 1024 * 1024),
                ("grpc.max_send_message_length",    50 * 1024 * 1024),
            ]
            grpc_addr = _resolve_grpc_addr(target_url or "api.captchasonic.com:443")
            if secure:
                credentials = grpc.ssl_channel_credentials()
                self._channel = grpc.secure_channel(grpc_addr, credentials, options=options)
            else:
                self._channel = grpc.insecure_channel(grpc_addr, options=options)
            self._stub = _grpc.SonicServiceStub(self._channel)

    # ── Low-level public API ──────────────────────────────────────────────────

    def create_task(self, task: dict[str, Any]) -> Any:
        """
        Submit a CAPTCHA solving task.

        For HTTP transport, raw image bytes in ``task["images"]`` are automatically
        base64-encoded before sending (REST API requires base64 strings).

        :param task: dict with keys matching the ``Task`` proto message fields.
        :returns: For gRPC: ``CreateTaskResponse`` proto. For HTTP: dict.
        :raises: SonicError subclass on API errors.
        """
        if self._transport == "http":
            # Deep-copy task and encode images to base64 for REST transport.
            # The REST server reads images via 'queries' key (NOT 'images').
            http_task = dict(task)
            if "images" in http_task and http_task["images"]:
                raw = http_task.pop("images")
                if raw and isinstance(raw[0], bytes):
                    http_task["queries"] = _encode_images_b64(raw)
                else:
                    http_task["queries"] = raw
            if "examples" in http_task and http_task["examples"]:
                raw = http_task["examples"]
                if raw and isinstance(raw[0], bytes):
                    http_task["examples"] = _encode_images_b64(raw)
            if "image" in http_task and isinstance(http_task["image"], bytes):
                http_task["image"] = base64.b64encode(http_task["image"]).decode("ascii")

            r = self._http.post(
                f"{self._http_url}/createTask",
                json={"apiKey": self._api_key, "task": http_task},
            )
            r.raise_for_status()
            data = r.json()
            # Check for error shapes
            err_id = data.get("errorId", 0) or data.get("code", 0)
            if err_id not in (0, 200):
                raise_for_error_id(
                    data.get("errorId", 1),
                    data.get("errorDescription") or data.get("msg", ""),
                )
            if data.get("taskId") and data.get("status") in ("processing", "pending"):
                return self._poll_task_http(data["taskId"], task.get("questionType"))
            # Normalize HTTP response → consistent typed_solution shape (matches TS SDK)
            return _normalize_response(data, task.get("questionType"))

        proto_task = _pb2.Task(**task)
        request = _pb2.CreateTaskRequest(apiKey=self._api_key, task=proto_task)
        response = self._call_with_retry(self._stub.CreateTask, request)

        if response.errorId != 0:
            raise_for_error_id(response.errorId, response.errorDescription)

        if response.taskId and response.status in ("processing", "pending"):
            return self._poll_task(response.taskId)

        # Normalize gRPC response → consistent typed_solution shape (matches TS SDK)
        try:
            response_dict = {
                "errorId":    response.errorId,
                "taskId":     response.taskId,
                "status":     response.status,
                "solution":   dict(response.solution),
            }
            return _normalize_response(response_dict, task.get("questionType"))
        except Exception:
            return response  # fallback: return raw proto on any conversion error

    def get_task_result(self, task_id: str) -> Any:
        """
        Manually poll for an async task result.

        :param task_id: taskId from a previous ``create_task`` response.
        :returns: For gRPC: ``GetTaskResultResponse``. For HTTP: dict.
        """
        if self._transport == "http":
            r = self._http.post(
                f"{self._http_url}/getTaskResult",
                json={"apiKey": self._api_key, "taskId": task_id},
            )
            r.raise_for_status()
            return r.json()

        request = _pb2.GetTaskResultRequest(apiKey=self._api_key, taskId=task_id)
        return self._call_with_retry(self._stub.GetTaskResult, request)

    def get_balance(self) -> float:
        """
        Fetch current account balance.

        :returns: Balance as a float (USD).
        :raises: SonicError on auth errors.
        """
        if self._transport == "http":
            r = self._http.get(
                f"{self._http_url}/balance",
                params={"apiKey": self._api_key},
            )
            r.raise_for_status()
            data = r.json()
            if data.get("status") != "ok":
                raise_for_error_id(data.get("errorId", 1), data.get("errorDescription", ""))
            return float(data["balance"])

        request = _pb2.GetBalanceRequest(apiKey=self._api_key)
        response = self._call_with_retry(self._stub.GetBalance, request)
        if response.errorId != 0:
            raise_for_error_id(response.errorId, "")
        return response.balance

    def health_check(self) -> Any:
        """
        Check server health.

        :returns: For gRPC: ``HealthCheckResponse`` proto. For HTTP: dict.
        """
        if self._transport == "http":
            r = self._http.get(f"{self._http_url}/")
            r.raise_for_status()
            return r.json()

        return self._call_with_retry(self._stub.HealthCheck, _pb2.HealthCheckRequest())

    # ── Typed convenience methods ─────────────────────────────────────────────

    def solve_popular_captcha(
        self,
        images: list[ImageInput],
        question: str,
        question_type: str = "objectClassify",
        *,
        examples: list[ImageInput] | None = None,
        screenshot: bool = False,
        website_url: str | None = None,
        website_key: str | None = None,
    ) -> Any:
        """
        Solve a popular CAPTCHA image classification challenge (grid/bbox/drag).

        Task type: ``PopularCaptchaImage``
        Billing: grid/objectClassify = ceil(len(images)/9) credits; bbox/click = len(images) credits

        **question_type values:**

        - ``"objectClassify"`` — grid select (most common). Returns ``typed_solution.grid.objects``
        - ``"objectClick"`` — bbox click per image. Returns ``typed_solution.click``
        - ``"objectDrag"`` — drag pairs. Returns ``typed_solution.drag``
        - ``"grid"`` — same as objectClassify

        :param images: Challenge tile images (1–64).
        :param question: Challenge question text, e.g. ``"Please click each image containing a cat"``.
        :param question_type: One of ``"objectClassify"``, ``"objectClick"``, ``"objectDrag"``, ``"grid"``.
        :param examples: Reference images for bbox/objectClick challenges.
        :param screenshot: Whether images are full-page screenshots (default ``False``).
        :param website_url: Page URL for analytics.
        :param website_key: Site key for analytics.
        :returns: ``CreateTaskResponse``.

        Example::

            result = client.solve_popular_captcha(
                images=[Path("tile1.png"), Path("tile2.png"), ...],
                question="Please click each image containing a cat",
                question_type="objectClassify",
                website_url="https://example.com",
            )
            print(result.typed_solution.grid.objects)  # [False, True, False, ...]
        """
        task: dict[str, Any] = {
            "type": "PopularCaptchaImage",
            "images": _load_images(images),
            "question": question,
            "questionType": question_type,
            "screenshot": screenshot,
        }
        if examples:
            task["examples"] = _load_images(examples)
        if website_url:
            task["websiteURL"] = website_url
        if website_key:
            task["websiteKey"] = website_key
        return self.create_task(task)

    def solve_recaptcha_v2(
        self,
        images: list[ImageInput],
        question: str,
        *,
        question_type: str | None = None,
        website_url: str | None = None,
        website_key: str | None = None,
    ) -> Any:
        """
        Solve a reCAPTCHA v2 image classification challenge.

        Task type: ``RecaptchaV2Classification``

        :param images: Challenge tile images (typically 9 for 3×3 grid).
        :param question: Challenge category as plain text OR a Google class code.

            **Plain text examples:** ``"traffic lights"``, ``"bicycles"``, ``"fire hydrant"``

            **Google class codes** (server maps these automatically):
            ``"/m/015qff"`` = traffic light, ``"/m/0k4j"`` = car,
            ``"/m/01pns0"`` = fire hydrant, ``"/m/0199g"`` = bicycles,
            ``"/m/07r04"`` = truck, ``"/m/01bjv"`` = bus

        :param question_type: Challenge layout hint:

            - ``"split_33"`` — 3×3 grid, multi-select
            - ``"33"`` — 3×3 grid, single-select
            - ``"44"`` — 4×4 grid
        :param website_url: URL of the page hosting the reCAPTCHA (optional, analytics).
        :param website_key: reCAPTCHA sitekey (optional, analytics).
        :returns: ``CreateTaskResponse`` with ``typed_solution.grid.objects``.
        :raises SonicError: On API errors.

        Example::

            result = client.solve_recaptcha_v2(
                images=[tile1, tile2, ..., tile9],
                question="traffic lights",
                question_type="split_33",
            )
            print(result["typed_solution"]["grid"]["objects"])  # [2, 4, 7]
        """
        task: dict[str, Any] = {
            "type": "RecaptchaV2Classification",
            "images": _load_images(images),
            "question": question,
        }
        if question_type:
            task["questionType"] = question_type
        if website_url:
            task["websiteURL"] = website_url
        if website_key:
            task["websiteKey"] = website_key
        return self.create_task(task)

    def solve_geetest(
        self,
        geetest_type: str,
        question: str | None = None,
        images: list[ImageInput] | None = None,
        *,
        examples: list[ImageInput] | None = None,
        image: ImageInput | None = None,
        gtv: int = 0,
        website_url: str | None = None,
    ) -> Any:
        """
        Solve a Geetest CAPTCHA challenge.

        Accepted ``geetest_type`` values and aliases:

        - ``"nine"`` / ``"geetest_nine"`` / ``"9"``  — nine-tile grid select.
          Requires ``question`` + ``images``.
        - ``"click"`` / ``"geetest_click"`` / ``"icon"``  — click matching objects.
          Requires ``question`` + ``images``.
        - ``"slide"`` / ``"geetest_slide"``  — slide pixel offset.
          Requires ``images``, optionally ``image`` for slice piece.
        - ``"match"`` / ``"geetest_match"``  — 3×3 swap puzzle. No images needed.
        - ``"winlinze"`` / ``"geetest_winlinze"``  — 5×5 swap puzzle. No images needed.

        :param geetest_type: Sub-type string (see above).
        :param question: What to find, e.g. ``"the bear"``.
            Required for ``"click"`` and ``"nine"``.
        :param images: Challenge images.
        :param examples: Reference images (for click).
        :param image: Slice piece image (for slide).
        :param gtv: Geetest version (default 0 = auto-detect).
        :param website_url: Target website URL (used for slide offset calibration).
        :returns: ``CreateTaskResponse`` with solution type depending on sub-type:

            - ``"click"`` → ``typed_solution.click.groups[].coords[]``
            - ``"slide"`` → ``typed_solution.slide.x`` (pixel offset)
            - ``"nine"``  → ``typed_solution.grid.objects``
            - ``"match"`` / ``"winlinze"`` → ``typed_solution.grid.objects``
        :raises SonicError: On API errors.

        Example::

            # Nine-tile grid
            result = client.solve_geetest("nine", "the bear", images=[img1, img2])
            print(result.typed_solution.grid.objects)  # [0, 3, 7]

            # Slide
            result = client.solve_geetest("slide", images=[puzzle], image=piece)
            print(result.typed_solution.slide.x)  # 142

            # Click
            result = client.solve_geetest("click", "the cat", images=[img1, img2])
            print(result.typed_solution.click.groups)
        """
        # Normalise subtype aliases
        _alias: dict[str, str] = {
            "geetest_nine": "nine", "9": "nine",
            "geetest_click": "click", "icon": "click",
            "geetest_slide": "slide",
            "geetest_match": "match",
            "geetest_winlinze": "winlinze",
        }
        from .exceptions import SonicError
        canonical = _alias.get(geetest_type, geetest_type)

        # Validate required fields early — matches TypeScript SDK behaviour
        if canonical in ("click", "nine") and not (question or "").strip():
            raise SonicError(
                f'solve_geetest: "question" is required for type "{geetest_type}"',
                error_id=-1,
            )
        if canonical in ("click", "slide", "nine") and not images:
            raise SonicError(
                f'solve_geetest: "images" is required for type "{geetest_type}"',
                error_id=-1,
            )

        # Build question prefix
        if canonical == "click":
            q = f"geetest_click:{question or ''}"
        elif canonical == "nine":
            q = f"geetest_nine:{question or ''}"
        else:
            q = f"geetest_{canonical}"

        task: dict[str, Any] = {
            "type": "GeetestClassification",
            "question": q,
            "gtv": gtv,
        }
        if images:
            task["images"] = _load_images(images)
        if examples:
            task["examples"] = _load_images(examples)
        if image is not None:
            task["image"] = _load_image(image)
        if website_url:
            task["websiteURL"] = website_url
        return self.create_task(task)


    def solve_aws_waf(
        self,
        images: list[ImageInput],
        question: str,
        *,
        website_url: str | None = None,
        website_key: str | None = None,
    ) -> Any:
        """
        Solve an AWS WAF image challenge.

        Task type: ``AwsWafClassification``
        Billing: per image

        :param images: Challenge tile images.
        :param question: AWS WAF question descriptor. Format: ``"type:category:target:..."``.

            The server auto-detects sub-type:
            - Contains ``"grid"`` → grid select
            - Contains ``"toycarcity"`` → toycarcity
            - Otherwise → others

            Example: ``"grid:vehicles:cars"``

        :param website_url: URL of the page (optional, analytics).
        :param website_key: Sitekey (optional, analytics).
        :returns: ``CreateTaskResponse`` with ``typed_solution.grid.objects``.
        :raises SonicError: On API errors.

        Example::

            result = client.solve_aws_waf(
                images=[tile1, tile2, tile3, tile4],
                question="grid:vehicles:cars",
            )
            print(result["typed_solution"]["grid"]["objects"])  # [0, 2]
        """
        task: dict[str, Any] = {
            "type": "AwsWafClassification",
            "images": _load_images(images),
            "question": question,
        }
        if website_url:
            task["websiteURL"] = website_url
        if website_key:
            task["websiteKey"] = website_key
        return self.create_task(task)

    def solve_ocr(
        self,
        images: list[ImageInput],
        *,
        module: str | None = None,
        numeric: bool = False,
        case_sensitive: bool = False,
        min_length: int = 0,
        max_length: int = 0,
        website_url: str | None = None,
    ) -> Any:
        """
        Solve an OCR / image-to-text task.

        Task type: ``ImageToTextTask`` / ``MtcaptchaClassification``
        Max images: 50 (99 returns error). BLS module: exactly 9 images required.

        :param images: Images containing text to extract. Max 50.
        :param module: OCR module name for specialised models:

            - ``None`` / ``"common"`` — general OCR (default)
            - ``"bls"`` / ``"morocco"`` / ``"morroco"`` — BLS/Morocco digits module.
              **Forces** ``numeric=True``, ``max_length=3``. Send exactly **9 images**.

        :param numeric: Expect only digits (0–9). Auto-set ``True`` for BLS module.
        :param case_sensitive: Preserve letter case. Default ``False``.
        :param min_length: Minimum text length constraint (0 = no constraint).
        :param max_length: Maximum text length (0 = none). Auto-set to ``3`` for BLS.
        :returns: ``CreateTaskResponse`` with ``typed_solution.text.texts``
                  (one string per image).

        Example::

            result = client.solve_ocr(images=[Path("captcha.png")])
            print(result.typed_solution.text.texts[0])  # "abc123"

            # BLS module — 9 images, numeric only
            result = client.solve_ocr(images=[img] * 9, module="bls")
        """
        task: dict[str, Any] = {
            "type": "ImageToTextTask",
            "images": _load_images(images),
            "numeric": numeric,
            "case_sensitive": case_sensitive,   # proto field name is snake_case
        }
        if module:
            task["module"] = module
        if min_length:
            task["minLength"] = min_length
        if max_length:
            task["maxLength"] = max_length
        if website_url:
            task["websiteURL"] = website_url
        return self.create_task(task)

    def solve_tiktok(
        self,
        type: str,
        question: str = "",
        images: list[ImageInput] | None = None,
        *,
        examples: list[ImageInput] | None = None,
        website_url: str | None = None,
    ) -> Any:
        """
        Solve a TikTok CAPTCHA challenge.

        Task type: ``TikTokClassification``

        :param type: Sub-type:
            - ``"click"`` / ``"tiktok_click"`` — click matching objects.
            - ``"whirl"`` / ``"tiktok_whirl"`` — whirl/slide. ``examples`` **required**.
            - ``"slide"`` / ``"tiktok_slide"`` — slide. ``examples`` **required**.
        :param question: Action description (optional for click, unused for whirl/slide).
        :param images: Challenge images.
        :param examples: Reference images. Required for ``"whirl"`` and ``"slide"``.

        Example::

            client.solve_tiktok("click", "Select the shape", images=[img])
            client.solve_tiktok("whirl", images=[img], examples=[bg])
        """
        _tiktok_alias: dict[str, str] = {
            "click": "tiktok_click",
            "whirl": "tiktok_whirl",
            "slide": "tiktok_slide",
        }
        subtype = _tiktok_alias.get(type, type)  # pass through if already canonical
        q = f"{subtype}:{question}" if question else subtype
        task: dict[str, Any] = {
            "type": "TikTokClassification",
            "question": q,
            "images": _load_images(images or []),
        }
        if examples:
            task["examples"] = _load_images(examples)
        if website_url:
            task["websiteURL"] = website_url
        return self.create_task(task)

    def solve_binance(
        self,
        type: str,
        question: str = "",
        images: list[ImageInput] | None = None,
        *,
        examples: list[ImageInput] | None = None,
        website_url: str | None = None,
    ) -> Any:
        """
        Solve a Binance CAPTCHA challenge.

        Task type: ``BinanceSlideTask``

        :param type: Sub-type:
            - ``"grid"`` / ``"binance_grid"`` — grid select. Returns ``typed_solution.grid.objects``.
            - ``"slide"`` / ``"binance_slide"`` — slide offset. Returns ``typed_solution.slide.x``.
        :param question: Description for grid type, e.g. ``"Select the bicycle"``.
        :param images: Challenge images.
        :param examples: Optional reference images for grid.

        Example::

            client.solve_binance("grid", "Select the bicycle", images=[img])
            client.solve_binance("slide", images=[puzzle], examples=[bg])
        """
        _binance_alias: dict[str, str] = {
            "grid": "binance_grid",
            "slide": "binance_slide",
        }
        subtype = _binance_alias.get(type, type)
        q = f"{subtype}:{question}" if question else subtype
        task: dict[str, Any] = {
            "type": "BinanceSlideTask",
            "question": q,
            "images": _load_images(images or []),
        }
        if examples:
            task["examples"] = _load_images(examples)
        if website_url:
            task["websiteURL"] = website_url
        return self.create_task(task)

    def solve_turnstile(
        self,
        website_url: str,
        website_key: str,
        *,
        proxy: str | None = None,
    ) -> Any:
        """
        Solve a Cloudflare Turnstile token challenge (async — polls until ready).

        Task types: ``AntiTurnstileTask`` (with proxy) / ``AntiTurnstileTaskProxyless`` (no proxy)
        Polls ``getTaskResult`` every 2s until ``status == "ready"`` or 120s timeout.

        :param website_url: Full URL of the page hosting the Turnstile widget.
        :param website_key: Turnstile sitekey from the page source, e.g. ``"0x4AAAAAAA_dummyKey"``.
        :param proxy: Proxy for the automation browser. Format: ``"http://user:pass@host:port"``.
                      If omitted → uses ``AntiTurnstileTaskProxyless`` (no proxy needed).
        :returns: ``GetTaskResultResponse`` with token in ``solution`` map.
        :raises TaskNotReadyError: If the task does not complete within 120s.

        Example::

            # With proxy
            result = client.solve_turnstile(
                website_url="https://example.com",
                website_key="0x4AAAAAAA_dummyKey",
                proxy="http://user:pass@1.2.3.4:8080",
            )
            # Proxyless
            result = client.solve_turnstile(
                website_url="https://example.com",
                website_key="0x4AAAAAAA_dummyKey",
            )
        """
        task: dict[str, Any] = {
            "type": "AntiTurnstileTask" if proxy else "AntiTurnstileTaskProxyless",
            "websiteURL": website_url,
            "websiteKey": website_key,
        }
        if proxy:
            task["proxy"] = proxy
        return self.create_task(task)

    def solve_popular_captcha_token(
        self,
        website_url: str,
        website_key: str,
        *,
        proxy: str | None = None,
        metadata: dict[str, Any] | None = None,
    ) -> Any:
        """
        Solve a popular CAPTCHA token challenge via browser automation (async — polls until ready).

        Task types: ``PopularTask`` (with proxy) / ``PopularTaskProxyless`` (no proxy)
        Polls until token is ready (up to 120s).

        :param website_url: Full URL of the page with the CAPTCHA widget.
        :param website_key: Site key, e.g. ``"a9b5fb07-92ff-493f-86fe-352a2803b3df"``.
        :param proxy: Proxy for the automation browser. Format: ``"http://user:pass@host:port"``.
                      **Required** for ``PopularTask``. Omit for proxyless.
        :param metadata: Enterprise payload dict. Supported keys: ``rqdata``, ``rqtoken``, ``fingerprint``.
        :returns: ``GetTaskResultResponse`` with token in ``solution`` map.

        Example::

            # Proxyless:
            result = client.solve_popular_captcha_token(
                website_url="https://example.com",
                website_key="a9b5fb07-92ff-493f-86fe-352a2803b3df",
            )
            # With proxy:
            result = client.solve_popular_captcha_token(
                website_url="https://example.com",
                website_key="a9b5fb07-...",
                proxy="http://user:pass@1.2.3.4:8080",
            )
        """
        task_type = "PopularTask" if proxy else "PopularTaskProxyless"
        task: dict[str, Any] = {
            "type": task_type,
            "websiteURL": website_url,
            "websiteKey": website_key,
        }
        if proxy:
            task["proxy"] = proxy
        if metadata:
            task["metadata"] = metadata
        return self.create_task(task)

    def solve_recaptcha_v2_token(
        self,
        website_url: str,
        website_key: str,
        *,
        proxy: str | None = None,
    ) -> Any:
        """
        Solve a reCAPTCHA v2 token challenge via browser automation (async — polls until ready).

        Task types: ``RecaptchaV2Task`` (with proxy) / ``RecaptchaV2TaskProxyless`` (no proxy)

        :param website_url: Full URL of the page with the reCAPTCHA widget.
        :param website_key: reCAPTCHA v2 sitekey, e.g. ``"6Le-wvkSAAAAAPBMRTvw0Q4Muexq9bi0DJwx_mJ-"``.
        :param proxy: Proxy for the automation browser. Format: ``"http://user:pass@host:port"``.
                      **Required** for ``RecaptchaV2Task``. Omit for proxyless.
        :returns: ``GetTaskResultResponse`` with token in ``solution`` map.

        Example::

            result = client.solve_recaptcha_v2_token(
                website_url="https://example.com",
                website_key="6Le-wvkSAAAAAPBMRTvw0Q4Muexq9bi0DJwx_mJ-",
                proxy="http://user:pass@1.2.3.4:8080",
            )
        """
        task_type = "RecaptchaV2Task" if proxy else "RecaptchaV2TaskProxyless"
        task: dict[str, Any] = {
            "type": task_type,
            "websiteURL": website_url,
            "websiteKey": website_key,
        }
        if proxy:
            task["proxy"] = proxy
        return self.create_task(task)

    def solve_recaptcha_v3_token(
        self,
        website_url: str,
        website_key: str,
        *,
        proxy: str | None = None,
    ) -> Any:
        """
        Solve a reCAPTCHA v3 token challenge via browser automation (async — polls until ready).

        Task types: ``RecaptchaV3Task`` (with proxy) / ``RecaptchaV3TaskProxyless`` (no proxy)

        :param website_url: Full URL of the page with the reCAPTCHA v3 widget.
        :param website_key: reCAPTCHA v3 sitekey, e.g. ``"6LdyC2cUAAAAACGuDKpXeDorzUDWXmdqeg-xy696"``.
        :param proxy: Proxy for the automation browser. Format: ``"http://user:pass@host:port"``.
                      **Required** for ``RecaptchaV3Task``. Omit for proxyless.
        :returns: ``GetTaskResultResponse`` with token in ``solution["gRecaptchaResponse"]``.
        :raises TaskNotReadyError: If task does not complete within ``polling_timeout`` seconds.
        :raises SonicError: On API errors.

        Example::

            result = client.solve_recaptcha_v3_token(
                website_url="https://example.com",
                website_key="6LdyC2cUAAAAACGuDKpXeDorzUDWXmdqeg-xy696",
            )
            token = result.solution["gRecaptchaResponse"]
        """
        task_type = "RecaptchaV3Task" if proxy else "RecaptchaV3TaskProxyless"
        task: dict[str, Any] = {
            "type": task_type,
            "websiteURL": website_url,
            "websiteKey": website_key,
        }
        if proxy:
            task["proxy"] = proxy
        return self.create_task(task)

    def solve_cloudflare(
        self,
        website_url: str,
        website_key: str,
        proxy: str,
    ) -> Any:
        """
        Solve a Cloudflare challenge via browser automation (async — polls until ready).

        Task type: ``AntiCloudflareTask``
        **Proxy is always required** for Cloudflare challenges.

        :param website_url: Full URL of the Cloudflare-protected page.
        :param website_key: Cloudflare sitekey (from page source).
        :param proxy: Proxy for the automation browser. **Always required.**
                      Format: ``"http://user:pass@host:port"``.
        :returns: ``GetTaskResultResponse`` with token in ``solution`` map.
        :raises TaskNotReadyError: If task does not complete within ``polling_timeout`` seconds.
        :raises SonicError: On API errors.

        Example::

            result = client.solve_cloudflare(
                website_url="https://example.com/protected",
                website_key="0x4AAAAAAA_dummyKey",
                proxy="http://user:pass@1.2.3.4:8080",
            )
            token = result.solution["token"]
        """
        return self.create_task({
            "type": "AntiCloudflareTask",
            "websiteURL": website_url,
            "websiteKey": website_key,
            "proxy": proxy,
        })

    def solve_slide_image(
        self,
        images: list[ImageInput],
    ) -> Any:
        """
        Solve a slide CAPTCHA using local alpha/contour detection (no AI).

        Task type: ``SlideImage``
        Uses local OpenCV contour detection to find the icon center position.
        Billed as PopularCaptcha credits (per image).

        :param images: Slide image(s). Typically 1–2 images:

            - Single image with transparent piece overlay, OR
            - Two images: ``[background, piece]``

        :returns: ``CreateTaskResponse`` with ``typed_solution.slide.x``
                  (pixel offset as int).

        Example::

            result = client.solve_slide_image(images=[Path("slide_bg.png"), Path("piece.png")])
            print(result.typed_solution.slide.x)  # e.g. 142
        """
        return self.create_task({
            "type": "SlideImage",
            "images": _load_images(images),
        })

    # ── Lifecycle ─────────────────────────────────────────────────────────────

    def close(self) -> None:
        """Close the underlying transport (gRPC channel or HTTP client)."""
        if self._transport == "http":
            self._http.close()
        else:
            self._channel.close()

    def __enter__(self) -> "CaptchaSonic":
        return self

    def __exit__(self, *_: Any) -> None:
        self.close()

    # ── Internal helpers ──────────────────────────────────────────────────────

    def _call_with_retry(self, method: Any, request: Any) -> Any:
        """Call a gRPC method with retry on transient errors."""
        last_exc: Exception | None = None
        for attempt in range(_RETRY_ATTEMPTS):
            try:
                return method(request, timeout=self._timeout)
            except grpc.RpcError as exc:
                if exc.code() in _RETRYABLE_CODES and attempt < _RETRY_ATTEMPTS - 1:
                    time.sleep(2 ** attempt)  # exponential backoff: 1s, 2s
                    last_exc = exc
                    continue
                raise SonicError(
                    f"gRPC error {exc.code()}: {exc.details()}"
                ) from exc
        raise SonicError("Max retries exceeded") from last_exc

    def _poll_task(self, task_id: str) -> Any:
        """Poll getTaskResult (gRPC) until status is 'ready' or instance polling_timeout."""
        deadline = time.monotonic() + self._polling_timeout
        while time.monotonic() < deadline:
            result = self.get_task_result(task_id)
            if result.status == "ready":
                # Normalize polled gRPC result
                try:
                    result_dict = {
                        "errorId":  result.errorId,
                        "taskId":   result.taskId,
                        "status":   result.status,
                        "solution": dict(result.solution),
                    }
                    return _normalize_response(result_dict)
                except Exception:
                    return result
            time.sleep(self._polling_interval)
        raise TaskNotReadyError(
            f"Task {task_id} did not complete within {self._polling_timeout}s"
        )

    def _poll_task_http(self, task_id: str, question_type: str | None = None) -> dict:
        """Poll getTaskResult (HTTP) until status is 'ready' or instance polling_timeout."""
        deadline = time.monotonic() + self._polling_timeout
        while time.monotonic() < deadline:
            result = self.get_task_result(task_id)
            if result.get("status") == "ready":
                return _normalize_response(result, question_type)
            time.sleep(self._polling_interval)
        raise TaskNotReadyError(
            f"Task {task_id} did not complete within {self._polling_timeout}s"
        )
