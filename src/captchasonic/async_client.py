"""
AsyncCaptchaSonic — async version of CaptchaSonic using grpc.aio.

All solver methods are coroutines. Use ``await`` or ``async with``.

Example::

    from captchasonic import AsyncCaptchaSonic
    from pathlib import Path
    import asyncio

    async def main():
        async with AsyncCaptchaSonic("sonic_xxxx") as client:
            result = await client.solve_popular_captcha(
                images=[Path("tile.png")],
                question="Please click each image containing a cat",
                question_type="objectClassify",
            )
            print(result.typed_solution.grid.objects)

    asyncio.run(main())
"""

from __future__ import annotations

import asyncio
import os
from typing import Any

import grpc
import grpc.aio

from .client import (
    ImageInput,
    _load_image,
    _load_images,
    _resolve_grpc_addr,
    _resolve_http_url,
    _normalize_response,
    _encode_images_b64,
)
from .exceptions import SonicError, TaskNotReadyError, raise_for_error_id

from captchasonic.v1 import sonic_pb2 as _pb2
from captchasonic.v1 import sonic_pb2_grpc as _grpc


_DEFAULT_TIMEOUT = 30.0
_POLL_INTERVAL = 2.0
_POLL_MAX_WAIT = 120.0
_RETRY_ATTEMPTS = 3
_RETRYABLE_CODES = {
    grpc.StatusCode.UNAVAILABLE,
    grpc.StatusCode.RESOURCE_EXHAUSTED,
    grpc.StatusCode.DEADLINE_EXCEEDED,
}


class AsyncCaptchaSonic:
    """
    Async CaptchaSonic Python SDK.

    Uses ``grpc.aio`` for native asyncio integration. All methods are coroutines.

    Usage::

        # gRPC (default)
        client = AsyncCaptchaSonic("sonic_xxxx")

        # HTTP REST
        client = AsyncCaptchaSonic("sonic_xxxx", transport="http")

        # Preferred: async context manager
        async with AsyncCaptchaSonic("sonic_xxxx") as client:
            result = await client.solve_popular_captcha(images=[...], question="...")

    .. note::
        ``grpc.aio`` channels must be created within a running asyncio event loop.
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
    ) -> None:
        """
        :param api_key: Your CaptchaSonic API key (starts with ``sonic_``).
        :param url: Server URL override (scheme and port optional).
        :param base_url: Alias for ``url``.
        :param transport: ``"grpc"`` (default) or ``"http"``.
        :param timeout: Per-call timeout in seconds (default 30).
        :param polling_interval: Seconds between async task polls (default 2).
        :param polling_timeout: Max seconds to wait for async task (default 120).
        :param secure: For gRPC — use TLS (default ``True``).
        """
        from .client import _validate_api_key
        api_key = api_key or os.environ.get("CAPTCHASONIC_API_KEY", "")
        _validate_api_key(api_key)
        self._api_key          = api_key
        self._timeout          = timeout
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
            self._http = httpx.AsyncClient(timeout=timeout)
        else:
            grpc_addr = _resolve_grpc_addr(target_url or "api.captchasonic.com:443")
            if secure:
                credentials = grpc.ssl_channel_credentials()
                self._channel = grpc.aio.secure_channel(grpc_addr, credentials)
            else:
                self._channel = grpc.aio.insecure_channel(grpc_addr)
            self._stub = _grpc.SonicServiceStub(self._channel)

    # ── Async context manager ─────────────────────────────────────────────────

    async def __aenter__(self) -> "AsyncCaptchaSonic":
        return self

    async def __aexit__(self, *_: Any) -> None:
        await self.close()

    # ── Low-level public API ──────────────────────────────────────────────────

    async def create_task(self, task: dict[str, Any]) -> Any:
        """
        Submit a CAPTCHA solving task.

        :param task: dict with keys matching the ``Task`` proto message fields.
        :returns: ``CreateTaskResponse`` proto, or polls to ``GetTaskResultResponse``
                  if the server returns ``status="processing"``.
        :raises: SonicError subclass on API errors.
        """
        if self._transport == "http":
            # Encode images as base64 and rename 'images' → 'queries' for REST transport
            # (REST server reads images via 'queries' key, matching TS behaviour)
            http_task = dict(task)
            if "images" in http_task and http_task["images"]:
                raw = http_task.pop("images")
                http_task["queries"] = _encode_images_b64(
                    [b if isinstance(b, bytes) else b for b in raw]
                )
            if "examples" in http_task and http_task["examples"]:
                raw = http_task.pop("examples")
                http_task["examples"] = _encode_images_b64(
                    [b if isinstance(b, bytes) else b for b in raw]
                )
            r = await self._http.post(
                f"{self._http_url}/createTask",
                json={"apiKey": self._api_key, "task": http_task},
            )
            r.raise_for_status()
            data = r.json()
            # Handle both error shapes (errorId and code)
            err_id = data.get("errorId", 0) or data.get("code", 0)
            if err_id not in (0, 200):
                raise_for_error_id(
                    data.get("errorId", 1),
                    data.get("errorDescription") or data.get("msg", ""),
                )
            if data.get("taskId") and data.get("status") in ("processing", "pending"):
                return await self._poll_task_http(data["taskId"], task.get("questionType"))
            # Normalize HTTP response → consistent typed_solution shape (matches TS SDK)
            return _normalize_response(data, task.get("questionType"))

        proto_task = _pb2.Task(**task)
        request = _pb2.CreateTaskRequest(apiKey=self._api_key, task=proto_task)
        response = await self._call_with_retry(self._stub.CreateTask, request)

        if response.errorId != 0:
            raise_for_error_id(response.errorId, response.errorDescription)

        if response.taskId and response.status in ("processing", "pending"):
            return await self._poll_task(response.taskId)

        # Normalize gRPC response → consistent typed_solution shape (matches TS SDK)
        try:
            response_dict = {
                "errorId":  response.errorId,
                "taskId":   response.taskId,
                "status":   response.status,
                "solution": dict(response.solution),
            }
            return _normalize_response(response_dict, task.get("questionType"))
        except Exception:
            return response  # fallback: return raw proto on any conversion error

    async def get_task_result(self, task_id: str) -> Any:
        """
        Manually poll for an async task result.

        :param task_id: ``taskId`` returned from a previous ``create_task`` call.
        :returns: For gRPC: ``GetTaskResultResponse`` proto. For HTTP: ``dict``.
        :raises SonicError: On network or server errors.
        """
        if self._transport == "http":
            r = await self._http.post(
                f"{self._http_url}/getTaskResult",
                json={"apiKey": self._api_key, "taskId": task_id},
            )
            r.raise_for_status()
            return r.json()

        request = _pb2.GetTaskResultRequest(apiKey=self._api_key, taskId=task_id)
        return await self._call_with_retry(self._stub.GetTaskResult, request)

    async def get_balance(self) -> float:
        """
        Fetch current account balance (USD).

        :returns: Account balance as a ``float`` (USD).
        :raises SonicError: On API errors.

        Example::

            balance = await client.get_balance()
            print(f"Balance: ${balance:.4f}")
        """
        if self._transport == "http":
            r = await self._http.get(
                f"{self._http_url}/balance",
                params={"apiKey": self._api_key},
            )
            r.raise_for_status()
            data = r.json()
            if data.get("status") != "ok":
                raise_for_error_id(data.get("errorId", 1), data.get("errorDescription", ""))
            return float(data["balance"])

        request = _pb2.GetBalanceRequest(apiKey=self._api_key)
        response = await self._call_with_retry(self._stub.GetBalance, request)
        if response.errorId != 0:
            raise_for_error_id(response.errorId, "")
        return response.balance

    async def health_check(self) -> Any:
        """Check server health.

        :returns: For gRPC: ``HealthCheckResponse`` proto. For HTTP: ``dict``.
        """
        if self._transport == "http":
            r = await self._http.get(f"{self._http_url}/")
            r.raise_for_status()
            return r.json()

        return await self._call_with_retry(self._stub.HealthCheck, _pb2.HealthCheckRequest())

    async def close(self) -> None:
        """Close the underlying transport."""
        if self._transport == "http":
            await self._http.aclose()
        else:
            await self._channel.close()

    # ── Typed convenience methods ─────────────────────────────────────────────

    async def solve_popular_captcha(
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
        Solve a popular CAPTCHA image classification challenge.

        Task type: ``PopularCaptchaImage``

        :param images: Challenge tile images. Accepts ``bytes``, ``Path``,
                       ``str`` (file path), or file-like objects. Max 64.
        :param question: The challenge question text, e.g. ``"Select all traffic lights"``.
        :param question_type: One of ``"objectClassify"`` (grid, default), ``"objectClick"`` (bbox),
                              ``"objectDrag"`` (drag pairs), ``"grid"`` (alias for objectClassify).
        :param examples: Optional reference/example images for bbox challenges.
        :param screenshot: Set ``True`` if images are full-page screenshots (default ``False``).
        :param website_url: URL of the page hosting the CAPTCHA (optional, for analytics).
        :param website_key: CAPTCHA sitekey (optional, for analytics).
        :returns: ``CreateTaskResponse`` with:

            - ``typed_solution.grid.objects`` — grid challenge (list of bool)
            - ``typed_solution.click`` — bbox challenge
        :raises SonicError: On API errors.

        Example::

            result = await client.solve_popular_captcha(
                images=[Path("tile1.png"), Path("tile2.png")],
                question="Please click each image containing a cat",
                question_type="objectClassify",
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
        return await self.create_task(task)

    async def solve_recaptcha_v2(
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

        :param images: Challenge tile images (typically 9 for a 3×3 grid).
        :param question: Challenge category — plain text or Google class code.
        :param question_type: Challenge layout hint:

            - ``"split_33"`` — 3×3 grid, multi-select
            - ``"33"`` — 3×3 grid, single-select
            - ``"44"`` — 4×4 grid
        :param website_url: URL of the page (optional, analytics).
        :param website_key: reCAPTCHA sitekey (optional, analytics).
        :returns: ``CreateTaskResponse`` with ``typed_solution.grid.objects``.
        :raises SonicError: On API errors.

        Example::

            result = await client.solve_recaptcha_v2(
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
        return await self.create_task(task)

    async def solve_geetest(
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

        Task type: ``GeetestClassification``

        Accepted ``geetest_type`` values and aliases:

        - ``"nine"`` / ``"geetest_nine"`` / ``"9"`` — nine-tile grid. Needs ``question`` + ``images``.
        - ``"click"`` / ``"geetest_click"`` / ``"icon"`` — click objects. Needs ``question`` + ``images``.
        - ``"slide"`` / ``"geetest_slide"`` — slide offset. Needs ``images``, optionally ``image``.
        - ``"match"`` / ``"geetest_match"`` — 3×3 swap puzzle.
        - ``"winlinze"`` / ``"geetest_winlinze"`` — 5×5 swap puzzle.

        :param geetest_type: Sub-type string (see above).
        :param question: Object to find, e.g. ``"the bear"``. Required for ``click`` and ``nine``.
        :param images: Challenge images.
        :param examples: Reference images (for click).
        :param image: Slice piece image (for slide).
        :param gtv: Geetest version (default 0 = auto-detect).
        :param website_url: Target URL (for slide offset calibration).
        :returns: ``CreateTaskResponse`` with solution type depending on sub-type:

            - ``"click"`` → ``typed_solution.click.groups[].coords[]``
            - ``"slide"`` → ``typed_solution.slide.x``
            - ``"nine"`` / ``"match"`` / ``"winlinze"`` → ``typed_solution.grid.objects``
        :raises SonicError: On API errors.

        Example::

            result = await client.solve_geetest("slide", images=[puzzle], image=piece)
            print(result.typed_solution.slide.x)  # 142
        """
        _alias: dict[str, str] = {
            "geetest_nine": "nine", "9": "nine",
            "geetest_click": "click", "icon": "click",
            "geetest_slide": "slide",
            "geetest_match": "match",
            "geetest_winlinze": "winlinze",
        }
        canonical = _alias.get(geetest_type, geetest_type)

        # Validate required fields early — matches TypeScript SDK behaviour
        if canonical in ("click", "nine") and not (question or "").strip():
            from .exceptions import SonicError
            raise SonicError(
                f'solve_geetest: "question" is required for type "{geetest_type}"',
                error_id=-1,
            )
        if canonical in ("click", "slide", "nine") and not images:
            from .exceptions import SonicError
            raise SonicError(
                f'solve_geetest: "images" is required for type "{geetest_type}"',
                error_id=-1,
            )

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
        return await self.create_task(task)

    async def solve_aws_waf(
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

        :param images: Challenge tile images.
        :param question: AWS WAF question descriptor. Format: ``"type:category:target"``.
        :param website_url: URL of the page (optional, analytics).
        :param website_key: Sitekey (optional, analytics).
        :returns: ``CreateTaskResponse`` with ``typed_solution.grid.objects``.

        Example::

            result = await client.solve_aws_waf(
                images=[tile1, tile2, tile3, tile4],
                question="grid:vehicles:cars",
            )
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
        return await self.create_task(task)

    async def solve_ocr(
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

        Task type: ``ImageToTextTask``

        :param images: Images containing text to extract. Max 50.
        :param module: Optional OCR module for specialised models:

            - ``None`` / ``"common"`` — general OCR (default)
            - ``"bls"`` / ``"morocco"`` — BLS/Morocco numeric digits. Send exactly 9 images.

        :param numeric: Expect only digits (0–9). Auto-set for BLS module.
        :param case_sensitive: Preserve letter case (default ``False``).
        :param min_length: Minimum text length (0 = no constraint).
        :param max_length: Maximum text length (0 = no constraint). Auto-set to 3 for BLS.
        :returns: ``CreateTaskResponse`` with ``typed_solution.text.texts`` (one string per image).
        :raises SonicError: On API errors.

        Example::

            result = await client.solve_ocr(images=[Path("captcha.png")])
            print(result.typed_solution.text.texts[0])  # "abc123"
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
        return await self.create_task(task)

    async def solve_tiktok(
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

        :param type: Sub-type string:

            - ``"click"`` / ``"tiktok_click"`` — click matching objects.
            - ``"whirl"`` / ``"tiktok_whirl"`` — whirl/rotate. ``examples`` **required**.
            - ``"slide"`` / ``"tiktok_slide"`` — slide. ``examples`` **required**.

        :param question: Action description (e.g. ``"Select the shape"``).
        :param images: Challenge images.
        :param examples: Reference/background images. Required for ``"whirl"`` and ``"slide"``.
        :returns: ``CreateTaskResponse`` with ``typed_solution.click`` or ``typed_solution.slide``.
        :raises SonicError: On API errors.

        Example::

            result = await client.solve_tiktok("click", "Select the shape", images=[img])
            result = await client.solve_tiktok("whirl", images=[img], examples=[bg])
        """
        _alias: dict[str, str] = {"click": "tiktok_click", "whirl": "tiktok_whirl", "slide": "tiktok_slide"}
        subtype = _alias.get(type, type)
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
        return await self.create_task(task)

    async def solve_binance(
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

        :param type: Sub-type string:

            - ``"grid"`` / ``"binance_grid"`` — grid select. Returns ``typed_solution.grid.objects``.
            - ``"slide"`` / ``"binance_slide"`` — slide offset. Returns ``typed_solution.slide.x``.

        :param question: Description for grid type, e.g. ``"Select the bicycle"``.
        :param images: Challenge images.
        :param examples: Optional reference images for grid.
        :returns: ``CreateTaskResponse`` with ``typed_solution.grid.objects`` or ``typed_solution.slide.x``.
        :raises SonicError: On API errors.

        Example::

            result = await client.solve_binance("grid", "Select the bicycle", images=[img])
            result = await client.solve_binance("slide", images=[puzzle])
        """
        _alias: dict[str, str] = {"grid": "binance_grid", "slide": "binance_slide"}
        subtype = _alias.get(type, type)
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
        return await self.create_task(task)

    async def solve_turnstile(
        self,
        website_url: str,
        website_key: str,
        *,
        proxy: str | None = None,
    ) -> Any:
        """
        Solve a Cloudflare Turnstile token challenge via browser automation.

        Task types: ``AntiTurnstileTask`` (with proxy) / ``AntiTurnstileTaskProxyless`` (no proxy)
        Polls ``getTaskResult`` until ``status == "ready"`` or ``polling_timeout`` reached.

        :param website_url: Full URL of the page hosting the Turnstile widget.
        :param website_key: Turnstile sitekey, e.g. ``"0x4AAAAAAA_dummyKey"``.
        :param proxy: Proxy for the automation browser. Format: ``"http://user:pass@host:port"``.
                      If omitted, uses ``AntiTurnstileTaskProxyless``.
        :returns: ``GetTaskResultResponse`` with token in ``solution`` map.
        :raises TaskNotReadyError: If the task does not complete within ``polling_timeout`` seconds.
        :raises SonicError: On API errors.

        Example::

            # Proxyless
            result = await client.solve_turnstile(
                website_url="https://example.com",
                website_key="0x4AAAAAAA_dummyKey",
            )
            # With proxy
            result = await client.solve_turnstile(
                website_url="https://example.com",
                website_key="0x4AAAAAAA_dummyKey",
                proxy="http://user:pass@1.2.3.4:8080",
            )
        """
        task: dict[str, Any] = {
            "type": "AntiTurnstileTask" if proxy else "AntiTurnstileTaskProxyless",
            "websiteURL": website_url,
            "websiteKey": website_key,
        }
        if proxy:
            task["proxy"] = proxy
        return await self.create_task(task)

    async def solve_popular_captcha_token(
        self,
        website_url: str,
        website_key: str,
        *,
        proxy: str | None = None,
        metadata: dict[str, Any] | None = None,
    ) -> Any:
        """
        Solve a popular CAPTCHA token challenge via browser automation.

        Task types: ``PopularTask`` (with proxy) / ``PopularTaskProxyless`` (no proxy)
        Polls until token ready (up to ``polling_timeout`` seconds).

        :param website_url: Full URL of the page with the CAPTCHA widget.
        :param website_key: CAPTCHA sitekey, e.g. ``"a9b5fb07-92ff-493f-86fe-352a2803b3df"``.
        :param proxy: Proxy for the browser. Format: ``"http://user:pass@host:port"``.
                      Omit for proxyless (``PopularTaskProxyless``).
        :param metadata: Enterprise payload dict. Keys: ``rqdata``, ``rqtoken``, ``fingerprint``.
        :returns: ``GetTaskResultResponse`` with token in ``solution`` map.
        :raises TaskNotReadyError: If task does not complete within ``polling_timeout`` seconds.
        :raises SonicError: On API errors.

        Example::

            result = await client.solve_popular_captcha_token(
                website_url="https://example.com",
                website_key="a9b5fb07-92ff-493f-86fe-352a2803b3df",
            )
        """
        task_type = "PopularTask" if proxy else "PopularTaskProxyless"
        task: dict[str, Any] = {"type": task_type, "websiteURL": website_url, "websiteKey": website_key}
        if proxy:
            task["proxy"] = proxy
        if metadata:
            task["metadata"] = metadata
        return await self.create_task(task)

    async def solve_recaptcha_v2_token(
        self,
        website_url: str,
        website_key: str,
        *,
        proxy: str | None = None,
    ) -> Any:
        """
        Solve a reCAPTCHA v2 token challenge via browser automation.

        Task types: ``RecaptchaV2Task`` (with proxy) / ``RecaptchaV2TaskProxyless`` (no proxy)

        :param website_url: Full URL of the page with the reCAPTCHA v2 widget.
        :param website_key: reCAPTCHA v2 sitekey, e.g. ``"6Le-wvkSAAAAAPBMRTvw0Q4Muexq9bi0DJwx_mJ-"``.
        :param proxy: Proxy for the browser. Format: ``"http://user:pass@host:port"``.
                      Omit for proxyless.
        :returns: ``GetTaskResultResponse`` with token in ``solution["gRecaptchaResponse"]``.
        :raises TaskNotReadyError: If task does not complete within ``polling_timeout`` seconds.
        :raises SonicError: On API errors.

        Example::

            result = await client.solve_recaptcha_v2_token(
                website_url="https://example.com",
                website_key="6Le-wvkSAAAAAPBMRTvw0Q4Muexq9bi0DJwx_mJ-",
            )
            token = result.solution["gRecaptchaResponse"]
        """
        task_type = "RecaptchaV2Task" if proxy else "RecaptchaV2TaskProxyless"
        task: dict[str, Any] = {"type": task_type, "websiteURL": website_url, "websiteKey": website_key}
        if proxy:
            task["proxy"] = proxy
        return await self.create_task(task)

    async def solve_recaptcha_v3_token(
        self,
        website_url: str,
        website_key: str,
        *,
        proxy: str | None = None,
    ) -> Any:
        """
        Solve a reCAPTCHA v3 token challenge via browser automation.

        Task types: ``RecaptchaV3Task`` (with proxy) / ``RecaptchaV3TaskProxyless`` (no proxy)

        :param website_url: Full URL of the page with the reCAPTCHA v3 widget.
        :param website_key: reCAPTCHA v3 sitekey, e.g. ``"6LdyC2cUAAAAACGuDKpXeDorzUDWXmdqeg-xy696"``.
        :param proxy: Proxy for the browser. Format: ``"http://user:pass@host:port"``.
                      Omit for proxyless.
        :returns: ``GetTaskResultResponse`` with token in ``solution["gRecaptchaResponse"]``.
        :raises TaskNotReadyError: If task does not complete within ``polling_timeout`` seconds.
        :raises SonicError: On API errors.

        Example::

            result = await client.solve_recaptcha_v3_token(
                website_url="https://example.com",
                website_key="6LdyC2cUAAAAACGuDKpXeDorzUDWXmdqeg-xy696",
            )
            token = result.solution["gRecaptchaResponse"]
        """
        task_type = "RecaptchaV3Task" if proxy else "RecaptchaV3TaskProxyless"
        task: dict[str, Any] = {"type": task_type, "websiteURL": website_url, "websiteKey": website_key}
        if proxy:
            task["proxy"] = proxy
        return await self.create_task(task)

    async def solve_cloudflare(
        self,
        website_url: str,
        website_key: str,
        proxy: str,
    ) -> Any:
        """
        Solve a Cloudflare challenge via browser automation.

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

            result = await client.solve_cloudflare(
                website_url="https://example.com/protected",
                website_key="0x4AAAAAAA_dummyKey",
                proxy="http://user:pass@1.2.3.4:8080",
            )
            token = result.solution["token"]
        """
        return await self.create_task({
            "type": "AntiCloudflareTask",
            "websiteURL": website_url,
            "websiteKey": website_key,
            "proxy": proxy,
        })

    async def solve_slide_image(
        self,
        images: list[ImageInput],
    ) -> Any:
        """
        Solve a slide CAPTCHA using local alpha/contour detection (no AI).

        Task type: ``SlideImage``
        Uses local OpenCV contour detection to find the icon center position.

        :param images: 1–2 images:

            - Single image with transparent piece overlay, OR
            - Two images: ``[background, piece]``

        :returns: ``CreateTaskResponse`` with ``typed_solution.slide.x`` (pixel offset as int).
        :raises SonicError: On API errors.

        Example::

            result = await client.solve_slide_image(
                images=[Path("slide_bg.png"), Path("piece.png")]
            )
            print(result.typed_solution.slide.x)  # e.g. 142
        """
        return await self.create_task({
            "type": "SlideImage",
            "images": _load_images(images),
        })

    # ── Internal async helpers ────────────────────────────────────────────────

    async def _call_with_retry(self, method: Any, request: Any) -> Any:
        """Call a grpc.aio method with retry on transient errors."""
        last_exc: Exception | None = None
        for attempt in range(_RETRY_ATTEMPTS):
            try:
                return await method(request, timeout=self._timeout)
            except grpc.RpcError as exc:
                if exc.code() in _RETRYABLE_CODES and attempt < _RETRY_ATTEMPTS - 1:
                    await asyncio.sleep(2 ** attempt)
                    last_exc = exc
                    continue
                raise SonicError(f"gRPC error {exc.code()}: {exc.details()}") from exc
        raise SonicError("Max retries exceeded") from last_exc

    async def _poll_task(self, task_id: str) -> Any:
        """Poll getTaskResult (gRPC) until ready or polling_timeout."""
        loop = asyncio.get_running_loop()
        deadline = loop.time() + self._polling_timeout
        while loop.time() < deadline:
            result = await self.get_task_result(task_id)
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
            await asyncio.sleep(self._polling_interval)
        raise TaskNotReadyError(f"Task {task_id} did not complete within {self._polling_timeout}s")

    async def _poll_task_http(self, task_id: str, question_type: str | None = None) -> dict:
        """Poll getTaskResult (HTTP) until ready or polling_timeout."""
        loop = asyncio.get_running_loop()
        deadline = loop.time() + self._polling_timeout
        while loop.time() < deadline:
            result = await self.get_task_result(task_id)
            if result.get("status") == "ready":
                return _normalize_response(result, question_type)
            await asyncio.sleep(self._polling_interval)
        raise TaskNotReadyError(f"Task {task_id} did not complete within {self._polling_timeout}s")
