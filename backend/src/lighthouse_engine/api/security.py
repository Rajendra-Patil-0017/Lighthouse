"""Local mutation security: trusted-origin validation and process-scoped token checks."""

from __future__ import annotations

import hmac
from typing import Literal
from urllib.parse import urlsplit

from fastapi import Request

from lighthouse_engine.config import AppConfig
from lighthouse_engine.errors import InvalidInputError, UnauthorizedMutationError

MUTATION_TOKEN_HEADER: Literal["X-Lighthouse-Mutation-Token"] = "X-Lighthouse-Mutation-Token"
CUSTOM_REQUEST_HEADER: Literal["X-Lighthouse-Request"] = "X-Lighthouse-Request"
CUSTOM_REQUEST_VALUE: Literal["1"] = "1"
CLIENT_POLICY_HEADER = "X-Lighthouse-Client"
CLI_POLICY_VALUE = "cli"


def extract_exact_origin(value: str, *, header_name: str) -> str:
    """Parse Origin/Referer to exact scheme://netloc while rejecting null or malformed syntax."""
    if not value or value.lower() == "null" or any(ch.isspace() for ch in value):
        raise UnauthorizedMutationError(
            f"Untrusted or null {header_name} header.",
            context={"header": header_name},
        )
    parsed = urlsplit(value)
    if (
        parsed.scheme not in {"http", "https"}
        or not parsed.netloc
        or parsed.username is not None
        or parsed.password is not None
    ):
        raise UnauthorizedMutationError(
            f"Malformed {header_name} header.",
            context={"header": header_name},
        )
    if header_name == "Origin" and (parsed.path or parsed.query or parsed.fragment):
        raise UnauthorizedMutationError(
            "Malformed Origin header.",
            context={"header": "Origin"},
        )
    return f"{parsed.scheme}://{parsed.netloc}"


def verify_no_duplicate_headers(request: Request, header_names: tuple[str, ...]) -> None:
    """Reject duplicate security or ingestion headers that could create proxy ambiguity."""
    for name in header_names:
        values = request.headers.getlist(name)
        if len(values) > 1:
            raise InvalidInputError(
                "Duplicate conflicting request header rejected.",
                context={"header": name},
            )


def _verify_custom_header(request: Request) -> None:
    if request.headers.get(CUSTOM_REQUEST_HEADER) != CUSTOM_REQUEST_VALUE:
        raise UnauthorizedMutationError(
            "Missing or invalid required custom request header.",
            context={"header": CUSTOM_REQUEST_HEADER},
        )


def _verify_browser_origin_context(request: Request, config: AppConfig) -> None:
    """Verify trusted browser origin / Sec-Fetch-Site or explicit non-browser CLI policy."""
    trusted = set(config.trusted_origins)
    raw_origin = request.headers.get("Origin")
    raw_referer = request.headers.get("Referer")
    sec_fetch_site = request.headers.get("Sec-Fetch-Site")
    sec_fetch_mode = request.headers.get("Sec-Fetch-Mode")
    client_header = request.headers.get(CLIENT_POLICY_HEADER)

    if sec_fetch_site is not None:
        normalized_site = sec_fetch_site.strip().lower()
        if normalized_site in {"cross-site", "same-site"}:
            raise UnauthorizedMutationError("Cross-site mutation requests are not permitted.")

    if raw_origin is not None:
        origin = extract_exact_origin(raw_origin, header_name="Origin")
        if origin not in trusted:
            raise UnauthorizedMutationError("Untrusted request Origin.")
        if raw_referer is not None:
            ref_origin = extract_exact_origin(raw_referer, header_name="Referer")
            if ref_origin != origin:
                raise UnauthorizedMutationError("Conflicting Origin and Referer headers.")
        return

    # Origin absent: either same-origin browser request (Sec-Fetch-Site: same-origin + valid
    # Referer) or explicit non-browser local CLI policy with no Sec-Fetch-* browser headers.
    is_browser_signal = (sec_fetch_site is not None) or (sec_fetch_mode is not None)
    if is_browser_signal:
        if sec_fetch_site is not None and sec_fetch_site.strip().lower() == "same-origin":
            if raw_referer is not None:
                ref_origin = extract_exact_origin(raw_referer, header_name="Referer")
                if ref_origin not in trusted:
                    raise UnauthorizedMutationError("Untrusted request Referer.")
            return
        raise UnauthorizedMutationError(
            "Browser requests without trusted Origin are not permitted."
        )

    if raw_referer is not None:
        ref_origin = extract_exact_origin(raw_referer, header_name="Referer")
        if ref_origin not in trusted:
            raise UnauthorizedMutationError("Untrusted request Referer.")
        return

    if client_header != CLI_POLICY_VALUE:
        raise UnauthorizedMutationError(
            "Requests without trusted browser Origin must declare explicit non-browser CLI policy."
        )


def verify_token_bootstrap_request(request: Request, config: AppConfig) -> None:
    """Protect mutation-token bootstrap against cross-origin reads and ambiguous headers."""
    verify_no_duplicate_headers(
        request,
        (
            "origin",
            "referer",
            "sec-fetch-site",
            "sec-fetch-mode",
            "x-lighthouse-request",
            "x-lighthouse-client",
        ),
    )
    _verify_custom_header(request)
    _verify_browser_origin_context(request, config)


def verify_mutation_request(
    request: Request,
    config: AppConfig,
    *,
    expected_token: str,
) -> None:
    """Enforce trusted origin, custom header, non-browser policy, and constant-time token check."""
    verify_no_duplicate_headers(
        request,
        (
            "origin",
            "referer",
            "sec-fetch-site",
            "sec-fetch-mode",
            "content-type",
            "content-length",
            "content-encoding",
            "x-lighthouse-request",
            "x-lighthouse-mutation-token",
            "x-lighthouse-client",
            "idempotency-key",
            "x-lighthouse-filename",
            "x-lighthouse-dataset-id",
            "x-lighthouse-dataset-name",
        ),
    )
    _verify_custom_header(request)
    _verify_browser_origin_context(request, config)

    supplied_token = request.headers.get(MUTATION_TOKEN_HEADER)
    if not supplied_token or not expected_token:
        raise UnauthorizedMutationError("Missing local mutation token.")
    if not hmac.compare_digest(supplied_token.encode("utf-8"), expected_token.encode("utf-8")):
        raise UnauthorizedMutationError("Invalid local mutation token.")


METADATA_READ_SECURITY_HEADERS: dict[str, str] = {
    "Cache-Control": "no-store, no-cache, must-revalidate, private",
    "Pragma": "no-cache",
    "Vary": "Origin, Sec-Fetch-Site",
}


def verify_metadata_read_request(request: Request, config: AppConfig) -> None:
    """Prevent explicit cross-origin browser metadata reads while allowing local UI and CLI."""
    request.state.apply_metadata_read_headers = True
    verify_no_duplicate_headers(
        request,
        ("origin", "referer", "sec-fetch-site", "sec-fetch-mode"),
    )
    sec_fetch_site = request.headers.get("Sec-Fetch-Site")
    if sec_fetch_site is not None:
        norm = sec_fetch_site.strip().lower()
        if norm not in {"same-origin", "none"}:
            raise UnauthorizedMutationError(
                "Cross-site browser metadata requests are not permitted."
            )

    raw_origin = request.headers.get("Origin")
    if raw_origin is not None:
        origin = extract_exact_origin(raw_origin, header_name="Origin")
        if origin not in set(config.trusted_origins):
            raise UnauthorizedMutationError("Untrusted Origin on metadata read request.")
