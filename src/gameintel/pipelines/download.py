from __future__ import annotations

import hashlib
import time
from collections.abc import Callable
from datetime import UTC, datetime
from email.utils import parsedate_to_datetime
from pathlib import Path

import httpx

from gameintel.pipelines.acquire_errors import AcquisitionError
from gameintel.pipelines.hashing import CHUNK_SIZE
from gameintel.pipelines.paths import (
    prepare_writable_file,
    require_writable_destination,
)

TRANSIENT_STATUS_CODES = frozenset({408, 429, 500, 502, 503, 504})
DEFAULT_TIMEOUT = httpx.Timeout(connect=5.0, read=30.0, write=30.0, pool=5.0)
DEFAULT_MAX_ATTEMPTS = 3
DEFAULT_MAX_REDIRECTS = 5
DEFAULT_MAX_RETRY_AFTER_SECONDS = 30.0


class TransientDownloadError(AcquisitionError):
    def __init__(self, message: str, retry_after: float | None = None) -> None:
        super().__init__(message)
        self.retry_after = retry_after


def build_client() -> httpx.Client:
    return httpx.Client(
        timeout=DEFAULT_TIMEOUT,
        follow_redirects=True,
        max_redirects=DEFAULT_MAX_REDIRECTS,
    )


def download_with_retries(
    url: str,
    destination: Path,
    *,
    client: httpx.Client,
    data_dir: Path,
    sleeper: Callable[[float], None] = time.sleep,
    max_attempts: int = DEFAULT_MAX_ATTEMPTS,
    max_retry_after_seconds: float = DEFAULT_MAX_RETRY_AFTER_SECONDS,
) -> tuple[str, int]:
    require_writable_destination(destination, data_dir)
    last_error: Exception | None = None
    for attempt in range(1, max_attempts + 1):
        _cleanup(destination, data_dir)
        try:
            return _download_once(url, destination, client, data_dir)
        except TransientDownloadError as exc:
            last_error = exc
            _cleanup(destination, data_dir)
            if attempt == max_attempts:
                break
            delay = exc.retry_after
            if delay is None:
                delay = min(2 ** (attempt - 1), max_retry_after_seconds)
            sleeper(min(delay, max_retry_after_seconds))
        except AcquisitionError:
            _cleanup(destination, data_dir)
            raise
        except (httpx.TimeoutException, httpx.TransportError) as exc:
            last_error = exc
            _cleanup(destination, data_dir)
            if attempt == max_attempts:
                break
            sleeper(min(2 ** (attempt - 1), max_retry_after_seconds))
        except httpx.RequestError as exc:
            _cleanup(destination, data_dir)
            raise AcquisitionError(f"request failed downloading {url}") from exc
    raise AcquisitionError(
        f"retry exhausted after {max_attempts} attempts for {url}"
    ) from last_error


def _download_once(
    url: str, destination: Path, client: httpx.Client, data_dir: Path
) -> tuple[str, int]:
    prepare_writable_file(destination, data_dir)
    digest = hashlib.sha256()
    byte_size = 0
    try:
        with client.stream("GET", url) as response:
            _raise_for_status(response)
            with destination.open("wb") as handle:
                for chunk in response.iter_bytes(CHUNK_SIZE):
                    digest.update(chunk)
                    handle.write(chunk)
                    byte_size += len(chunk)
    except httpx.TimeoutException as exc:
        raise TransientDownloadError(f"timeout downloading {url}") from exc
    except httpx.TransportError as exc:
        raise TransientDownloadError(f"transport error downloading {url}") from exc
    except httpx.TooManyRedirects as exc:
        raise AcquisitionError(f"redirect limit exceeded downloading {url}") from exc
    except httpx.DecodingError as exc:
        raise AcquisitionError(f"invalid response encoding downloading {url}") from exc
    except httpx.RequestError as exc:
        raise AcquisitionError(f"request failed downloading {url}") from exc
    return digest.hexdigest(), byte_size


def _raise_for_status(response: httpx.Response) -> None:
    status = response.status_code
    if status < 400:
        return
    if status in TRANSIENT_STATUS_CODES:
        raise TransientDownloadError(
            f"transient HTTP {status} downloading {response.request.url}",
            retry_after=_retry_after_seconds(response),
        )
    raise AcquisitionError(
        f"permanent HTTP {status} downloading {response.request.url}"
    )


def _retry_after_seconds(response: httpx.Response) -> float | None:
    raw = response.headers.get("Retry-After")
    if raw is None:
        return None
    try:
        return max(float(raw), 0.0)
    except ValueError:
        try:
            retry_at = parsedate_to_datetime(raw)
        except (TypeError, ValueError):
            return None
        if retry_at.tzinfo is None:
            retry_at = retry_at.replace(tzinfo=UTC)
        delay = (retry_at - datetime.now(UTC)).total_seconds()
        return max(delay, 0.0)


def _cleanup(path: Path, data_dir: Path) -> None:
    require_writable_destination(path, data_dir)
    if path.exists() or path.is_symlink():
        path.unlink()
