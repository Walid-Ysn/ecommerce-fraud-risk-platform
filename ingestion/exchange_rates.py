from datetime import datetime, timedelta, timezone
import json
import math
import os
from pathlib import Path
import tempfile
import warnings
import warnings

import requests


API_URL = "https://api.frankfurter.dev/v1/latest"
DEFAULT_TIMEOUT_SECONDS = 15
DEFAULT_MAX_CACHE_AGE = timedelta(days=7)
DEFAULT_CACHE_PATH = (
    Path(__file__).resolve().parents[1]
    / "data"
    / "cache"
    / "exchange_rates_latest.json"
)
DEFAULT_FALLBACK_PATH = (
    Path(__file__).resolve().parents[1]
    / "data"
    / "sample"
    / "exchange_rates_fallback.json"
)
FRANKFURTER_SUPPORTED_CURRENCIES = frozenset(
    {
        "AUD",
        "BRL",
        "CAD",
        "CHF",
        "CNY",
        "CZK",
        "DKK",
        "EUR",
        "GBP",
        "HKD",
        "HUF",
        "IDR",
        "ILS",
        "INR",
        "ISK",
        "JPY",
        "KRW",
        "MXN",
        "MYR",
        "NOK",
        "NZD",
        "PHP",
        "PLN",
        "RON",
        "SEK",
        "SGD",
        "THB",
        "TRY",
        "USD",
        "ZAR",
    }
)


class ExchangeRateError(RuntimeError):
    """Raised when exchange rates cannot safely cover the requested currencies."""


def _validate_payload(payload, required_currencies):
    if not isinstance(payload, dict):
        raise ExchangeRateError("Frankfurter response must be a JSON object.")

    rate_date = payload.get("date")
    base_currency = payload.get("base")
    rates = payload.get("rates")
    if not isinstance(rate_date, str) or not isinstance(rates, dict):
        raise ExchangeRateError(
            "Frankfurter response must contain date, base, and rates."
        )
    try:
        datetime.strptime(rate_date, "%Y-%m-%d")
    except ValueError as error:
        raise ExchangeRateError(
            "Frankfurter rate date must use YYYY-MM-DD."
        ) from error
    if base_currency != "EUR":
        raise ExchangeRateError(
            f"Expected EUR as the exchange-rate base, received {base_currency!r}."
        )

    normalized_rates = {}
    for currency, raw_rate in rates.items():
        if not isinstance(currency, str):
            raise ExchangeRateError("Frankfurter returned an invalid currency code.")
        if isinstance(raw_rate, bool):
            raise ExchangeRateError(
                f"Frankfurter returned an invalid rate for {currency}."
            )
        try:
            rate = float(raw_rate)
        except (TypeError, ValueError) as error:
            raise ExchangeRateError(
                f"Frankfurter returned a non-numeric rate for {currency}."
            ) from error
        if not math.isfinite(rate) or rate <= 0:
            raise ExchangeRateError(
                f"Frankfurter returned a non-positive or non-finite rate for {currency}."
            )
        normalized_rates[currency.upper()] = rate

    required = {currency.upper() for currency in required_currencies}
    required.discard("EUR")
    missing = sorted(required - normalized_rates.keys())
    if missing:
        raise ExchangeRateError(
            "No Frankfurter rate for required currencies: "
            f"{', '.join(missing)}."
        )

    return {
        "date": rate_date,
        "base": base_currency,
        "rates": normalized_rates,
    }


def _read_cache(cache_path, required_currencies, now, max_cache_age):
    path = Path(cache_path)
    with path.open("r", encoding="utf-8") as cache_file:
        cache = json.load(cache_file)

    if not isinstance(cache, dict):
        raise ExchangeRateError("Cached exchange rates must be a JSON object.")
    cached_at_value = cache.get("cached_at")
    if not isinstance(cached_at_value, str):
        raise ExchangeRateError("Cached exchange rates have no cached_at timestamp.")
    try:
        cached_at = datetime.fromisoformat(
            cached_at_value.replace("Z", "+00:00")
        )
    except ValueError as error:
        raise ExchangeRateError(
            "Cached exchange-rate timestamp is invalid."
        ) from error
    if cached_at.tzinfo is None:
        raise ExchangeRateError(
            "Cached exchange-rate timestamp must include a timezone."
        )

    age = now - cached_at.astimezone(timezone.utc)
    if age < timedelta(0):
        raise ExchangeRateError("Cached exchange rates are dated in the future.")
    if age > max_cache_age:
        raise ExchangeRateError(
            f"Cached exchange rates are stale (age: {age})."
        )

    return _validate_payload(cache.get("payload"), required_currencies)


def _write_cache(cache_path, payload, now):
    path = Path(cache_path)
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary_path = None
    try:
        with tempfile.NamedTemporaryFile(
            mode="w",
            encoding="utf-8",
            dir=path.parent,
            prefix=f"{path.name}.",
            suffix=".tmp",
            delete=False,
        ) as cache_file:
            temporary_path = Path(cache_file.name)
            json.dump(
                {
                    "cached_at": now.isoformat().replace("+00:00", "Z"),
                    "payload": payload,
                },
                cache_file,
                sort_keys=True,
            )
        os.replace(temporary_path, path)
    finally:
        if temporary_path is not None and temporary_path.exists():
            temporary_path.unlink()


def _to_rate_rows(payload, source, ingestion_timestamp):
    rows = [
        {
            "rate_date": payload["date"],
            "base_currency": payload["base"],
            "target_currency": currency,
            "exchange_rate": rate,
            "ingestion_ts": ingestion_timestamp,
            "source": source,
        }
        for currency, rate in sorted(payload["rates"].items())
    ]
    rows.append(
        {
            "rate_date": payload["date"],
            "base_currency": payload["base"],
            "target_currency": "EUR",
            "exchange_rate": 1.0,
            "ingestion_ts": ingestion_timestamp,
            "source": source,
        }
    )
    return rows


def load_exchange_rate_rows(
    required_currencies,
    cache_path=DEFAULT_CACHE_PATH,
    max_cache_age=DEFAULT_MAX_CACHE_AGE,
    timeout=DEFAULT_TIMEOUT_SECONDS,
    now=None,
    fallback_path=None,
):
    """Fetch dated EUR-base rates; approximate fallback is opt-in for demos."""
    if max_cache_age < timedelta(0):
        raise ValueError("max_cache_age must not be negative")
    if timeout <= 0:
        raise ValueError("timeout must be positive")

    current_time = now or datetime.now(timezone.utc)
    if current_time.tzinfo is None:
        raise ValueError("now must include a timezone")
    current_time = current_time.astimezone(timezone.utc)
    required_currencies = {
        currency.strip().upper()
        for currency in required_currencies
        if isinstance(currency, str) and currency.strip()
    }

    try:
        response = requests.get(API_URL, timeout=timeout)
        response.raise_for_status()
        payload = _validate_payload(response.json(), required_currencies)
    except (requests.RequestException, ValueError, ExchangeRateError) as api_error:
        try:
            payload = _read_cache(
                cache_path,
                required_currencies,
                current_time,
                max_cache_age,
            )
        except (OSError, ValueError, ExchangeRateError) as cache_error:
            if fallback_path is None:
                raise ExchangeRateError(
                    "Could not obtain valid exchange rates from Frankfurter or a "
                    f"fresh local cache. API error: {api_error}; "
                    f"cache error: {cache_error}"
                ) from api_error
            try:
                with Path(fallback_path).open("r", encoding="utf-8") as file:
                    payload = _validate_payload(
                        json.load(file),
                        required_currencies,
                    )
            except (OSError, ValueError, ExchangeRateError) as fallback_error:
                raise ExchangeRateError(
                    "Could not obtain valid rates from Frankfurter, cache, or "
                    f"the explicit demo fallback. Fallback error: {fallback_error}"
                ) from api_error
            source = "local-sample-fallback"
            warnings.warn(
                "Using approximate local sample exchange rates for demonstration "
                "only; do not use these results for business decisions.",
                RuntimeWarning,
                stacklevel=2,
            )
        else:
            source = "api.frankfurter.dev-cache"
    else:
        _write_cache(cache_path, payload, current_time)
        source = "api.frankfurter.dev"

    return _to_rate_rows(
        payload,
        source,
        current_time.isoformat().replace("+00:00", "Z"),
    )
