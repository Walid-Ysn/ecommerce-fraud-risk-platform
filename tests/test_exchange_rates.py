from datetime import datetime, timedelta, timezone
import json
import tempfile
import unittest
from pathlib import Path
from unittest.mock import Mock, patch
import warnings

import requests

from ingestion.exchange_rates import (
    DEFAULT_MAX_CACHE_AGE,
    ExchangeRateError,
    load_exchange_rate_rows,
)


FIXED_NOW = datetime(2026, 12, 14, 12, 0, tzinfo=timezone.utc)
API_PAYLOAD = {
    "date": "2026-12-11",
    "base": "EUR",
    "rates": {
        "USD": 1.08,
        "GBP": 0.84,
        "JPY": 183.5,
        "CHF": 0.93,
        "CAD": 1.51,
    },
}


class ExchangeRateTests(unittest.TestCase):
    def setUp(self):
        self.temp_dir = tempfile.TemporaryDirectory()
        self.cache_path = Path(self.temp_dir.name) / "rates.json"

    def tearDown(self):
        self.temp_dir.cleanup()

    @staticmethod
    def api_response(payload):
        response = Mock()
        response.json.return_value = payload
        response.raise_for_status.return_value = None
        return response

    def write_cache(self, payload, cached_at):
        self.cache_path.write_text(
            json.dumps(
                {
                    "cached_at": cached_at.isoformat().replace("+00:00", "Z"),
                    "payload": payload,
                }
            ),
            encoding="utf-8",
        )

    def test_api_response_keeps_rate_date_base_and_eur_pivot(self):
        with patch(
            "ingestion.exchange_rates.requests.get",
            return_value=self.api_response(API_PAYLOAD),
        ) as get:
            rows = load_exchange_rate_rows(
                {"USD", "EUR"},
                cache_path=self.cache_path,
                now=FIXED_NOW,
            )

        self.assertEqual(get.call_args.kwargs["timeout"], 15)
        usd = next(row for row in rows if row["target_currency"] == "USD")
        eur = next(row for row in rows if row["target_currency"] == "EUR")
        self.assertEqual(usd["rate_date"], "2026-12-11")
        self.assertEqual(usd["base_currency"], "EUR")
        self.assertEqual(usd["exchange_rate"], 1.08)
        self.assertEqual(usd["source"], "api.frankfurter.dev")
        self.assertEqual(eur["exchange_rate"], 1.0)
        self.assertTrue(self.cache_path.exists())

    def test_uses_fresh_cache_when_api_is_unavailable(self):
        self.write_cache(API_PAYLOAD, FIXED_NOW - timedelta(days=2))

        with patch(
            "ingestion.exchange_rates.requests.get",
            side_effect=requests.ConnectionError("offline"),
        ):
            rows = load_exchange_rate_rows(
                {"CAD", "EUR"},
                cache_path=self.cache_path,
                now=FIXED_NOW,
            )

        cad = next(row for row in rows if row["target_currency"] == "CAD")
        self.assertEqual(cad["source"], "api.frankfurter.dev-cache")
        self.assertEqual(cad["rate_date"], API_PAYLOAD["date"])

    def test_uses_fresh_cache_when_api_is_rate_limited(self):
        self.write_cache(API_PAYLOAD, FIXED_NOW - timedelta(days=1))
        response = self.api_response(API_PAYLOAD)
        response.raise_for_status.side_effect = requests.HTTPError(
            "429 Too Many Requests"
        )

        with patch("ingestion.exchange_rates.requests.get", return_value=response):
            rows = load_exchange_rate_rows(
                {"USD"},
                cache_path=self.cache_path,
                now=FIXED_NOW,
            )

        usd = next(row for row in rows if row["target_currency"] == "USD")
        self.assertEqual(usd["source"], "api.frankfurter.dev-cache")

    def test_rejects_stale_cache_when_api_is_unavailable(self):
        self.write_cache(
            API_PAYLOAD,
            FIXED_NOW - DEFAULT_MAX_CACHE_AGE - timedelta(seconds=1),
        )

        with patch(
            "ingestion.exchange_rates.requests.get",
            side_effect=requests.Timeout("timed out"),
        ):
            with self.assertRaisesRegex(ExchangeRateError, "stale"):
                load_exchange_rate_rows(
                    {"USD"},
                    cache_path=self.cache_path,
                    now=FIXED_NOW,
                )

    def test_fails_explicitly_when_api_and_cache_are_unavailable(self):
        with patch(
            "ingestion.exchange_rates.requests.get",
            side_effect=requests.ConnectionError("offline"),
        ):
            with self.assertRaisesRegex(
                ExchangeRateError, "fresh local cache"
            ):
                load_exchange_rate_rows(
                    {"USD"},
                    cache_path=self.cache_path,
                    now=FIXED_NOW,
                )

    def test_fails_when_api_does_not_return_a_required_currency(self):
        with patch(
            "ingestion.exchange_rates.requests.get",
            return_value=self.api_response(API_PAYLOAD),
        ):
            with self.assertRaisesRegex(ExchangeRateError, "MAD"):
                load_exchange_rate_rows(
                    {"MAD"},
                    cache_path=self.cache_path,
                    now=FIXED_NOW,
                )

    def test_uses_approximate_fallback_only_when_explicitly_enabled(self):
        fallback_path = (
            Path(__file__).resolve().parents[1]
            / "data"
            / "sample"
            / "exchange_rates_fallback.json"
        )
        with patch(
            "ingestion.exchange_rates.requests.get",
            side_effect=requests.ConnectionError("offline"),
        ):
            with warnings.catch_warnings(record=True) as caught:
                warnings.simplefilter("always")
                rows = load_exchange_rate_rows(
                    {"USD", "EUR"},
                    cache_path=self.cache_path,
                    now=FIXED_NOW,
                    fallback_path=fallback_path,
                )

        usd = next(row for row in rows if row["target_currency"] == "USD")
        self.assertEqual(usd["source"], "local-sample-fallback")
        self.assertEqual(usd["exchange_rate"], 1.10)
        self.assertTrue(
            any("demonstration only" in str(item.message) for item in caught)
        )

    def test_rejects_invalid_rate_values(self):
        invalid_payload = {
            **API_PAYLOAD,
            "rates": {**API_PAYLOAD["rates"], "USD": 0},
        }
        with patch(
            "ingestion.exchange_rates.requests.get",
            return_value=self.api_response(invalid_payload),
        ):
            with self.assertRaisesRegex(ExchangeRateError, "USD"):
                load_exchange_rate_rows(
                    {"USD"},
                    cache_path=self.cache_path,
                    now=FIXED_NOW,
                )


if __name__ == "__main__":
    unittest.main()
