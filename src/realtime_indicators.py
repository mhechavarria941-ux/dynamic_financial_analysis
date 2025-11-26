"""Real-time technical indicator calculator for purchased market data.

This module continuously polls a data feed (by default a CSV file that stands in
for a paid data stream) and emits EMA, SMA, and VWAP values on a fixed cadence.
Replace ``FilePurchasedDataFeed`` with the appropriate client for your vendor
when moving into production.
"""

from __future__ import annotations

import argparse
import csv
import logging
import signal
import sys
import time
from collections import deque
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path
from typing import Callable, Deque, Iterable, List, Optional, Sequence, Tuple


@dataclass
class PricePoint:
    """Container for a single OHLC-style price event."""

    timestamp: datetime
    price: float
    volume: float


class FilePurchasedDataFeed:
    """Simple file-backed feed that mimics a streaming vendor API."""

    def __init__(self, source_path: Path) -> None:
        self.source_path = source_path
        self._cursor = 0

    def read_new_points(self) -> List[PricePoint]:
        """Return only the rows that have been appended since the last read."""

        if not self.source_path.exists():
            logging.warning("Data file %s does not exist yet", self.source_path)
            return []

        with self.source_path.open("r", encoding="utf-8") as handle:
            reader = csv.DictReader(handle)
            rows = list(reader)

        if self._cursor >= len(rows):
            return []

        fresh_rows = rows[self._cursor :]
        self._cursor = len(rows)
        points: List[PricePoint] = []

        for row in fresh_rows:
            try:
                price = float(row["price"])
                volume = float(row["volume"])
            except (KeyError, TypeError, ValueError) as exc:
                logging.error("Malformed row in data feed: %s", exc)
                continue

            timestamp_str = row.get("timestamp", "")
            timestamp = _parse_timestamp(timestamp_str)
            points.append(PricePoint(timestamp=timestamp, price=price, volume=volume))

        return points


def _parse_timestamp(raw: str) -> datetime:
    """Best-effort ISO timestamp parser with fallback to POSIX seconds."""

    if not raw:
        return datetime.utcnow()

    for fmt in ("%Y-%m-%dT%H:%M:%S%z", "%Y-%m-%dT%H:%M:%SZ", "%Y-%m-%d %H:%M:%S"):
        try:
            return datetime.strptime(raw, fmt)
        except ValueError:
            continue

    try:
        # Assume raw is seconds since epoch
        return datetime.fromtimestamp(float(raw))
    except ValueError:
        logging.debug("Falling back to naive ISO parsing for %s", raw)
        return datetime.fromisoformat(raw)


def calculate_sma(values: Iterable[float]) -> Optional[float]:
    """Simple moving average via explicit loop for clarity."""

    total = 0.0
    count = 0
    for value in values:
        total += value
        count += 1
    if count == 0:
        return None
    return total / count


def calculate_ema(values: Iterable[float], period: int) -> Optional[float]:
    """Exponential moving average computed iteratively across the window."""

    multiplier = 2 / (period + 1)
    ema: Optional[float] = None
    for value in values:
        if ema is None:
            ema = value
            continue
        ema = (value - ema) * multiplier + ema
    return ema


def calculate_vwap(price_volume_pairs: Iterable[Tuple[float, float]]) -> Optional[float]:
    """Volume weighted average price using a running accumulator."""

    pv_total = 0.0
    volume_total = 0.0
    for price, volume in price_volume_pairs:
        pv_total += price * volume
        volume_total += volume
    if volume_total == 0:
        return None
    return pv_total / volume_total


class IndicatorEngine:
    """Coordinates polling cadence and indicator updates."""

    def __init__(
        self,
        data_feed: FilePurchasedDataFeed,
        interval_secs: float,
        sma_period: int,
        ema_period: int,
        vwap_period: int,
    ) -> None:
        self.data_feed = data_feed
        self.interval_secs = interval_secs
        self.sma_period = sma_period
        self.ema_period = ema_period
        self.vwap_period = vwap_period

        self._sma_prices: Deque[float] = deque(maxlen=sma_period)
        self._ema_prices: Deque[float] = deque(maxlen=ema_period)
        self._vwap_points: Deque[Tuple[float, float]] = deque(maxlen=vwap_period)

    def run(self, should_stop: Callable[[], bool]) -> None:
        logging.info(
            "Starting indicator engine: interval=%ss, SMA=%s, EMA=%s, VWAP=%s",
            self.interval_secs,
            self.sma_period,
            self.ema_period,
            self.vwap_period,
        )
        while not should_stop():
            batch = self.data_feed.read_new_points()
            if not batch:
                logging.debug("No new data points; sleeping for %.1fs", self.interval_secs)
            for point in batch:
                self._push_point(point)
                self._report(point)
            time.sleep(self.interval_secs)

    def _push_point(self, point: PricePoint) -> None:
        self._sma_prices.append(point.price)
        self._ema_prices.append(point.price)
        self._vwap_points.append((point.price, point.volume))

    def _report(self, point: PricePoint) -> None:
        sma_prices = list(self._sma_prices)
        ema_prices = list(self._ema_prices)
        vwap_points = list(self._vwap_points)

        sma_value = calculate_sma(iter(sma_prices[-self.sma_period :]))
        ema_value = calculate_ema(iter(ema_prices[-self.ema_period :]), self.ema_period)
        vwap_value = calculate_vwap(vwap_points[-self.vwap_period :])

        logging.info(
            "ts=%s price=%.4f SMA=%s EMA=%s VWAP=%s",
            point.timestamp.isoformat(),
            point.price,
            _format_optional(sma_value),
            _format_optional(ema_value),
            _format_optional(vwap_value),
        )


def _format_optional(value: Optional[float]) -> str:
    return f"{value:.4f}" if value is not None else "n/a"


def build_arg_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Continuously compute SMA, EMA, and VWAP from purchased data",
    )
    parser.add_argument(
        "--data-file",
        type=Path,
        default=Path("data/purchased_data.csv"),
        help="Path to CSV file continuously populated by the vendor feed",
    )
    parser.add_argument(
        "--interval",
        type=float,
        default=5.0,
        help="Seconds between polling cycles",
    )
    parser.add_argument(
        "--sma-period",
        type=int,
        default=5,
        help="Number of points used for the simple moving average",
    )
    parser.add_argument(
        "--ema-period",
        type=int,
        default=10,
        help="Number of points used for the exponential moving average",
    )
    parser.add_argument(
        "--vwap-period",
        type=int,
        default=20,
        help="Number of points used for the volume weighted average price",
    )
    parser.add_argument(
        "--log-level",
        default="info",
        choices=["debug", "info", "warning", "error"],
        help="Verbosity for runtime logging",
    )
    return parser


def configure_logging(level_name: str) -> None:
    logging.basicConfig(
        level=getattr(logging, level_name.upper(), logging.INFO),
        format="%(asctime)s | %(levelname)s | %(message)s",
    )


def main(argv: Optional[Sequence[str]] = None) -> int:
    parser = build_arg_parser()
    args = parser.parse_args(argv)
    configure_logging(args.log_level)

    feed = FilePurchasedDataFeed(args.data_file)
    engine = IndicatorEngine(
        data_feed=feed,
        interval_secs=args.interval,
        sma_period=args.sma_period,
        ema_period=args.ema_period,
        vwap_period=args.vwap_period,
    )

    stop_requested = False

    def _handle_signal(signum, frame):  # type: ignore[unused-argument]
        nonlocal stop_requested
        logging.info("Received signal %s; shutting down after current iteration", signum)
        stop_requested = True

    signal.signal(signal.SIGINT, _handle_signal)
    signal.signal(signal.SIGTERM, _handle_signal)

    try:
        engine.run(lambda: stop_requested)
    except KeyboardInterrupt:
        logging.info("Interrupted by user; exiting cleanly")
    return 0


if __name__ == "__main__":
    sys.exit(main())
