# dynamic_financial_analysis

Prototype for predictive modeling that promotes healthy investing habits with a reasonable risk management profile.

## Real-time indicator loop

The `src/realtime_indicators.py` tool continuously ingests purchased market data and emits three commonly used indicators:

- Simple Moving Average (SMA)
- Exponential Moving Average (EMA)
- Volume Weighted Average Price (VWAP)

Indicator windows default to 5, 10, and 20 price points respectively, and the polling cadence is five seconds.

## Usage

1. Ensure fresh ticks from your vendor land in `data/purchased_data.csv` with the following headers: `timestamp,price,volume`. A short sample file ships with the repository for dry runs.
2. Start the loop:

   ```
   python src/realtime_indicators.py --interval 5 --log-level info
   ```

   Optional flags let you fine-tune window sizes (`--sma-period`, `--ema-period`, `--vwap-period`), logging verbosity, and the polling interval.

3. Stop the process with `Ctrl+C`. The tool handles `SIGINT`/`SIGTERM` gracefully.

## Custom data feeds

`FilePurchasedDataFeed` is a thin adapter that tails a CSV file. To connect to a live vendor API, replace it with a client that exposes the same `read_new_points()` method and returns `PricePoint` objects. Keep the indicator engine as-is to benefit from the existing smoothing and reporting logic.
