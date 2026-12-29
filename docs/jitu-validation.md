# Jitu SHADOW validation

Match each Telegram thread to its simulation by provider and root message ID. Use the resolved segment, security ID and expiry for the Dhan intraday comparison. Include rejected candles and cancelled entries.

Compare recorded jitu_quote exchange times and receipt times against jitu_bar and Dhan one-minute OHLC in IST. Check first and last samples, gaps, drops and candle direction. Five seconds of future skew is allowed, but both exchange and local minute boundaries must pass before acting. A qualifying bar alone does not establish a fill.

Verify the fresh ask at entry and executable bid at exit. Check the provider stop first and preserve original risk. Explicit risk-free instructions tighten to entry independently of Model C. For targetless trades check completed closes at 2R and subsequent two-risk trailing without loosening protection.

Report missing evidence separately. Keep Jitu at one lot SHADOW. Neither a matching candle nor a profitable simulation authorizes LIVE.
