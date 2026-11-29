CREATE TABLE collector_state (
    symbol text PRIMARY KEY,
    last_rest_id bigint NOT NULL
);
CREATE TABLE raw_trades (
    symbol text NOT NULL,
    agg_trade_id bigint NOT NULL,
    trade_time timestamptz NOT NULL,
    price numeric(30, 12) NOT NULL,
    quantity numeric(30, 12) NOT NULL,
    received_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (symbol, agg_trade_id)
);
CREATE INDEX raw_trades_day_idx ON raw_trades (trade_time, symbol);
CREATE TABLE live_minute (
    minute timestamptz NOT NULL,
    symbol text NOT NULL,
    agg_count bigint NOT NULL,
    quantity_sum numeric(38, 12) NOT NULL,
    updated_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (minute, symbol)
);
CREATE TABLE daily_reports (
    day date NOT NULL,
    symbol text NOT NULL,
    agg_count bigint NOT NULL,
    quantity_sum numeric(38, 12) NOT NULL,
    revision integer NOT NULL DEFAULT 1,
    calculated_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (day, symbol)
);
