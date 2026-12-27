"""Feature construction for both model families.

Everything here is *causal*: a row for week t only ever uses weeks <= t of the
same customer, so the same code is valid in training and in live scoring.
"""
import numpy as np
import pandas as pd

from . import config as C


# ---------------------------------------------------------------- tabular ---
def add_trend_features(df: pd.DataFrame) -> pd.DataFrame:
    """Lag / rolling / trend features per customer (past-only)."""
    df = df.sort_values([C.ID, C.WEEK_IDX]).copy()
    if df[C.ID].nunique() == 1:
        # Serving fast path: one customer -> identical values without the
        # per-column groupby dispatch overhead (verified in tests).
        return _add_trend_single(df)
    g = df.groupby(C.ID, sort=False)
    new = {}
    for c in C.TREND_COLS:
        s = g[c]
        new[f"{c}__d1"] = s.diff().fillna(0.0)
        new[f"{c}__rm3"] = s.rolling(3, min_periods=1).mean().reset_index(level=0, drop=True)
        new[f"{c}__ewm"] = s.ewm(alpha=0.5, adjust=False).mean().reset_index(level=0, drop=True)
        new[f"{c}__vs_first"] = df[c] - s.transform("first")
        new[f"{c}__max_sofar"] = s.cummax()
    new["emi_bounced__cum"] = g["emi_bounced_flag"].cumsum()
    new["shock__cum"] = g["external_shock_flag"].cumsum()
    return pd.concat([df, pd.DataFrame(new, index=df.index)], axis=1)


def trend_features_from(values: np.ndarray, emi_bounced_cum: float,
                        shock_cum: float) -> dict[str, float]:
    """Trend features for the final row from a (T, len(TREND_COLS)) matrix.

    The numpy core of :func:`last_trend_row`, shared by the per-customer and
    micro-batch serving paths so both stay numerically identical.
    """
    last = values[-1]
    first = values[0]
    prev = values[-2] if len(values) > 1 else last
    rm3 = values[-3:].mean(axis=0)
    ewm = first.copy()
    for row in values[1:]:
        ewm = 0.5 * ewm + 0.5 * row
    max_sofar = values.max(axis=0)

    out: dict[str, float] = {}
    for i, col in enumerate(C.TREND_COLS):
        out[f"{col}__d1"] = float(last[i] - prev[i]) if len(values) > 1 else 0.0
        out[f"{col}__rm3"] = float(rm3[i])
        out[f"{col}__ewm"] = float(ewm[i])
        out[f"{col}__vs_first"] = float(last[i] - first[i])
        out[f"{col}__max_sofar"] = float(max_sofar[i])
    out["emi_bounced__cum"] = float(emi_bounced_cum)
    out["shock__cum"] = float(shock_cum)
    return out


def last_trend_row(df: pd.DataFrame) -> dict[str, float]:
    """Trend features for the final row of a single-customer frame.

    Serving only needs the newest week's tabular features; computing every
    row's rolling/window aggregates would add avoidable pandas overhead.
    """
    ids = df[C.ID].to_numpy()
    if len(ids) > 1 and np.any(ids != ids[-1]):
        df = df[ids == ids[-1]]
    if len(df) > 1 and np.any(df[C.WEEK_IDX].to_numpy()[1:] < df[C.WEEK_IDX].to_numpy()[:-1]):
        df = df.sort_values(C.WEEK_IDX, kind="stable")

    return trend_features_from(
        df[C.TREND_COLS].to_numpy(dtype=float),
        float(df["emi_bounced_flag"].sum()),
        float(df["external_shock_flag"].sum()),
    )


def _add_trend_single(df: pd.DataFrame) -> pd.DataFrame:
    """`add_trend_features` for exactly one customer (same math, no groupby).

    Whole-DataFrame operations (one pandas call per transform instead of one
    per column) — numerically identical to the groupby path.
    """
    idx = df.index
    sub = df[C.TREND_COLS].astype(float)
    d1 = sub.diff().fillna(0.0).to_numpy()
    rm3 = sub.rolling(3, min_periods=1).mean().to_numpy()
    ewm = sub.ewm(alpha=0.5, adjust=False).mean().to_numpy()
    vs_first = (sub - sub.iloc[0]).to_numpy()
    max_sofar = sub.cummax().to_numpy()
    new = {}
    for i, c in enumerate(C.TREND_COLS):
        new[f"{c}__d1"] = d1[:, i]
        new[f"{c}__rm3"] = rm3[:, i]
        new[f"{c}__ewm"] = ewm[:, i]
        new[f"{c}__vs_first"] = vs_first[:, i]
        new[f"{c}__max_sofar"] = max_sofar[:, i]
    new["emi_bounced__cum"] = df["emi_bounced_flag"].cumsum().to_numpy()
    new["shock__cum"] = df["external_shock_flag"].cumsum().to_numpy()
    return pd.concat([df, pd.DataFrame(new, index=idx)], axis=1)


def tabular_columns(with_trends: bool = True, with_schedule: bool = True) -> list:
    base = C.STATIC_NUM_COLS + C.CAT_COLS + C.BEHAVIOURAL + [C.WEEK_IDX, "weeks_to_emi_due"]
    if not with_schedule:
        base = [c for c in base if c != "weeks_to_emi_due"]
    if not with_trends:
        return base
    trend = [f"{c}__{s}" for c in C.TREND_COLS for s in ("d1", "rm3", "ewm", "vs_first", "max_sofar")]
    return base + trend + ["emi_bounced__cum", "shock__cum"]


class CategoryCodec:
    """Fixed category levels so train-time and serve-time encodings agree."""

    def __init__(self):
        self.levels = {}

    def fit(self, df):
        self.levels = {c: sorted(df[c].astype(str).unique().tolist()) for c in C.CAT_COLS}
        return self

    def transform(self, df):
        df = df.copy()
        for c in C.CAT_COLS:
            df[c] = pd.Categorical(df[c].astype(str), categories=self.levels[c])
        return df

    def _code_map(self, col: str) -> dict[str, float]:
        """Level -> positional code, cached (levels are immutable after fit)."""
        cache = self.__dict__.setdefault("_code_maps", {})
        levels = self.levels[col]
        mapping = cache.get(col)
        if mapping is None or len(mapping) != len(levels):
            mapping = {value: float(i) for i, value in enumerate(levels)}
            cache[col] = mapping
        return mapping

    def encode_row(self, row, cols):
        """Encode one row into the numeric matrix LightGBM consumes.

        Category strings map to the same positional codes as ``transform`` and
        unknown levels become ``NaN`` (matching pandas Categorical codes).
        """
        vector = np.empty((1, len(cols)), dtype=np.float64)
        for i, c in enumerate(cols):
            if c in self.levels:
                vector[0, i] = self._code_map(c).get(str(row.get(c)), np.nan)
            else:
                try:
                    vector[0, i] = float(row.get(c, np.nan))
                except (TypeError, ValueError):
                    vector[0, i] = np.nan
        return vector


# ------------------------------------------------------------- sequential ---
class SeqScaler:
    """Signed-log for money columns, then standardisation (fit on train rows)."""

    def __init__(self, cols):
        self.cols = list(cols)
        self.log_mask = np.array([c in C.SIGNED_LOG_COLS for c in self.cols])

    def _pre(self, X):
        X = X.astype(np.float32).copy()
        X[:, self.log_mask] = np.sign(X[:, self.log_mask]) * np.log1p(np.abs(X[:, self.log_mask]))
        return X

    def fit(self, df):
        X = self._pre(df[self.cols].to_numpy())
        self.mean_ = X.mean(0)
        self.std_ = X.std(0) + 1e-6
        return self

    def transform_array(self, values):
        return (self._pre(values) - self.mean_) / self.std_

    def transform(self, df):
        return self.transform_array(df[self.cols].to_numpy())


def build_last_window(df: pd.DataFrame, scaler: SeqScaler, seq_len: int = C.SEQ_LEN):
    """Left-padded causal window ending at the final row of ``df``.

    Equivalent to the last row of :func:`build_windows` without materialising
    the windows for every earlier training/serving row.
    """
    ids = df[C.ID].to_numpy()
    if len(ids) > 1 and np.any(ids != ids[-1]):
        df = df[ids == ids[-1]]
    if len(df) > 1 and np.any(df[C.WEEK_IDX].to_numpy()[1:] < df[C.WEEK_IDX].to_numpy()[:-1]):
        df = df.sort_values(C.WEEK_IDX, kind="stable")
    values = scaler.transform_array(df[scaler.cols].to_numpy())
    width = values.shape[1]
    length = min(len(values), seq_len)
    x = np.zeros((seq_len, width), dtype=np.float32)
    m = np.zeros(seq_len, dtype=np.float32)
    x[seq_len - length:] = values[-length:]
    m[seq_len - length:] = 1.0
    return x, m


def build_windows(df: pd.DataFrame, scaler: SeqScaler, seq_len: int = C.SEQ_LEN):
    """One left-padded window per (customer, week) row, ending at that week.

    Returns X [N, seq_len, F], mask [N, seq_len] (1 = real week), y [N] and the
    row index each window belongs to (so predictions line up with `df`).
    The window for week t contains weeks max(0, t-seq_len+1) .. t only, which is
    what makes the sequence model causal.
    """
    df = df.sort_values([C.ID, C.WEEK_IDX])
    Z = scaler.transform(df)
    F = Z.shape[1]
    N = len(df)
    X = np.zeros((N, seq_len, F), dtype=np.float32)
    M = np.zeros((N, seq_len), dtype=np.float32)
    ids = df[C.ID].to_numpy()
    starts = np.r_[0, np.flatnonzero(ids[1:] != ids[:-1]) + 1]
    ends = np.r_[starts[1:], N]
    for s, e in zip(starts, ends):
        for t in range(s, e):
            lo = max(s, t - seq_len + 1)
            L = t - lo + 1
            X[t, seq_len - L:] = Z[lo:t + 1]
            M[t, seq_len - L:] = 1.0
    y = df[C.TARGET].to_numpy().astype(np.float32) if C.TARGET in df else None
    return X, M, y, df.index.to_numpy()
