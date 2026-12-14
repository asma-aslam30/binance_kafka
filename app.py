import pandas as pd
import plotly.express as px
import plotly.graph_objects as go
import psycopg2
import streamlit as st

from db_config import DB

LOCAL_TZ = "Asia/Karachi"          # apna time zone yahan badal sakte ho
COINS = ["BTCUSDT", "ETHUSDT", "SOLUSDT", "BNBUSDT"]
WINDOWS = {"Last 5 min": 5, "Last 15 min": 15, "Last 1 hour": 60,
           "Last 6 hours": 360, "Last 24 hours": 1440}

st.set_page_config(page_title="Live Crypto Prices", layout="wide")

# ---------- Sidebar controls ----------
with st.sidebar:
    st.header("Controls")
    coins = st.multiselect("Coins", COINS, default=COINS)
    window_label = st.selectbox("Time window", list(WINDOWS), index=1)
    candle_coin = st.selectbox("Candlestick coin", COINS)
    normalize = st.checkbox("Compare as % change", value=True,
                            help="Coins ki prices bohat alag hain, is liye % change se barabari ki jati hai")
    refresh = st.select_slider("Auto refresh (seconds, 0 = off)",
                               options=[0, 5, 10, 30, 60], value=10)

if not coins:
    st.warning("Kam az kam ek coin chuno.")
    st.stop()

window_min = WINDOWS[window_label]


def run_query(conn, sql, params=None):
    with conn.cursor() as cur:
        cur.execute(sql, params)
        cols = [d[0] for d in cur.description]
        return pd.DataFrame(cur.fetchall(), columns=cols)


def to_local(series):
    return pd.to_datetime(series).dt.tz_localize("UTC").dt.tz_convert(LOCAL_TZ)


SINCE = "event_ts >= (NOW() AT TIME ZONE 'UTC') - make_interval(mins => %s)"


@st.fragment(run_every=refresh if refresh else None)
def live():
    st.title("Live Crypto Prices")
    try:
        conn = psycopg2.connect(**DB)
    except Exception as e:
        st.error(f"Database connection failed: {e}")
        return

    try:
        # ---- Pipeline health ----
        health = run_query(conn, """
            SELECT COUNT(*) AS total, MAX(event_ts) AS newest,
                   EXTRACT(EPOCH FROM ((NOW() AT TIME ZONE 'UTC') - MAX(event_ts))) AS lag_s
            FROM crypto_prices""")
        total = int(health.loc[0, "total"])
        if total == 0:
            st.info("Table khali hai. producer.py aur consumer.py chalao.")
            return
        newest = pd.Timestamp(health.loc[0, "newest"]).tz_localize("UTC").tz_convert(LOCAL_TZ)
        lag = float(health.loc[0, "lag_s"])

        h1, h2, h3 = st.columns(3)
        h1.metric("Rows in database", f"{total:,}")
        h2.metric("Newest data", newest.strftime("%H:%M:%S"))
        h3.metric("Data lag", f"{lag:.0f} s")
        if lag > 60:
            st.warning("Data 1 minute se purana hai. Producer ya consumer ruk gaya ho sakta hai.")
        st.caption(f"Last refreshed: {pd.Timestamp.now(tz=LOCAL_TZ).strftime('%H:%M:%S')} ({LOCAL_TZ})")

        # ---- Latest price + change in window ----
        stats = run_query(conn, f"""
            SELECT symbol,
                   (ARRAY_AGG(price ORDER BY event_ts ASC,  kafka_offset ASC))[1]  AS first_price,
                   (ARRAY_AGG(price ORDER BY event_ts DESC, kafka_offset DESC))[1] AS last_price,
                   MAX(price) AS high, MIN(price) AS low, COUNT(*) AS ticks
            FROM crypto_prices
            WHERE symbol = ANY(%s) AND {SINCE}
            GROUP BY symbol ORDER BY symbol""", (coins, window_min))
        if stats.empty:
            st.warning("Is time window mein koi data nahi. Bara window chuno.")
            return
        for c in ["first_price", "last_price", "high", "low"]:
            stats[c] = stats[c].astype(float)

        cols = st.columns(len(stats))
        for col, (_, r) in zip(cols, stats.iterrows()):
            pct = (r["last_price"] / r["first_price"] - 1) * 100 if r["first_price"] else 0
            col.metric(r["symbol"], f"{r['last_price']:,.2f}", f"{pct:+.3f}%")

        # ---- Price chart ----
        if window_min <= 30:
            sql = f"""SELECT symbol, event_ts AS ts, price FROM crypto_prices
                      WHERE symbol = ANY(%s) AND {SINCE} ORDER BY event_ts"""
        else:
            sql = f"""SELECT symbol, DATE_TRUNC('minute', event_ts) AS ts, AVG(price) AS price
                      FROM crypto_prices WHERE symbol = ANY(%s) AND {SINCE}
                      GROUP BY symbol, DATE_TRUNC('minute', event_ts) ORDER BY ts"""
        series = run_query(conn, sql, (coins, window_min))
        series["price"] = series["price"].astype(float)
        series["ts"] = to_local(series["ts"])
        if normalize:
            first = series.groupby("symbol")["price"].transform("first")
            series["value"] = (series["price"] / first - 1) * 100
            ylab = "% change since window start"
        else:
            series["value"] = series["price"]
            ylab = "Price (USDT)"
        st.subheader("Price over time")
        st.plotly_chart(px.line(series, x="ts", y="value", color="symbol",
                                labels={"ts": "Time", "value": ylab}))

        # ---- 1-minute candlesticks ----
        candles = run_query(conn, f"""
            SELECT DATE_TRUNC('minute', event_ts) AS ts,
                   (ARRAY_AGG(price ORDER BY event_ts ASC,  kafka_offset ASC))[1]  AS open,
                   MAX(price) AS high, MIN(price) AS low,
                   (ARRAY_AGG(price ORDER BY event_ts DESC, kafka_offset DESC))[1] AS close
            FROM crypto_prices
            WHERE symbol = %s AND {SINCE}
            GROUP BY DATE_TRUNC('minute', event_ts) ORDER BY ts""", (candle_coin, window_min))
        st.subheader(f"1-minute candles: {candle_coin}")
        if candles.empty:
            st.info("Is coin ka data is window mein nahi.")
        else:
            for c in ["open", "high", "low", "close"]:
                candles[c] = candles[c].astype(float)
            candles["ts"] = to_local(candles["ts"])
            fig = go.Figure(go.Candlestick(x=candles["ts"], open=candles["open"],
                                           high=candles["high"], low=candles["low"],
                                           close=candles["close"]))
            fig.update_layout(xaxis_rangeslider_visible=False)
            st.plotly_chart(fig)

        # ---- Kafka partitions + stats table ----
        left, right = st.columns(2)
        with left:
            st.subheader("Rows per Kafka partition")
            part = run_query(conn, """SELECT kafka_partition, COUNT(*) AS rows_loaded
                                      FROM crypto_prices GROUP BY 1 ORDER BY 1""")
            part["kafka_partition"] = part["kafka_partition"].astype(str)
            st.plotly_chart(px.bar(part, x="kafka_partition", y="rows_loaded",
                                   labels={"kafka_partition": "Partition", "rows_loaded": "Rows"}))
        with right:
            st.subheader(f"Statistics ({window_label.lower()})")
            table = stats.rename(columns={"first_price": "first", "last_price": "last"})
            st.dataframe(table, hide_index=True)
    except Exception as e:
        st.error(f"Query failed: {type(e).__name__}: {e}")
    finally:
        conn.close()


live()