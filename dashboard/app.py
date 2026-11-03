"""Tableau de bord RetailPulse (cahier des charges, section 10).

Lit uniquement les donnees deja persistees dans PostgreSQL (sales_aggregates,
orders) ; ne recalcule aucune agregation metier. Theme sombre, palette et
specs de marque fixes (cf. skill dataviz / references/palette.md).
"""
import os
from datetime import datetime, timezone

import altair as alt
import pandas as pd
import psycopg2
import streamlit as st

CURRENCY = "EUR"
REFRESH_SECONDS = int(os.environ.get("DASHBOARD_REFRESH_SECONDS", "10"))

# --- Palette (dark mode, cf. dataviz skill reference/palette.md) ---
PAGE = "#0d0d0d"
SURFACE = "#1a1a19"
TEXT_PRIMARY = "#ffffff"
TEXT_SECONDARY = "#c3c2b7"
TEXT_MUTED = "#898781"
GRID = "#2c2c2a"
BASELINE = "#383835"
BORDER = "rgba(255,255,255,0.10)"
ACCENT = "#3987e5"       # categorical slot 1 (blue), dark step
GOOD = "#0ca30c"
CRITICAL = "#d03b3b"

PG_CONN = dict(
    host=os.environ.get("POSTGRES_HOST", "postgres"),
    port=os.environ.get("POSTGRES_PORT", "5432"),
    dbname=os.environ.get("POSTGRES_DB", "retailpulse"),
    user=os.environ.get("POSTGRES_USER", "retailpulse"),
    password=os.environ.get("POSTGRES_PASSWORD", "retailpulse"),
)

st.set_page_config(page_title="RetailPulse", page_icon="◆", layout="wide")
st.markdown(f'<meta http-equiv="refresh" content="{REFRESH_SECONDS}">', unsafe_allow_html=True)

st.markdown(
    f"""
    <style>
    .stApp {{ background-color: {PAGE}; }}
    #MainMenu, footer, header {{ visibility: hidden; }}
    .block-container {{ padding-top: 2rem; max-width: 1200px; }}

    .rp-header {{
        display: flex; align-items: center; justify-content: space-between;
        margin-bottom: 1.75rem;
    }}
    .rp-brand {{ display: flex; align-items: baseline; gap: 10px; }}
    .rp-brand .mark {{ color: {ACCENT}; font-size: 1.4rem; }}
    .rp-brand .name {{ color: {TEXT_PRIMARY}; font-size: 1.4rem; font-weight: 600; }}
    .rp-brand .tagline {{ color: {TEXT_MUTED}; font-size: 0.85rem; }}

    .rp-status {{
        display: inline-flex; align-items: center; gap: 8px;
        color: {TEXT_SECONDARY}; font-size: 0.82rem;
        border: 1px solid {BORDER}; border-radius: 999px;
        padding: 5px 14px 5px 10px;
    }}
    .rp-dot {{ width: 8px; height: 8px; border-radius: 50%; }}

    .rp-card {{
        background: {SURFACE}; border: 1px solid {BORDER}; border-radius: 12px;
        padding: 18px 22px; height: 100%;
    }}
    .rp-card .rp-label {{
        color: {TEXT_SECONDARY}; font-size: 0.8rem; font-weight: 500;
        text-transform: none; margin-bottom: 8px;
    }}
    .rp-card .rp-value {{
        color: {TEXT_PRIMARY}; font-size: 2rem; font-weight: 600; line-height: 1.1;
        font-family: system-ui, -apple-system, "Segoe UI", sans-serif;
    }}
    .rp-card .rp-sub {{ color: {TEXT_MUTED}; font-size: 0.78rem; margin-top: 6px; }}

    .rp-section {{
        color: {TEXT_PRIMARY}; font-size: 1rem; font-weight: 600;
        margin: 1.8rem 0 0.8rem 0;
    }}
    .rp-panel {{
        background: {SURFACE}; border: 1px solid {BORDER}; border-radius: 12px;
        padding: 18px 20px;
    }}
    .rp-note {{ color: {TEXT_MUTED}; font-size: 0.78rem; margin-top: 0.4rem; }}

    [data-testid="stDataFrame"] {{ border: 1px solid {BORDER}; border-radius: 10px; overflow: hidden; }}
    </style>
    """,
    unsafe_allow_html=True,
)


@st.cache_resource
def get_connection():
    return psycopg2.connect(**PG_CONN)


def run_query(sql: str) -> pd.DataFrame:
    conn = get_connection()
    try:
        return pd.read_sql(sql, conn)
    except psycopg2.Error:
        get_connection.clear()
        raise


def format_amount(value: float) -> str:
    return f"{value:,.2f} {CURRENCY}".replace(",", " ")


def stat_card(label: str, value: str, sub: str = "") -> str:
    sub_html = f'<div class="rp-sub">{sub}</div>' if sub else ""
    return f"""
    <div class="rp-card">
        <div class="rp-label">{label}</div>
        <div class="rp-value">{value}</div>
        {sub_html}
    </div>
    """


def revenue_over_time_chart(df: pd.DataFrame) -> alt.Chart:
    base = alt.Chart(df).encode(x=alt.X("window_start:T", title=None))

    area = base.mark_area(
        line=False, opacity=0.14, color=ACCENT, interpolate="monotone"
    ).encode(y=alt.Y("revenue:Q", title=None))

    line = base.mark_line(
        color=ACCENT, strokeWidth=2, interpolate="monotone"
    ).encode(y="revenue:Q")

    nearest = alt.selection_point(
        nearest=True, on="pointerover", fields=["window_start"], empty=False
    )
    selectors = base.mark_point(opacity=0).encode(y="revenue:Q").add_params(nearest)
    points = line.mark_point(size=70, filled=True, color=ACCENT).encode(
        opacity=alt.condition(nearest, alt.value(1), alt.value(0))
    )
    rule = base.mark_rule(color=BASELINE, strokeWidth=1).encode(
        opacity=alt.condition(nearest, alt.value(1), alt.value(0)),
        tooltip=[
            alt.Tooltip("window_start:T", title="Fenêtre", format="%H:%M"),
            alt.Tooltip("revenue:Q", title="CA", format=",.2f"),
        ],
    )

    chart = (area + line + selectors + points + rule).properties(height=280, background=SURFACE)
    return style_chart(chart)


def revenue_by_category_chart(df: pd.DataFrame) -> alt.Chart:
    bars = (
        alt.Chart(df)
        .mark_bar(color=ACCENT, cornerRadiusTopRight=4, cornerRadiusBottomRight=4, height=16)
        .encode(
            y=alt.Y("category:N", sort="-x", title=None),
            x=alt.X("revenue:Q", title=None),
            tooltip=[
                alt.Tooltip("category:N", title="Catégorie"),
                alt.Tooltip("revenue:Q", title="CA", format=",.2f"),
                alt.Tooltip("quantity:Q", title="Quantité"),
            ],
        )
        .properties(height=alt.Step(24), background=SURFACE)
    )
    return style_chart(bars)


def style_chart(chart: alt.Chart) -> alt.Chart:
    return (
        chart.configure_view(strokeWidth=0)
        .configure_axis(
            gridColor=GRID,
            domainColor=BASELINE,
            tickColor=BASELINE,
            labelColor=TEXT_MUTED,
            labelFontSize=11,
            labelFont="system-ui",
        )
        .configure_axisX(grid=False)
        .configure_axisY(gridDash=[1, 0])
    )


def main() -> None:
    try:
        kpis = run_query("""
            SELECT
                COALESCE(SUM(total_revenue), 0) AS total_revenue,
                COALESCE(SUM(total_quantity), 0) AS total_quantity,
                COUNT(DISTINCT category) AS category_count
            FROM sales_aggregates
        """).iloc[0]
        total_orders = run_query("SELECT COUNT(*) AS n FROM orders").iloc[0]["n"]
        by_window = run_query("""
            SELECT window_start, SUM(total_revenue) AS revenue
            FROM sales_aggregates
            GROUP BY window_start
            ORDER BY window_start
        """)
        by_category = run_query("""
            SELECT category, SUM(total_revenue) AS revenue, SUM(total_quantity) AS quantity
            FROM sales_aggregates
            GROUP BY category
            ORDER BY revenue DESC
        """)
        last_orders = run_query("""
            SELECT order_id, customer_id, created_at, status, total_amount
            FROM orders
            ORDER BY created_at DESC
            LIMIT 20
        """)
        available = True
        error_message = ""
    except Exception as exc:  # noqa: BLE001 - surfaced to the UI, not swallowed
        available = False
        error_message = str(exc)
        kpis = pd.Series({"total_revenue": 0, "total_quantity": 0, "category_count": 0})
        total_orders = 0
        by_window = pd.DataFrame(columns=["window_start", "revenue"])
        by_category = pd.DataFrame(columns=["category", "revenue", "quantity"])
        last_orders = pd.DataFrame(columns=["order_id", "customer_id", "created_at", "status", "total_amount"])

    status_color = GOOD if available else CRITICAL
    status_label = "Données disponibles" if available else "PostgreSQL indisponible"

    st.markdown(
        f"""
        <div class="rp-header">
            <div class="rp-brand">
                <span class="mark">◆</span>
                <span class="name">RetailPulse</span>
                <span class="tagline">&nbsp;·&nbsp;indicateurs quasi temps réel</span>
            </div>
            <div class="rp-status">
                <span class="rp-dot" style="background:{status_color};"></span>
                {status_label}
            </div>
        </div>
        """,
        unsafe_allow_html=True,
    )

    if not available:
        st.markdown(
            f'<div class="rp-panel" style="border-color:{CRITICAL};color:{TEXT_SECONDARY};">'
            f"Impossible de lire PostgreSQL : {error_message}</div>",
            unsafe_allow_html=True,
        )
        st.caption(f"Dernière tentative : {datetime.now(timezone.utc).strftime('%Y-%m-%d %H:%M:%S UTC')}")
        return

    col1, col2, col3, col4 = st.columns(4)
    with col1:
        st.markdown(stat_card("Chiffre d'affaires", format_amount(kpis["total_revenue"])), unsafe_allow_html=True)
    with col2:
        st.markdown(stat_card("Commandes payées", f"{int(total_orders)}"), unsafe_allow_html=True)
    with col3:
        st.markdown(stat_card("Articles vendus", f"{int(kpis['total_quantity'])}"), unsafe_allow_html=True)
    with col4:
        st.markdown(stat_card("Catégories actives", f"{int(kpis['category_count'])}"), unsafe_allow_html=True)

    st.markdown(
        '<div class="rp-note">Seuls les paiements réussis (PAYMENT_COMPLETED) sont comptabilisés. '
        '« Commandes payées » = lignes de la table <code>orders</code>, alimentée uniquement '
        "par les paiements réussis pour l'instant.</div>",
        unsafe_allow_html=True,
    )

    st.markdown('<div class="rp-section">Évolution du chiffre d\'affaires · fenêtres de 5 minutes</div>', unsafe_allow_html=True)
    if not by_window.empty:
        st.altair_chart(revenue_over_time_chart(by_window), use_container_width=True)
    else:
        st.markdown('<div class="rp-panel">Aucune donnée d\'agrégation pour le moment.</div>', unsafe_allow_html=True)

    col_left, col_right = st.columns([3, 2])

    with col_left:
        st.markdown('<div class="rp-section">Chiffre d\'affaires par catégorie</div>', unsafe_allow_html=True)
        if not by_category.empty:
            st.altair_chart(revenue_by_category_chart(by_category), use_container_width=True)
        else:
            st.markdown('<div class="rp-panel">Aucune catégorie agrégée pour le moment.</div>', unsafe_allow_html=True)

    with col_right:
        st.markdown('<div class="rp-section">Top 10 catégories</div>', unsafe_allow_html=True)
        if not by_category.empty:
            top10 = by_category.head(10).copy()
            top10["revenue"] = top10["revenue"].map(format_amount)
            top10.columns = ["Catégorie", "CA", "Quantité"]
            st.dataframe(top10, hide_index=True, use_container_width=True)
        else:
            st.markdown('<div class="rp-panel">Rien à afficher.</div>', unsafe_allow_html=True)

    st.markdown('<div class="rp-section">Dernières commandes</div>', unsafe_allow_html=True)
    if not last_orders.empty:
        display_orders = last_orders.copy()
        display_orders["total_amount"] = display_orders["total_amount"].map(format_amount)
        display_orders.columns = ["Commande", "Client", "Horodatage", "Statut", "Montant"]
        st.dataframe(display_orders, hide_index=True, use_container_width=True)
    else:
        st.markdown('<div class="rp-panel">Aucune commande persistée pour le moment.</div>', unsafe_allow_html=True)

    st.caption(
        f"Dernière actualisation : {datetime.now(timezone.utc).strftime('%Y-%m-%d %H:%M:%S UTC')} "
        f"· rafraîchissement automatique toutes les {REFRESH_SECONDS}s"
    )


if __name__ == "__main__":
    main()
