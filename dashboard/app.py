"""Tableau de bord RetailPulse (cahier des charges, section 10).

Lit uniquement les donnees deja persistees dans PostgreSQL (sales_aggregates,
orders) ; ne recalcule aucune agregation metier — les deltas/vélocités
ci-dessous sont de simples comparaisons/sommes sur des valeurs déjà
agrégées par Spark, pas un recalcul depuis les événements bruts.
Theme sombre, palette et specs de marque fixes (cf. skill dataviz /
references/palette.md).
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
ACCENT_SOFT = "#86b6ef"  # sequential step ~250, pour le volume (2e grandeur)
GOOD = "#0ca30c"
WARNING = "#fab219"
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
    .block-container {{ padding-top: 2rem; max-width: 1280px; }}

    .rp-header {{
        display: flex; align-items: center; justify-content: space-between;
        margin-bottom: 1.5rem;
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
        padding: 16px 20px; height: 100%;
    }}
    .rp-card .rp-label {{
        color: {TEXT_SECONDARY}; font-size: 0.78rem; font-weight: 500;
        margin-bottom: 8px;
    }}
    .rp-value-row {{ display: flex; align-items: baseline; gap: 10px; flex-wrap: wrap; }}
    .rp-card .rp-value {{
        font-size: 1.9rem; font-weight: 600; line-height: 1.1;
        font-family: system-ui, -apple-system, "Segoe UI", sans-serif;
    }}
    .rp-card .rp-value-sm {{ font-size: 1.3rem; }}
    .rp-delta {{
        font-size: 0.78rem; font-weight: 600; padding: 2px 8px;
        border-radius: 999px; background: rgba(255,255,255,0.07);
        white-space: nowrap;
    }}
    .rp-card .rp-sub {{ color: {TEXT_MUTED}; font-size: 0.76rem; margin-top: 6px; }}

    .rp-section {{
        color: {TEXT_PRIMARY}; font-size: 1rem; font-weight: 600;
        margin: 1.8rem 0 0.8rem 0;
    }}
    .rp-subsection {{
        color: {TEXT_SECONDARY}; font-size: 0.85rem; font-weight: 600;
        margin: 0 0 0.6rem 0;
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


def format_compact_amount(value: float) -> str:
    if value >= 1_000_000:
        return f"{value / 1_000_000:,.2f} M {CURRENCY}".replace(",", " ")
    return format_amount(value)


def pct_delta(current: float, previous: float) -> float | None:
    if previous in (None, 0) or pd.isna(previous):
        return None
    return (current - previous) / previous * 100


def delta_badge(pct: float | None, good_if_up: bool = True) -> str:
    if pct is None:
        return ""
    is_up = pct >= 0
    is_good = is_up if good_if_up else not is_up
    color = GOOD if is_good else CRITICAL
    arrow = "▲" if is_up else "▼"
    display = ">999" if abs(pct) > 999 else f"{abs(pct):.0f}"
    return f'<span class="rp-delta" style="color:{color}">{arrow} {display}%</span>'


def stat_card(label: str, value: str, sub: str = "", delta_html: str = "", small_value: bool = False) -> str:
    # Tout sur une seule ligne logique : une ligne vide dans un bloc HTML multi-
    # lignes passe par le parseur Markdown de Streamlit, qui le scinde parfois
    # en plusieurs blocs et affiche les balises comme du texte brut.
    sub_html = f'<div class="rp-sub">{sub}</div>' if sub else ""
    value_class = "rp-value rp-value-sm" if small_value else "rp-value"
    return (
        f'<div class="rp-card">'
        f'<div class="rp-label">{label}</div>'
        f'<div class="rp-value-row"><div class="{value_class}">{value}</div>{delta_html}</div>'
        f"{sub_html}"
        f"</div>"
    )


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

    chart = (area + line + selectors + points + rule).properties(height=240, background=SURFACE)
    return style_chart(chart)


def orders_volume_chart(df: pd.DataFrame) -> alt.Chart:
    """Deuxieme grandeur (nombre de commandes) : graphique separe, jamais
    un second axe sur le graphique de CA (pas de dual-axis)."""
    bars = (
        alt.Chart(df)
        .mark_bar(color=ACCENT_SOFT, cornerRadiusTopLeft=3, cornerRadiusTopRight=3)
        .encode(
            x=alt.X("window_start:T", title=None),
            y=alt.Y("orders:Q", title=None),
            tooltip=[
                alt.Tooltip("window_start:T", title="Fenêtre", format="%H:%M"),
                alt.Tooltip("orders:Q", title="Commandes"),
            ],
        )
        .properties(height=240, background=SURFACE)
    )
    return style_chart(bars)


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


def load_data():
    kpis = run_query("""
        SELECT
            COALESCE(SUM(total_revenue), 0) AS total_revenue,
            COALESCE(SUM(total_quantity), 0) AS total_quantity,
            COUNT(DISTINCT category) AS category_count
        FROM sales_aggregates
    """).iloc[0]
    total_orders = run_query("SELECT COUNT(*) AS n FROM orders").iloc[0]["n"]
    by_window = run_query("""
        SELECT window_start, SUM(total_revenue) AS revenue, SUM(order_count) AS orders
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
    top_customers = run_query("""
        SELECT customer_id, COUNT(*) AS orders_count, SUM(total_amount) AS total_spent
        FROM orders
        GROUP BY customer_id
        ORDER BY total_spent DESC
        LIMIT 10
    """)
    velocity = run_query("""
        SELECT
            COUNT(*) FILTER (WHERE created_at >= NOW() - INTERVAL '5 minutes') AS last_5min,
            COUNT(*) FILTER (
                WHERE created_at >= NOW() - INTERVAL '10 minutes'
                  AND created_at < NOW() - INTERVAL '5 minutes'
            ) AS prev_5min
        FROM orders
    """).iloc[0]
    freshness = run_query("SELECT MAX(window_end) AS last_window_end FROM sales_aggregates").iloc[0]
    last_orders = run_query("""
        SELECT order_id, customer_id, created_at, status, total_amount
        FROM orders
        ORDER BY created_at DESC
        LIMIT 20
    """)
    return kpis, total_orders, by_window, by_category, top_customers, velocity, freshness, last_orders


def empty_data():
    kpis = pd.Series({"total_revenue": 0, "total_quantity": 0, "category_count": 0})
    total_orders = 0
    by_window = pd.DataFrame(columns=["window_start", "revenue", "orders"])
    by_category = pd.DataFrame(columns=["category", "revenue", "quantity"])
    top_customers = pd.DataFrame(columns=["customer_id", "orders_count", "total_spent"])
    velocity = pd.Series({"last_5min": 0, "prev_5min": 0})
    freshness = pd.Series({"last_window_end": None})
    last_orders = pd.DataFrame(columns=["order_id", "customer_id", "created_at", "status", "total_amount"])
    return kpis, total_orders, by_window, by_category, top_customers, velocity, freshness, last_orders


def freshness_label(last_window_end) -> tuple[str, str]:
    """Retourne (texte, couleur) pour l'age de la derniere fenetre agregee."""
    if last_window_end is None or pd.isna(last_window_end):
        return "—", TEXT_MUTED
    now = datetime.now(timezone.utc)
    end = last_window_end
    if end.tzinfo is None:
        end = end.replace(tzinfo=timezone.utc)
    age_s = max(0, (now - end).total_seconds())
    if age_s < 60:
        return f"il y a {int(age_s)}s", GOOD
    if age_s < 300:
        return f"il y a {int(age_s // 60)} min", WARNING
    return f"il y a {int(age_s // 60)} min", CRITICAL


def main() -> None:
    try:
        (kpis, total_orders, by_window, by_category, top_customers,
         velocity, freshness, last_orders) = load_data()
        available = True
        error_message = ""
    except Exception as exc:  # noqa: BLE001 - surfaced to the UI, not swallowed
        available = False
        error_message = str(exc)
        (kpis, total_orders, by_window, by_category, top_customers,
         velocity, freshness, last_orders) = empty_data()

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

    # --- Deltas (comparaison de valeurs deja agregees, pas de recalcul metier) ---
    revenue_delta = None
    orders_window_delta = None
    if len(by_window) >= 2:
        revenue_delta = pct_delta(by_window["revenue"].iloc[-1], by_window["revenue"].iloc[-2])
        orders_window_delta = pct_delta(by_window["orders"].iloc[-1], by_window["orders"].iloc[-2])
    velocity_delta = pct_delta(velocity["last_5min"], velocity["prev_5min"])
    avg_basket = (kpis["total_revenue"] / total_orders) if total_orders else 0

    # --- Ligne 1 : KPI principaux (cahier des charges) ---
    col1, col2, col3, col4 = st.columns(4)
    with col1:
        st.markdown(
            stat_card(
                "Chiffre d'affaires", format_amount(kpis["total_revenue"]),
                delta_html=delta_badge(revenue_delta),
                sub="vs fenêtre précédente" if revenue_delta is not None else "",
            ),
            unsafe_allow_html=True,
        )
    with col2:
        st.markdown(
            stat_card(
                "Commandes payées", f"{int(total_orders)}",
                delta_html=delta_badge(orders_window_delta),
                sub="vs fenêtre précédente" if orders_window_delta is not None else "",
            ),
            unsafe_allow_html=True,
        )
    with col3:
        st.markdown(stat_card("Articles vendus", f"{int(kpis['total_quantity'])}"), unsafe_allow_html=True)
    with col4:
        st.markdown(stat_card("Catégories actives", f"{int(kpis['category_count'])}"), unsafe_allow_html=True)

    st.markdown(
        '<div class="rp-note">Seuls les paiements réussis (PAYMENT_COMPLETED) sont comptabilisés. '
        '« Commandes payées » = lignes de la table <code>orders</code>, alimentée uniquement '
        "par les paiements réussis pour l'instant. Les deltas comparent les deux dernières "
        "fenêtres de 5 minutes déjà agrégées par Spark.</div>",
        unsafe_allow_html=True,
    )

    # --- Ligne 2 : KPI operationnels (nouveaux) ---
    fresh_text, fresh_color = freshness_label(freshness["last_window_end"])
    top_cat_name = by_category.iloc[0]["category"] if not by_category.empty else "—"
    top_cat_revenue = format_amount(by_category.iloc[0]["revenue"]) if not by_category.empty else ""

    col5, col6, col7, col8 = st.columns(4)
    with col5:
        st.markdown(
            stat_card("Panier moyen", format_amount(avg_basket), small_value=True),
            unsafe_allow_html=True,
        )
    with col6:
        st.markdown(
            stat_card(
                "Commandes · 5 dernières min", f"{int(velocity['last_5min'])}",
                delta_html=delta_badge(velocity_delta),
                sub="vs les 5 min précédentes" if velocity_delta is not None else "vélocité en temps réel",
                small_value=True,
            ),
            unsafe_allow_html=True,
        )
    with col7:
        st.markdown(
            f'<div class="rp-card">'
            f'<div class="rp-label">Fraîcheur des agrégats</div>'
            f'<div class="rp-value-row"><div class="rp-value rp-value-sm" style="color:{fresh_color}">{fresh_text}</div></div>'
            f'<div class="rp-sub">dernière fenêtre Spark close</div>'
            f"</div>",
            unsafe_allow_html=True,
        )
    with col8:
        st.markdown(
            stat_card("Catégorie en tête", top_cat_name, sub=top_cat_revenue, small_value=True),
            unsafe_allow_html=True,
        )

    # --- Graphiques : CA (continu) et volume de commandes (discret), deux graphiques distincts ---
    col_chart_a, col_chart_b = st.columns(2)
    with col_chart_a:
        st.markdown('<div class="rp-section">Chiffre d\'affaires · fenêtres de 5 minutes</div>', unsafe_allow_html=True)
        if not by_window.empty:
            st.altair_chart(revenue_over_time_chart(by_window), use_container_width=True)
        else:
            st.markdown('<div class="rp-panel">Aucune donnée d\'agrégation pour le moment.</div>', unsafe_allow_html=True)
    with col_chart_b:
        st.markdown('<div class="rp-section">Volume de commandes · fenêtres de 5 minutes</div>', unsafe_allow_html=True)
        if not by_window.empty:
            st.altair_chart(orders_volume_chart(by_window), use_container_width=True)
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
        st.markdown('<div class="rp-section">Classements</div>', unsafe_allow_html=True)
        st.markdown('<div class="rp-subsection">Top 10 catégories</div>', unsafe_allow_html=True)
        if not by_category.empty:
            top10 = by_category.head(10).copy()
            top10["revenue"] = top10["revenue"].map(format_amount)
            top10.columns = ["Catégorie", "CA", "Quantité"]
            st.dataframe(top10, hide_index=True, use_container_width=True, height=180)
        else:
            st.markdown('<div class="rp-panel">Rien à afficher.</div>', unsafe_allow_html=True)

        st.markdown('<div class="rp-subsection" style="margin-top:14px;">Top 10 clients</div>', unsafe_allow_html=True)
        if not top_customers.empty:
            top_cust = top_customers.copy()
            top_cust["total_spent"] = top_cust["total_spent"].map(format_amount)
            top_cust.columns = ["Client", "Commandes", "Total dépensé"]
            st.dataframe(top_cust, hide_index=True, use_container_width=True, height=180)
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
