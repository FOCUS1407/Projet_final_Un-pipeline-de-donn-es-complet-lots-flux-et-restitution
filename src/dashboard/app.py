
"""Dashboard météo : visualisation des données PostgreSQL et Redis."""

from datetime import datetime, timedelta

import pandas as pd
import plotly.express as px
import streamlit as st

from src.config.settings import settings
from src.database.postgres import get_connection
from src.database.redis_client import get_latest_measurement


# Configuration de la page
st.set_page_config(
    page_title="Weather Pipeline - Lille",
    page_icon="🌦️",
    layout="wide",
)


# Récupération des données historiques
def load_historical_data(start_date, end_date):

    start_utc = pd.Timestamp(start_date).tz_localize(
        settings.timezone
    ).tz_convert("UTC")

    end_utc = pd.Timestamp(
        end_date + timedelta(days=1)
    ).tz_localize(
        settings.timezone
    ).tz_convert("UTC")

    query = """
        SELECT
            city,
            measured_at,
            temperature_2m,
            relative_humidity_2m,
            precipitation,
            wind_speed_10m,
            pressure_msl
        FROM weather_measurements
        WHERE city = %s
          AND measured_at >= %s
          AND measured_at < %s
        ORDER BY measured_at ASC;
    """

    with get_connection() as connection:
        with connection.cursor() as cursor:

            cursor.execute(
                query,
                (
                    settings.city,
                    start_utc.to_pydatetime(),
                    end_utc.to_pydatetime(),
                ),
            )

            rows = cursor.fetchall()

            columns = [
                column.name
                for column in cursor.description
            ]

    df = pd.DataFrame(rows, columns=columns)

    if not df.empty:

        df["measured_at"] = pd.to_datetime(
            df["measured_at"],
            utc=True,
        ).dt.tz_convert(settings.timezone)

    return df


# Formatage des valeurs Redis
def format_value(value, unit):

    if value is None or value == "":
        return "N/D"

    return f"{float(value):.1f} {unit}"


# En-tête
st.title(f"🌦️ Weather Pipeline — {settings.city}")

st.caption(
    "Pipeline de données météorologiques : "
    "Open-Meteo, Kafka, PostgreSQL et Redis"
)


# Menu latéral
st.sidebar.header("Navigation")

page = st.sidebar.radio(
    "Choisir une vue",
    [
        "Météo actuelle",
        "Historique météo",
    ],
)

st.sidebar.divider()

st.sidebar.write(f"**Ville :** {settings.city}")
st.sidebar.write(f"**Pays :** {settings.country}")
st.sidebar.write(f"**Latitude :** {settings.latitude}")
st.sidebar.write(f"**Longitude :** {settings.longitude}")

st.sidebar.button("🔄 Actualiser les données")

st.sidebar.caption("Source : API Open-Meteo")


# ==========================================
# VUE 1 : MÉTÉO ACTUELLE — REDIS
# ==========================================

if page == "Météo actuelle":

    st.header("Météo actuelle")

    st.caption("Source des données : Redis")

    try:

        measurement = get_latest_measurement(
            settings.city
        )

        if measurement is None:

            st.warning(
                "Aucune mesure disponible dans Redis. "
                "Démarrez le producteur et le consommateur Kafka."
            )

        else:

            measured_at = pd.to_datetime(
                measurement["measured_at"],
                utc=True,
            ).tz_convert(settings.timezone)

            st.success(
                "Dernière mesure disponible : "
                f"{measured_at.strftime('%d/%m/%Y à %H:%M')}"
            )

            col1, col2, col3 = st.columns(3)

            col1.metric(
                "🌡️ Température",
                format_value(
                    measurement.get("temperature_2m"),
                    "°C",
                ),
            )

            col2.metric(
                "💧 Humidité",
                format_value(
                    measurement.get("relative_humidity_2m"),
                    "%",
                ),
            )

            col3.metric(
                "💨 Vitesse du vent",
                format_value(
                    measurement.get("wind_speed_10m"),
                    "km/h",
                ),
            )

            col4, col5 = st.columns(2)

            col4.metric(
                "🌧️ Précipitations",
                format_value(
                    measurement.get("precipitation"),
                    "mm",
                ),
            )

            col5.metric(
                "🧭 Pression atmosphérique",
                format_value(
                    measurement.get("pressure_msl"),
                    "hPa",
                ),
            )

            st.divider()

            with st.expander("Afficher les données brutes Redis"):

                st.json(measurement)

    except Exception as error:

        st.error(f"Erreur de lecture Redis : {error}")


# ==========================================
# VUE 2 : HISTORIQUE MÉTÉO — POSTGRESQL
# ==========================================

elif page == "Historique météo":

    st.header("Historique des mesures météorologiques")

    st.caption("Source des données : PostgreSQL")

    today = pd.Timestamp.now(
        tz=settings.timezone
    ).date()

    col1, col2 = st.columns(2)

    start_date = col1.date_input(
        "Date de début",
        value=today - timedelta(days=35),
    )

    end_date = col2.date_input(
        "Date de fin",
        value=today,
    )

    if start_date > end_date:

        st.error(
            "La date de début doit précéder "
            "ou être égale à la date de fin."
        )

    else:

        try:

            df = load_historical_data(
                start_date,
                end_date,
            )

            if df.empty:

                st.warning(
                    "Aucune mesure disponible pour cette période."
                )

            else:

                st.subheader("Indicateurs de la période")

                col1, col2, col3, col4 = st.columns(4)

                col1.metric(
                    "Nombre de mesures",
                    len(df),
                )

                col2.metric(
                    "Température moyenne",
                    format_value(
                        df["temperature_2m"].mean()
                        if df["temperature_2m"].notna().any()
                        else None,
                        "°C",
                    ),
                )

                col3.metric(
                    "Température minimale",
                    format_value(
                        df["temperature_2m"].min()
                        if df["temperature_2m"].notna().any()
                        else None,
                        "°C",
                    ),
                )

                col4.metric(
                    "Température maximale",
                    format_value(
                        df["temperature_2m"].max()
                        if df["temperature_2m"].notna().any()
                        else None,
                        "°C",
                    ),
                )

                st.divider()

                variables = {
                    "Température (°C)": "temperature_2m",
                    "Humidité (%)": "relative_humidity_2m",
                    "Précipitations (mm)": "precipitation",
                    "Vitesse du vent (km/h)": "wind_speed_10m",
                    "Pression (hPa)": "pressure_msl",
                }

                selected_variable = st.selectbox(
                    "Variable météorologique à afficher",
                    list(variables.keys()),
                )

                column = variables[selected_variable]

                if column == "precipitation":

                    fig = px.bar(
                        df,
                        x="measured_at",
                        y=column,
                        title=f"Évolution : {selected_variable}",
                        labels={
                            "measured_at": "Date et heure",
                            column: selected_variable,
                        },
                    )

                else:

                    fig = px.line(
                        df,
                        x="measured_at",
                        y=column,
                        title=f"Évolution : {selected_variable}",
                        labels={
                            "measured_at": "Date et heure",
                            column: selected_variable,
                        },
                    )

                fig.update_layout(
                    hovermode="x unified",
                    height=450,
                )

                st.plotly_chart(
                    fig,
                    use_container_width=True,
                )

                st.subheader("Tableau des mesures")

                st.dataframe(
                    df.sort_values(
                        "measured_at",
                        ascending=False,
                    ),
                    use_container_width=True,
                    hide_index=True,
                )

                csv = df.to_csv(
                    index=False
                ).encode("utf-8-sig")

                st.download_button(
                    label="📥 Télécharger les données CSV",
                    data=csv,
                    file_name="weather_history_lille.csv",
                    mime="text/csv",
                )

        except Exception as error:

            st.error(
                f"Erreur de lecture PostgreSQL : {error}"
            )


# Pied de page
st.divider()

st.caption(
    "Projet M1 IASI — Bases de Données Relationnelles "
    "et NoSQL — 2026/2027"
)
