"""Point d'entrée du tableau de bord TelecomInsight Morocco."""
import streamlit as st

from src.dashboard import concurrence, marche, suivi

st.set_page_config(page_title="TelecomInsight Morocco", layout="wide",
                   initial_sidebar_state="expanded")
st.sidebar.title("TelecomInsight Morocco")
pages = [
    st.Page(marche, title="Vue globale du marché", icon=":material/monitoring:", default=True),
    st.Page(concurrence, title="Concurrence et technologies", icon=":material/leaderboard:",
            url_path="concurrence"),
    st.Page(suivi, title="Streaming et prévision", icon=":material/online_prediction:",
            url_path="suivi"),
]
navigation = st.navigation(pages)
st.sidebar.caption("Données ANRT · Maroc")
navigation.run()

