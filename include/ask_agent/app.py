"""A chat page for the ask agent.

    streamlit run app.py
"""

import streamlit as st

from agent import AskAgent

st.set_page_config(page_title="Ask the models", layout="wide")
st.title("Ask the models")
st.caption("Questions about predictions, accuracy, players and prop lines. Read-only.")


@st.cache_resource
def get_agent() -> AskAgent:
    return AskAgent()


agent = get_agent()
if "turns" not in st.session_state:
    st.session_state.turns = []


def render(answer) -> None:
    if answer.clarifying_question:
        st.info(answer.clarifying_question)
        return
    st.write(answer.text)
    if not answer.rows.empty:
        st.dataframe(answer.rows, use_container_width=True, hide_index=True)
    if answer.unverified:
        st.warning(f"These numbers aren't in the results, check them: {', '.join(answer.unverified)}")
    with st.expander("SQL and assumptions"):
        st.code(answer.sql or "(no query)", language="sql")
        for a in answer.assumptions:
            st.write(f"- {a}")
        if answer.error:
            st.error(answer.error)


for question, answer in st.session_state.turns:
    with st.chat_message("user"):
        st.write(question)
    with st.chat_message("assistant"):
        render(answer)

if question := st.chat_input("e.g. Which Boston players were most predictable this week?"):
    with st.chat_message("user"):
        st.write(question)
    with st.chat_message("assistant"):
        with st.spinner("Writing and running the query..."):
            answer = agent.ask(question)
        render(answer)
    st.session_state.turns.append((question, answer))
