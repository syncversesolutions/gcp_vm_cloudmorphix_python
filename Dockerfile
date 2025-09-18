FROM gcr.io/dataflow-templates-base/python3-template-launcher-base

ARG WORKDIR=/dataflow/template
WORKDIR ${WORKDIR}

COPY dataflow_templates/retail_churn ${WORKDIR}/

ENV PYTHONPATH=/dataflow/template:$PYTHONPATH

RUN python3 -m pip install --upgrade pip
RUN python3 -m pip install --no-cache-dir -r ${WORKDIR}/requirements.txt
# optionally install package if you have setup.py
RUN python3 -m pip install --no-cache-dir ${WORKDIR}
ENV FLEX_TEMPLATE_PYTHON_PY_FILE="${WORKDIR}/template_flex.py"
ENV FLEX_TEMPLATE_PYTHON_SETUP_FILE="${WORKDIR}/setup.py"
