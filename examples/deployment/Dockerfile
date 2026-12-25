FROM python:3.13-slim
ARG MULTIDS="multids[mysql,postgres]>=1.9"
RUN pip install --no-cache-dir "$MULTIDS" \
    && useradd --uid 10001 app \
    && mkdir /state && chown app /state
USER 10001
COPY jobs.yaml /app/
WORKDIR /app
ENTRYPOINT ["multids"]
CMD ["run", "jobs.yaml"]
