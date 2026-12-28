FROM python:3.12-slim

RUN pip install --no-cache-dir awslambdaric

WORKDIR /var/task
COPY handler.py .

# Runtime Interface Client only: no aws-lambda-rie and no Lambda base-image
# entrypoint. The runtime reads AWS_LAMBDA_RUNTIME_API and talks to JaisCloud's
# hosted Runtime API through the sidecar.
ENTRYPOINT ["python", "-m", "awslambdaric"]
CMD ["handler.handler"]
