FROM busybox:1.36

# Exits before ever polling the Lambda Runtime API. Used to verify prompt
# Runtime.ExitError reporting with the exit code and final log line.
CMD ["sh", "-c", "echo 'fatal: entrypoint failed to start' >&2; exit 7"]
