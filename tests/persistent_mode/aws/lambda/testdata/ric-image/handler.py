import time


def handler(event, context):
    if event.get("mode") == "error":
        raise RuntimeError("requested handler error")
    if event.get("mode") == "sleep":
        time.sleep(float(event.get("seconds", 0)))
    return event
