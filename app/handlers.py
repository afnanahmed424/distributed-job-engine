def fetch_data(args):
    return "raw data"


def transform_data(args):
    return "clean data"


def generate_report(args):
    return "report ready"


def send_alert(args):
    return "alert sent"


def flaky(args):
    if args.get("attempt", 0) == 0:
        raise ValueError("temporary failure")
    return "recovered"


def broken(args):
    raise ValueError("bad payload")


HANDLERS = {
    "fetch": fetch_data,
    "transform": transform_data,
    "report": generate_report,
    "alert": send_alert,
    "flaky": flaky,
    "broken": broken,
}
