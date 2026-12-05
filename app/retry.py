class NoRetry:
    def delay(self, attempt):
        return None


class FixedDelayRetry:
    def __init__(self, delay=2):
        self.fixed_delay = delay

    def delay(self, attempt):
        return self.fixed_delay


class ExponentialBackoffWithJitter:
    def __init__(self, base=1, jitter=0):
        self.base = base
        self.jitter = jitter

    def delay(self, attempt):
        return self.base * (2 ** attempt) + self.jitter


def get_policy(name):
    if name == "none":
        return NoRetry()
    if name == "fixed":
        return FixedDelayRetry()
    return ExponentialBackoffWithJitter()
