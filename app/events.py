class EventBus:
    def __init__(self):
        self.subscribers = []
        self.events = []

    def subscribe(self, fn):
        self.subscribers.append(fn)

    def publish(self, name, data):
        event = {"event": name, "data": data}
        self.events.append(event)
        for fn in self.subscribers:
            fn(event)
