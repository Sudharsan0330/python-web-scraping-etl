"""Cooperative stop token shared by the GUI and pipeline workers."""
from threading import Event

class PipelineStopped(RuntimeError):
    """The user requested a stop at a safe boundary."""

class StopToken:
    def __init__(self):
        self._event = Event()

    def request(self):
        self._event.set()

    @property
    def requested(self):
        return self._event.is_set()

    def check(self):
        if self.requested:
            raise PipelineStopped("Stopped by user")

    def wait(self, seconds):
        if self._event.wait(max(0.0, seconds)):
            self.check()
